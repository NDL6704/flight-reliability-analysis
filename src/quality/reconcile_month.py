"""P1.07: bounded, independent CSV/active-Parquet reconciliation for one month."""
import argparse
from collections import Counter
import csv
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import io
from itertools import zip_longest
import json
from pathlib import Path
import re
import sys
import time
import zipfile

import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[2]
if not __package__:
    sys.path.insert(0, str(ROOT))
from src.ingestion.zip_to_parquet import load_config, ResourceGuard, validate_contract
from src.ingestion.processing_state import PipelineLock, ProcessingStore, atomic_json


def parquet_rows(files):
    for path in files:
        with pq.ParquetFile(path) as source:
            for batch in source.iter_batches(batch_size=1024, use_threads=False):
                columns = [column.to_pylist() for column in batch.columns]
                for values in zip(*columns, strict=True):
                    yield dict(zip(batch.schema.names, values, strict=True))


def reconcile(archive, member, files, contract, month, active, guard, source_sha256):
    columns = contract['source_columns']
    expected_schema = validate_contract(contract)
    for path in files:
        with pq.ParquetFile(path) as source:
            if not source.schema_arrow.equals(expected_schema, check_metadata=True):
                raise ValueError('Active Parquet schema differs from contract')
    report = {'month': month, 'checked_rows': 0, 'source_parquet_equal': True,
              'invalid_dates': 0, 'out_of_month_dates': 0, 'date_component_mismatches': 0,
              'invalid_status_flags': 0, 'cancelled': 0, 'diverted': 0,
              'cancelled_and_diverted': 0, 'raw_status_counts': {}, 'rows_by_date': {}}
    dates, statuses = Counter(), Counter()
    marker = object()
    with zipfile.ZipFile(archive) as z:
        with z.open(member) as stream:
            reader = csv.reader(io.TextIOWrapper(stream, encoding='utf-8-sig', newline=''), strict=True)
            if next(reader, None) != contract['csv_header']:
                raise ValueError('Raw header changed')
            for record, (raw, output) in enumerate(zip_longest(reader, parquet_rows(files), fillvalue=marker), 1):
                guard()
                if raw is marker or output is marker:
                    raise ValueError(f'Raw/Parquet length mismatch at record {record}')
                if len(raw) != len(contract['csv_header']) or raw[-1] != '':
                    raise ValueError(f'Invalid raw field count or trailing field at record {record}')
                for name, value in zip(columns, raw[:-1], strict=True):
                    if output[name] != value:
                        raise ValueError(f'Raw/Parquet value mismatch: record {record}, column {name}')
                expected_lineage = {'_source_record': record, '_source_line_end': reader.line_num,
                                    '_source_month': month, '_run_id': active['run_id'],
                                    '_source_archive': archive.name, '_source_member': member,
                                    '_source_sha256': source_sha256}
                if any(output[name] != value for name, value in expected_lineage.items()):
                    raise ValueError(f'Lineage mismatch at record {record}')
                source = dict(zip(columns, raw[:-1], strict=True))
                value = source['FlightDate']
                if not re.fullmatch(r'\d{4}-\d{2}-\d{2}', value):
                    report['invalid_dates'] += 1
                else:
                    try:
                        day = date.fromisoformat(value)
                        if value[:7] != month:
                            report['out_of_month_dates'] += 1
                        try:
                            if (int(source['Year']), int(source['Month']), int(source['DayofMonth'])) != (day.year, day.month, day.day):
                                report['date_component_mismatches'] += 1
                        except ValueError:
                            report['date_component_mismatches'] += 1
                        dates[value] += 1
                    except ValueError:
                        report['invalid_dates'] += 1
                flags = []
                for name in ('Cancelled', 'Diverted'):
                    try:
                        number = Decimal(source[name])
                        if number not in (Decimal(0), Decimal(1)):
                            raise ValueError('not binary')
                        flags.append(int(number))
                    except (InvalidOperation, ValueError):
                        report['invalid_status_flags'] += 1
                        flags.append(None)
                report['cancelled'] += flags[0] == 1
                report['diverted'] += flags[1] == 1
                report['cancelled_and_diverted'] += flags == [1, 1]
                statuses[json.dumps([source['Cancelled'], source['Diverted']])] += 1
                report['checked_rows'] = record
                if record % 100000 == 0:
                    print(f'RECONCILE: {record} rows match', flush=True)
    guard(force=True)
    if report['checked_rows'] != active['counts']['written_rows']:
        raise ValueError('Reconciled rows differ from catalog counts')
    report['rows_by_date'] = dict(sorted(dates.items()))
    report['raw_status_counts'] = dict(statuses)
    report['distinct_dates'] = len(dates)
    report['min_date'] = min(dates) if dates else None
    report['max_date'] = max(dates) if dates else None
    import calendar
    year, number = map(int, month.split('-'))
    expected_dates = {date(year, number, day).isoformat() for day in range(1, calendar.monthrange(year, number)[1] + 1)}
    report['missing_dates'] = sorted(expected_dates - set(dates))
    report['status'] = 'PASS' if report['checked_rows'] > 0 and not any(report[key] for key in
        ('invalid_dates', 'out_of_month_dates', 'date_component_mismatches', 'invalid_status_flags', 'missing_dates')) else 'FAIL'
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--month', required=True)
    parser.add_argument('--config', type=Path, default=ROOT / 'config/pipeline.toml')
    args = parser.parse_args()
    cfg, paths = load_config(args.config)
    if not re.fullmatch(r'\d{4}-(0[1-9]|1[0-2])', args.month) or not cfg['snapshot']['start_month'] <= args.month <= cfg['snapshot']['end_month']:
        parser.error('Month must be YYYY-MM within the fixed snapshot')
    destination = ROOT / 'docs/quality' / f'{args.month}.json'
    started = time.monotonic()
    try:
        guard = ResourceGuard(cfg['resources'], ROOT)
        guard(force=True, startup=True)
        with PipelineLock(paths['processed']):
            store = ProcessingStore(paths['processed'])
            active = store.load()['months'].get(args.month)
            if not active:
                raise ValueError('Month is not published')
            files = store.active_files(args.month)
            entry = json.loads((paths['raw'] / 'manifest.json').read_text(encoding='utf-8'))['files'][args.month]
            archive = (paths['raw'] / entry['filename']).resolve()
            if not archive.is_relative_to(paths['raw']):
                raise ValueError('Archive path escapes raw root')
            with archive.open('rb') as stream:
                digest = hashlib.file_digest(stream, 'sha256').hexdigest()
            if digest != entry['sha256']:
                raise ValueError('Raw archive checksum changed')
            contract = json.loads(paths['schema'].read_text(encoding='utf-8'))
            result = reconcile(archive, entry['csv_member'], files, contract, args.month, active, guard, digest)
            result.update(source_sha256=digest, active_run_id=active['run_id'], parts=len(files),
                          max_sampled_rss_bytes=guard.max_sampled_rss,
                          min_sampled_available_ram_bytes=guard.min_sampled_available,
                          elapsed_seconds=round(time.monotonic() - started, 3),
                          checked_at_utc=datetime.now(timezone.utc).isoformat(),
                          scope='Full monthly raw/Parquet value parity, lineage positions, dates and status flags; duplicate/KPI profiling remains P2.')
        atomic_json(destination, result)
        print(json.dumps(result, indent=2), flush=True)
        return 0 if result['status'] == 'PASS' else 1
    except (Exception, KeyboardInterrupt) as error:
        atomic_json(destination, {'status': 'ERROR', 'month': args.month,
                    'error': f'{type(error).__name__}: {error}',
                    'checked_at_utc': datetime.now(timezone.utc).isoformat()})
        print(f'ERROR: {error}', file=sys.stderr, flush=True)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
