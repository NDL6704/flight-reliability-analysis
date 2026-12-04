"""Bounded ZIP CSV -> bronze Parquet with P1.06 checkpoint/catalog publication."""
import argparse
import csv
import hashlib
import io
import json
import re
import shutil
import sys
import time
import tomllib
import uuid
import zipfile
from datetime import datetime, timezone
from pathlib import Path

import psutil
import pyarrow as pa
import pyarrow.parquet as pq

if __package__:
    from .processing_state import PipelineLock, ProcessingStore, atomic_json, fingerprint
else:
    from processing_state import PipelineLock, ProcessingStore, atomic_json, fingerprint

ROOT = Path(__file__).resolve().parents[2]
GIB = 1024**3
LINEAGE = {
    '_source_archive': pa.string(), '_source_member': pa.string(),
    '_source_sha256': pa.string(), '_source_month': pa.string(),
    '_run_id': pa.string(), '_ingested_at_utc': pa.string(),
    '_source_record': pa.int64(), '_source_line_end': pa.int64(),
}


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def workspace_path(value):
    path = (ROOT / value).resolve()
    if not path.is_relative_to(ROOT):
        raise ValueError(f'Path escapes workspace: {value}')
    return path


def load_config(path):
    with path.open('rb') as source:
        cfg = tomllib.load(source)
    ingestion = cfg['ingestion']
    if ingestion['max_parallel_months'] != 1 or ingestion['preserve_raw'] is not True:
        raise ValueError('Require one month at a time and preserve_raw=true')
    for key, maximum in [('chunk_rows', 25000), ('max_chunk_utf8_bytes', 16 * 1024**2),
                         ('max_csv_field_chars', 65536), ('max_row_chars', 1048576)]:
        if type(ingestion[key]) is not int or not 0 < ingestion[key] <= maximum:
            raise ValueError(f'{key} must be a positive integer <= {maximum}')
    resources = cfg['resources']
    if not (0 < resources['min_available_ram_during_run_gib'] < resources['min_available_ram_before_run_gib']):
        raise ValueError('Invalid RAM thresholds')
    for key in ('max_worker_rss_gib', 'min_free_disk_gib', 'sample_interval_seconds'):
        if resources[key] <= 0:
            raise ValueError(f'{key} must be positive')
    paths = {key: workspace_path(value) for key, value in cfg['paths'].items()}
    # No staged output can be accidentally picked up by a processed-data glob.
    if paths['staging'].is_relative_to(paths['processed']) or paths['processed'].is_relative_to(paths['staging']):
        raise ValueError('Staging and processed roots must be separate')
    if paths['staging'].is_relative_to(paths['raw']) or paths['raw'].is_relative_to(paths['staging']):
        raise ValueError('Staging and raw roots must be separate')
    return cfg, paths


class ResourceGuard:
    """Cooperative limits; peak RSS during Arrow calls still needs P1.08 measurement."""

    def __init__(self, policy, disk_path):
        self.policy = policy
        self.disk_path = disk_path
        self.process = psutil.Process()
        self.last_sample = 0.0
        self.max_sampled_rss = 0
        self.min_sampled_available = None

    def __call__(self, *, force=False, startup=False):
        moment = time.monotonic()
        if not force and moment - self.last_sample < self.policy['sample_interval_seconds']:
            return
        self.last_sample = moment
        available = psutil.virtual_memory().available
        rss = self.process.memory_info().rss
        free = shutil.disk_usage(self.disk_path).free
        self.max_sampled_rss = max(self.max_sampled_rss, rss)
        self.min_sampled_available = min(self.min_sampled_available or available, available)
        threshold = self.policy['min_available_ram_before_run_gib' if startup else 'min_available_ram_during_run_gib']
        if available / GIB < threshold:
            raise RuntimeError(f'Low available RAM: {available / GIB:.3f} GiB < {threshold}')
        if rss / GIB > self.policy['max_worker_rss_gib']:
            raise RuntimeError(f'Worker RSS exceeds limit: {rss / GIB:.3f} GiB')
        if free / GIB < self.policy['min_free_disk_gib']:
            raise RuntimeError(f'Low free disk: {free / GIB:.3f} GiB')


def validate_contract(contract):
    header, columns = contract['csv_header'], contract['source_columns']
    if hashlib.sha256(json.dumps(header).encode()).hexdigest() != contract['header_sha256']:
        raise ValueError('Schema contract header fingerprint mismatch')
    if not columns or len(set(columns)) != len(columns) or any(not name for name in columns):
        raise ValueError('Empty/duplicate named source columns in schema contract')
    if header != columns + [''] or set(columns) & set(LINEAGE):
        raise ValueError('Require one trailing unnamed field and no lineage name collision')
    return pa.schema([pa.field(name, pa.string(), nullable=False) for name in columns]
                     + [pa.field(name, dtype, nullable=False) for name, dtype in LINEAGE.items()],
                     metadata={b'bronze_schema_version': contract['version'].encode(),
                               b'publication_status': b'STAGING_ONLY'})


def convert_archive(archive_path, member, contract, output, ingestion, lineage, guard, on_batch=None):
    """Write one chunk per file; any failure leaves only an unpublished run directory."""
    schema = validate_contract(contract)
    columns = contract['source_columns']
    if output.exists():
        raise FileExistsError(f'Refusing to reuse an output directory: {output}')
    output.mkdir(parents=True, exist_ok=False)
    guard(force=True, startup=True)
    counts = {'source_records': 0, 'written_rows': 0, 'parts': 0, 'max_batch_rows': 0,
              'max_batch_utf8_bytes': 0, 'dropped_records': 0}
    buffer = {name: [] for name in schema.names}
    buffered_bytes = 0
    buffered_rows = 0

    def flush():
        nonlocal buffer, buffered_bytes, buffered_rows
        if not buffered_rows:
            return
        guard(force=True)
        table = pa.Table.from_pydict(buffer, schema=schema)
        guard(force=True)
        part = output / f'part-{counts["parts"]:06}.parquet'
        pq.write_table(table, part, compression='zstd', use_dictionary=False,
                       row_group_size=buffered_rows)
        if pq.ParquetFile(part).metadata.num_rows != buffered_rows:
            raise ValueError('Parquet footer row count mismatch')
        counts['written_rows'] += buffered_rows
        counts['parts'] += 1
        counts['max_batch_rows'] = max(counts['max_batch_rows'], buffered_rows)
        counts['max_batch_utf8_bytes'] = max(counts['max_batch_utf8_bytes'], buffered_bytes)
        print(f'BATCH {counts["parts"]}: rows={buffered_rows}, total={counts["written_rows"]}', flush=True)
        del table
        buffer = {name: [] for name in schema.names}
        buffered_rows = buffered_bytes = 0
        if on_batch:
            on_batch(dict(counts))
        guard(force=True)

    previous_limit = csv.field_size_limit(ingestion['max_csv_field_chars'])
    try:
        with zipfile.ZipFile(archive_path) as archive:
            members = [entry.filename for entry in archive.infolist() if entry.filename.lower().endswith('.csv')]
            if members != [member]:
                raise ValueError('Expected exactly the manifest CSV member, with no duplicates')
            with archive.open(member) as binary:
                reader = csv.reader(io.TextIOWrapper(binary, encoding='utf-8-sig', newline=''), strict=True)
                if next(reader, None) != contract['csv_header']:
                    raise ValueError('CSV header/order differs from schema contract')
                for record, row in enumerate(reader, 1):
                    guard()
                    if len(row) != len(contract['csv_header']):
                        raise ValueError(f'Record {record}, ending line {reader.line_num}: wrong field count')
                    if row[-1] != '':
                        raise ValueError(f'Record {record}: unnamed trailing column is not empty')
                    if sum(map(len, row)) > ingestion['max_row_chars']:
                        raise ValueError(f'Record {record}: row exceeds character limit')
                    values = row[:-1] + [lineage[name] for name in LINEAGE if name not in ('_source_record', '_source_line_end')]
                    values += [record, reader.line_num]
                    size = sum(len(value.encode('utf-8')) for value in values if isinstance(value, str)) + 16
                    if size > ingestion['max_chunk_utf8_bytes']:
                        raise ValueError(f'Record {record}: row exceeds batch byte budget')
                    if buffered_rows and (buffered_rows >= ingestion['chunk_rows']
                                          or buffered_bytes + size > ingestion['max_chunk_utf8_bytes']):
                        flush()
                    for name, value in zip(schema.names, values, strict=True):
                        buffer[name].append(value)
                    buffered_rows += 1
                    buffered_bytes += size
                    counts['source_records'] = record
                flush()
        if not counts['source_records']:
            raise ValueError('CSV contains no data records')
        if counts['source_records'] != counts['written_rows']:
            raise ValueError('CSV / Parquet count mismatch')
        return counts
    finally:
        csv.field_size_limit(previous_limit)


def run_job(cfg, paths, month, entry, archive, contract, guard, *, publish=False, replace=False):
    """Caller holds PipelineLock until failure/success state is safely recorded."""
    guard(force=True, startup=True)
    with archive.open('rb') as source:
        digest = hashlib.file_digest(source, 'sha256').hexdigest()
    if digest != entry['sha256']:
        raise ValueError('Archive SHA256 changed since download')
    signature = fingerprint(digest, contract, cfg['ingestion'])
    store = ProcessingStore(paths['processed']) if publish else None
    if store:
        store.recover_interrupted()
        active = store.load()['months'].get(month)
        if active and not replace:
            if active['fingerprint'] != signature:
                raise ValueError('Published input/schema/policy changed; review and use --replace explicitly')
            files = store.active_files(month)
            return {'status': 'SKIPPED_ALREADY_COMPLETE', 'month': month,
                    'run_id': active['run_id'], 'files_verified': len(files), 'counts': active['counts']}
    run_id = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ') + '_' + uuid.uuid4().hex[:12]
    run_dir = paths['staging'] / run_id / f'month={month}'
    lineage = dict(zip(list(LINEAGE)[:6], [archive.name, entry['csv_member'], digest,
                       month, run_id, utc_now()], strict=True))
    try:
        if store:
            store.begin(month, run_id, signature, lineage)

        def checkpoint(counts, status='RUNNING'):
            value = {'run_id': run_id, 'month': month, 'status': status, 'counts': counts,
                     'last_committed_record': counts['written_rows'], 'updated_at_utc': utc_now(),
                     'restart_policy': 'Restart this month from raw in a NEW run; never append to partial parts.'}
            atomic_json(run_dir / 'checkpoint.json', value)
            if store:
                store.checkpoint(run_id, value)
            with (run_dir / 'events.jsonl').open('a', encoding='utf-8') as log:
                log.write(json.dumps(value) + '\n')
                log.flush()

        print(f'{"PUBLISH" if publish else "STAGING ONLY"}: {run_dir}', flush=True)
        counts = convert_archive(archive, entry['csv_member'], contract, run_dir,
                                 cfg['ingestion'], lineage, guard, on_batch=checkpoint)
        report = {'status': 'STAGED_NOT_PUBLISHED', 'month': month, 'run_id': run_id,
                  'schema_version': contract['version'], 'fingerprint': signature, 'counts': counts,
                  'ingestion_policy': cfg['ingestion'], 'resource_policy': cfg['resources'],
                  'lineage': lineage, 'finished_at_utc': utc_now(),
                  'max_sampled_rss_bytes': guard.max_sampled_rss,
                  'min_sampled_available_ram_bytes': guard.min_sampled_available,
                  'limitations': 'Cooperative sampling, not a hard RAM cap; restart whole month after interruption.'}
        atomic_json(run_dir / 'staged_report.json', report)
        checkpoint(counts, 'STAGED_NOT_PUBLISHED')
        if store:
            active = store.publish(month, run_id, run_dir, paths['staging'], report,
                                   signature, validate_contract(contract), guard)
            return {'status': 'COMPLETE', 'month': month, **active}
        return report
    except (Exception, KeyboardInterrupt) as error:
        message = f'{type(error).__name__}: {error}'
        if run_dir.exists():
            try:
                atomic_json(run_dir / 'FAILED.json', {'status': 'FAILED_NOT_PUBLISHED',
                            'error': message, 'at_utc': utc_now(), 'month': month, 'run_id': run_id})
            except OSError:
                pass
        if store:
            try:
                store.failure(run_id, message)
            except OSError:
                # Durable prior catalog/active pointer remains authoritative.
                print('WARNING: cannot record failure; prior RUNNING checkpoint will be recovered on retry', file=sys.stderr)
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', type=Path, default=ROOT / 'config/pipeline.toml')
    parser.add_argument('--month', required=True, help='Exactly one month, YYYY-MM')
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--plan', action='store_true', help='Validate inputs/header only; do not read flight rows')
    mode.add_argument('--stage-only', action='store_true', help='Convert to a unique unpublished run directory')
    mode.add_argument('--publish', action='store_true', help='Convert and atomically publish one month through catalog.json')
    parser.add_argument('--replace', action='store_true', help='Explicitly rebuild/replace the active month; keep old version')
    args = parser.parse_args()
    if args.replace and not args.publish:
        parser.error('--replace requires --publish')
    try:
        cfg, paths = load_config(args.config)
        if not re.fullmatch(r'\d{4}-(0[1-9]|1[0-2])', args.month):
            raise ValueError('Month must be YYYY-MM')
        if not cfg['snapshot']['start_month'] <= args.month <= cfg['snapshot']['end_month']:
            raise ValueError('Month outside the fixed snapshot')
        manifest = json.loads((paths['raw'] / 'manifest.json').read_text(encoding='utf-8'))
        entry = manifest['files'][args.month]
        archive = (paths['raw'] / entry['filename']).resolve()
        if not archive.is_relative_to(paths['raw']) or entry['status'] != 'validated':
            raise ValueError('Unvalidated archive or invalid path')
        if archive.stat().st_size != entry['archive_bytes']:
            raise ValueError('Archive size changed since download')
        contract = json.loads(paths['schema'].read_text(encoding='utf-8'))
        validate_contract(contract)
        with zipfile.ZipFile(archive) as source:
            with source.open(entry['csv_member']) as binary:
                if next(csv.reader(io.TextIOWrapper(binary, encoding='utf-8-sig', newline=''))) != contract['csv_header']:
                    raise ValueError('Header differs from schema contract')
        if args.plan:
            print(json.dumps({'mode': 'PLAN_ONLY', 'month': args.month, 'archive': str(archive),
                              'source_columns': len(contract['source_columns']),
                              'chunk_rows': cfg['ingestion']['chunk_rows'],
                              'max_chunk_utf8_bytes': cfg['ingestion']['max_chunk_utf8_bytes'],
                              'staging_root': str(paths['staging']), 'flight_rows_read': 0,
                              'publication': 'Use --publish; readers must resolve exact files through ProcessingStore.active_files'}, indent=2))
            return 0
        guard = ResourceGuard(cfg['resources'], ROOT)
        with PipelineLock(paths['processed']):
            report = run_job(cfg, paths, args.month, entry, archive, contract, guard,
                             publish=args.publish, replace=args.replace)
        print(json.dumps(report, indent=2), flush=True)
        return 0
    except (Exception, KeyboardInterrupt) as error:
        message = f'{type(error).__name__}: {error}'
        print(f'ERROR: {message}', file=sys.stderr, flush=True)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
