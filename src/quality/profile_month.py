"""P2.01: technical coverage/missingness profiling; no business KPI ranking."""
import argparse
import calendar
import csv
from datetime import date, datetime, timezone
import json
from pathlib import Path
import re
import sys
import time
import uuid

import duckdb

ROOT = Path(__file__).resolve().parents[2]
if not __package__:
    sys.path.insert(0, str(ROOT))
from src.ingestion.processing_state import PipelineLock, ProcessingStore, atomic_json
from src.ingestion.zip_to_parquet import load_config, ResourceGuard

COHORTS = ['NEITHER', 'CANCELLED_ONLY', 'DIVERTED_ONLY', 'BOTH', 'UNKNOWN_STATUS']
WHITESPACE = r'[\s\p{Zs}]*'


def quote(name):
    return '"' + name.replace('"', '""') + '"'


def nonblank(name):
    field = quote(name)
    return f"({field} IS NOT NULL AND NOT regexp_full_match({field}, '{WHITESPACE}'))"


def query(con, sql, guard):
    guard(force=True)
    cursor = con.execute(sql)
    names = [item[0] for item in cursor.description]
    rows = [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]
    guard(force=True)
    return rows


def profile(con, files, columns, month, guard):
    """Only aggregate tables return to Python; flight rows stay in DuckDB scans."""
    con.read_parquet([str(p) for p in files], hive_partitioning=False).create_view('bronze')
    con.execute('''CREATE TEMP VIEW scoped AS
      SELECT *, TRY_CAST(FlightDate AS DATE) AS _profile_date,
        CASE
          WHEN TRY_CAST(Cancelled AS DOUBLE) IS NULL OR TRY_CAST(Diverted AS DOUBLE) IS NULL
            OR TRY_CAST(Cancelled AS DOUBLE) NOT IN (0,1) OR TRY_CAST(Diverted AS DOUBLE) NOT IN (0,1)
            THEN 'UNKNOWN_STATUS'
          WHEN TRY_CAST(Cancelled AS DOUBLE)=1 AND TRY_CAST(Diverted AS DOUBLE)=1 THEN 'BOTH'
          WHEN TRY_CAST(Cancelled AS DOUBLE)=1 THEN 'CANCELLED_ONLY'
          WHEN TRY_CAST(Diverted AS DOUBLE)=1 THEN 'DIVERTED_ONLY'
          ELSE 'NEITHER'
        END AS _profile_status
      FROM bronze''')
    grouped = query(con, 'SELECT _profile_status AS cohort, count(*) AS rows FROM scoped GROUP BY 1', guard)
    counts = {name: 0 for name in COHORTS}
    counts.update({row['cohort']: row['rows'] for row in grouped})
    total = sum(counts.values())
    dates = query(con, '''SELECT CAST(_profile_date AS VARCHAR) AS day, count(*) AS rows,
        count(*) FILTER (WHERE _profile_status='NEITHER') AS neither,
        count(*) FILTER (WHERE _profile_status='CANCELLED_ONLY') AS cancelled_only,
        count(*) FILTER (WHERE _profile_status='DIVERTED_ONLY') AS diverted_only,
        count(*) FILTER (WHERE _profile_status='BOTH') AS both,
        count(*) FILTER (WHERE _profile_status='UNKNOWN_STATUS') AS unknown_status
        FROM scoped GROUP BY 1 ORDER BY 1''', guard)
    year, number = map(int, month.split('-'))
    expected = [date(year, number, day).isoformat() for day in range(1, calendar.monthrange(year, number)[1]+1)]
    observed = {row['day']: row for row in dates if row['day'] is not None}
    daily = []
    for day in sorted(set(expected) | set(observed)):
        row = observed.get(day, {'day': day, 'rows': 0, 'neither': 0, 'cancelled_only': 0,
                                'diverted_only': 0, 'both': 0, 'unknown_status': 0})
        daily.append({**row, 'in_requested_month': day in expected})

    # One grouped aggregate scan for all source columns. The three categories are disjoint.
    expressions = []
    for index, name in enumerate(columns):
        field = quote(name)
        expressions += [f'count(*) FILTER (WHERE {field} IS NULL) AS n{index}',
                        f"count(*) FILTER (WHERE {field}='') AS e{index}",
                        f"count(*) FILTER (WHERE {field}<>'' AND regexp_full_match({field}, '{WHITESPACE}')) AS w{index}"]
    wide = query(con, '''SELECT CASE WHEN grouping(_profile_status)=1 THEN 'ALL'
           ELSE _profile_status END AS cohort, count(*) AS denominator, ''' + ','.join(expressions)
           + ' FROM scoped GROUP BY GROUPING SETS ((),(_profile_status))', guard)
    lookup = {row['cohort']: row for row in wide}
    missingness = []
    for cohort in ['ALL'] + COHORTS:
        row = lookup.get(cohort, {})
        denominator = row.get('denominator', 0)
        for index, name in enumerate(columns):
            null, empty, whitespace = [row.get(f'{prefix}{index}', 0) for prefix in ('n', 'e', 'w')]
            missing = null + empty + whitespace
            missingness.append({'cohort': cohort, 'column': name, 'denominator': denominator,
                                'null_rows': null, 'empty_string_rows': empty,
                                'whitespace_only_rows': whitespace, 'missing_rows': missing,
                                'nonmissing_rows': denominator-missing,
                                'missing_pct': round(100*missing/denominator, 4) if denominator else None})
    carrier_valid = nonblank('DOT_ID_Reporting_Airline')
    origin_valid, dest_valid = nonblank('OriginAirportID'), nonblank('DestAirportID')
    carriers = query(con, f'''SELECT DOT_ID_Reporting_Airline AS carrier_id,
        string_agg(DISTINCT Reporting_Airline, ',' ORDER BY Reporting_Airline) AS reporting_codes,
        count(*) AS rows, count(DISTINCT _profile_date) AS observed_days,
        CAST(min(_profile_date) AS VARCHAR) AS min_date, CAST(max(_profile_date) AS VARCHAR) AS max_date
        FROM scoped WHERE {carrier_valid} GROUP BY 1 ORDER BY 1''', guard)
    routes = query(con, f'''SELECT OriginAirportID AS origin_id, DestAirportID AS dest_id,
        count(*) AS rows, count(DISTINCT _profile_date) AS observed_days,
        count(DISTINCT DOT_ID_Reporting_Airline) FILTER (WHERE {carrier_valid}) AS reporting_carriers,
        CAST(min(_profile_date) AS VARCHAR) AS min_date, CAST(max(_profile_date) AS VARCHAR) AS max_date
        FROM scoped WHERE {origin_valid} AND {dest_valid} GROUP BY 1,2 ORDER BY 1,2''', guard)
    airports = query(con, f'''WITH roles AS (
          SELECT OriginAirportID AS airport_id, _profile_date AS day, 'ORIGIN' AS role FROM scoped WHERE {origin_valid}
          UNION ALL SELECT DestAirportID, _profile_date, 'DEST' FROM scoped WHERE {dest_valid})
        SELECT airport_id, count(*) FILTER (WHERE role='ORIGIN') AS origin_rows,
          count(*) FILTER (WHERE role='DEST') AS destination_rows, count(DISTINCT day) AS observed_days,
          CAST(min(day) AS VARCHAR) AS min_date, CAST(max(day) AS VARCHAR) AS max_date
        FROM roles GROUP BY 1 ORDER BY 1''', guard)
    eligible = query(con, f'''SELECT count(*) FILTER (WHERE {carrier_valid}) AS known_carrier_rows,
        count(*) FILTER (WHERE {origin_valid}) AS known_origin_rows,
        count(*) FILTER (WHERE {dest_valid}) AS known_destination_rows,
        count(*) FILTER (WHERE {origin_valid} AND {dest_valid}) AS known_route_rows FROM scoped''', guard)[0]
    for table in (carriers, routes, airports):
        for row in table:
            row['unobserved_calendar_days'] = len(expected) - row['observed_days']
    missing_dates = [day for day in expected if day not in observed]
    summary = {'month': month, 'rows': total, 'source_columns': len(columns), 'cohort_rows': counts,
               'calendar_days': len(expected), 'observed_dates': len(observed),
               'min_date': min(observed) if observed else None, 'max_date': max(observed) if observed else None,
               'unobserved_dates': missing_dates,
               'unparseable_or_null_date_rows': sum(row['rows'] for row in dates if row['day'] is None),
               'outside_month_rows': sum(row['rows'] for row in daily if not row['in_requested_month']),
               'reporting_carrier_ids': len(carriers), 'airport_ids_union': len(airports),
               'origin_airport_ids': sum(row['origin_rows'] > 0 for row in airports),
               'destination_airport_ids': sum(row['destination_rows'] > 0 for row in airports),
               'directed_route_pairs': len(routes), 'coverage_eligible_rows': eligible,
               'carrier_ids_not_observed_all_days': sum(row['unobserved_calendar_days'] > 0 for row in carriers),
               'route_pairs_not_observed_all_days': sum(row['unobserved_calendar_days'] > 0 for row in routes),
               'notes': ['NEITHER means neither cancelled nor diverted; does not independently prove operational completion.',
                         'An unobserved carrier/route date is not evidence of a missing record: schedule/seasonality/coverage are not yet verified.',
                         'Missing = NULL + empty string + whitespace-only; zero, NA codes and other literal tokens are not auto-missing.',
                         'No source values or active partitions are modified; semantic applicability of missing values remains P2.03-P2.05.']}
    checks = {'daily_and_invalid_date_rows_equal_total': sum(row['rows'] for row in daily)+summary['unparseable_or_null_date_rows']==total,
              'carrier_counts_equal_eligible_rows': sum(row['rows'] for row in carriers)==eligible['known_carrier_rows'],
              'route_counts_equal_eligible_rows': sum(row['rows'] for row in routes)==eligible['known_route_rows'],
              'airport_origin_counts_equal_eligible_rows': sum(row['origin_rows'] for row in airports)==eligible['known_origin_rows'],
              'airport_destination_counts_equal_eligible_rows': sum(row['destination_rows'] for row in airports)==eligible['known_destination_rows'],
              'missingness_within_denominators': all(0 <= row['missing_rows'] <= row['denominator'] for row in missingness)}
    summary['reconciliation_checks'] = checks
    if not all(checks.values()):
        raise ValueError('Profiling aggregate count reconciliation failed')
    return summary, {'daily': daily, 'carriers': carriers, 'airports': airports,
                     'routes': routes, 'missingness': missingness}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--month', required=True)
    parser.add_argument('--config', type=Path, default=ROOT / 'config/pipeline.toml')
    args = parser.parse_args()
    cfg, paths = load_config(args.config)
    if not re.fullmatch(r'\d{4}-(0[1-9]|1[0-2])', args.month) or not cfg['snapshot']['start_month'] <= args.month <= cfg['snapshot']['end_month']:
        parser.error('Month must be YYYY-MM within snapshot')
    guard = ResourceGuard(cfg['resources'], ROOT)
    guard(force=True, startup=True)
    started = time.monotonic()
    with PipelineLock(paths['processed']):
        store = ProcessingStore(paths['processed'])
        catalog_before = store.path.read_bytes()
        active = store.load()['months'].get(args.month)
        qc = json.loads((ROOT / 'docs/quality' / f'{args.month}.json').read_text(encoding='utf-8'))
        if not active or qc['status'] != 'PASS' or qc['active_run_id'] != active['run_id']:
            raise ValueError('Requires matching active partition and P1.07 QC PASS')
        files = store.active_files(args.month)
        columns = json.loads(paths['schema'].read_text(encoding='utf-8'))['source_columns']
        paths['temp'].mkdir(parents=True, exist_ok=True)
        with duckdb.connect(':memory:', config={'memory_limit': cfg['duckdb']['memory_limit'],
              'threads': str(cfg['duckdb']['threads']), 'temp_directory': str(paths['temp']),
              'max_temp_directory_size': cfg['duckdb']['max_temp_directory_size']}) as con:
            summary, tables = profile(con, files, columns, args.month, guard)
        if summary['rows'] != active['counts']['written_rows'] or store.path.read_bytes() != catalog_before:
            raise ValueError('Row count/catalog changed during profiling')
    run_id = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ') + '_' + uuid.uuid4().hex[:8]
    output = ROOT / 'docs/quality/profiling' / args.month / run_id
    output.mkdir(parents=True, exist_ok=False)
    artifacts = {}
    for name, rows in tables.items():
        destination = output / f'{name}.csv'
        if rows:
            with destination.open('w', encoding='utf-8', newline='') as stream:
                writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
                writer.writeheader()
                writer.writerows(rows)
        else:
            destination.write_text('', encoding='utf-8')
        artifacts[name] = destination.relative_to(ROOT).as_posix()
    summary.update(status='COMPLETE', active_run_id=active['run_id'], checked_at_utc=datetime.now(timezone.utc).isoformat(),
                   elapsed_seconds=round(time.monotonic()-started, 3),
                   max_sampled_rss_bytes=guard.max_sampled_rss,
                   min_sampled_available_ram_bytes=guard.min_sampled_available,
                   artifacts=artifacts, sql_engine='DuckDB in-memory, 1GB buffer limit / 1 thread from config; no warehouse built')
    atomic_json(output / 'summary.json', summary)
    atomic_json(ROOT / 'docs/quality' / f'{args.month}_profile.json', summary)
    print(json.dumps(summary, indent=2), flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
