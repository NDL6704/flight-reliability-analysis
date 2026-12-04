"""P1.04 preflight: configuration, resources, dependencies, and tiny I/O checks.

Does not read flight CSVs, create the warehouse, or run ingestion.
"""
import argparse
import importlib.metadata
import json
import platform
import shutil
import sys
import tempfile
import tomllib
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import psutil
import pyarrow as pa
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[2]
GIB = 1024**3


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', type=Path, default=ROOT / 'config/pipeline.toml')
    args = parser.parse_args()
    with args.config.open('rb') as source:
        cfg = tomllib.load(source)
    checks = []

    def check(name, passed, detail):
        checks.append({'name': name, 'passed': bool(passed), 'detail': detail})
        print(f'{"PASS" if passed else "FAIL"}: {name}: {detail}', flush=True)

    paths = {}
    for key, value in cfg['paths'].items():
        path = (ROOT / value).resolve()
        if not path.is_relative_to(ROOT):
            raise ValueError(f'Configured path escapes workspace: {key}')
        paths[key] = path
    check('isolated_venv', sys.prefix != sys.base_prefix, sys.executable)
    check('python', sys.version_info >= (3, 11), platform.python_version())
    check('64_bit', sys.maxsize > 2**32, platform.machine())
    check('sequential_months', cfg['ingestion']['max_parallel_months'] == 1,
          cfg['ingestion']['max_parallel_months'])
    check('chunk_rows', 0 < cfg['ingestion']['chunk_rows'] <= 25000,
          cfg['ingestion']['chunk_rows'])
    policy = cfg['resources']
    check('resource_threshold_order',
          0 < policy['min_available_ram_during_run_gib'] < policy['min_available_ram_before_run_gib']
          and policy['max_worker_rss_gib'] > 0 and policy['min_free_disk_gib'] > 0
          and policy['sample_interval_seconds'] > 0, policy)

    memory = psutil.virtual_memory()
    disk = shutil.disk_usage(ROOT)
    resources = {'total_ram_gib': round(memory.total / GIB, 3),
                 'available_ram_gib': round(memory.available / GIB, 3),
                 'free_disk_gib': round(disk.free / GIB, 3),
                 'preflight_rss_gib': round(psutil.Process().memory_info().rss / GIB, 3)}
    check('available_ram_before_run', memory.available / GIB >= policy['min_available_ram_before_run_gib'],
          resources['available_ram_gib'])
    check('free_disk', disk.free / GIB >= policy['min_free_disk_gib'], resources['free_disk_gib'])

    # Metadata/size check only. CRC and full SHA256 were verified at download.
    raw_manifest = paths['raw'] / 'manifest.json'
    manifest = json.loads(raw_manifest.read_text(encoding='utf-8'))
    expected = {f'2025-{month:02}' for month in range(1, 13)}
    check('fixed_snapshot', cfg['snapshot'] == {'start_month': '2025-01', 'end_month': '2025-12',
          'expected_months': 12, 'trial_month': '2025-01'}, cfg['snapshot'])
    entries = manifest['files']
    valid_archives = set(entries) == expected
    for period, entry in entries.items():
        archive = (paths['raw'] / entry['filename']).resolve()
        valid_archives = valid_archives and archive.is_relative_to(paths['raw'])
        valid_archives = valid_archives and entry['status'] == 'validated' and archive.is_file()
        if valid_archives:
            valid_archives = archive.stat().st_size == entry['archive_bytes']
    check('raw_manifest_and_sizes', valid_archives, f'{len(entries)} monthly entries')

    paths['temp'].mkdir(parents=True, exist_ok=True)
    paths['reports'].mkdir(parents=True, exist_ok=True)
    try:
        # Tiny disposable checks: no flight data and no production database.
        with tempfile.TemporaryDirectory(dir=paths['temp'], prefix='preflight_') as work:
            testfile = Path(work) / 'smoke.parquet'
            table = pa.table({'month': ['2025-01', '2025-01'], 'flag': [0, 1]})
            pq.write_table(table, testfile)
            check('parquet_roundtrip', pq.read_table(testfile).equals(table), '2 synthetic rows')
            with duckdb.connect(':memory:', config={
                'memory_limit': cfg['duckdb']['memory_limit'],
                'threads': str(cfg['duckdb']['threads']),
                'temp_directory': str(Path(work) / 'duckdb'),
                'max_temp_directory_size': cfg['duckdb']['max_temp_directory_size'],
            }) as con:
                settings = con.execute("SELECT current_setting('memory_limit'), current_setting('threads')").fetchone()
                count = con.execute('SELECT count(*) FROM read_parquet(?)', [str(testfile)]).fetchone()[0]
                check('duckdb_parquet_query', count == 2 and settings[1] == 1,
                      {'rows': count, 'effective_memory_limit': settings[0], 'threads': settings[1]})
    except Exception as error:
        check('smoke_io', False, f'{type(error).__name__}: {error}')

    passed = all(item['passed'] for item in checks)
    report = {'step': 'P1.04', 'checked_at_utc': datetime.now(timezone.utc).isoformat(),
              'status': 'PASS' if passed else 'FAIL', 'python': platform.python_version(),
              'executable': sys.executable, 'platform': platform.platform(),
              'packages': {name: importlib.metadata.version(name) for name in ('duckdb', 'pyarrow', 'psutil')},
              'config': cfg, 'resources_at_start': resources, 'checks': checks,
              'scope': 'Preflight only; no flight CSV read; no production warehouse created.',
              'runtime_memory_guard': 'Cooperative guard implemented in P1.05 staging CLI; checkpoint/catalog implemented in P1.06; peak benchmark pending P1.08.'}
    destination = paths['reports'] / 'p1_04_environment.json'
    destination.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding='utf-8')
    print(f'Report: {destination}', flush=True)
    print(f'P1.04 preflight: {report["status"]}', flush=True)
    return 0 if passed else 1


if __name__ == '__main__':
    raise SystemExit(main())
