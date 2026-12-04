"""P1.08: externally monitor one stage-only ingestion; leave active data unchanged."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time
import tomllib
import uuid

import psutil
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[2]
if not __package__:
    sys.path.insert(0, str(ROOT))
from src.ingestion.processing_state import atomic_json, ProcessingStore
from src.ingestion.zip_to_parquet import load_config, ResourceGuard

GIB = 1024**3


def directory_bytes(root):
    return sum(p.stat().st_size for p in root.rglob('*') if p.is_file() and not p.is_symlink()) if root.exists() else 0


class TreeSampler:
    """Includes the Windows venv launcher AND its real Python worker."""

    def __init__(self, pid):
        process = psutil.Process(pid)
        self.root = process
        self.known = {pid: process}
        self.observed_os_peak_wset = {}

    def sample(self):
        try:
            for child in self.root.children(recursive=True):
                self.known.setdefault(child.pid, child)
        except psutil.NoSuchProcess:
            pass
        rss = private = 0
        alive = []
        for pid, process in self.known.items():
            try:
                if not process.is_running():
                    continue
                info = process.memory_info()
                rss += info.rss
                private += getattr(info, 'private', 0)
                self.observed_os_peak_wset[pid] = max(self.observed_os_peak_wset.get(pid, 0),
                                                     getattr(info, 'peak_wset', info.rss))
                alive.append(pid)
            except psutil.NoSuchProcess:
                continue
        return {'worker_tree_rss_bytes': rss, 'worker_tree_private_bytes': private,
                'pids': alive, 'available_ram_bytes': psutil.virtual_memory().available}

    def stop_owned_processes(self):
        # Only processes discovered under the child started by THIS benchmark.
        owned = [p for p in self.known.values() if p.is_running()]
        for process in reversed(owned):
            try:
                process.terminate()
            except psutil.NoSuchProcess:
                pass
        _, alive = psutil.wait_procs(owned, timeout=5)
        for process in alive:
            try:
                process.kill()
            except psutil.NoSuchProcess:
                pass
        psutil.wait_procs(alive, timeout=5)


def benchmark_config_text(original, stage, temp):
    original = original.replace('\r\n', '\n')  # Avoid CR-CR-LF when writing on Windows.
    text, changed = re.subn(r'(?m)^staging\s*=.*$', f'staging = "{stage.as_posix()}"', original)
    if changed != 1:
        raise ValueError('Expected exactly one staging path')
    text, changed = re.subn(r'(?m)^temp\s*=.*$', f'temp = "{temp.as_posix()}"', text)
    if changed != 1:
        raise ValueError('Expected exactly one temp path')
    return text


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--month', required=True)
    parser.add_argument('--config', type=Path, default=ROOT / 'config/pipeline.toml')
    parser.add_argument('--timeout-seconds', type=float, default=300)
    args = parser.parse_args()
    cfg, paths = load_config(args.config)
    if not re.fullmatch(r'\d{4}-(0[1-9]|1[0-2])', args.month):
        parser.error('Month must be YYYY-MM')
    if args.timeout_seconds <= 0:
        parser.error('Timeout must be positive')
    # Never start another worker after a failed preflight.
    ResourceGuard(cfg['resources'], ROOT)(force=True, startup=True)
    store = ProcessingStore(paths['processed'])
    active = store.load()['months'].get(args.month)
    if not active:
        parser.error('Benchmark requires a reconciled active month from P1.07')
    qc_path = ROOT / 'docs/quality' / f'{args.month}.json'
    qc = json.loads(qc_path.read_text(encoding='utf-8'))
    if qc['status'] != 'PASS' or qc['active_run_id'] != active['run_id']:
        parser.error('Monthly QC PASS must match the active version')
    store.active_files(args.month)  # Verify reference parts before timing.
    catalog_before = hashlib.sha256(store.path.read_bytes()).hexdigest()
    config_before = args.config.read_bytes()
    bench_id = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ') + '_' + uuid.uuid4().hex[:8]
    work = ROOT / '.runtime/benchmarks' / bench_id
    work.mkdir(parents=True, exist_ok=False)
    stage, temp = work / 'staging', work / 'temp'
    config = work / 'pipeline.toml'
    config.write_text(benchmark_config_text(config_before.decode('utf-8'), stage, temp), encoding='utf-8')
    derived, _ = load_config(config)
    if derived['ingestion'] != cfg['ingestion'] or derived['resources'] != cfg['resources']:
        raise ValueError('Benchmark must preserve production ingestion/resource settings')
    command = [sys.executable, '-u', str(ROOT / 'src/ingestion/zip_to_parquet.py'),
               '--config', str(config), '--month', args.month, '--stage-only']
    prefix = paths['reports'] / f'p1_08_{bench_id}'
    prefix.parent.mkdir(parents=True, exist_ok=True)
    output_log = prefix.with_suffix('.worker.log')
    samples_log = prefix.with_suffix('.samples.jsonl')
    observer = psutil.Process()
    started = time.monotonic()
    available_start = psutil.virtual_memory().available
    disk_start = shutil.disk_usage(ROOT).free
    peaks = {'worker_tree_rss_bytes': 0, 'worker_tree_private_bytes': 0,
             'observer_rss_bytes': 0, 'stage_bytes': 0, 'temp_bytes': 0}
    min_available, min_disk = available_start, disk_start
    samples = 0
    violation = None
    interval = cfg['resources']['sample_interval_seconds']
    child = sampler = None
    print(f'BENCHMARK {bench_id}: {args.month}, stage-only, interval={interval}s', flush=True)
    try:
        with output_log.open('w', encoding='utf-8') as log, samples_log.open('w', encoding='utf-8') as metrics:
            child = subprocess.Popen(command, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)
            sampler = TreeSampler(child.pid)
            while True:
                value = sampler.sample()
                value.update(elapsed_seconds=round(time.monotonic() - started, 3),
                             free_disk_bytes=shutil.disk_usage(ROOT).free,
                             observer_rss_bytes=observer.memory_info().rss,
                             stage_bytes=directory_bytes(stage), temp_bytes=directory_bytes(temp))
                samples += 1
                for key in peaks:
                    peaks[key] = max(peaks[key], value[key])
                min_available = min(min_available, value['available_ram_bytes'])
                min_disk = min(min_disk, value['free_disk_bytes'])
                metrics.write(json.dumps(value) + '\n')
                metrics.flush()
                if value['available_ram_bytes'] / GIB < cfg['resources']['min_available_ram_during_run_gib']:
                    violation = 'Available RAM below runtime threshold'
                elif value['worker_tree_rss_bytes'] / GIB > cfg['resources']['max_worker_rss_gib']:
                    violation = 'Aggregate worker process-tree RSS exceeds budget'
                elif value['free_disk_bytes'] / GIB < cfg['resources']['min_free_disk_gib']:
                    violation = 'Free disk below threshold'
                elif value['elapsed_seconds'] > args.timeout_seconds:
                    violation = 'Benchmark timeout'
                if violation:
                    sampler.stop_owned_processes()
                    break
                if child.poll() is not None:
                    break
                time.sleep(interval)
            code = child.wait(timeout=10)
    except BaseException:
        if sampler:
            sampler.sample()  # Discover any newly started worker before cleanup.
            sampler.stop_owned_processes()
        raise
    elapsed = time.monotonic() - started
    staged_reports = list(stage.rglob('staged_report.json')) if stage.exists() else []
    staged = json.loads(staged_reports[0].read_text(encoding='utf-8')) if len(staged_reports) == 1 else None
    counts_match = bool(staged and staged['status'] == 'STAGED_NOT_PUBLISHED'
                        and staged['counts'] == active['counts'] and staged['fingerprint'] == active['fingerprint'])
    parquet_bytes = 0
    if staged:
        parts = sorted(staged_reports[0].parent.glob('*.parquet'))
        rows = 0
        for part in parts:
            with pq.ParquetFile(part) as source:
                rows += source.metadata.num_rows
            parquet_bytes += part.stat().st_size
        counts_match = counts_match and rows == active['counts']['written_rows'] and len(parts) == active['counts']['parts']
    unchanged = store.path.exists() and hashlib.sha256(store.path.read_bytes()).hexdigest() == catalog_before
    unchanged = unchanged and args.config.read_bytes() == config_before
    report = {'step': 'P1.08', 'benchmark_id': bench_id, 'month': args.month,
              'status': 'PASS' if code == 0 and not violation and counts_match and unchanged else 'FAIL',
              'checked_at_utc': datetime.now(timezone.utc).isoformat(),
              'command': command, 'worker_exit_code': code, 'violation': violation,
              'elapsed_seconds': round(elapsed, 3), 'sample_interval_seconds': interval, 'samples': samples,
              'available_ram_at_start_bytes': available_start, 'min_available_ram_bytes': min_available,
              'disk_free_at_start_bytes': disk_start, 'min_free_disk_bytes': min_disk,
              'peaks': peaks, 'observed_os_peak_wset_by_pid': sampler.observed_os_peak_wset,
              'reference_active_run_id': active['run_id'], 'reference_partition_unchanged': unchanged,
              'counts_and_fingerprint_match_reference': counts_match,
              'counts': staged['counts'] if staged else None,
              'parquet_bytes': parquet_bytes, 'stage_bytes_at_end': directory_bytes(stage),
              'temp_bytes_at_end': directory_bytes(temp), 'work_dir': str(work),
              'worker_log': str(output_log), 'samples_log': str(samples_log),
              'policy': cfg['resources'], 'ingestion': cfg['ingestion'],
              'limitations': ['One local warm-cache ingestion run, not a guarantee for all months or ML/warehouse.',
                              'External RSS sampling can miss sub-interval peaks; OS peak_wset is observed cumulatively per process, not a simultaneous tree peak.',
                              'Tree RSS sum may double-count shared pages; observer is recorded separately.',
                              'No DuckDB operation here, so zero temp bytes does not benchmark DuckDB spill.']}
    destination = prefix.with_suffix('.json')
    atomic_json(destination, report)
    print(json.dumps(report, indent=2), flush=True)
    print(f'Report: {destination}', flush=True)
    return 0 if report['status'] == 'PASS' else 1


if __name__ == '__main__':
    raise SystemExit(main())
