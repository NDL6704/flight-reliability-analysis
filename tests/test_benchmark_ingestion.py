"""Monitor correctness checks with tiny child workers, not production ingestion."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import tomllib
import unittest

from src.quality.benchmark_ingestion import ROOT, TreeSampler, benchmark_config_text, directory_bytes


class BenchmarkMonitorTests(unittest.TestCase):
    def start_child(self):
        code = '''
import os,sys
data=bytearray(b'x'*(16*1024**2))
print(os.getpid(),flush=True)
sys.stdin.read()
'''
        child = subprocess.Popen([sys.executable, '-c', code], cwd=ROOT, stdin=subprocess.PIPE,
                                 stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        self.addCleanup(lambda: child.communicate(timeout=10) if child.poll() is not None else child.communicate(input='', timeout=10))
        worker_pid = int(child.stdout.readline().strip())
        return child, worker_pid

    def test_monitor_includes_real_venv_worker_and_native_peak(self):
        child, worker_pid = self.start_child()
        monitor = TreeSampler(child.pid)
        sample = monitor.sample()
        self.assertIn(worker_pid, sample['pids'])
        self.assertGreater(sample['worker_tree_rss_bytes'], 16 * 1024**2)
        self.assertGreater(monitor.observed_os_peak_wset[worker_pid], 16 * 1024**2)
        self.assertGreater(sample['available_ram_bytes'], 0)

    def test_monitor_can_stop_its_own_worker_tree(self):
        child, worker_pid = self.start_child()
        monitor = TreeSampler(child.pid)
        self.assertIn(worker_pid, monitor.sample()['pids'])
        monitor.stop_owned_processes()
        child.wait(timeout=10)
        self.assertFalse(monitor.sample()['pids'])

    def test_derived_config_only_changes_staging_and_temp(self):
        original = (ROOT / 'config/pipeline.toml').read_text()
        before = tomllib.loads(original)
        stage = ROOT / '.runtime/benchmarks/fixture/staging'
        temp = ROOT / '.runtime/benchmarks/fixture/temp'
        # Exercise the exact read_bytes/decode path used by the real benchmark.
        after = tomllib.loads(benchmark_config_text(original.replace('\n', '\r\n'), stage, temp))
        self.assertEqual(after['ingestion'], before['ingestion'])
        self.assertEqual(after['resources'], before['resources'])
        self.assertEqual(after['paths']['processed'], before['paths']['processed'])
        self.assertEqual(after['paths']['raw'], before['paths']['raw'])
        self.assertEqual(after['paths']['staging'], stage.as_posix())
        self.assertEqual(after['paths']['temp'], temp.as_posix())

    def test_disk_measurement_includes_nested_output(self):
        base = ROOT / '.runtime/tests'
        base.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=base) as work:
            root = Path(work)
            (root / 'part').mkdir()
            (root / 'part/data.bin').write_bytes(b'x' * 123)
            (root / 'meta.json').write_text(json.dumps({'ok': True}))
            self.assertEqual(directory_bytes(root), 123 + (root / 'meta.json').stat().st_size)


if __name__ == '__main__':
    unittest.main()
