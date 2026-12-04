"""P1.06 lifecycle/failure tests; all archives and partitions are disposable fixtures."""
import csv
import hashlib
import io
import json
import subprocess
import sys
import tempfile
import tomllib
import unittest
import zipfile
from pathlib import Path
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq
import psutil

from src.ingestion.zip_to_parquet import ROOT, run_job
from src.ingestion.processing_state import PipelineLock, ProcessingStore, atomic_json


class LifecycleTests(unittest.TestCase):
    def setUp(self):
        base = ROOT / '.runtime/tests'
        base.mkdir(parents=True, exist_ok=True)
        self.temp = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.paths = {'processed': self.root / 'processed', 'staging': self.root / 'staging'}
        self.cfg = tomllib.loads((ROOT / 'config/pipeline.toml').read_text())
        self.cfg['ingestion']['chunk_rows'] = 2
        self.contract = json.loads((ROOT / 'docs/schema/bts_bronze_v1.json').read_text())
        self.archive = self.root / 'fixture.zip'
        self.entry = {'csv_member': 'fixture.csv'}
        self.store = ProcessingStore(self.paths['processed'])
        self.make_source()

    def make_source(self, delay='-5.00'):
        text = io.StringIO(newline='')
        writer = csv.writer(text)
        writer.writerow(self.contract['csv_header'])
        for day in range(1, 4):
            values = {'FlightDate': f'2024-01-{day:02}', 'Year': '2024', 'Month': '1',
                      'DayofMonth': str(day), 'DepDelay': delay, 'Cancelled': '1' if day == 2 else '0'}
            writer.writerow([values.get(name, '') for name in self.contract['source_columns']] + [''])
        with zipfile.ZipFile(self.archive, 'w', zipfile.ZIP_DEFLATED) as z:
            z.writestr('fixture.csv', text.getvalue())
        self.entry['sha256'] = hashlib.sha256(self.archive.read_bytes()).hexdigest()

    def run_job(self, replace=False, guard=lambda **kwargs: None):
        # Lifecycle tests inject interruption without depending on host RAM load.
        guard.max_sampled_rss = 0
        guard.min_sampled_available = None
        with PipelineLock(self.paths['processed']):
            return run_job(self.cfg, self.paths, '2024-01', self.entry, self.archive,
                           self.contract, guard, publish=True, replace=replace)

    def table(self):
        return pa.concat_tables([pq.ParquetFile(p).read() for p in self.store.active_files('2024-01')])

    def test_publish_then_repeat_is_idempotent(self):
        first = self.run_job()
        self.assertEqual(first['status'], 'COMPLETE')
        self.assertEqual(self.table()['_source_record'].to_pylist(), [1, 2, 3])
        self.assertEqual(self.table()['Cancelled'].to_pylist(), ['0', '1', '0'])
        second = self.run_job()
        self.assertEqual(second['status'], 'SKIPPED_ALREADY_COMPLETE')
        self.assertEqual(first['run_id'], second['run_id'])
        self.assertEqual(len(self.store.load()['runs']), 1)
        checkpoint = self.store.load()['runs'][first['run_id']]['checkpoint']
        self.assertEqual(checkpoint['last_committed_record'], 3)

    def test_interruption_checkpoint_and_restart_never_append(self):
        def interrupt_after_checkpoint(**kwargs):
            if list(self.paths['staging'].rglob('checkpoint.json')):
                raise KeyboardInterrupt('fixture interruption')
        with self.assertRaises(KeyboardInterrupt):
            self.run_job(guard=interrupt_after_checkpoint)
        self.assertEqual(self.store.active_files('2024-01'), [])
        failed = next(iter(self.store.load()['runs'].values()))
        self.assertEqual(failed['status'], 'FAILED')
        self.assertEqual(failed['checkpoint']['last_committed_record'], 2)
        failed_parts = list(self.paths['staging'].rglob('*.parquet'))
        self.assertEqual(len(failed_parts), 1)
        result = self.run_job()
        self.assertEqual(result['status'], 'COMPLETE')
        self.assertEqual(self.table()['_source_record'].to_pylist(), [1, 2, 3])
        self.assertEqual(result['counts']['written_rows'], 3)

    def test_changed_source_requires_explicit_replacement_and_keeps_old_files(self):
        first = self.run_job()
        old_paths = self.store.active_files('2024-01')
        old_bytes = [p.read_bytes() for p in old_paths]
        self.make_source('25.00')
        with self.assertRaisesRegex(ValueError, '--replace'):
            self.run_job()
        self.assertEqual(self.store.load()['months']['2024-01']['run_id'], first['run_id'])
        replacement = self.run_job(replace=True)
        self.assertNotEqual(replacement['run_id'], first['run_id'])
        self.assertEqual(self.table()['DepDelay'].to_pylist(), ['25.00'] * 3)
        self.assertEqual([p.read_bytes() for p in old_paths], old_bytes)
        self.assertEqual(len(self.store.load()['months']), 1)
        self.assertEqual(self.store.load()['runs'][replacement['run_id']]['replaces_run_id'], first['run_id'])

    def test_failed_catalog_commit_keeps_old_partition_active(self):
        old = self.run_job()
        old_files = self.store.active_files('2024-01')
        self.make_source('60.00')
        original_save = ProcessingStore.save

        def fail_only_new_commit(store, data):
            active = data['months'].get('2024-01')
            if active and active['run_id'] != old['run_id']:
                raise OSError('simulated catalog commit failure')
            return original_save(store, data)

        with patch.object(ProcessingStore, 'save', fail_only_new_commit):
            with self.assertRaisesRegex(OSError, 'commit failure'):
                self.run_job(replace=True)
        self.assertEqual(self.store.active_files('2024-01'), old_files)
        self.assertEqual(self.table()['DepDelay'].to_pylist(), ['-5.00'] * 3)
        self.assertEqual(len(list((self.paths['processed'] / '_versions/2024-01').iterdir())), 2)
        # Orphan version is preserved but never returned as an active file.
        self.assertEqual(self.run_job(replace=True)['status'], 'COMPLETE')
        self.assertEqual(self.table().num_rows, 3)

    def test_failed_first_commit_does_not_expose_orphan_version(self):
        original_save = ProcessingStore.save

        def fail_commit(store, data):
            if data['months']:
                raise OSError('first commit failure')
            return original_save(store, data)

        with patch.object(ProcessingStore, 'save', fail_commit):
            with self.assertRaisesRegex(OSError, 'first commit'):
                self.run_job()
        self.assertEqual(self.store.active_files('2024-01'), [])
        self.assertTrue(list(self.paths['processed'].rglob('*.parquet')))
        self.run_job()
        self.assertEqual(self.table().num_rows, 3)

    def test_unfinished_previous_run_is_marked_interrupted(self):
        with PipelineLock(self.paths['processed']):
            self.store.begin('2024-01', 'dead_run', 'fixture', {})
        self.run_job()
        self.assertEqual(self.store.load()['runs']['dead_run']['status'], 'INTERRUPTED')

    def test_interrupted_replacement_is_recovered_even_when_active_month_is_skipped(self):
        self.run_job()
        with PipelineLock(self.paths['processed']):
            self.store.begin('2024-01', 'interrupted_replacement', 'fixture', {})
        self.assertEqual(self.run_job()['status'], 'SKIPPED_ALREADY_COMPLETE')
        self.assertEqual(self.store.load()['runs']['interrupted_replacement']['status'], 'INTERRUPTED')

    def test_corrupted_active_part_is_rejected_instead_of_skipped(self):
        self.run_job()
        part = self.store.active_files('2024-01')[0]
        original = part.read_bytes()
        part.write_bytes(bytes([original[0] ^ 1]) + original[1:])
        with self.assertRaisesRegex(ValueError, 'checksum'):
            self.run_job()
        self.run_job(replace=True)
        self.assertEqual(self.table().num_rows, 3)

    def test_atomic_write_failure_keeps_previous_json(self):
        destination = self.root / 'atomic.json'
        atomic_json(destination, {'old': True})
        with patch('src.ingestion.processing_state.os.replace', side_effect=OSError('disk error')):
            with self.assertRaises(OSError):
                atomic_json(destination, {'new': True})
        self.assertEqual(json.loads(destination.read_text()), {'old': True})

    def test_lock_blocks_second_process_then_releases(self):
        code = '''
import sys
from pathlib import Path
from src.ingestion.processing_state import PipelineLock
try:
    with PipelineLock(Path(sys.argv[1])):
        print('ACQUIRED')
except RuntimeError:
    print('LOCKED')
    raise SystemExit(3)
'''
        with PipelineLock(self.paths['processed']):
            result = subprocess.run([sys.executable, '-c', code, str(self.paths['processed'])],
                                    cwd=ROOT, capture_output=True, text=True, timeout=20)
            self.assertEqual(result.returncode, 3, result.stderr)
            self.assertIn('LOCKED', result.stdout)
        result = subprocess.run([sys.executable, '-c', code, str(self.paths['processed'])],
                                cwd=ROOT, capture_output=True, text=True, timeout=20)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_crashed_lock_owner_does_not_require_lockfile_deletion(self):
        code = '''
import sys, os
from pathlib import Path
from src.ingestion.processing_state import PipelineLock
with PipelineLock(Path(sys.argv[1])):
    print('READY:' + str(os.getpid()), flush=True)
    sys.stdin.read()
'''
        child = subprocess.Popen([sys.executable, '-c', code, str(self.paths['processed'])],
                                 cwd=ROOT, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                 stderr=subprocess.PIPE, text=True)
        try:
            ready = child.stdout.readline().strip()
            self.assertTrue(ready.startswith('READY:'), ready)
            # Windows venv python.exe may be a launcher; kill the actual lock owner,
            # not merely its waiting launcher process.
            psutil.Process(int(ready.split(':')[1])).kill()
            child.wait(timeout=10)
            with PipelineLock(self.paths['processed']):
                self.assertTrue(PipelineLock(self.paths['processed']).path.exists())
        finally:
            if child.poll() is None:
                child.kill()
            child.communicate(timeout=10)


if __name__ == '__main__':
    unittest.main()
