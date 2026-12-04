"""Synthetic ZIP fixtures only: no production CSV rows or full-month ingestion."""
import csv
import io
import json
import hashlib
import subprocess
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq

from src.ingestion.zip_to_parquet import ROOT, GIB, ResourceGuard, convert_archive


class ConversionTests(unittest.TestCase):
    def setUp(self):
        base = ROOT / '.runtime/tests'
        base.mkdir(parents=True, exist_ok=True)
        self.temp = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.archive = self.root / 'fixture.zip'
        self.output = self.root / 'output'
        self.contract = json.loads((ROOT / 'docs/schema/bts_bronze_v1.json').read_text())
        self.ingestion = {'chunk_rows': 2, 'max_chunk_utf8_bytes': 16 * 1024**2,
                          'max_csv_field_chars': 65536, 'max_row_chars': 1048576}
        self.lineage = {'_source_archive': 'fixture.zip', '_source_member': 'fixture.csv',
                        '_source_sha256': 'a' * 64, '_source_month': '2024-01',
                        '_run_id': 'fixture', '_ingested_at_utc': '2026-10-30T00:00:00+00:00'}

    def row(self, **overrides):
        values = {name: '' for name in self.contract['source_columns']}
        values.update(FlightDate='2024-01-01', Cancelled='0', Diverted='0',
                      Flight_Number_Reporting_Airline='001', OriginStateFips='01', DepDelay='-5.00')
        values.update(overrides)
        return [values[name] for name in self.contract['source_columns']] + ['']

    def fixture(self, rows, header=None):
        stream = io.StringIO(newline='')
        writer = csv.writer(stream)
        writer.writerow(self.contract['csv_header'] if header is None else header)
        writer.writerows(rows)
        with zipfile.ZipFile(self.archive, 'w', compression=zipfile.ZIP_DEFLATED) as z:
            z.writestr('fixture.csv', '\ufeff' + stream.getvalue())

    def convert(self, guard=lambda **kwargs: None):
        return convert_archive(self.archive, 'fixture.csv', self.contract, self.output,
                               self.ingestion, self.lineage, guard)

    def test_roundtrip_bounded_chunks_and_lineage(self):
        self.fixture([self.row(OriginCityName='Nội Bài,\nViệt Nam'),
                      self.row(Cancelled='1', DepDelay=''), self.row(Diverted='1')])
        original = self.archive.read_bytes()
        counts = self.convert()
        self.assertEqual((counts['source_records'], counts['written_rows'], counts['parts']), (3, 3, 2))
        self.assertEqual(counts['max_batch_rows'], 2)
        parts = [pq.ParquetFile(p).read() for p in sorted(self.output.glob('*.parquet'))]
        table = pa.concat_tables(parts)
        self.assertEqual(table['Flight_Number_Reporting_Airline'].to_pylist(), ['001'] * 3)
        self.assertEqual(table['OriginStateFips'].to_pylist(), ['01'] * 3)
        self.assertEqual(table['DepDelay'].to_pylist(), ['-5.00', '', '-5.00'])
        self.assertEqual(table['Cancelled'].to_pylist(), ['0', '1', '0'])
        self.assertEqual(table['Diverted'].to_pylist(), ['0', '0', '1'])
        self.assertEqual(table['OriginCityName'][0].as_py(), 'Nội Bài,\nViệt Nam')
        self.assertEqual(table['_source_record'].to_pylist(), [1, 2, 3])
        self.assertEqual(table['_source_line_end'].to_pylist(), [3, 4, 5])
        self.assertEqual(table['_source_sha256'].to_pylist(), ['a' * 64] * 3)
        self.assertEqual(table.schema.metadata[b'publication_status'], b'STAGING_ONLY')
        self.assertNotIn('', table.column_names)
        self.assertTrue(all(table[name].null_count == 0 for name in self.contract['source_columns']))
        self.assertEqual(self.archive.read_bytes(), original)
        with self.assertRaises(FileExistsError):
            self.convert()

    def test_byte_budget_flushes_before_row_limit(self):
        self.fixture([self.row(OriginCityName='X' * 1000)] * 3)
        self.ingestion.update(chunk_rows=25000, max_chunk_utf8_bytes=1800)
        counts = self.convert()
        self.assertEqual(counts['parts'], 3)
        self.assertLessEqual(counts['max_batch_utf8_bytes'], 1800)

    def test_date_and_time_formats_survive_parquet_roundtrip(self):
        # Date strings must never be parsed with a locale-dependent day/month order.
        cases = [
            ('2024-01-08', '2024', '1', '8', '0856', '1135', '0851', '1124'),
            ('2024-02-29', '2024', '2', '29', '0005', '0230', '0001', '0225'),
            ('2024-12-31', '2024', '12', '31', '2355', '0105', '2400', '0110'),
            ('2025-01-01', '2025', '1', '1', '0000', '0130', '', ''),
        ]
        names = ['FlightDate', 'Year', 'Month', 'DayofMonth',
                 'CRSDepTime', 'CRSArrTime', 'DepTime', 'ArrTime']
        self.fixture([self.row(**dict(zip(names, case))) for case in cases])
        self.convert()
        table = pa.concat_tables([pq.ParquetFile(p).read() for p in sorted(self.output.glob('*.parquet'))])
        for index, name in enumerate(names):
            self.assertEqual(table[name].to_pylist(), [case[index] for case in cases])
            self.assertEqual(table.schema.field(name).type, pa.string())
        # Archive month is lineage, not a replacement for the flight's date.
        self.assertEqual(table['_source_month'].to_pylist(), ['2024-01'] * len(cases))

    def test_invalid_dates_remain_visible_for_later_profiling(self):
        values = ['2024-02-30', '01/02/2024', '']
        self.fixture([self.row(FlightDate=value) for value in values])
        counts = self.convert()
        table = pa.concat_tables([pq.ParquetFile(p).read() for p in sorted(self.output.glob('*.parquet'))])
        self.assertEqual(table['FlightDate'].to_pylist(), values)
        self.assertEqual(counts['written_rows'], len(values))
        # P1.05 preserves source values; P1.07/P2 must detect calendar/cohort errors.

    def test_cli_rejects_ambiguous_or_invalid_month_arguments(self):
        for value in ['2024-1', '01/2024', '2024-13', '2023-12', '2026-09']:
            with self.subTest(month=value):
                run = subprocess.run([sys.executable, str(ROOT / 'src/ingestion/zip_to_parquet.py'),
                                      '--month', value, '--plan'], capture_output=True, text=True, timeout=30)
                self.assertEqual(run.returncode, 1)
                self.assertRegex(run.stderr, 'Month must be YYYY-MM|outside the fixed snapshot')

    def test_header_drift_is_rejected(self):
        header = self.contract['csv_header'].copy()
        header[0], header[1] = header[1], header[0]
        self.fixture([self.row()], header)
        with self.assertRaisesRegex(ValueError, 'header/order'):
            self.convert()

    def test_nonempty_unnamed_field_is_rejected(self):
        row = self.row()
        row[-1] = 'must not be discarded'
        self.fixture([row])
        with self.assertRaisesRegex(ValueError, 'not empty'):
            self.convert()

    def test_malformed_or_blank_record_is_not_silently_skipped(self):
        self.fixture([self.row(), []])
        with self.assertRaisesRegex(ValueError, 'wrong field count'):
            self.convert()

    def test_resource_failure_keeps_unpublished_partial_only(self):
        self.fixture([self.row()] * 3)
        def stop_before_second_write(**kwargs):
            if list(self.output.glob('*.parquet')):
                raise RuntimeError('simulated pressure')

        # Use failure at a write boundary, after one part is safely closed.
        with self.assertRaisesRegex(RuntimeError, 'simulated pressure'):
            self.convert(stop_before_second_write)
        self.assertFalse((self.output / 'staged_report.json').exists())
        self.assertFalse((self.output / '_SUCCESS').exists())
        parts = list(self.output.glob('*.parquet'))
        self.assertEqual(len(parts), 1)
        self.assertEqual(pq.ParquetFile(parts[0]).metadata.num_rows, 2)

    def test_oversized_field_is_rejected(self):
        self.fixture([self.row(OriginCityName='X' * 100)])
        self.ingestion['max_csv_field_chars'] = 80
        with self.assertRaises(csv.Error):
            self.convert()

    def test_empty_csv_is_not_success(self):
        self.fixture([])
        with self.assertRaisesRegex(ValueError, 'no data records'):
            self.convert()

    def test_corrupt_archive_is_rejected(self):
        self.fixture([self.row()])
        self.archive.write_bytes(self.archive.read_bytes()[:-10])
        with self.assertRaises(zipfile.BadZipFile):
            self.convert()

    def test_cli_stages_synthetic_zip_and_never_publishes(self):
        self.fixture([self.row(), self.row(Cancelled='1'), self.row(Diverted='1')])
        # Custom fixture paths remain inside the workspace. Only thresholds for this
        # tiny test are lowered; the production config is never changed.
        config = (ROOT / 'config/pipeline.toml').read_text()
        for old, new in {
            'start_month = "2025-01"': 'start_month = "2024-01"',
            'end_month = "2025-12"': 'end_month = "2024-12"',
            'trial_month = "2025-01"': 'trial_month = "2024-01"',
            'data/raw/bts': self.root.as_posix(),
            'data/processed/bts': (self.root / 'published').as_posix(),
            '.runtime/ingestion': (self.root / 'staged').as_posix(),
            'chunk_rows = 25000': 'chunk_rows = 2',
            'min_available_ram_before_run_gib = 3.0': 'min_available_ram_before_run_gib = 0.1',
            'min_available_ram_during_run_gib = 1.5': 'min_available_ram_during_run_gib = 0.05',
            'min_free_disk_gib = 10.0': 'min_free_disk_gib = 0.1',
        }.items():
            config = config.replace(old, new)
        # Avoid staging under raw: raw files live in a separate child directory.
        raw = self.root / 'raw'
        raw.mkdir()
        relocated = raw / self.archive.name
        relocated.write_bytes(self.archive.read_bytes())
        config = config.replace(f'raw = "{self.root.as_posix()}"', f'raw = "{raw.as_posix()}"')
        configfile = self.root / 'pipeline.toml'
        configfile.write_text(config, encoding='utf-8')
        digest = hashlib.sha256(relocated.read_bytes()).hexdigest()
        (raw / 'manifest.json').write_text(json.dumps({'files': {'2024-01': {
            'filename': relocated.name, 'csv_member': 'fixture.csv', 'status': 'validated',
            'archive_bytes': relocated.stat().st_size, 'sha256': digest}}}), encoding='utf-8')
        command = [sys.executable, str(ROOT / 'src/ingestion/zip_to_parquet.py'),
                   '--config', str(configfile), '--month', '2024-01']
        plan = subprocess.run(command + ['--plan'], capture_output=True, text=True, timeout=30)
        self.assertEqual(plan.returncode, 0, plan.stderr)
        self.assertEqual(json.loads(plan.stdout)['flight_rows_read'], 0)
        self.assertFalse((self.root / 'staged').exists())
        run = subprocess.run(command + ['--stage-only'], capture_output=True, text=True, timeout=30)
        self.assertEqual(run.returncode, 0, run.stderr)
        reports = list((self.root / 'staged').rglob('staged_report.json'))
        self.assertEqual(len(reports), 1)
        report = json.loads(reports[0].read_text())
        self.assertEqual(report['status'], 'STAGED_NOT_PUBLISHED')
        self.assertEqual(report['counts']['written_rows'], 3)
        self.assertEqual(report['lineage']['_source_sha256'], digest)
        self.assertFalse((self.root / 'published').exists())
        publish = subprocess.run(command + ['--publish'], capture_output=True, text=True, timeout=30)
        self.assertEqual(publish.returncode, 0, publish.stderr)
        catalog_path = self.root / 'published/catalog.json'
        catalog = json.loads(catalog_path.read_text())
        active = catalog['months']['2024-01']
        self.assertEqual(active['counts']['written_rows'], 3)
        repeat = subprocess.run(command + ['--publish'], capture_output=True, text=True, timeout=30)
        self.assertEqual(repeat.returncode, 0, repeat.stderr)
        self.assertEqual(json.loads(repeat.stdout)['status'], 'SKIPPED_ALREADY_COMPLETE')
        self.assertEqual(json.loads(catalog_path.read_text())['months']['2024-01']['run_id'], active['run_id'])


class ResourceTests(unittest.TestCase):
    def test_guard_stops_for_each_resource_threshold(self):
        policy = {'min_available_ram_before_run_gib': 3, 'min_available_ram_during_run_gib': 1.5,
                  'max_worker_rss_gib': 2.5, 'min_free_disk_gib': 10, 'sample_interval_seconds': 1}
        cases = [(2, 0.1, 100, True, 'Low available RAM'),
                 (1, 0.1, 100, False, 'Low available RAM'),
                 (4, 3, 100, False, 'RSS'), (4, 0.1, 5, False, 'Low free disk')]
        for available, rss, free, startup, message in cases:
            with self.subTest(message=message, startup=startup):
                guard = ResourceGuard(policy, ROOT)
                with patch('src.ingestion.zip_to_parquet.psutil.virtual_memory',
                           return_value=SimpleNamespace(available=available * GIB)), \
                     patch.object(guard.process, 'memory_info', return_value=SimpleNamespace(rss=rss * GIB)), \
                     patch('src.ingestion.zip_to_parquet.shutil.disk_usage',
                           return_value=SimpleNamespace(free=free * GIB)):
                    with self.assertRaisesRegex(RuntimeError, message):
                        guard(force=True, startup=startup)


if __name__ == '__main__':
    unittest.main()
