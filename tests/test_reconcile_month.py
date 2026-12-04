"""Independent P1.07 audit tests on synthetic monthly data."""
import csv
import hashlib
import io
import json
from pathlib import Path
import tempfile
import unittest
import zipfile

from src.ingestion.zip_to_parquet import ROOT, convert_archive
from src.quality.reconcile_month import reconcile


class ReconciliationTests(unittest.TestCase):
    def setUp(self):
        base = ROOT / '.runtime/tests'
        base.mkdir(parents=True, exist_ok=True)
        self.temp = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.archive = self.root / 'fixture.zip'
        self.output = self.root / 'parquet'
        self.contract = json.loads((ROOT / 'docs/schema/bts_bronze_v1.json').read_text())
        self.ingestion = {'chunk_rows': 10, 'max_chunk_utf8_bytes': 16 * 1024**2,
                          'max_csv_field_chars': 65536, 'max_row_chars': 1048576}
        self.values = [{'FlightDate': f'2024-01-{day:02}', 'Year': '2024', 'Month': '1',
                        'DayofMonth': str(day), 'Cancelled': '1.00' if day == 2 else '0.00',
                        'Diverted': '1.00' if day == 3 else '0.00', 'DepDelay': '-5.00'}
                       for day in range(1, 32)]

    def write_archive(self):
        text = io.StringIO(newline='')
        writer = csv.writer(text)
        writer.writerow(self.contract['csv_header'])
        for values in self.values:
            writer.writerow([values.get(name, '') for name in self.contract['source_columns']] + [''])
        with zipfile.ZipFile(self.archive, 'w', zipfile.ZIP_DEFLATED) as z:
            z.writestr('fixture.csv', text.getvalue())

    def convert(self):
        self.write_archive()
        self.digest = hashlib.sha256(self.archive.read_bytes()).hexdigest()
        lineage = {'_source_archive': self.archive.name, '_source_member': 'fixture.csv',
                   '_source_sha256': self.digest, '_source_month': '2024-01', '_run_id': 'fixture',
                   '_ingested_at_utc': '2026-10-30T00:00:00+00:00'}
        counts = convert_archive(self.archive, 'fixture.csv', self.contract, self.output,
                                 self.ingestion, lineage, lambda **kwargs: None)
        self.active = {'run_id': 'fixture', 'counts': counts}

    def audit(self, files=None, digest=None):
        return reconcile(self.archive, 'fixture.csv', sorted(self.output.glob('*.parquet')) if files is None else files,
                         self.contract, '2024-01', self.active, lambda **kwargs: None, digest or self.digest)

    def test_full_month_value_parity_dates_and_decimal_status_flags(self):
        self.convert()
        report = self.audit()
        self.assertEqual(report['status'], 'PASS')
        self.assertEqual(report['checked_rows'], 31)
        self.assertEqual(report['distinct_dates'], 31)
        self.assertEqual((report['cancelled'], report['diverted']), (1, 1))
        self.assertEqual(report['missing_dates'], [])

    def test_preserved_bad_date_is_detected_by_quality_gate(self):
        self.values[0]['FlightDate'] = '2024-02-30'
        self.convert()
        report = self.audit()
        self.assertEqual(report['status'], 'FAIL')
        self.assertEqual(report['invalid_dates'], 1)
        self.assertEqual(report['missing_dates'], ['2024-01-01'])

    def test_source_value_change_is_detected(self):
        self.convert()
        self.values[0]['DepDelay'] = '99.00'
        self.write_archive()
        with self.assertRaisesRegex(ValueError, 'value mismatch'):
            self.audit()

    def test_missing_parquet_part_is_detected(self):
        self.convert()
        with self.assertRaisesRegex(ValueError, 'length mismatch'):
            self.audit(files=sorted(self.output.glob('*.parquet'))[:-1])

    def test_provenance_hash_change_is_detected(self):
        self.convert()
        with self.assertRaisesRegex(ValueError, 'Lineage mismatch'):
            self.audit(digest='b' * 64)


if __name__ == '__main__':
    unittest.main()
