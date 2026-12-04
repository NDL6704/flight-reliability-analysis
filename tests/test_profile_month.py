"""P2.01 denominator/coverage tests on tiny Parquet fixtures, not business analysis."""
from pathlib import Path
import tempfile
import unittest

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from src.quality.profile_month import ROOT, profile


class ProfilingTests(unittest.TestCase):
    def test_missing_categories_status_denominators_and_coverage(self):
        base = ROOT / '.runtime/tests'
        base.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=base) as work:
            path = Path(work) / 'fixture.parquet'
            columns = {
                'FlightDate': ['2024-01-01']*5+['2024-01-02'],
                'Cancelled': ['0.00','1.00','0.00','1.00','bad','0'],
                'Diverted': ['0.00','0.00','1.00','1.00','0.00','0'],
                'DOT_ID_Reporting_Airline': ['A','A','B','B','', '\t'],
                'Reporting_Airline': ['AA','AA','BB','BB','', ''],
                'OriginAirportID': ['1','1','2','2','', '1'],
                'DestAirportID': ['2','2','1','1','1', None],
                'DepDelay': [None,'',' \t\u00a0 ','0','NA','-5.00'],
            }
            pq.write_table(pa.table(columns), path)
            with duckdb.connect(':memory:', config={'memory_limit':'128MB','threads':'1'}) as con:
                summary, tables = profile(con, [path], list(columns), '2024-01', lambda **kw: None)
            self.assertEqual(summary['rows'], 6)
            self.assertEqual(summary['cohort_rows'], {'NEITHER':2,'CANCELLED_ONLY':1,
                'DIVERTED_ONLY':1,'BOTH':1,'UNKNOWN_STATUS':1})
            delay = next(row for row in tables['missingness'] if row['cohort']=='ALL' and row['column']=='DepDelay')
            self.assertEqual((delay['null_rows'],delay['empty_string_rows'],delay['whitespace_only_rows']), (1,1,1))
            self.assertEqual(delay['denominator'], 6)
            self.assertEqual(delay['missing_pct'], 50)
            neither = next(row for row in tables['missingness'] if row['cohort']=='NEITHER' and row['column']=='DepDelay')
            self.assertEqual((neither['denominator'], neither['missing_rows']), (2,1))
            self.assertEqual(summary['reporting_carrier_ids'], 2)
            self.assertEqual(summary['directed_route_pairs'], 2)
            self.assertEqual(summary['coverage_eligible_rows']['known_carrier_rows'], 4)
            self.assertEqual(summary['coverage_eligible_rows']['known_route_rows'], 4)
            self.assertEqual(len(summary['unobserved_dates']), 29)
            self.assertEqual(len(tables['daily']), 31)
            self.assertTrue(all(summary['reconciliation_checks'].values()))

    def test_absent_cohort_has_zero_denominator_not_zero_percent(self):
        base = ROOT / '.runtime/tests'
        base.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=base) as work:
            path = Path(work) / 'fixture.parquet'
            columns = {'FlightDate':['2024-01-01'], 'Cancelled':['0'], 'Diverted':['0'],
                       'DOT_ID_Reporting_Airline':['A'], 'Reporting_Airline':['AA'],
                       'OriginAirportID':['1'], 'DestAirportID':['2']}
            pq.write_table(pa.table(columns), path)
            with duckdb.connect(':memory:', config={'memory_limit':'128MB','threads':'1'}) as con:
                summary, tables = profile(con, [path], list(columns), '2024-01', lambda **kw: None)
            absent = [row for row in tables['missingness'] if row['cohort']=='BOTH']
            self.assertTrue(all(row['denominator']==0 and row['missing_pct'] is None for row in absent))
            self.assertEqual(summary['cohort_rows']['BOTH'],0)


if __name__ == '__main__':
    unittest.main()
