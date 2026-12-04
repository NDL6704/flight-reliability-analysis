"""Behavioral unit tests for P2.05 typed contract validator."""

import json
from pathlib import Path
import tempfile
import unittest

import pyarrow as pa
import pyarrow.parquet as pq

from src.ingestion.zip_to_parquet import ROOT
from src.quality.validate_typed_contract import validate_parquet_files


class TypedContractValidationTests(unittest.TestCase):
    def setUp(self):
        base = ROOT / ".runtime/tests"
        base.mkdir(parents=True, exist_ok=True)
        self.temp = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

        self.contract = json.loads((ROOT / "config/typed_contract.json").read_text(encoding="utf-8"))
        self.schema = json.loads((ROOT / "docs/schema/bts_bronze_v1.json").read_text(encoding="utf-8"))

    def _create_sample_records(self):
        """Creates a baseline list of valid records covering all required source columns."""
        records = []
        # Row 0: Normal completed flight
        records.append({
            "FlightDate": "2024-01-01",
            "DOT_ID_Reporting_Airline": "19805",
            "Reporting_Airline": "AA",
            "Flight_Number_Reporting_Airline": "100",
            "OriginAirportID": "12892",
            "DestAirportID": "12478",
            "Origin": "LAX",
            "Dest": "JFK",
            "CRSDepTime": "0800",
            "CRSArrTime": "1630",
            "Cancelled": "0.00",
            "Diverted": "0.00",
            "DepDelay": "5.00",
            "ArrDelay": "-10.00",
            "DepDel15": "0.00",
            "ArrDel15": "0.00",
            "Flights": "1.00",
        })
        # Row 1: Diverted flight (eligible for departure KPI if DepDelay present, ineligible for arrival)
        records.append({
            "FlightDate": "2024-01-01",
            "DOT_ID_Reporting_Airline": "19805",
            "Reporting_Airline": "AA",
            "Flight_Number_Reporting_Airline": "101",
            "OriginAirportID": "12892",
            "DestAirportID": "12478",
            "Origin": "LAX",
            "Dest": "JFK",
            "CRSDepTime": "0900",
            "CRSArrTime": "1730",
            "Cancelled": "0.00",
            "Diverted": "1.00",
            "DepDelay": "20.00",
            "ArrDelay": "",
            "DepDel15": "1.00",
            "ArrDel15": "",
            "Flights": "1.00",
        })
        # Row 2: Cancelled flight (ineligible for both departure and arrival KPIs)
        records.append({
            "FlightDate": "2024-01-01",
            "DOT_ID_Reporting_Airline": "19805",
            "Reporting_Airline": "AA",
            "Flight_Number_Reporting_Airline": "102",
            "OriginAirportID": "12892",
            "DestAirportID": "12478",
            "Origin": "LAX",
            "Dest": "JFK",
            "CRSDepTime": "1000",
            "CRSArrTime": "1830",
            "Cancelled": "1.00",
            "Diverted": "0.00",
            "DepDelay": "",
            "ArrDelay": "",
            "DepDel15": "",
            "ArrDel15": "",
            "Flights": "1.00",
        })
        return records

    def _write_parquet(self, records, omit_column: str | None = None) -> Path:
        all_cols = list(self.schema["source_columns"])
        if omit_column:
            all_cols.remove(omit_column)

        data = {col: [] for col in all_cols}
        for rec in records:
            for col in all_cols:
                data[col].append(rec.get(col, ""))

        table = pa.Table.from_pydict(data)
        out_file = self.root / "sample.parquet"
        pq.write_table(table, out_file)
        return out_file

    def test_valid_records_pass_validation(self):
        records = self._create_sample_records()
        parquet_file = self._write_parquet(records)

        report = validate_parquet_files(
            parquet_files=[parquet_file],
            month="2024-01",
            contract=self.contract,
            schema=self.schema,
        )

        self.assertEqual(report["quality_status"], "PASS")
        self.assertEqual(report["metrics"]["total_rows"], 3)
        self.assertEqual(report["metrics"]["full_row_duplicate_excess_rows"], 0)
        self.assertEqual(report["metrics"]["candidate_key_conflicting_groups"], 0)
        self.assertEqual(report["metrics"]["candidate_key_blank_rows"], 0)
        self.assertEqual(report["metrics"]["invalid_flight_date_rows"], 0)
        self.assertEqual(report["metrics"]["scheduled_time_invalid_rows"], 0)
        self.assertEqual(report["metrics"]["invalid_status_rows"], 0)
        self.assertEqual(report["metrics"]["cancelled_only_rows"], 1)
        self.assertEqual(report["metrics"]["diverted_only_rows"], 1)
        self.assertEqual(report["metrics"]["neither_cancelled_nor_diverted_rows"], 1)
        self.assertEqual(report["metrics"]["cancelled_and_diverted_rows"], 0)
        self.assertEqual(report["metrics"]["departure_kpi_eligible_rows"], 2)
        self.assertEqual(report["metrics"]["arrival_kpi_eligible_rows"], 1)
        self.assertTrue(report["cohort_reconciliation"]["pass"])

    def test_candidate_key_conflict_triggers_fail(self):
        records = self._create_sample_records()
        # Duplicate candidate key K2 with different destination
        duplicate_record = dict(records[0])
        duplicate_record["Dest"] = "BOS"
        records.append(duplicate_record)

        parquet_file = self._write_parquet(records)
        report = validate_parquet_files(
            parquet_files=[parquet_file],
            month="2024-01",
            contract=self.contract,
            schema=self.schema,
        )

        self.assertEqual(report["quality_status"], "FAIL")
        self.assertEqual(report["metrics"]["candidate_key_conflicting_groups"], 1)
        self.assertFalse(report["threshold_results"]["candidate_key_conflicting_groups"])

    def test_blank_candidate_key_triggers_fail(self):
        records = self._create_sample_records()
        # Add 6 records with blank CRSDepTime to exceed the threshold of 5
        base_record = dict(records[0])
        for i in range(6):
            rec = dict(base_record)
            rec["Flight_Number_Reporting_Airline"] = str(900 + i)
            rec["CRSDepTime"] = ""
            records.append(rec)

        parquet_file = self._write_parquet(records)
        report = validate_parquet_files(
            parquet_files=[parquet_file],
            month="2024-01",
            contract=self.contract,
            schema=self.schema,
        )

        self.assertEqual(report["quality_status"], "FAIL")
        self.assertGreater(report["metrics"]["candidate_key_blank_rows"], 5)
        self.assertFalse(report["threshold_results"]["candidate_key_blank_rows"])

    def test_invalid_status_flags_trigger_fail(self):
        records = self._create_sample_records()
        # Invalid Cancelled flag (not 0.00 or 1.00)
        records[0]["Cancelled"] = "9.00"

        parquet_file = self._write_parquet(records)
        report = validate_parquet_files(
            parquet_files=[parquet_file],
            month="2024-01",
            contract=self.contract,
            schema=self.schema,
        )

        self.assertEqual(report["quality_status"], "FAIL")
        self.assertGreater(report["metrics"]["invalid_status_rows"], 0)
        self.assertFalse(report["threshold_results"]["invalid_status_rows"])

    def test_invalid_scheduled_time_triggers_fail(self):
        records = self._create_sample_records()
        # Malformed HHMM
        records[0]["CRSArrTime"] = "2599"

        parquet_file = self._write_parquet(records)
        report = validate_parquet_files(
            parquet_files=[parquet_file],
            month="2024-01",
            contract=self.contract,
            schema=self.schema,
        )

        self.assertEqual(report["quality_status"], "FAIL")
        self.assertGreater(report["metrics"]["scheduled_time_invalid_rows"], 0)
        self.assertFalse(report["threshold_results"]["scheduled_time_invalid_rows"])

    def test_out_of_month_date_triggers_fail(self):
        records = self._create_sample_records()
        # FlightDate in February instead of January
        records[0]["FlightDate"] = "2024-02-01"

        parquet_file = self._write_parquet(records)
        report = validate_parquet_files(
            parquet_files=[parquet_file],
            month="2024-01",
            contract=self.contract,
            schema=self.schema,
        )

        self.assertEqual(report["quality_status"], "FAIL")
        self.assertGreater(report["metrics"]["invalid_flight_date_rows"], 0)
        self.assertFalse(report["threshold_results"]["invalid_flight_date_rows"])

    def test_missing_required_column_triggers_fail(self):
        records = self._create_sample_records()
        parquet_file = self._write_parquet(records, omit_column="CRSDepTime")

        report = validate_parquet_files(
            parquet_files=[parquet_file],
            month="2024-01",
            contract=self.contract,
            schema=self.schema,
        )

        self.assertEqual(report["quality_status"], "FAIL")
        self.assertIn("CRSDepTime", report["missing_required_columns"])


if __name__ == "__main__":
    unittest.main()

