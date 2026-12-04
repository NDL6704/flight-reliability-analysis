"""P2.05 — Read-only validator for the approved typed contract."""

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import duckdb

from src.ingestion.processing_state import ProcessingStore

CONFIG_PATH = PROJECT_ROOT / "config" / "typed_contract.json"
SCHEMA_PATH = PROJECT_ROOT / "docs" / "schema" / "bts_bronze_v1.json"
PROCESSED_ROOT = PROJECT_ROOT / "data" / "processed" / "bts"

HHMM_REGEX = r"^(([01][0-9]|2[0-3])[0-5][0-9]|2400)$"


def quote_identifier(column_name: str) -> str:
    escaped_name = column_name.replace('"', '""')
    return f'"{escaped_name}"'


def validate_parquet_files(
    parquet_files: list[Path],
    month: str,
    contract: dict,
    schema: dict,
    report_path: Path | None = None,
) -> dict:
    candidate_key = contract["candidate_key"]
    required_columns = contract["required_source_columns"]
    thresholds = contract["quality_thresholds"]
    source_columns = schema["source_columns"]

    con = duckdb.connect(
        ":memory:",
        config={
            "memory_limit": "1GB",
            "threads": "1",
        },
    )

    try:
        con.read_parquet(
            [str(path) for path in parquet_files],
            hive_partitioning=False,
        ).create_view("flights_raw")

        actual_columns = {
            row[0] for row in con.execute("DESCRIBE flights_raw").fetchall()
        }
        missing_required_columns = sorted(
            set(required_columns) - actual_columns
        )
        missing_source_columns = sorted(
            set(source_columns) - actual_columns
        )
        missing_candidate_key_columns = sorted(
            set(candidate_key) - actual_columns
        )

        if missing_required_columns or missing_source_columns or missing_candidate_key_columns:
            total_rows = con.execute("SELECT COUNT(*) FROM flights_raw").fetchone()[0]
            report = {
                "version": contract["version"],
                "month": month,
                "generated_at_utc": datetime.now(timezone.utc).isoformat(),
                "mode": "read_only_validation",
                "raw_was_modified": False,
                "missing_required_columns": missing_required_columns,
                "missing_source_columns": missing_source_columns,
                "missing_candidate_key_columns": missing_candidate_key_columns,
                "candidate_key": candidate_key,
                "metrics": {
                    "total_rows": total_rows,
                },
                "threshold_results": {k: False for k in thresholds},
                "cohort_reconciliation": {
                    "cohort_total": 0,
                    "source_total": total_rows,
                    "pass": False,
                },
                "quality_status": "FAIL",
                "policy": contract["policy"],
            }
            if report_path is not None:
                report_path.parent.mkdir(parents=True, exist_ok=True)
                report_path.write_text(
                    json.dumps(report, ensure_ascii=False, indent=2),
                    encoding="utf-8",
                )
            print("=== P2.05 typed contract validation ===")
            print(f"month: {month}")
            print(f"total_rows: {total_rows:,}")
            print(f"missing_required_columns: {missing_required_columns}")
            print("quality_status: FAIL")
            return report

        source_columns_sql = ", ".join(
            quote_identifier(column) for column in source_columns
        )
        key_columns_sql = ", ".join(
            quote_identifier(column) for column in candidate_key
        )

        total_rows = con.execute("""
            SELECT COUNT(*)
            FROM flights_raw
        """).fetchone()[0]

        distinct_source_rows = con.execute(f"""
            SELECT COUNT(*)
            FROM (
                SELECT DISTINCT {source_columns_sql}
                FROM flights_raw
            ) AS distinct_source_records
        """).fetchone()[0]

        full_row_duplicate_excess_rows = total_rows - distinct_source_rows

        key_conflicting_groups, key_excess_rows = con.execute(f"""
            WITH conflicts AS (
                SELECT COUNT(*) AS rows_in_group
                FROM flights_raw
                GROUP BY {key_columns_sql}
                HAVING COUNT(*) > 1
            )
            SELECT
                COUNT(*) AS conflicting_groups,
                COALESCE(SUM(rows_in_group - 1), 0) AS excess_rows
            FROM conflicts
        """).fetchone()

        key_blank_conditions = " OR ".join(
            f"{quote_identifier(column)} IS NULL "
            f"OR TRIM({quote_identifier(column)}) = ''"
            for column in candidate_key
        )

        candidate_key_blank_rows = con.execute(f"""
            SELECT COUNT(*)
            FROM flights_raw
            WHERE {key_blank_conditions}
        """).fetchone()[0]

        invalid_flight_date_rows = con.execute("""
            SELECT COUNT(*)
            FROM flights_raw
            WHERE "FlightDate" IS NULL
               OR TRIM("FlightDate") = ''
               OR TRY_CAST("FlightDate" AS DATE) IS NULL
               OR STRFTIME(TRY_CAST("FlightDate" AS DATE), '%Y-%m') <> ?
        """, [month]).fetchone()[0]

        scheduled_time_invalid_rows = con.execute(f"""
            SELECT COUNT(*)
            FROM flights_raw
            WHERE "CRSDepTime" IS NULL
               OR TRIM("CRSDepTime") = ''
               OR "CRSArrTime" IS NULL
               OR TRIM("CRSArrTime") = ''
               OR NOT regexp_matches(TRIM("CRSDepTime"), '{HHMM_REGEX}')
               OR NOT regexp_matches(TRIM("CRSArrTime"), '{HHMM_REGEX}')
        """).fetchone()[0]

        (
            invalid_cancelled_rows,
            invalid_diverted_rows,
            cancelled_only_rows,
            diverted_only_rows,
            neither_rows,
            both_rows,
        ) = con.execute("""
            SELECT
                COUNT(*) FILTER (
                    WHERE TRY_CAST(TRIM("Cancelled") AS DOUBLE) IS NULL
                       OR TRY_CAST(TRIM("Cancelled") AS DOUBLE) NOT IN (0, 1)
                ) AS invalid_cancelled_rows,
                COUNT(*) FILTER (
                    WHERE TRY_CAST(TRIM("Diverted") AS DOUBLE) IS NULL
                       OR TRY_CAST(TRIM("Diverted") AS DOUBLE) NOT IN (0, 1)
                ) AS invalid_diverted_rows,
                COUNT(*) FILTER (
                    WHERE TRY_CAST(TRIM("Cancelled") AS DOUBLE) = 1
                      AND TRY_CAST(TRIM("Diverted") AS DOUBLE) = 0
                ) AS cancelled_only_rows,
                COUNT(*) FILTER (
                    WHERE TRY_CAST(TRIM("Cancelled") AS DOUBLE) = 0
                      AND TRY_CAST(TRIM("Diverted") AS DOUBLE) = 1
                ) AS diverted_only_rows,
                COUNT(*) FILTER (
                    WHERE TRY_CAST(TRIM("Cancelled") AS DOUBLE) = 0
                      AND TRY_CAST(TRIM("Diverted") AS DOUBLE) = 0
                ) AS neither_rows,
                COUNT(*) FILTER (
                    WHERE TRY_CAST(TRIM("Cancelled") AS DOUBLE) = 1
                      AND TRY_CAST(TRIM("Diverted") AS DOUBLE) = 1
                ) AS both_rows
            FROM flights_raw
        """).fetchone()

        invalid_status_rows = (
            invalid_cancelled_rows + invalid_diverted_rows
        )

        departure_kpi_eligible_rows = con.execute("""
            SELECT COUNT(*)
            FROM flights_raw
            WHERE TRY_CAST(TRIM("Cancelled") AS DOUBLE) = 0
              AND TRY_CAST(TRIM("DepDelay") AS DOUBLE) IS NOT NULL
        """).fetchone()[0]

        arrival_kpi_eligible_rows = con.execute("""
            SELECT COUNT(*)
            FROM flights_raw
            WHERE TRY_CAST(TRIM("Cancelled") AS DOUBLE) = 0
              AND TRY_CAST(TRIM("Diverted") AS DOUBLE) = 0
              AND TRY_CAST(TRIM("ArrDelay") AS DOUBLE) IS NOT NULL
        """).fetchone()[0]

        metrics = {
            "total_rows": total_rows,
            "distinct_source_rows": distinct_source_rows,
            "full_row_duplicate_excess_rows": full_row_duplicate_excess_rows,
            "candidate_key_conflicting_groups": key_conflicting_groups,
            "candidate_key_excess_rows": key_excess_rows,
            "candidate_key_blank_rows": candidate_key_blank_rows,
            "invalid_flight_date_rows": invalid_flight_date_rows,
            "scheduled_time_invalid_rows": scheduled_time_invalid_rows,
            "invalid_status_rows": invalid_status_rows,
            "cancelled_only_rows": cancelled_only_rows,
            "diverted_only_rows": diverted_only_rows,
            "neither_cancelled_nor_diverted_rows": neither_rows,
            "cancelled_and_diverted_rows": both_rows,
            "departure_kpi_eligible_rows": departure_kpi_eligible_rows,
            "arrival_kpi_eligible_rows": arrival_kpi_eligible_rows,
        }

        threshold_results = {
            "full_row_duplicate_excess_rows": (
                metrics["full_row_duplicate_excess_rows"]
                <= thresholds["full_row_duplicate_excess_rows_max"]
            ),
            "candidate_key_conflicting_groups": (
                metrics["candidate_key_conflicting_groups"]
                <= thresholds["candidate_key_conflicting_groups_max"]
            ),
            "candidate_key_blank_rows": (
                metrics["candidate_key_blank_rows"]
                <= thresholds["candidate_key_blank_rows_max"]
            ),
            "invalid_status_rows": (
                metrics["invalid_status_rows"]
                <= thresholds["invalid_status_rows_max"]
            ),
            "scheduled_time_invalid_rows": (
                metrics["scheduled_time_invalid_rows"]
                <= thresholds["scheduled_time_invalid_rows_max"]
            ),
            "invalid_flight_date_rows": (
                metrics["invalid_flight_date_rows"]
                <= thresholds["invalid_flight_date_rows_max"]
            ),
        }

        cohort_total = (
            cancelled_only_rows
            + diverted_only_rows
            + neither_rows
            + both_rows
        )
        cohort_reconciliation_pass = cohort_total == total_rows

        report = {
            "version": contract["version"],
            "month": month,
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "mode": "read_only_validation",
            "raw_was_modified": False,
            "missing_required_columns": missing_required_columns,
            "candidate_key": candidate_key,
            "metrics": metrics,
            "threshold_results": threshold_results,
            "cohort_reconciliation": {
                "cohort_total": cohort_total,
                "source_total": total_rows,
                "pass": cohort_reconciliation_pass,
            },
            "quality_status": (
                "PASS"
                if (
                    not missing_required_columns
                    and all(threshold_results.values())
                    and cohort_reconciliation_pass
                )
                else "FAIL"
            ),
            "policy": contract["policy"],
        }

        if report_path is not None:
            report_path.parent.mkdir(parents=True, exist_ok=True)
            report_path.write_text(
                json.dumps(report, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )

        print("=== P2.05 typed contract validation ===")
        print(f"month: {month}")
        print(f"total_rows: {total_rows:,}")
        print(f"full_row_duplicate_excess_rows: {full_row_duplicate_excess_rows:,}")
        print(f"candidate_key_conflicting_groups: {key_conflicting_groups:,}")
        print(f"candidate_key_blank_rows: {candidate_key_blank_rows:,}")
        print(f"invalid_flight_date_rows: {invalid_flight_date_rows:,}")
        print(f"scheduled_time_invalid_rows: {scheduled_time_invalid_rows:,}")
        print(f"invalid_status_rows: {invalid_status_rows:,}")
        print(f"cancelled_only_rows: {cancelled_only_rows:,}")
        print(f"diverted_only_rows: {diverted_only_rows:,}")
        print(f"neither_cancelled_nor_diverted_rows: {neither_rows:,}")
        print(f"cancelled_and_diverted_rows: {both_rows:,}")
        print(f"departure_kpi_eligible_rows: {departure_kpi_eligible_rows:,}")
        print(f"arrival_kpi_eligible_rows: {arrival_kpi_eligible_rows:,}")
        print(f"cohort_reconciliation_pass: {cohort_reconciliation_pass}")
        print(f"quality_status: {report['quality_status']}")
        if report_path is not None:
            print(f"report: {report_path}")

        return report

    finally:
        con.close()


def validate_month(month: str | None = None, report_path: Path | None = None) -> dict:
    contract = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
    schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))

    target_month = month or contract["month"]
    target_report_path = (
        report_path
        if report_path is not None
        else (
            PROJECT_ROOT
            / "docs"
            / "quality"
            / f"{target_month}_typed_contract_validation.json"
        )
    )

    store = ProcessingStore(PROCESSED_ROOT)
    parquet_files = store.active_files(target_month)

    if not parquet_files:
        raise RuntimeError(f"Không tìm thấy partition active cho {target_month}.")

    return validate_parquet_files(
        parquet_files=parquet_files,
        month=target_month,
        contract=contract,
        schema=schema,
        report_path=target_report_path,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Validate typed contract on Parquet partition.")
    parser.add_argument("--month", type=str, default=None, help="Target month (YYYY-MM). Default from typed_contract.json")
    args = parser.parse_args()

    report = validate_month(month=args.month)
    if report["quality_status"] != "PASS":
        sys.exit(1)


if __name__ == "__main__":
    main()
