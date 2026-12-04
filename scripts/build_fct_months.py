from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import psutil


ROOT = Path(__file__).resolve().parents[1]
DBT = ROOT / ".venv" / "Scripts" / "dbt.exe"
PROJECT_DIR = ROOT / "dbt" / "flight_dw"
DATABASE = ROOT / "data" / "warehouse" / "flight_dw.duckdb"
PROFILES_DIR = ROOT / ".runtime" / "dbt_profiles"
REPORT = ROOT / "docs" / "runs" / "p3_03_fact_monthly.json"
LOG = ROOT / "docs" / "runs" / "p3_03_fact_monthly.log"

MONTHS = [f"2025-{month:02d}" for month in range(1, 13)]


def write_report(results: list[dict]) -> None:
    REPORT.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "months_expected": len(MONTHS),
        "months_completed": len(results),
        "results": results,
    }
    temp = REPORT.with_suffix(".tmp")
    temp.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    temp.replace(REPORT)


def check_month(month: str) -> dict:
    query = """
    select
        (select count(*)
         from main.stg_bts_typed
         where _source_month = ?) as source_rows,

        (select count(*)
         from main.fct_flight
         where _source_month = ?) as fact_rows,

        (select count(distinct flight_key)
         from main.fct_flight
         where _source_month = ?) as distinct_flight_keys,

        (select sum(case when date_key is null then 1 else 0 end)
         from main.fct_flight
         where _source_month = ?) as missing_date_fk,

        (select sum(case when airline_key is null then 1 else 0 end)
         from main.fct_flight
         where _source_month = ?) as missing_airline_fk,

        (select sum(case when origin_airport_key is null then 1 else 0 end)
         from main.fct_flight
         where _source_month = ?) as missing_origin_fk,

        (select sum(case when dest_airport_key is null then 1 else 0 end)
         from main.fct_flight
         where _source_month = ?) as missing_dest_fk,

        (select sum(case when route_key is null then 1 else 0 end)
         from main.fct_flight
         where _source_month = ?) as missing_route_fk
    """

    params = [month] * 8

    with duckdb.connect(str(DATABASE), read_only=True) as con:
        row = con.execute(query, params).fetchone()

    (
        source_rows,
        fact_rows,
        distinct_flight_keys,
        missing_date_fk,
        missing_airline_fk,
        missing_origin_fk,
        missing_dest_fk,
        missing_route_fk,
    ) = row

    checks_pass = (
        source_rows == fact_rows
        and fact_rows == distinct_flight_keys
        and missing_date_fk == 0
        and missing_airline_fk == 0
        and missing_origin_fk == 0
        and missing_dest_fk == 0
        and missing_route_fk == 0
    )

    return {
        "month": month,
        "source_rows": source_rows,
        "fact_rows": fact_rows,
        "distinct_flight_keys": distinct_flight_keys,
        "missing_date_fk": missing_date_fk,
        "missing_airline_fk": missing_airline_fk,
        "missing_origin_fk": missing_origin_fk,
        "missing_dest_fk": missing_dest_fk,
        "missing_route_fk": missing_route_fk,
        "checks_pass": checks_pass,
    }


def main() -> int:
    if len(MONTHS) != 12:
        raise RuntimeError(f"Expected 12 months, found {len(MONTHS)}")

    if not DBT.exists():
        raise FileNotFoundError(DBT)

    results: list[dict] = []
    LOG.parent.mkdir(parents=True, exist_ok=True)

    with LOG.open("w", encoding="utf-8") as log:
        for month in MONTHS:
            available_gib = psutil.virtual_memory().available / 1024**3
            if available_gib < 3.0:
                raise RuntimeError(
                    f"RAM preflight failed before {month}: "
                    f"{available_gib:.2f} GiB available"
                )

            log.write(f"\n===== {month} =====\n")
            log.write(f"RAM available: {available_gib:.2f} GiB\n")
            log.flush()

            env = os.environ.copy()
            env["DBT_PROFILES_DIR"] = str(PROFILES_DIR)

            vars_value = f"{{flight_month: '{month}'}}"
            command = [
                str(DBT),
                "run",
                "--project-dir",
                str(PROJECT_DIR),
                "--select",
                "fct_flight",
                "--vars",
                vars_value,
            ]

            completed = subprocess.run(
                command,
                cwd=ROOT,
                env=env,
                text=True,
                capture_output=True,
                check=False,
            )

            log.write(completed.stdout)
            log.write(completed.stderr)
            log.flush()

            check = check_month(month)
            check["dbt_returncode"] = completed.returncode

            if check["checks_pass"] and completed.returncode == 0:
                check["status"] = "PASS"
            elif check["checks_pass"] and completed.returncode != 0:
                check["status"] = "PASS_WITH_DBT_EXIT_WARNING"
            else:
                check["status"] = "FAIL"

            results.append(check)
            write_report(results)

            print(
                month,
                check["status"],
                f"source={check['source_rows']}",
                f"fact={check['fact_rows']}",
            )

            if check["status"] == "FAIL":
                print(f"Stopped at {month}; inspect {LOG}", file=sys.stderr)
                return 1

    print(f"Completed {len(results)} months")
    print(f"Report: {REPORT}")
    print(f"Log: {LOG}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
