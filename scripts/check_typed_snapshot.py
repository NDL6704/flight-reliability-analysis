from pathlib import Path
import duckdb


ROOT = Path(__file__).resolve().parents[1]
DATABASE = ROOT / "data" / "warehouse" / "flight_dw.duckdb"

sql = """
select
    count(*) as total_rows,

    sum(case when is_cancelled = false and is_diverted = false then 1 else 0 end)
        as completed_rows,

    sum(case when is_cancelled = true and is_diverted = false then 1 else 0 end)
        as cancelled_only_rows,

    sum(case when is_cancelled = false and is_diverted = true then 1 else 0 end)
        as diverted_only_rows,

    sum(case when is_cancelled = true and is_diverted = true then 1 else 0 end)
        as conflicting_status_rows,

    sum(case when departure_kpi_eligible then 1 else 0 end)
        as departure_eligible_rows,

    sum(case when arrival_kpi_eligible then 1 else 0 end)
        as arrival_eligible_rows,

    sum(case when _source_month is null then 1 else 0 end)
        as missing_source_month,

    sum(case when _run_id is null then 1 else 0 end)
        as missing_run_id,

    sum(case when _source_record is null then 1 else 0 end)
        as missing_source_record

from main.stg_bts_typed
"""

with duckdb.connect(str(DATABASE), read_only=True) as con:
    print(con.execute(sql).fetchone())