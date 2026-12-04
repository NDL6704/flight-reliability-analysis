from pathlib import Path
import duckdb


ROOT = Path(__file__).resolve().parents[1]
DATABASE = ROOT / "data" / "warehouse" / "flight_dw.duckdb"

sql = """
select
    count(*) as total_rows,
    count(distinct flight_key) as distinct_flight_keys,
    count(distinct _source_month) as active_months,

    sum(case when date_key is null then 1 else 0 end)
        as missing_date_fk,
    sum(case when airline_key is null then 1 else 0 end)
        as missing_airline_fk,
    sum(case when origin_airport_key is null then 1 else 0 end)
        as missing_origin_fk,
    sum(case when dest_airport_key is null then 1 else 0 end)
        as missing_dest_fk,
    sum(case when route_key is null then 1 else 0 end)
        as missing_route_fk,

    sum(case when is_cancelled = false and is_diverted = false
        then 1 else 0 end) as completed_rows,
    sum(case when is_cancelled = true and is_diverted = false
        then 1 else 0 end) as cancelled_only_rows,
    sum(case when is_cancelled = false and is_diverted = true
        then 1 else 0 end) as diverted_only_rows,
    sum(case when is_cancelled = true and is_diverted = true
        then 1 else 0 end) as conflicting_status_rows,

    min(flight_date_local) as min_flight_date,
    max(flight_date_local) as max_flight_date

from main.fct_flight
"""

monthly_sql = """
select
    _source_month,
    count(*) as fact_rows,
    count(distinct flight_key) as distinct_keys
from main.fct_flight
group by _source_month
order by _source_month
"""

with duckdb.connect(str(DATABASE), read_only=True) as con:
    print("SNAPSHOT SUMMARY")
    print(con.execute(sql).fetchone())

    print("\nMONTHLY SUMMARY")
    for row in con.execute(monthly_sql).fetchall():
        print(row)