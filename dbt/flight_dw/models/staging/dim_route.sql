{{ config(materialized='table') }}

select
    md5(
        cast(origin_airport_id as varchar)
        || '>'
        || cast(dest_airport_id as varchar)
    ) as route_key,

    origin_airport_id,
    min(origin_code) as origin_code,
    dest_airport_id,
    min(dest_code) as dest_code,

    count(*) as observed_flight_rows,
    count(distinct origin_code) as origin_code_variants,
    count(distinct dest_code) as dest_code_variants,

    min(flight_date_local) as first_observed_date,
    max(flight_date_local) as last_observed_date

from main.stg_bts_typed
where origin_airport_id is not null
  and dest_airport_id is not null
group by
    origin_airport_id,
    dest_airport_id