{{  config(materialized='table')  }}

with airport_observations as (
    select
        origin_airport_id as airport_id,
        coalesce(origin_code, 'UNKNOWN') as airport_code,
        'origin' as observed_role,
        flight_date_local
    from main.stg_bts_typed
    where origin_airport_id is not null

    union all

    select
        dest_airport_id as airport_id,
        coalesce(dest_code, 'UNKNOWN') as airport_code,
        'destination' as observed_role,
        flight_date_local
    from main.stg_bts_typed
    where dest_airport_id is not null
),

aggregated as (
    select
        airport_id,
        airport_code,
        count(*) as observed_flight_rows,
        sum(case when observed_role = 'origin' then 1 else 0 end)
            as origin_rows,
        sum(case when observed_role = 'destination' then 1 else 0 end)
            as destination_rows,
        min(flight_date_local) as first_observed_date,
        max(flight_date_local) as last_observed_date
    from airport_observations
    group by airport_id, airport_code
)

select
    md5(
        cast(airport_id as varchar)
        || '|'
        || airport_code
    ) as airport_key,
    airport_id,
    airport_code,
    observed_flight_rows,
    origin_rows,
    destination_rows,
    first_observed_date,
    last_observed_date
from aggregated