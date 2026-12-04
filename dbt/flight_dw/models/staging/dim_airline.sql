{{ config(materialized='table') }}

with observed as (

    select
        reporting_airline_id,
        coalesce(reporting_airline_code, 'UNKNOWN')
            as reporting_airline_code,
        count(*) as observed_flight_rows,
        min(flight_date_local) as first_observed_date,
        max(flight_date_local) as last_observed_date
    from main.stg_bts_typed
    where reporting_airline_id is not null
    group by
        reporting_airline_id,
        coalesce(reporting_airline_code, 'UNKNOWN')

)

select
    md5(
        cast(reporting_airline_id as varchar)
        || '|'
        || reporting_airline_code
    ) as airline_key,
    reporting_airline_id,
    reporting_airline_code,
    observed_flight_rows,
    first_observed_date,
    last_observed_date
from observed