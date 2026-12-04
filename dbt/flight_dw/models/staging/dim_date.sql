{{ config(materialized='table') }}

select
    flight_date_local as date_key,

    extract(year from flight_date_local)::integer
        as calendar_year,

    extract(quarter from flight_date_local)::integer
        as calendar_quarter,

    extract(month from flight_date_local)::integer
        as calendar_month,

    extract(day from flight_date_local)::integer
        as calendar_day,

    extract(dayofweek from flight_date_local)::integer
        as day_of_week,

    strftime(flight_date_local, '%A')
        as day_name,

    strftime(flight_date_local, '%V')::integer
        as iso_week,

    strftime(flight_date_local, '%G')::integer
        as iso_year,

    date_trunc('week', flight_date_local)::date
        as week_start_date,

    case
        when extract(dayofweek from flight_date_local) in (0, 6)
            then true
        else false
    end as is_weekend

from main.stg_bts_typed
where flight_date_local is not null
group by flight_date_local