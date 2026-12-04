{{ config(materialized='view') }}

with raw as (

    select *
    from {{ source('bronze', 'bts_all') }}

),

typed as (

    select
        try_cast(nullif(trim(FlightDate), '') as date) as flight_date_local,

        try_cast(nullif(trim("Year"), '') as integer) as flight_year,
        try_cast(nullif(trim(Month), '') as integer) as flight_month,
        try_cast(nullif(trim(DayofMonth), '') as integer) as flight_day,
        try_cast(nullif(trim(DayOfWeek), '') as integer) as flight_day_of_week,

        try_cast(nullif(trim(DOT_ID_Reporting_Airline), '') as integer)
            as reporting_airline_id,
        nullif(trim(Reporting_Airline), '') as reporting_airline_code,
        nullif(trim(Flight_Number_Reporting_Airline), '')
            as flight_number,

        try_cast(nullif(trim(OriginAirportID), '') as integer)
            as origin_airport_id,
        try_cast(nullif(trim(DestAirportID), '') as integer)
            as dest_airport_id,
        nullif(trim(Origin), '') as origin_code,
        nullif(trim(Dest), '') as dest_code,

        try_cast(nullif(trim(CRSDepTime), '') as integer)
            as crs_dep_hhmm,
        try_cast(nullif(trim(CRSArrTime), '') as integer)
            as crs_arr_hhmm,
        try_cast(nullif(trim(DepTime), '') as integer)
            as dep_hhmm,
        try_cast(nullif(trim(ArrTime), '') as integer)
            as arr_hhmm,

        try_cast(nullif(trim(DepDelay), '') as double)
            as dep_delay_minutes_signed,
        try_cast(nullif(trim(ArrDelay), '') as double)
            as arr_delay_minutes_signed,

        case
            when nullif(trim(Cancelled), '') is null then null
            else try_cast(Cancelled as integer) = 1
        end as is_cancelled,

        case
            when nullif(trim(Diverted), '') is null then null
            else try_cast(Diverted as integer) = 1
        end as is_diverted,

        case
            when nullif(trim(DepDel15), '') is null then null
            else try_cast(DepDel15 as integer) = 1
        end as is_dep_delay_15,

        case
            when nullif(trim(ArrDel15), '') is null then null
            else try_cast(ArrDel15 as integer) = 1
        end as is_arr_delay_15,

        _source_month,
        _run_id,
        _source_archive,
        _source_member,
        _source_sha256,
        _source_record,
        _source_line_end,
        _ingested_at_utc

    from raw

),

final as (

    select
        *,
        case
            when crs_dep_hhmm = 2400 then 1440
            when crs_dep_hhmm between 0 and 2359
                 and crs_dep_hhmm % 100 < 60
                then floor(crs_dep_hhmm / 100) * 60
                     + crs_dep_hhmm % 100
            else null
        end as crs_dep_minutes_local,

        case
            when crs_arr_hhmm = 2400 then 1440
            when crs_arr_hhmm between 0 and 2359
                 and crs_arr_hhmm % 100 < 60
                then floor(crs_arr_hhmm / 100) * 60
                     + crs_arr_hhmm % 100
            else null
        end as crs_arr_minutes_local,

        case
            when is_cancelled = false
                 and dep_delay_minutes_signed is not null
                then true
            else false
        end as departure_kpi_eligible,

        case
            when is_cancelled = false
                 and is_diverted = false
                 and arr_delay_minutes_signed is not null
                then true
            else false
        end as arrival_kpi_eligible

    from typed

)

select *
from final