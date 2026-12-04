{{ config(
    materialized='incremental',
    unique_key='flight_key',
    incremental_strategy='delete+insert',
    on_schema_change='fail'
) }}

{% set target_month = var('flight_month', '2025-01') %}
{% if target_month not in ['2025-01','2025-02','2025-03','2025-04','2025-05','2025-06','2025-07','2025-08','2025-09','2025-10','2025-11','2025-12'] %}
    {{ exceptions.raise_compiler_error('flight_month must be a month in 2025') }}
{% endif %}

select
    case
        when b.flight_number is null then
            md5(
                'fallback|'
                || coalesce(b._source_month, '')
                || '|'
                || cast(coalesce(b._source_record, -1) as varchar)
            )
        else
            md5(
                cast(b.flight_date_local as varchar)
                || '|'
                || cast(b.reporting_airline_id as varchar)
                || '|'
                || b.flight_number
                || '|'
                || cast(b.origin_airport_id as varchar)
                || '|'
                || coalesce(cast(b.crs_dep_hhmm as varchar), '')
                || '|'
                || cast(b.dest_airport_id as varchar)
                || '|'
                || coalesce(cast(b.crs_arr_hhmm as varchar), '')
            )
    end as flight_key,

    d.date_key,
    a.airline_key,
    ao.airport_key as origin_airport_key,
    ad.airport_key as dest_airport_key,
    r.route_key,

    b.*

from main.stg_bts_typed b

left join main.dim_date d
    on b.flight_date_local = d.date_key

left join main.dim_airline a
    on b.reporting_airline_id = a.reporting_airline_id
   and coalesce(b.reporting_airline_code, 'UNKNOWN')
       = a.reporting_airline_code

left join main.dim_airport ao
    on b.origin_airport_id = ao.airport_id
   and coalesce(b.origin_code, 'UNKNOWN')
       = ao.airport_code

left join main.dim_airport ad
    on b.dest_airport_id = ad.airport_id
   and coalesce(b.dest_code, 'UNKNOWN')
       = ad.airport_code

left join main.dim_route r
    on b.origin_airport_id = r.origin_airport_id
   and b.dest_airport_id = r.dest_airport_id

where b._source_month = '{{ target_month }}'
