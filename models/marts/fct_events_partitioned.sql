{{
  config(
    materialized='table',
    file_format='parquet',
    partition_by=['event_year', 'event_month', 'event_day', 'guid_prefix'],
    location=env_var('DBT_EXTERNAL_LOCATION') + '/event_table' if target.type == 'databricks' else none
  )
}}

-- Partitions the table on disk as .../event_year=YYYY/event_month=MM/event_day=DD/guid_prefix=XX/
with source as (

    select * from {{ ref('stg_source') }}

)

select
    id,
    guid,
    event_ts,
    payload,
    date_format(event_ts, 'yyyy') as event_year,
    date_format(event_ts, 'MM')   as event_month,
    date_format(event_ts, 'dd')   as event_day,
    substring(guid, 1, 2)         as guid_prefix
from source
