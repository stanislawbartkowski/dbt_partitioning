{{ config(materialized='view') }}

-- Generic source query. Swap the FROM clause for whatever your real
-- source is (a table, a source(), a view) as long as it exposes an id,
-- a guid, an event timestamp, and a payload.
select
    id,
    guid,
    event_ts,
    payload
from {{ source('raw', 'events') }}
