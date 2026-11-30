-- Staging: typed copy of the StatCan raw layer. No business logic here.
select
    series_id,
    obs_date,
    value_raw::numeric(18, 6) as obs_value,
    ingested_at
from {{ source('raw', 'statcan_observations') }}
