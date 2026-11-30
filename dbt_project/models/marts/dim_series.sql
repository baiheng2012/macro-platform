-- Dimension: one row per series with descriptive attributes and load coverage.
-- Joins the seed (metadata) with the staging data (what we actually loaded).
select
    m.series_id,
    m.series_name,
    m.category,
    m.unit,
    count(o.obs_date)  as observation_count,
    min(o.obs_date)    as first_obs_date,
    max(o.obs_date)    as last_obs_date
from {{ ref('series_metadata') }} as m
left join {{ ref('stg_valet_observations') }} as o
    on o.series_id = m.series_id
group by m.series_id, m.series_name, m.category, m.unit
