-- Singular test: fails if there is a stretch of more than 7 calendar days without
-- any market data. Normal weekends and holidays are at most 4-5 days, so a longer
-- gap points to a real ingestion or source problem.
-- A dbt singular test passes when the query returns ZERO rows.
with ordered as (

    select
        rate_date,
        lag(rate_date) over (order by rate_date) as prev_date
    from {{ ref('fct_daily_rates') }}

)

select
    rate_date,
    prev_date,
    rate_date - prev_date as gap_days
from ordered
where rate_date - prev_date > 7
