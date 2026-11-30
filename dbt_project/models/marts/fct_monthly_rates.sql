-- Monthly averages of the daily wide table, handy for long-run charts and for
-- comparing against monthly macro data (e.g. CPI) in a later sprint.
select
    date_trunc('month', rate_date)::date   as month_start,
    round(avg(policy_rate_pct), 3)         as policy_rate_pct,
    round(avg(corra_pct), 3)               as corra_pct,
    round(avg(usdcad), 4)                  as usdcad,
    round(avg(yield_2y_pct), 3)            as yield_2y_pct,
    round(avg(yield_10y_pct), 3)           as yield_10y_pct,
    round(avg(spread_2s10s_bps), 1)        as spread_2s10s_bps,
    -- Share of trading days in the month with an inverted curve
    round(avg(is_curve_inverted::int), 3)  as inverted_day_share,
    count(*)                               as days_in_month
from {{ ref('fct_daily_rates') }}
group by 1
order by 1
