-- Monthly macro view: market rates next to inflation.
-- real_policy_rate_pct = monthly average policy rate minus year-over-year CPI inflation.
-- It is a simple, widely used approximation of how restrictive policy is.
-- Left join keeps recent months where CPI has not been published yet (CPI is NULL).
select
    r.month_start,
    r.policy_rate_pct,
    r.yield_2y_pct,
    r.yield_10y_pct,
    r.spread_2s10s_bps,
    r.usdcad,
    c.cpi_index,
    c.cpi_yoy_pct,
    round(r.policy_rate_pct - c.cpi_yoy_pct, 2) as real_policy_rate_pct
from {{ ref('fct_monthly_rates') }} as r
left join {{ ref('fct_monthly_cpi') }} as c
    on c.month_start = r.month_start
order by r.month_start
