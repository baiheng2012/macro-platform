-- One row per date with all rates side by side (wide table) plus curve metrics.
--
-- Date spine: union of dates of every series except the policy rate, so no
-- market observation is dropped.
-- Policy rate: a step series that is valid until the next change, so it is
-- carried forward with a lateral join to the latest value on or before each date.
-- FX is left NULL where missing (e.g. before 2017); we do not invent data.

with obs as (

    select * from {{ ref('stg_valet_observations') }}

),

spine as (

    select distinct obs_date as rate_date
    from obs
    where series_id <> 'V39079'

),

pivoted as (

    select
        obs_date as rate_date,
        max(obs_value) filter (where series_id = 'AVG.INTWO')           as corra_pct,
        max(obs_value) filter (where series_id = 'FXUSDCAD')            as usdcad,
        max(obs_value) filter (where series_id = 'BD.CDN.2YR.DQ.YLD')   as yield_2y_pct,
        max(obs_value) filter (where series_id = 'BD.CDN.5YR.DQ.YLD')   as yield_5y_pct,
        max(obs_value) filter (where series_id = 'BD.CDN.10YR.DQ.YLD')  as yield_10y_pct,
        max(obs_value) filter (where series_id = 'BD.CDN.LONG.DQ.YLD')  as yield_long_pct
    from obs
    group by obs_date

),

policy as (

    select obs_date, obs_value
    from obs
    where series_id = 'V39079'

),

joined as (

    select
        s.rate_date,
        pr.obs_value as policy_rate_pct,
        p.corra_pct,
        p.usdcad,
        p.yield_2y_pct,
        p.yield_5y_pct,
        p.yield_10y_pct,
        p.yield_long_pct
    from spine as s
    left join pivoted as p
        on p.rate_date = s.rate_date
    left join lateral (
        select policy.obs_value
        from policy
        where policy.obs_date <= s.rate_date
        order by policy.obs_date desc
        limit 1
    ) as pr on true

)

select
    *,
    -- 10y minus 2y, in basis points (1 percentage point = 100 bps)
    round((yield_10y_pct - yield_2y_pct) * 100, 1) as spread_2s10s_bps,
    -- Inverted curve: short yields above long yields, a classic recession signal
    (yield_10y_pct - yield_2y_pct) < 0              as is_curve_inverted
from joined
order by rate_date
