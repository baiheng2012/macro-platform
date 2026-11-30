-- Monthly CPI index and year-over-year inflation.
-- Year-over-year compares each month with the same month one year earlier via a
-- self join on the date, which stays correct even if a month is missing
-- (a lag(12) window function would silently compare the wrong months).
with cpi as (

    select
        date_trunc('month', obs_date)::date as month_start,
        obs_value                           as cpi_index
    from {{ ref('stg_statcan_observations') }}
    where series_id = 'CPI_ALL_ITEMS'

)

select
    c.month_start,
    c.cpi_index,
    round((c.cpi_index / prev.cpi_index - 1) * 100, 2) as cpi_yoy_pct
from cpi as c
left join cpi as prev
    on prev.month_start = (c.month_start - interval '12 months')::date
order by c.month_start
