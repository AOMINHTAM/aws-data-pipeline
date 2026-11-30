{{
    config(
        materialized='table',
        dist='all',
        sort='date_day'
    )
}}

with digits as (
    select 0 as d
    union all
    select 1 as d
    union all
    select 2 as d
    union all
    select 3 as d
    union all
    select 4 as d
    union all
    select 5 as d
    union all
    select 6 as d
    union all
    select 7 as d
    union all
    select 8 as d
    union all
    select 9 as d
),

day_offsets as (
    select (d0.d + d1.d * 10 + d2.d * 100 + d3.d * 1000) as offset_days
    from digits d0
    cross join digits d1
    cross join digits d2
    cross join digits d3
    where (d0.d + d1.d * 10 + d2.d * 100 + d3.d * 1000) < 1827
)

select cast({{ cross_db_dateadd_days('offset_days', "cast('2016-01-01' as date)") }} as date) as date_day
from day_offsets
order by date_day
