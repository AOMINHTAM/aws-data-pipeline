{{
    config(
        materialized='table',
        dist='all',
        sort=['state', 'seller_id']
    )
}}

with sellers as (
    select * from {{ ref('stg_sellers') }}
),

final as (
    select
        seller_id,
        city,
        state,
        zip_code
    from sellers
)

select * from final
