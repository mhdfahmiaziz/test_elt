{{ 
    config(
        materialized='incremental',
        unique_key = 'order_item_id'
        )
}}

-- ============================================================
-- CTE: order_items
-- Pull raw columns from bronze and apply cleaning rules.
-- No joins — this model is strictly 1:1 with the source table.
-- ============================================================

with order_items as ( 
    select 
        order_id,
        order_item_id,
        product_id,
        seller_id,
        shipping_limit_date::timestamp,
        price,
        freight_value
    from {{ source("brz", "order_items") }}

-- Hard filter: exclude rows with no order_id.
where order_id is not null

    {% if is_incremental() %}
        and order_item_id not in (select order_item_id from {{ this }})
    {% endif %}
)

select  *,
        -- audit
        {{ dbt_date.now() }} as created_at,
        {{ dbt_date.now() }} as updated_at
from order_items
