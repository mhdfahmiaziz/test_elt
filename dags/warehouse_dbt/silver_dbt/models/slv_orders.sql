{{ 
    config(
        materialized='incremental',
        unique_key = 'order_id'
        )
}}

-- ============================================================
-- CTE: orders
-- Pull raw columns from bronze and apply cleaning rules.
-- No joins — this model is strictly 1:1 with the source table.
-- ============================================================

with orders as ( 
    select 
        order_id,
        customer_id,
        order_status,

        -- deliv flag: TRUE only when order is fully delivered
        (order_status = 'delivered'
            and order_delivered_customer_date is not null) as is_delivered,

        order_purchase_timestamp::timestamp as order_purchase_timestamp,
        order_approved_at::timestamp as order_approved_at,
        order_delivered_carrier_date::timestamp as order_delivered_carrier_date,
        order_delivered_customer_date::timestamp as order_delivered_customer_date,
        order_estimated_delivery_date::timestamp as order_estimated_delivery_date,

        extract(
            day from (
                order_estimated_delivery_date::TIMESTAMP
                - order_purchase_timestamp::TIMESTAMP
            )
        ) as estimated_delivery_days

    from {{ source("brz", "orders") }}

    where order_id is not null

    {% if is_incremental() %}
        and order_purchase_timestamp::TIMESTAMP > (
            select max(order_purchase_timestamp) from {{ this }}
        )
    {% endif %}
)

select  *,
        -- audit
        {{ dbt_date.now() }} as created_at,
        {{ dbt_date.now() }} as updated_at
from orders

   
   
