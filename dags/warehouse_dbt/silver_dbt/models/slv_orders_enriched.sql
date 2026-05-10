{{
    config(
        materialized='incremental',
        unique_key='order_id',
        incremental_strategy='merge',
        on_schema_change='append_new_columns'
    )
}}

{#   PURPOSE:
        order enriched --> Joins all order-related
        silver staging models into a single wide table, one row
        per order. Derives delivery performance metrics and
        pre-aggregates order item.

        This model is NOT a mart — it does not aggregate to business
        KPIs. It serves as the foundation for all downstream mart
        models so they dont each repeat the same complex join logic.
#}

with orders as (
    select
        order_id,
        customer_id,
        order_status,
        order_purchase_timestamp,
        order_approved_at,
        order_delivered_carrier_date,
        order_delivered_customer_date,
        order_estimated_delivery_date,
        updated_at
    from {{ ref('slv_orders') }}

    {% if is_incremental() %}
        where updated_at > (select max(updated_at) from {{ this }})
    {% endif %}
)

,customers as (
    select
        customer_id,
        customer_unique_id,
        customer_zip_code_prefix,
        customer_city,
        customer_state
    from {{ ref('slv_customers') }}
)

,order_items_agg as (
    select
        order_id,
        count(order_item_id) as total_items,
        round(sum(price), 2) as total_price,
        round(sum(freight_value), 2) as total_freight_value,
        round(sum(price + freight_value), 2) as total_order_value,
        min(seller_id) as primary_seller_id,
        min(shipping_limit_date) as earliest_shipping_limit_date

    from {{ ref('slv_order_items') }}
    group by order_id
)

, order_reviews as (
    select
        order_id,
        review_id,
        review_score,
        is_low_score,
        review_comment_title,
        review_comment_message,
        review_creation_date,
        review_answer_timestamp
    from {{ ref('slv_order_reviews') }}
)

select
    o.order_id,
    o.order_status,

    (
        o.order_status = 'delivered'
        and o.order_delivered_customer_date is not null
    )                                               as is_delivered,

    o.order_purchase_timestamp,
    o.order_approved_at,
    o.order_delivered_carrier_date,
    o.order_delivered_customer_date,
    o.order_estimated_delivery_date,

    c.customer_id,
    c.customer_unique_id,
    c.customer_zip_code_prefix,
    c.customer_city,
    c.customer_state,

    oi.total_items,
    oi.total_price,
    oi.total_freight_value,
    oi.total_order_value,
    oi.primary_seller_id,
    oi.earliest_shipping_limit_date,

    r.review_id,
    r.review_score,
    r.is_low_score,
    r.review_comment_title,
    r.review_comment_message,
    r.review_creation_date,
    r.review_answer_timestamp,

    case
        when o.order_delivered_customer_date is not null
             and o.order_estimated_delivery_date is not null
        then date_part(
                'day',
                o.order_delivered_customer_date::timestamp
                - o.order_estimated_delivery_date::timestamp
             )
        else null
    end as delivery_delay_days,

    case
        when o.order_delivered_customer_date is not null
             and o.order_estimated_delivery_date is not null
        then o.order_delivered_customer_date::timestamp
             > o.order_estimated_delivery_date::timestamp
        else false
    end  as is_late_delivery,

    --audit
    {{ dbt_date.now() }} as created_at,
    {{ dbt_date.now() }} as updated_at

from orders o
left join customers c on o.customer_id = c.customer_id
left join order_items_agg oi on o.order_id = oi.order_id
left join order_reviews r on o.order_id = r.order_id

-- order_id must always be present
where o.order_id is not null