-- depends_on: {{ ref('stg_pending_changes') }}
{{ config(
    materialized='incremental',
    unique_key='order_id',
    incremental_strategy='merge',
    on_schema_change='append_new_columns'
) }}

WITH current_orders AS (

    SELECT
        order_id,
        event_version,
        order_timestamp,
        order_date,
        customer_id,
        restaurant_id,
        city,
        cuisine,
        payment_method,
        order_status,
        is_delivered,
        items_count,
        sales_qty,
        subtotal,
        discount,
        delivery_fee,
        gst,
        sales_amount,
        customer_rating,
        delivery_time_min

    FROM {{ ref('stg_orders') }}

    {% if is_incremental() and var('streaming_only', false) %}

    WHERE order_id IN (

        SELECT business_id
        FROM {{ ref('stg_pending_changes') }}
        WHERE dataset = 'orders'

    )

    {% endif %}

)

SELECT s.*
FROM current_orders s

{% if is_incremental() %}

LEFT JOIN {{ this }} t
    ON s.order_id = t.order_id

WHERE t.order_id IS NULL

   OR (

       s.event_version >= COALESCE(t.event_version, 0)

       AND (

           s.event_version IS DISTINCT FROM t.event_version
           OR s.order_timestamp IS DISTINCT FROM t.order_timestamp
           OR s.order_date IS DISTINCT FROM t.order_date
           OR s.customer_id IS DISTINCT FROM t.customer_id
           OR s.restaurant_id IS DISTINCT FROM t.restaurant_id
           OR s.city IS DISTINCT FROM t.city
           OR s.cuisine IS DISTINCT FROM t.cuisine
           OR s.payment_method IS DISTINCT FROM t.payment_method
           OR s.order_status IS DISTINCT FROM t.order_status
           OR s.is_delivered IS DISTINCT FROM t.is_delivered
           OR s.items_count IS DISTINCT FROM t.items_count
           OR s.sales_qty IS DISTINCT FROM t.sales_qty
           OR s.subtotal IS DISTINCT FROM t.subtotal
           OR s.discount IS DISTINCT FROM t.discount
           OR s.delivery_fee IS DISTINCT FROM t.delivery_fee
           OR s.gst IS DISTINCT FROM t.gst
           OR s.sales_amount IS DISTINCT FROM t.sales_amount
           OR s.customer_rating IS DISTINCT FROM t.customer_rating
           OR s.delivery_time_min IS DISTINCT FROM t.delivery_time_min

       )

   )

{% endif %}