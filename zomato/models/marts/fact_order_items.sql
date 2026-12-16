-- depends_on: {{ ref('stg_pending_changes') }}
{{ config(
    materialized='incremental',
    unique_key='order_item_id',
    incremental_strategy='merge',
    on_schema_change='append_new_columns'
) }}

WITH current_items AS (

    SELECT
        oi.order_item_id,
        oi.event_version,
        o.event_version AS order_event_version,
        oi.order_id,
        oi.restaurant_id,
        oi.f_id,
        o.order_timestamp AS order_ts,
        o.order_date,
        o.city,
        oi.price,
        oi.quantity,
        oi.line_amount

    FROM {{ ref('stg_order_items') }} oi

    INNER JOIN {{ ref('stg_orders') }} o
        USING (order_id)

    {% if is_incremental() and var('streaming_only', false) %}

    WHERE

        oi.order_item_id IN (

            SELECT business_id
            FROM {{ ref('stg_pending_changes') }}
            WHERE dataset = 'order_items'

        )

        OR

        oi.order_id IN (

            SELECT order_id
            FROM {{ ref('stg_pending_changes') }}
            WHERE dataset = 'orders'

        )

    {% endif %}

)

SELECT s.*
FROM current_items s

{% if is_incremental() %}

LEFT JOIN {{ this }} t
    ON s.order_item_id = t.order_item_id

WHERE t.order_item_id IS NULL

   OR (

       s.event_version >= COALESCE(t.event_version, 0)

       AND s.order_event_version >=
           COALESCE(t.order_event_version, 0)

       AND (

           s.event_version IS DISTINCT FROM t.event_version
           OR s.order_event_version IS DISTINCT FROM t.order_event_version
           OR s.order_id IS DISTINCT FROM t.order_id
           OR s.restaurant_id IS DISTINCT FROM t.restaurant_id
           OR s.f_id IS DISTINCT FROM t.f_id
           OR s.order_ts IS DISTINCT FROM t.order_ts
           OR s.order_date IS DISTINCT FROM t.order_date
           OR s.city IS DISTINCT FROM t.city
           OR s.price IS DISTINCT FROM t.price
           OR s.quantity IS DISTINCT FROM t.quantity
           OR s.line_amount IS DISTINCT FROM t.line_amount

       )

   )

{% endif %}