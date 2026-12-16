WITH batch_orders AS (

    SELECT
        order_id, order_timestamp, order_date,
        user_id, r_id, restaurant_city,
        cuisine, items_count, sales_qty,
        subtotal, discount, delivery_fee,
        gst, sales_amount, currency,
        payment_method, order_status,
        customer_rating, delivery_time_min,
        0 AS event_version,
        1 AS source_priority

    FROM {{ source('raw', 'orders') }}

),

streaming_orders AS (

    SELECT
        order_id, order_timestamp, order_date,
        user_id, r_id, restaurant_city,
        cuisine, items_count, sales_qty,
        subtotal, discount, delivery_fee,
        gst, sales_amount, currency,
        payment_method, order_status,
        customer_rating, delivery_time_min,
        event_version,
        2 AS source_priority

    FROM {{ ref('stg_stream_orders') }}

),

combined AS (

    SELECT * FROM batch_orders

    UNION ALL

    SELECT * FROM streaming_orders

),

deduplicated AS (

    SELECT *
    FROM combined

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY order_id
        ORDER BY event_version DESC,
                 source_priority DESC,
                 order_timestamp DESC
    ) = 1

)

SELECT
    order_id,
    event_version,
    order_timestamp,
    order_date,
    user_id AS customer_id,
    r_id AS restaurant_id,

    TRIM(COALESCE(
        REGEXP_SUBSTR(restaurant_city, '[^,]+$'),
        restaurant_city
    )) AS city,

    cuisine,
    items_count,
    sales_qty,
    subtotal,
    discount,
    delivery_fee,
    gst,
    sales_amount,
    currency,
    payment_method,
    order_status,
    (order_status = 'Delivered') AS is_delivered,
    customer_rating,
    delivery_time_min

FROM deduplicated