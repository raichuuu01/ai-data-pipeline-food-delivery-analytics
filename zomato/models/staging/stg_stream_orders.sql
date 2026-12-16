WITH raw_events AS (

    SELECT
        RECORD_CONTENT AS event,
        RECORD_METADATA:offset::NUMBER AS kafka_offset,
        COALESCE(
            RECORD_CONTENT:event_version::NUMBER, 0
        ) AS event_version

    FROM {{ source('streaming', 'stream_orders') }}

),

deduplicated AS (

    SELECT *
    FROM raw_events
    WHERE event:event_id IS NOT NULL
      AND event:data:order_id IS NOT NULL

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY event:data:order_id::NUMBER
        ORDER BY event_version DESC, kafka_offset DESC
    ) = 1

)

SELECT
    event:event_id::STRING AS event_id,
    event_version,
    event:event_time::TIMESTAMP_NTZ AS event_time,
    event:data:order_id::NUMBER AS order_id,
    event:data:order_timestamp::TIMESTAMP_NTZ AS order_timestamp,
    event:data:order_date::DATE AS order_date,
    event:data:user_id::NUMBER AS user_id,
    event:data:r_id::NUMBER AS r_id,
    event:data:restaurant_city::STRING AS restaurant_city,
    event:data:cuisine::STRING AS cuisine,
    event:data:items_count::NUMBER AS items_count,
    event:data:sales_qty::NUMBER AS sales_qty,
    event:data:subtotal::NUMBER(18,2) AS subtotal,
    event:data:discount::NUMBER(18,2) AS discount,
    event:data:delivery_fee::NUMBER(18,2) AS delivery_fee,
    event:data:gst::NUMBER(18,2) AS gst,
    event:data:sales_amount::NUMBER(18,2) AS sales_amount,
    event:data:currency::STRING AS currency,
    event:data:payment_method::STRING AS payment_method,
    event:data:order_status::STRING AS order_status,
    event:data:customer_rating::FLOAT AS customer_rating,
    event:data:delivery_time_min::NUMBER AS delivery_time_min

FROM deduplicated