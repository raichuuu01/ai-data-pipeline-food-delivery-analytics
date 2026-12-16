WITH raw_events AS (

    SELECT
        RECORD_CONTENT AS event,
        RECORD_METADATA:offset::NUMBER AS kafka_offset,
        COALESCE(
            RECORD_CONTENT:event_version::NUMBER, 0
        ) AS event_version

    FROM {{ source('streaming', 'stream_order_items') }}

),

deduplicated AS (

    SELECT *
    FROM raw_events
    WHERE event:event_id::STRING IS NOT NULL
      AND event:data:order_item_id IS NOT NULL

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY event:data:order_item_id::NUMBER
        ORDER BY event_version DESC, kafka_offset DESC
    ) = 1

)

SELECT
    event:event_id::STRING AS event_id,
    event_version,
    event:event_time::TIMESTAMP_NTZ AS event_time,
    event:data:order_item_id::NUMBER AS order_item_id,
    event:data:order_id::NUMBER AS order_id,
    event:data:r_id::NUMBER AS r_id,
    event:data:f_id::STRING AS f_id,
    event:data:price::NUMBER(18,2) AS price,
    event:data:quantity::NUMBER AS quantity,
    event:data:line_amount::NUMBER(18,2) AS line_amount

FROM deduplicated