WITH raw_events AS (

    SELECT
        RECORD_CONTENT AS event,
        RECORD_METADATA:offset::NUMBER AS kafka_offset,
        COALESCE(
            RECORD_CONTENT:event_version::NUMBER, 0
        ) AS event_version

    FROM {{ source('streaming', 'stream_reviews') }}

),

deduplicated AS (

    SELECT *
    FROM raw_events
    WHERE event:event_id::STRING IS NOT NULL
      AND event:data:review_id IS NOT NULL

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY event:data:review_id::NUMBER
        ORDER BY event_version DESC, kafka_offset DESC
    ) = 1

)

SELECT
    event:event_id::STRING AS event_id,
    event_version,
    event:event_time::TIMESTAMP_NTZ AS event_time,
    event:data:review_id::NUMBER AS review_id,
    event:data:order_id::NUMBER AS order_id,
    event:data:user_id::NUMBER AS user_id,
    event:data:restaurant_id::NUMBER AS restaurant_id,
    event:data:rating::FLOAT AS rating,
    event:data:comment::STRING AS comment,
    event:data:review_date::DATE AS review_date

FROM deduplicated