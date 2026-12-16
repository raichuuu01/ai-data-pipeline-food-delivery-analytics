WITH batch_reviews AS (

    SELECT
        review_id,
        order_id,
        user_id,
        restaurant_id::STRING AS restaurant_id,
        rating,
        comment,
        review_date,
        0 AS event_version,
        1 AS source_priority

    FROM {{ source('raw', 'reviews') }}

),

streaming_reviews AS (

    SELECT
        review_id,
        order_id,
        user_id,
        restaurant_id::STRING AS restaurant_id,
        rating,
        comment,
        review_date,
        event_version,
        2 AS source_priority

    FROM {{ ref('stg_stream_reviews') }}

),

combined AS (

    SELECT * FROM batch_reviews

    UNION ALL

    SELECT * FROM streaming_reviews

),

deduplicated AS (

    SELECT *
    FROM combined

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY review_id
        ORDER BY event_version DESC,
                 source_priority DESC,
                 review_date DESC
    ) = 1

)

SELECT
    r.review_id,
    r.event_version,
    r.order_id,
    r.user_id::NUMBER AS customer_id,
    r.restaurant_id::STRING AS restaurant_id,
    r.rating::NUMBER AS rating,
    r.comment::STRING AS comment,
    r.review_date::DATE AS review_date,
    res.city AS city

FROM deduplicated r

LEFT JOIN {{ ref('stg_restaurants') }} res
    ON r.restaurant_id = res.restaurant_id::STRING

WHERE r.comment IS NOT NULL