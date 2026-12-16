WITH batch_items AS (

    SELECT
        order_item_id,
        order_id,
        r_id,
        f_id,
        price,
        quantity,
        line_amount,
        0 AS event_version,
        1 AS source_priority

    FROM {{ source('raw', 'order_items') }}

),

streaming_items AS (

    SELECT
        order_item_id,
        order_id,
        r_id,
        f_id,
        price,
        quantity,
        line_amount,
        event_version,
        2 AS source_priority

    FROM {{ ref('stg_stream_order_items') }}

),

combined AS (

    SELECT * FROM batch_items

    UNION ALL

    SELECT * FROM streaming_items

),

deduplicated AS (

    SELECT *
    FROM combined

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY order_item_id
        ORDER BY event_version DESC,
                 source_priority DESC
    ) = 1

)

SELECT
    order_item_id,
    event_version,
    order_id,
    r_id AS restaurant_id,
    f_id,
    price::DECIMAL(10,2) AS price,
    quantity::NUMBER AS quantity,
    line_amount::DECIMAL(10,2) AS line_amount

FROM deduplicated