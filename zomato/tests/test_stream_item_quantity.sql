SELECT *
FROM {{ ref('stg_stream_order_items') }}
WHERE quantity <= 0
   OR price < 0
   OR price IS NULL