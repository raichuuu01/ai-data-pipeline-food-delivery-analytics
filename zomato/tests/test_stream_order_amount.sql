SELECT *
FROM {{ ref('stg_stream_orders') }}
WHERE sales_amount < 0