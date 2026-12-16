SELECT *
FROM {{ ref('stg_stream_reviews') }}
WHERE rating < 1 OR rating > 5