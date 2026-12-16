{{ config(materialized='view') }}

SELECT DISTINCT
    dataset,
    business_id,
    order_id

FROM {{ source('change_tracking', 'change_queue') }}

WHERE processed_at IS NULL