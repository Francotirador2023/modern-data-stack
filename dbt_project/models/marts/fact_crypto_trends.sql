WITH staging AS (
    SELECT * FROM {{ ref('stg_crypto_prices') }}
)

SELECT
    coin_id,
    DATE_TRUNC('hour', last_updated_at) as price_hour,
    AVG(price_usd) as avg_price,
    MAX(price_usd) as max_price,
    MIN(price_usd) as min_price,
    COUNT(*) as record_count
FROM staging
GROUP BY 1, 2
ORDER BY 2 DESC
