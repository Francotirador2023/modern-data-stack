WITH source AS (
    SELECT * FROM raw.crypto_prices
)

SELECT
    id,
    coin_id,
    price_usd,
    last_updated_at,
    loaded_at
FROM source
