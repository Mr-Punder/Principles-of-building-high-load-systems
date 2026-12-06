INSERT INTO hw4.events (event_time, event_type, user_id, country, amount)
WITH
    rand(1) % 100 AS bucket,
    1 + toUInt64(rand(2) % 1000) AS price_factor
SELECT
    toDateTime('2025-01-01 00:00:00', 'UTC') + toIntervalSecond(intDiv(number * 90 * 86400, 10000000)) AS event_time,
    multiIf(bucket < 55, 'view', bucket < 80, 'click', bucket < 90, 'add_to_cart',
            bucket < 98, 'purchase', 'refund') AS event_type,
    1 + cityHash64(number) % 100000 AS user_id,
    ['RU', 'KZ', 'AM', 'DE', 'TR', 'BR'][1 + rand(3) % 6] AS country,
    if(event_type IN ('view', 'click'), 0, toDecimal64(price_factor * price_factor, 2) / 100) AS amount
FROM numbers(10000000);
