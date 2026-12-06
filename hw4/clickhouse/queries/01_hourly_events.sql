SELECT
    toStartOfHour(event_time) AS hour,
    event_type,
    count() AS events
FROM hw4.events
GROUP BY hour, event_type
ORDER BY hour, event_type;
