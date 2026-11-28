SELECT count(*), count(*) FILTER (WHERE NOT acknowledged)
FROM generated_events
WHERE producer_id = $1;
