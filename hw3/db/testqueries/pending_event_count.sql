SELECT count(*)
FROM generated_events
WHERE producer_id = $1 AND NOT acknowledged;
