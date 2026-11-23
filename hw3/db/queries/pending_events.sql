SELECT body
FROM generated_events
WHERE producer_id = $1 AND NOT acknowledged
ORDER BY user_id, seq;
