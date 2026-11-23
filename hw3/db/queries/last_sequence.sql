SELECT coalesce(max(seq), 0)
FROM generated_events
WHERE user_id = $1;
