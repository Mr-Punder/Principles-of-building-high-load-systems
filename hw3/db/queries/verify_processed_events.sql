SELECT event_id::text, user_id, seq
FROM processed_events
ORDER BY write_id;
