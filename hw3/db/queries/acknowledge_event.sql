UPDATE generated_events
SET acknowledged = true
WHERE event_id = $1;
