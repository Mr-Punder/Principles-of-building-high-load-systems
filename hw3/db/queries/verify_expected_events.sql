SELECT event_id::text, user_id, seq,
       coalesce((body->'payload'->>'poison')::boolean, false)
FROM generated_events;
