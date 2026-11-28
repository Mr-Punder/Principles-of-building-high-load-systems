SELECT count(*)
FROM processed_events
WHERE topic <> $1 OR consumer_id = '' OR partition < 0 OR kafka_offset < 0;
