INSERT INTO processed_events (
    event_id, user_id, seq, consumer_id, topic, partition, kafka_offset
)
VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (event_id) DO NOTHING;
