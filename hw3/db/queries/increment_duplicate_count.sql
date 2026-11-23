INSERT INTO duplicate_counts (consumer_id, total)
VALUES ($1, 1)
ON CONFLICT (consumer_id)
DO UPDATE SET total = duplicate_counts.total + 1;
