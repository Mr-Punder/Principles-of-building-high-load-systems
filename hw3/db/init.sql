-- The producer journal lets verify detect missing tails, including a user's
-- entire stream, and lets a restarted producer retry the same event_id.
CREATE TABLE generated_events (
    event_id uuid PRIMARY KEY,
    producer_id text NOT NULL,
    user_id text NOT NULL,
    seq bigint NOT NULL CHECK (seq > 0),
    body jsonb NOT NULL,
    acknowledged boolean NOT NULL DEFAULT false,
    UNIQUE (user_id, seq)
);

CREATE TABLE processed_events (
    write_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id uuid NOT NULL UNIQUE,
    user_id text NOT NULL,
    seq bigint NOT NULL,
    consumer_id text NOT NULL,
    topic text NOT NULL,
    partition integer NOT NULL,
    kafka_offset bigint NOT NULL,
    written_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX ON processed_events (user_id, write_id);

CREATE TABLE duplicate_counts (
    consumer_id text PRIMARY KEY,
    total bigint NOT NULL DEFAULT 0
);
