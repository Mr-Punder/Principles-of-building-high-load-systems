//go:build integration

package db

import _ "embed"

//go:embed testqueries/invalid_metadata_count.sql
var InvalidMetadataCount string

//go:embed testqueries/processed_event_count.sql
var ProcessedEventCount string

//go:embed testqueries/duplicate_count.sql
var DuplicateCount string

//go:embed testqueries/producer_event_counts.sql
var ProducerEventCounts string

//go:embed testqueries/pending_event_count.sql
var PendingEventCount string

//go:embed testqueries/generated_event_count.sql
var GeneratedEventCount string

//go:embed testqueries/generated_events.sql
var GeneratedEvents string

//go:embed testqueries/create_schema.sql
var CreateSchema string

//go:embed testqueries/drop_schema.sql
var DropSchema string

//go:embed init.sql
var Schema string
