// Package db embeds SQL so binaries do not depend on files at runtime.
package db

import _ "embed"

//go:embed queries/try_lock_producer.sql
var TryLockProducer string

//go:embed queries/last_sequence.sql
var LastSequence string

//go:embed queries/insert_generated_event.sql
var InsertGeneratedEvent string

//go:embed queries/acknowledge_event.sql
var AcknowledgeEvent string

//go:embed queries/pending_events.sql
var PendingEvents string

//go:embed queries/lock_user.sql
var LockUser string

//go:embed queries/insert_processed_event.sql
var InsertProcessedEvent string

//go:embed queries/increment_duplicate_count.sql
var IncrementDuplicateCount string

//go:embed queries/verify_expected_events.sql
var VerifyExpectedEvents string

//go:embed queries/verify_processed_events.sql
var VerifyProcessedEvents string

//go:embed queries/verify_state.sql
var VerifyState string
