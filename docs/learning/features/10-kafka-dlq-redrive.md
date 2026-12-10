# Feature 10 — Kafka DLQ inspection and controlled redrive

**Status:** implemented; unit tests pass; real-broker redrive verification remains open.

## Business problem

The consumer retries aggregation failures and quarantines a record after the retry budget. This lets a Kafka partition make progress, but valid telemetry can still be stranded during a short aggregator outage. Operators need to identify one record and retry it without changing its business identity or silently double-counting distance.

## What the code does

1. The DLQ publisher preserves the original Kafka key and payload bytes. It signs the source topic, partition, offset and timestamp with HMAC-SHA256, also binding the key and payload hashes.
2. `scripts/dlq_redrive` takes an exact DLQ partition and offset. Its default is preview-only and prints source coordinates and a payload hash, not GPS values.
3. Execute mode accepts only a record whose error header identifies an exhausted aggregation failure. Malformed JSON and calculation errors are rejected because they require repair and an explicit ordering policy.
4. Execute mode writes a `started` JSONL record, publishes the original key/value and signed metadata to a separate redrive topic, then writes `published`. It requires an operator ID, audit file, signing key and explicit assertion that PostgreSQL idempotency is enabled.
5. The calculator accepts signed source metadata only on the configured redrive topic. It verifies HMAC before calculation, restores the original event ID and timestamp, and sends the same idempotent aggregate event.

Relevant code: `internal/kafkaredrive/metadata.go`, `distance_calculator/dead_letter.go`, `distance_calculator/consumer.go`, and `scripts/dlq_redrive/main.go`. The design record is [ADR-025](../../architecture/decisions/ADR-025-signed-dlq-redrive.md).

## Engineering decisions to explain

- **Why a separate topic?** It isolates operator replays and gives consumers an explicit trust boundary. Sending back to the original topic would mint new Kafka coordinates and hence a different event ID.
- **Why sign the key and payload too?** Signed coordinates alone could be copied onto a different event. Binding all three protects the identity-to-bytes relationship, assuming the shared signing key is protected.
- **Why replay only aggregation failures?** For these events, calculator processing has already produced a stable inbox result and PostgreSQL event IDs make aggregate retries safe. Invalid payloads or failed calculations need correction; replaying them blindly could advance or corrupt a vehicle baseline.
- **Why does PostgreSQL matter?** The replay relies on the same `(tenant,event_id)` aggregate ledger and processed-telemetry inbox. Volatile in-memory mode cannot provide restart-safe idempotency.
- **Why not claim exactly once?** The audit-file write, Kafka publish, gRPC result, PostgreSQL transaction and Kafka offset are not one atomic transaction. An ambiguous result can cause another publish or processing attempt.

## Known gaps

The operator name is environment-supplied, the audit is a local file, and the confirmation flag is an assertion. Audit append and Kafka publication are not atomic. The code has no central authorization, key rotation, duplicate-redrive coordinator, or replay outcome reconciliation. The signed flow still needs an end-to-end real-Kafka test. Treat this as a portfolio recovery prototype, not a production admin plane.

## Interview practice assignment

Do this without changing production code first. Write a one-page incident note and inspect/run the tagged integration in `distance_calculator/consumer_integration_test.go`. The signed consumer replay scenario now exists; your job is to run it against a real broker, decide whether the aggregate event ID/timestamp assertions are sufficient, and extend it to verify the PostgreSQL ledger contributes once.

### Theory questions

1. Draw the failure windows from source offset read through DLQ acknowledgment, redrive publication, aggregate write and redrive offset commit. For each window, identify what repeats after a crash.
2. Why is HMAC used instead of an unkeyed hash? What does it authenticate, and what does it fail to protect when the broker or signing key is compromised?
3. Explain why source event ID uses the original topic/partition/offset. What would break if redrive topic coordinates became the event ID?
4. Which PostgreSQL uniqueness constraint prevents duplicate invoice contribution? What happens if the same event ID arrives with different tenant, OBU, timestamp or value?
5. Why is replay restricted to aggregation failures? Propose a safe repair path for malformed JSON and discuss event ordering against later OBU telemetry.
6. The audit says `started` but has no `published` record. Describe how to reconcile the outcome without losing or double-counting the event.

### Coding task

Extend the Kafka integration test to prove the complete recovery behavior:

1. Creates temporary input, DLQ and redrive topics with matching partition counts.
2. Produces one valid telemetry record, forces the aggregate RPC to fail for the bounded retry count, and verifies the DLQ copy retains raw bytes/key and signed source coordinates.
3. Replays that exact DLQ record through the operator workflow or a testable exported helper.
4. Starts/continues the calculator on the redrive topic and verifies the aggregate receives the original event ID and timestamp.
5. Simulates duplicate replay and confirms the PostgreSQL aggregate ledger contributes once.
6. Cleans up topics and services even when an assertion fails.

Run focused tests, `go test -race`, and the tagged Kafka integration. Record whether each ran, broker version/configuration, and any unavailable dependencies. Do not fabricate a pass when Kafka or PostgreSQL is unavailable.

### Review checklist

- Can malformed or unsigned records enter the redrive topic and be processed?
- Are duplicate security headers rejected?
- Does the code preserve original identity after a redrive fails again?
- Could an operator audit record contain secrets or GPS payloads?
- What is the retry policy if publish succeeds but delivery confirmation is lost?
- Which metric and alert would tell the on-call engineer that the DLQ is growing?
