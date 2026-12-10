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

The personal interview and coding exercise for this feature is kept in a local ignored file so it does not appear in the public repository.
