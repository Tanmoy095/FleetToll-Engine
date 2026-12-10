# ADR-025: Signed dead-letter inspection and controlled redrive

**Status:** Implemented; unit-tested; real-broker verification pending
**Date:** 2026-12-10

## Context

The consumer quarantines a failed record and commits its source offset after the DLQ broker confirms delivery. Operators need to inspect an exact DLQ record and recover a transient aggregation failure. Publishing the record as a fresh source event would generate a new topic/partition/offset event ID and risk counting the same distance twice. Replaying malformed telemetry automatically is also unsafe because no payload repair or event-time ordering policy exists.

## Decision

- Sign original source topic, partition, offset and Kafka timestamp with HMAC-SHA256. The signature also binds the Kafka key and exact payload bytes. The shared key must have at least 32 bytes.
- Preserve signed provenance when an already replayed event is quarantined again.
- Use a separate redrive topic. The consumer only trusts signed provenance on this configured topic, verifies it before calling the calculator, and restores the original event ID and timestamp.
- Provide `scripts/dlq_redrive` as a preview-first CLI. Select records by exact DLQ partition and offset. Preview displays source coordinates and payload hash, not GPS data.
- Execute mode accepts only records whose quarantine cause is exhausted aggregation failure. It requires an explicit operator confirmation that PostgreSQL-backed idempotency is enabled and an append-only JSONL audit path. It copies the record to the redrive topic and appends the operator and selected DLQ coordinates.
- Keep malformed JSON, calculation failures and other failure classes in quarantine until a repair and ordering policy is designed.

## Alternatives

1. Replay into the original telemetry topic. Rejected because it changes the Kafka coordinates used for event identity and can reorder a vehicle's history.
2. Blindly replay every DLQ record. Rejected because malformed/corrected values and calculation failures need domain review and can affect vehicle baselines.
3. Add an HTTP admin endpoint. Deferred because a local operator CLI is smaller and avoids exposing a new network surface while identity/audit infrastructure is still prototype-grade.

## Guarantees and limits

The signature detects accidental or unauthorized edits to the bound provenance/key/value by parties that do not possess the shared key. It does not authenticate Kafka clients, protect the broker, or prevent a key holder from forging records. Replay safety relies on PostgreSQL event idempotency; the CLI flag is an operator assertion, not an automated proof. Publishing and local file audit are not atomic: a crash can leave a `started` entry without a known publish result, or a successful publish followed by a failed completion append. Retrying such an operation can publish duplicates; aggregate event idempotency is expected to prevent duplicate distance contribution. The local audit file can be modified by a host administrator and has no central retention or access control.

This workflow is not a production control plane. Production hardening needs authenticated operator identity and authorization, durable central audit, duplicate-redrive coordination, publish outcome reconciliation, key rotation, Kafka ACL/TLS, retention policies and real-broker failure-window tests.

## Verification

Unit tests cover HMAC round-trip, key/payload/source tampering, malformed source, exact DLQ coordinate selection, aggregation-only eligibility and restoration of source event ID/timestamp in the consumer. `TestKafkaConsumerProcessesRealTelemetryIntoAggregator` now also publishes a signed replay on the real redrive topic and checks aggregate event ID/timestamp. It compiles but needs execution against a real broker. Sandbox loopback restrictions can prevent consumer tests from opening their HTTP test listener.
