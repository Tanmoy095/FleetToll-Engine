# ADR-024: Bounded Kafka retries and dead-letter quarantine

- **Status:** Accepted for the local prototype; real-broker verification pending
- **Date:** 2026-12-10

## Context and problem

The consumer previously stopped without committing any record that failed decoding, calculation or aggregation. This avoided silently dropping data, but one malformed event could stop its partition indefinitely. Retrying every gRPC failure forever would hold the partition during a prolonged outage. Committing a failed record before preserving it durably would lose potentially billable telemetry.

## Requirements and constraints

- Preserve the original Kafka value and key for investigation and future redrive.
- Retain source topic, partition and offset as stable provenance.
- Retry the aggregation boundary a bounded number of times.
- Never commit a failed source offset unless a durable DLQ delivery result was observed.
- Respect process cancellation while waiting between retries or for DLQ delivery.
- Keep the implementation compatible with the current Confluent Kafka Go client and local single-broker Compose setup.

## Considered alternatives

1. **Fail-stop with no retry or DLQ.** Preserves source data but permits one poison record to block a partition indefinitely.
2. **Commit and log the processing error.** Improves availability but loses the only durable copy after Kafka retention/offset advancement.
3. **Retry forever.** Avoids immediate data movement but can stall one partition without a recovery boundary.
4. **Bounded retry followed by DLQ.** Chosen for this increment; it allows partition progress after durable quarantine while leaving the original payload available for operator recovery.

## Decision

The receiver writes a Kafka timestamp at ingestion. The calculator copies this stable timestamp into `Distance.Unix`; a deterministic positive sentinel is used only when a legacy record has no timestamp. This prevents a restart replay from changing the stored event tuple and triggering a false event-ID conflict. The calculator retries the same aggregation request up to three total attempts, separated by 100 ms and 200 ms context-aware waits. It calculates the event identity and distance once, then reuses that exact request for every retry. Decode, calculation, or exhausted aggregation errors are sent to `KAFKA_DLQ_TOPIC`, defaulting to `obudata.dlq`.

The DLQ publisher uses idempotent producer configuration and `acks=all`, waits for the per-record delivery event, and writes the source key/value unchanged. Kafka headers record source topic, partition, offset and the processing error. The consumer commits the original offset only after receiving successful DLQ delivery confirmation. If DLQ publication fails or times out, the consumer stops and leaves the original event available for redelivery.

## Benefits and trade-offs

- Poison events no longer permanently block the main partition after successful quarantine.
- A transient aggregator failure receives a small bounded retry window.
- The original message is retained without wrapping or changing its schema.
- A successful DLQ write followed by a lost acknowledgment can be repeated after restart. Source coordinates allow future deduplication, but no DLQ deduplicator or redrive process exists.
- Quarantining transient failures after only three attempts can move a valid event to the DLQ during a brief outage. Operators must inspect/replay it manually until a controlled workflow exists.
- The DLQ requires topic provisioning, retention policy, access controls and monitoring. Local Kafka currently has no ACLs or encryption.

## Security implications

The DLQ contains the same telemetry payload, including vehicle identifiers and GPS coordinates, as the source topic. It must inherit equivalent or stricter access controls and retention. Error headers may include identifiers, but no payload is copied into logs. A direct Kafka writer can still forge tenant IDs because broker authentication/ACLs are not configured. This decision does not make the broker secure.

## Operational and testing implications

Provision `KAFKA_DLQ_TOPIC` before starting the consumer and configure retention/permissions for the environment. Unit tests cover same-request retries, malformed-message quarantine, DLQ failure without source commit, and successful quarantine before source commit. A tagged integration test creates temporary source/DLQ topics and checks the real copied payload, key and provenance headers; it has not been executed because the Docker daemon and local broker are unavailable in the current environment.

## Consequences and reconsideration

The main topic advances after quarantine, while failed events remain in a separate stream. The project still lacks operator review, alerting, replay tooling, retention governance and an end-to-end recovery test. Revisit this decision when adding a durable DLQ workflow, retry topics, circuit breaking, error classification or stronger Kafka security.
