# ADR-030: Bound retries for transient Kafka topic metadata errors

**Status:** Accepted  
**Date:** 2026-12-11

## Context and problem

The calculator subscribes to the telemetry and redrive topics at startup. During local real-broker integration, librdkafka sometimes returned `ErrUnknownTopicOrPart` briefly after the admin API created a topic. The consumer treated every non-timeout read error as fatal and exited before Kafka metadata converged. A permanent topic-name/configuration error must still fail rather than poll forever.

## Requirements and constraints

- Preserve the source offset until a record is actually processed or quarantined.
- Absorb short broker metadata propagation delays.
- Bound retries and honor process cancellation.
- Do not retry unrelated broker errors or application failures.
- Keep the normal message-processing path unchanged.

## Alternatives considered

1. **Require a fixed startup sleep.** Simple, but arbitrary and does not recover if metadata takes longer.
2. **Retry forever.** Avoids startup exits but hides permanent configuration errors and can loop indefinitely.
3. **Retry only `ErrUnknownTopicOrPart` with a fixed bound.** Chosen because it addresses the observed transient and still fails clearly after a finite window.
4. **Provision all topics through application startup.** This couples service startup to topic-admin privileges and is deferred; operators provision topics explicitly.

## Decision

`kafkaConsumer.run` retries `ErrUnknownTopicOrPart` up to 20 times with a 250 ms context-aware delay. The retry counter resets after a successful message read. Other errors stop the consumer immediately. Cancellation during the delay exits cleanly.

## Consequences and trade-offs

- Transient metadata delays can recover without a restart.
- A permanently missing topic adds at most five seconds before the service exits with the broker error.
- One warning is logged per retry attempt; topic/partition configuration must still be monitored.
- There is no per-topic startup readiness API yet; the integration fixture separately waits for topic metadata.
- This does not change Kafka delivery semantics or make PostgreSQL and Kafka transactional.

## Security and operations

The change does not expand credentials, topic privileges or accepted message data. Retry count and delay are constants, so an unknown-topic failure cannot create an unbounded hot loop. Provision input, redrive and DLQ topics before starting production consumers. Keep broker ACLs and network access restricted.

## Testing

- RED: `TestKafkaConsumerRetriesWhileTopicMetadataPropagates` failed against the prior implementation with `read Kafka message: topic metadata is propagating`.
- GREEN: the focused unit test passed after retry handling was added.
- Integration: `make integration-kafka` passed against local Kafka 4.0.0, including keyed producer delivery, consumer/gRPC processing, signed redrive and DLQ publication.
- No throughput/load test was run for this change; it does not add work to successful message reads.

## Reconsider when

Replace the fixed retry window with an explicit readiness/health contract if topic provisioning becomes automated or broker behavior requires configurable backoff.
