# Feature 15: Bounded Kafka topic metadata retry

## Business problem

The telemetry processor must not crash during a short broker metadata delay after topic creation. A crash loses availability and can delay accepted telemetry. At the same time, retrying a misspelled topic forever would hide a configuration defect.

## How it works

`distance_calculator/consumer.go` handles only `kafka.ErrUnknownTopicOrPart` as transient. It waits 250 ms, up to 20 times, and checks `context.Context` during each wait. A successful read resets the counter. Other broker errors still stop the process. The maximum metadata wait is five seconds.

## TDD and verification

- RED: against the prior consumer, `TestKafkaConsumerRetriesWhileTopicMetadataPropagates` failed with `read Kafka message: topic metadata is propagating` (the expected behavior gap).
- GREEN: the focused test passed after bounded retry handling was implemented.
- Broker integration: `FLEETTOLL_REDRIVE_KEY=<local test key> make integration-kafka` passed against local Kafka 4.0.0. It exercised keyed producer delivery, real consumer-to-gRPC handling, signed replay identity restoration and malformed-record DLQ publication.
- The integration fixture now captures the input timestamp supplied to Kafka because the producer delivery report marks its timestamp unavailable. It waits for topic metadata and the consumer group's source offset before canceling the consumer, avoiding races in the test itself.
- `go test ./...`, `go test -race ./...` and `go vet ./...` passed on the surrounding toll checkpoint before this focused consumer change; rerun the full gates for the next release checkpoint.

## Security and performance review

| ID | Test/attack | Result | Severity | Evidence and remediation |
|---|---|---|---|---|
| KAFKA-AVAIL-01 | Missing or delayed subscribed topic returns unknown-topic errors | Fixed for transient propagation; after 20 retries the consumer exits | Low residual | Focused unit test covers recovery; real-broker tests passed. Retry is bounded and context-cancelable. Permanent topic provisioning errors still require operator correction. |
| KAFKA-AVAIL-02 | Repeated broker response creates a tight retry loop | Not reproduced after fix | Informational | Every retry sleeps 250 ms, capped at 20 attempts. |
| KAFKA-AVAIL-03 | Shutdown during retry delay | Covered by context-aware select in code; no dedicated signal integration test yet | Low residual | Process cancellation exits without consuming or committing a record. |

No load test was run for this narrow error-path change. The healthy record path has no added retry delay. Do not describe the broker suite as an outage recovery or sustained-capacity test.

## Interview explanation

“Kafka can briefly return unknown-topic errors while topic metadata propagates. I retry only that broker error with a short, finite, cancelable backoff. The bound preserves fast failure for a permanent configuration mistake and avoids an infinite startup loop. The normal processing and offset-commit path stays unchanged.”

## Questions to check understanding

1. Why is `ErrUnknownTopicOrPart` different from a poll timeout? A timeout means no event arrived in the polling window; unknown topic indicates a broker metadata/configuration condition.
2. Why is the retry bounded? To distinguish transient propagation from a permanent topic/configuration failure and avoid indefinite retries.
3. Why check context during backoff? Shutdown should not wait the full retry window and should not leave a service stuck during termination.

## Practical exercise

Change the retry delay to exponential backoff with jitter. Add deterministic tests using an injectable clock/random source, then compare startup behavior under a burst of parallel consumer launches.
