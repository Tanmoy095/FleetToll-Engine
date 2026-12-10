# Feature 06: Kafka consumer lifecycle and explicit offset commits

## Business problem

Telemetry must reach trip processing without the consumer silently advancing past a failed aggregator write. If one GPS event is skipped, distance and eventually toll charges can be wrong. This slice makes the Kafka acknowledgment boundary explicit and lets the process stop cleanly.

## HLD

```mermaid
flowchart LR
  K[(Kafka partition)] -->|poll one record| C[Distance consumer]
  C --> V[Validate and calculate]
  V -->|authenticated gRPC request with run context| A[Aggregator gRPC service]
  A -->|2xx| O[Commit record offset]
  A -->|error| S[Stop without commit]
  O --> K
```

The consumer owns Kafka polling and offsets. Calculator and aggregator state is keyed by tenant/OBU or tenant/event. PostgreSQL mode persists calculator inbox/trip state and aggregate distance rows; in-memory mode remains volatile and loses them on restart.

## LLD and Go concepts

- `kafkaMessageReader` is a narrow interface containing only `ReadMessage`, `CommitMessage`, `SubscribeTopics` and `Close`. Production passes `*kafka.Consumer`; unit tests use a small fake. This is dependency injection by composition without mocking the entire Kafka library.
- `NewKafkaConsumer` reads `KAFKA_BROKERS` and `KAFKA_CONSUMER_GROUP`; the executable reads `KAFKA_TOPIC`. Auto-commit is disabled. New groups use `auto.offset.reset=earliest`.
- `Start(ctx)` owns `Close`. `run(ctx)` polls for at most 250 ms before it can observe cancellation, so shutdown latency is bounded by one poll plus current processing time.
- `processMessage` decodes telemetry, calculates distance, and passes the context into `AggregateInvoiceContext`. The generated gRPC client attaches the shared internal service token and propagates cancellation to the RPC.
- `run` commits only after `processMessage` succeeds. A downstream failure or failed commit ends the process with record topic/partition/offset in the error. It does not keep processing later records in the partition.
- `CommitMessage` is synchronous at this decision boundary. A Kafka commit error may still be ambiguous; if aggregation already succeeded, replay can repeat the aggregation.

## Consistency and failure behavior

This is an at-least-once delivery attempt, not an end-to-end exactly-once guarantee. If Kafka delivered a record and gRPC aggregation succeeded but the response was lost, the consumer does not commit and a later run may repeat that business write. The aggregator's event ledger deduplicates the repeated event ID.

There is a second, more fundamental gap in volatile mode: `CalculateDistance` advances its in-memory previous-point state before gRPC succeeds; a process restart loses the map. Explicit offset commits alone cannot repair this. Durable mode addresses this through a transactional PostgreSQL inbox and trip state, then idempotent aggregation. Kafka, PostgreSQL and gRPC still do not share one transaction, so the guarantee is at-least-once with idempotent effects.

The current implementation retries aggregation up to three times with the same calculated event identity. Decode, calculation and exhausted aggregation failures are copied to the configured DLQ with HMAC-signed source coordinates bound to the original key and payload. The source offset is committed only after DLQ broker delivery is confirmed; failure to publish leaves the original uncommitted. The `scripts/dlq_redrive` CLI previews an exact DLQ record by default and only permits automated replay of exhausted aggregation failures. It publishes to a separate redrive topic; the calculator verifies provenance and restores original event ID and timestamp. Malformed payloads require correction and a separate repair workflow.

The receiver writes a Kafka timestamp at ingestion. The calculator uses that stable timestamp for `Distance.Unix`; using `time.Now()` at processing time would alter the event tuple on replay and could trigger a false event-ID conflict. Timestamp-less legacy records get a stable positive sentinel; do not use that fallback as a business event time.

## TDD and verification

RED: added focused tests for commit only after success, no commit after aggregator failure, and stopping after a commit failure. The first run failed to compile because the injectable reader and run-loop seam were absent; this recorded the missing behavior boundary. After adding it, the tests exercised the ordering and error paths.

GREEN (the original HTTP client was later replaced in the Kafka path by authenticated gRPC):

- `GOCACHE=/tmp/fleettoll-go-cache go test ./distance_calculator -run '^TestKafkaConsumer' -count=1` — passed with loopback permission. Covers successful aggregation then commit, no commit on aggregation failure, and a failed commit attempt returning an error.
- `GOCACHE=/tmp/fleettoll-go-cache make integration-kafka` — passed against the local Compose Kafka broker on the earlier revision. This was unavailable on the 2026-11-17 tenant-auth run; rerun after the key/auth change. The tagged consumer test creates a unique topic, sends two real Kafka telemetry records, runs the production consumer against the aggregation client boundary, and checks initial distance `0` and next point about `111.195 km`.

Historical test note: the original HTTP integration attempt failed because the test canceled context before the client consumed the response. The active Kafka path uses gRPC; the earlier fixture correction allowed response and commit completion before shutdown. The 300 ms coordination delay is test synchronization, not a production latency claim.

## Security review

Adversarial unit scenarios cover a failed DLQ write with no source commit, a successful DLQ publish before commit, malformed input quarantine, stable tenant/event identity across retries, signed metadata tampering and rejection of malformed-record redrive. Tagged real-broker tests check actual DLQ values and keys; the new signed redrive path has not run against a broker. The local Kafka broker has no TLS/SASL/ACL. Device credentials are enforced at WebSocket ingestion, but a producer with direct broker access can forge telemetry. DLQ retention/access controls, durable operator authorization/audit and replay outcome tracking remain open. See `docs/security/KAFKA_REVIEW.md`; no external penetration test was performed.

## Performance and concurrency

One record is processed at a time per consumer instance, so partition order is preserved by this serial loop and downstream latency creates backpressure. The 250 ms read timeout bounds idle shutdown responsiveness. No throughput, lag, CPU, heap, goroutine or 1,000-vehicle load measurement was run. Multiple partitions and consumer group members can scale independent partitions, but the current calculator state is process-local; rebalancing an OBU to a different instance can reset its distance baseline.

## Interview explanation

"I disabled auto-commit and commit after either aggregation succeeds or a failed record is confirmed in the DLQ. Aggregation gets three attempts with the same event ID and source timestamp. If DLQ delivery fails, the source offset stays uncommitted. The RPC, DLQ write and offset commit are separate operations, so ambiguous outcomes can repeat work. PostgreSQL inbox/state and aggregate event keys protect database effects in durable mode. The guarantee is at-least-once with idempotent effects, not exactly-once."

Questions to practice:

1. Why can committing after gRPC still produce duplicate billing?
2. What does Kafka commit ordering guarantee within one partition?
3. Which broker delivery evidence must be observed before advancing the source offset after quarantine?
4. Why isn't an idempotent Kafka producer enough to deduplicate downstream gRPC side effects?
5. How does the composite tenant/event key affect inbox idempotency?

## Exercise

Review `scripts/dlq_redrive` and explain the signed metadata format, exact-offset preview, why the tool replays only aggregation failures, how the redrive topic restores the original event ID, and which guarantees still depend on PostgreSQL. Then design the production upgrade: central durable audit, authenticated operator identity, duplicate-redrive detection, outcome reconciliation, and a real-broker test for ambiguous publish acknowledgments.
