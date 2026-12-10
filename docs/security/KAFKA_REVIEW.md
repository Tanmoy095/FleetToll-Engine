# Kafka telemetry producer security review

Original review date: 2026-11-15. Status rechecked: 2026-12-11. Scope: receiver producer configuration, keyed record format, consumer retry/quarantine and signed DLQ recovery code, plus local real-broker integration tests. This is not a complete Kafka penetration test; production ACLs, sustained load and broker-outage recovery remain unverified.

## Tested

- Invalid OBU IDs and coordinates are rejected before producer use.
- Real broker integration sent one keyed record to a temporary topic and verified its key and JSON value with a real Kafka consumer.
- Logging middleware excludes OBU IDs and GPS coordinates.

## Findings

### KAFKA-SEC-001 — broker has no authentication or encryption

- Severity: High outside an isolated local development network
- Affected component: Kafka transport and Compose broker.
- Attack: any client with network access to plaintext broker ports can publish spoofed telemetry or read GPS events if topic access is open.
- Evidence: Compose listener uses `PLAINTEXT`; producer config has no SASL/TLS credentials or ACL configuration.
- Reproduction: inspect `docker-compose.yml`; broker exposes ports 9092 and 29092 without auth.
- Root cause: local learning environment is configured for convenience only.
- Fix: pending production profile with TLS/SASL, least-privilege ACLs, secret injection and private network policy.
- Regression test/retest: pending deployment-level security test.
- Remaining risk: complete topic spoofing/observation while this configuration is used beyond local development.

### KAFKA-SEC-002 — broker payload identity remains trusted

- Severity: Medium; high if the broker is reachable by untrusted producers
- Affected component: WebSocket receiver and producer record key.
- Attack: a client claims another positive OBU ID; the forged ID determines the Kafka partition key and downstream vehicle association.
- Evidence: the WebSocket ingress now authenticates device credentials, checks its OBU allowlist and derives tenant ID. Kafka itself has no ACL and will accept records from any network-reachable producer.
- Reproduction: publish directly to the unauthenticated local Kafka topic with a forged tenant/OBU payload.
- Fix: prototype WebSocket authentication and OBU scope checks are implemented. Add Kafka TLS/SASL/ACLs so only the receiver and calculator can access authorized topics.
- Regression test/retest: receiver auth tests pass; direct-broker ACL enforcement remains untested and unimplemented.
- Remaining risk: a direct broker writer can spoof tenant identity or poison a partition.

The producer idempotence setting is not a broker authentication or business deduplication control. Device credentials protect the WebSocket ingress only; they do not protect Kafka from direct broker clients. No external scanner, broker ACL attack test, or producer load test was run. The one-message integration test is functional evidence only.

## Consumer processing assessment

Scope: `distance_calculator/consumer.go`, focused unit tests, and the tagged real-broker-to-loopback-aggregator test. This is a local adversarial review, not an external penetration test.

### KAFKA-SEC-003 — poison event quarantine and broker access

- Severity: Medium (residual recovery/availability risk)
- Affected component: distance-calculator consumer.
- Attack scenario: a writer with Kafka topic access publishes malformed JSON or causes an event to fail aggregation. Without a quarantine path, that record blocks its partition.
- Current mitigation: three aggregation attempts with the same event ID, followed by copying the original key/value and HMAC-signed source coordinates to a configured DLQ. The source offset advances only after the DLQ delivery event succeeds. A preview-first CLI permits only exhausted aggregation failures to replay to a separate topic; the consumer verifies the signature and restores original event identity.
- Regression tests: `TestKafkaConsumerQuarantinesMalformedRecordBeforeCommit`, `TestKafkaConsumerDoesNotCommitWhenDeadLetterPublishFails`, `TestKafkaConsumerRetriesAggregationWithStableEvent`, and `TestKafkaConsumerQuarantinesAfterBoundedAggregationRetries` pass in the focused unit suite.
- Unit tests: `internal/kafkaredrive`, `scripts/dlq_redrive`, and consumer tests cover HMAC/key/payload binding, exact DLQ coordinates, aggregation-only eligibility, restored event ID/timestamp and tampering rejection.
- Real-broker tests: `make integration-kafka` passed against local Kafka 4.0.0 on 2026-12-11. It covers keyed telemetry delivery, consumer-to-gRPC processing, signed redrive identity restoration and malformed-event DLQ payload/key/source headers. It does not simulate broker outage or sustained load.
- Availability regression: the consumer now retries `ErrUnknownTopicOrPart` up to 20 times with a cancelable 250 ms delay. A focused regression test proves a transient error recovers; permanent missing topics still stop after the bounded window. This protects startup from metadata propagation races but is not a broker-outage recovery guarantee.
- Residual risk: CLI identity comes from an environment variable; the local JSONL audit is not tamper-proof, central or atomic with Kafka publication. A lost DLQ acknowledgment can create duplicate quarantine records; replay publication can also be ambiguous. PostgreSQL event idempotency is required but only asserted by the operator flag. Alerting, DLQ retention/access policy and broker ACLs remain open.
- Severity remains Medium until broker ACLs, operational recovery and real-broker tests are in place.

### KAFKA-SEC-004 — ambiguous gRPC outcome and replay safety

- Severity: Medium in PostgreSQL mode; High if financial events are processed in volatile mode
- Affected component: Kafka consumer to authenticated aggregator gRPC boundary.
- Attack/failure scenario: aggregator persists a distance, but the response is lost or the consumer is canceled before observing it. Kafka offset remains uncommitted and replay submits the same distance again.
- Evidence: gRPC result and Kafka offset commit are separate operations. PostgreSQL mode persists tenant-scoped inbox/trip state and a `(tenant_id,event_id)` aggregate ledger; memory mode remains volatile.
- Reproduction: no deterministic fault-injection test yet; the RPC/offset commit window follows from separate systems. A durable tenant/event key makes repeated database writes idempotent.
- Root cause: there is no distributed transaction spanning Kafka and PostgreSQL/gRPC.
- Mitigation: durable tenant-scoped inbox and event ledger make database effects idempotent; replay still remains at-least-once.
- Regression evidence: PostgreSQL integration verifies replay and conflicting event IDs.
- Remaining risk: volatile mode is not restart-safe, and no injected lost-response Kafka integration ran on the 2026-11-17 revision. End-to-end exactly-once is not claimed.

The DLQ contains original GPS telemetry and OBU identifiers. Apply access control and retention at least as strict as the source topic; the local broker currently has neither ACLs nor encryption. Error and provenance headers are retained for investigation, so do not expose the DLQ to untrusted consumers.

The redrive signing secret is a shared key between calculator and operator CLI. Store it outside source control, rotate it deliberately, and restrict access to both DLQ and redrive topics. The current CLI is a local prototype, not an authenticated production control plane; its `-confirm-durable-state` option records operator intent but does not inspect service configuration.
