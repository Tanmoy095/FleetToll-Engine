# PostgreSQL replay-safety security review

**Status rechecked:** 2026-12-10. **Scope:** event identity validation, PostgreSQL query construction, duplicate writes, event-time ordering, trip lifecycle transactions and tenant-scoped trip reads. **Environment:** historical PostgreSQL 15 Compose runs and current isolated PostgreSQL 14.18 Homebrew integration database; automated integration tests only. This is not an external penetration test or a review of the entire application.

## Findings and evidence

| ID | Severity | Finding | Attack / evidence | Remediation and remaining risk |
|---|---|---|---|---|
| FT-DB-01 | High, fixed for this slice | A repeated aggregate could double-count a distance | The pre-fix unit regression submitted one 4.25 km event twice and observed 8.5 km | Event ID unique ledger; real PostgreSQL replay test verifies one 4.25 km contribution |
| FT-DB-02 | High, fixed for this slice | Replay after calculator state advancement could return a different distance | Durable integration test replays the same event through a newly created calculator instance and confirms it returns the first saved distance; following point still measures about 111.195 km | Inbox result and trip baseline commit in one transaction |
| FT-DB-03 | Medium, mitigated | SQL injection-shaped event ID could escape into SQL | Real PostgreSQL integration test inserts `event'); DROP TABLE aggregated_distance_events; --` and verifies the table remains queryable | All values use pgx bound parameters; values are still bounded to 512 bytes |
| FT-DB-04 | Medium, fixed | Reusing an event ID with different vehicle or distance could silently hide data | Unit and PostgreSQL tests reuse an ID with a changed distance | Store rejects mismatch as `ErrEventIDConflict`; the consumer quarantines exhausted failures, while operator redrive remains manual |
| FT-DB-05 | High before tenant feature; mitigated for prototype | The original review found aggregate/invoice routes had no authentication | Tenant feature now protects aggregation with a service token and invoice reads with tenant credentials; cross-tenant HTTP regression tests pass | Managed identity, credential lifecycle, TLS/mTLS and external threat review remain open; see `TENANT_ISOLATION_REVIEW.md` |
| FT-DB-06 | High, open | Kafka local listener and PostgreSQL Compose credentials are development-only | Compose exposes plaintext Kafka locally and uses a static local-only PostgreSQL password | Restrict to local development; deployment requires TLS/SASL/ACL, secrets, network policy and database roles |
| FT-DB-07 | Medium, partially mitigated | Poison telemetry/conflicting identity can disrupt a consumer partition or accumulate in quarantine | Bounded RPC retry and DLQ copy are covered by unit tests; tagged Kafka integration is pending | Provision and monitor DLQ, execute real-broker verification, then add tenant-authorized audited replay; source offset remains uncommitted when DLQ publication fails |
| FT-DB-08 | Medium, mitigated by explicit policy | A delayed event can move the vehicle baseline backward or create a false long-distance segment | PostgreSQL integration sends an event older than the latest accepted Kafka timestamp | `CalculateEventAt` rejects it with `ErrOutOfOrderTelemetry`; transaction rolls back and consumer sends it to DLQ. No reorder/repair workflow exists |
| FT-DB-09 | Medium, fixed for transaction consistency | Trip summary, current coordinate and processed-event inbox could disagree after a partial failure | Tagged PostgreSQL test covers trip start, within-trip update, idle-gap completion/new baseline, replay and status counts | Trip row, `trip_state` and `processed_telemetry` are updated in one transaction under the tenant/OBU advisory lock; partial unique index enforces one active trip |

## Checks actually run

- Unit regression: `TestAggregatorDeduplicatesKafkaEventIdentity` failed before the memory-store fix because total distance was 8.5 instead of 4.25 km; passed after the fix.
- Unit adversarial checks: same-key concurrent delivery and conflicting identity reuse.
- Real PostgreSQL: replay after a new calculator instance, baseline continuity, duplicate ledger insertion, conflicting reuse and SQL-shaped input.
- Real PostgreSQL 14.18 isolated database: trip lifecycle event-time boundary, out-of-order rejection, event replay, newest-first trip query and tenant scope.
- Real Kafka integration remains separately covered by `make integration-kafka`.
- Race detection, static analysis and a measured 1,000-request API probe are recorded in the repository README after execution.

No credentials, tenant IDs or GPS coordinates are emitted in the new persistence error messages. The prototype APIs now require route credentials and tenant-scoped invoice access. The controls are shared-secret and local-development grade; consult `TENANT_ISOLATION_REVIEW.md` before any exposure.
