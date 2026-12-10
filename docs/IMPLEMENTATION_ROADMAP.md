# FleetToll implementation roadmap

Updated: 2026-12-10. This is an evidence-based progress record, not a production-readiness claim.

## Implemented and verified slices

- [x] WebSocket telemetry intake with per-connection lifecycle, bounded 4 KiB frames, strict JSON and coordinate validation, same-origin browser checks, and concurrent connection unit/integration coverage.
- [x] Keyed Kafka producer with tenant/OBU partition key, idempotent producer configuration, `acks=all`, and delivery result handling. Real-broker integration passed on the prior revision; rerun after the tenant-key change.
- [x] Kafka consumer with auto-commit disabled, explicit commit after successful authenticated gRPC aggregation, and cancellation/close behavior. Real-broker integration passed on the prior revision; rerun after the tenant-auth change.
- [x] Haversine kilometer calculation with coordinate/OBU validation and per-OBU state in local volatile mode.
- [x] Defensive HTTP contracts for aggregation and invoice queries, including bounded strict JSON and typed invoice-not-found behavior.
- [x] PostgreSQL persistence mode for the trip inbox/baseline and aggregate event ledger. The calculator transaction stores `processed_telemetry` and `trip_state` together. Replays reuse the saved distance; aggregator unique-key insertion prevents duplicate total contribution.
- [x] Stable event identity built from Kafka topic, partition and offset; conflicts that reuse one event ID for different OBU/distance data are rejected.
- [x] Versioned protobuf contract and generated gRPC client/server for internal aggregation; tenant ID is part of the typed message, gRPC and aggregate HTTP require a shared service token, invoice HTTP requires a tenant operator credential.
- [x] Authenticated HTTP point ingestion for browser clients, tenant-scoped recent distance history and a separate Node frontend for telemetry, prototype distance totals, event history, toll-zone configuration, tariffs and toll assessments.
- [x] PostgreSQL trip lifecycle using Kafka event time: transactionally start, update and complete trips after a 30-minute idle gap; reject late events; preserve duplicate replay results; expose tenant-scoped recent trips to the dashboard. PostgreSQL integration and a live Kafka-to-PostGIS dashboard flow passed locally.
- [x] Tenant-scoped fleet metadata registry: PostgreSQL composite `(tenant_id, obu_id)` key, authenticated list/create/delete endpoints, and dashboard controls. This does not provision device credentials or alter telemetry allowlists.
- [x] PostGIS toll-zone assessment: tenant-scoped valid polygon zones, event-time tariffs with vehicle-class fallback, entry and segment-crossing assessment, replay-safe integer-minor-unit snapshots, tenant APIs, and dashboard zone/tariff/history controls. Requires a PostGIS-enabled PostgreSQL database; this is not invoice-grade billing.
- [x] Kafka aggregation retries are bounded to three attempts with context-aware delays. Failed/malformed records are copied unchanged to a configurable dead-letter topic with original key and source topic/partition/offset/error headers. The original Kafka offset commits only after the broker confirms DLQ delivery.
- [x] DLQ inspection and controlled redrive CLI: preview one exact partition/offset by default; verify HMAC provenance bound to original Kafka coordinates, key, payload and timestamp; allow execute only for exhausted aggregation errors; audit operator and DLQ coordinates; publish to a separate redrive topic; restore original event identity in the calculator. Unit tests and tagged producer/consumer/redrive/DLQ tests passed against local Kafka 4.0.0 on 2026-12-11.
- [x] Bounded Kafka topic-metadata startup retry: consumer retries transient unknown-topic/partition responses for up to 20 × 250 ms, responds to shutdown cancellation, and then fails clearly if configured topics remain unavailable. Focused RED/GREEN unit coverage and the real-broker Kafka suite passed 2026-12-11.
- [x] Frontend/backend separation: UI source lives in `frontend/`, the Go backend no longer embeds or serves UI files, and a Node same-origin proxy exposes only an explicit API/method allowlist. Node HTTP tests cover static security headers, proxy forwarding, disallowed methods/routes and traversal attempts.
- [x] Earlier local 1,000-concurrent-call gRPC probe against PostgreSQL (2026-11-16): 1,000 successes, zero errors, p95 319.9 ms. This is a one-shot result for the earlier revision, not a tenant-isolation performance result.
- [x] Real PostgreSQL 15 integration checks for calculator replay across a new service instance, baseline continuity, duplicate aggregate writes, event-ID conflict and SQL-shaped input.
- [x] Local 1,000-request concurrency probe for the PostgreSQL-backed HTTP aggregator. The initial implementation produced 53 client timeouts; after reducing the normal insert path from explicit `BEGIN`/insert/`COMMIT` to one parameterized autocommit insert, later runs completed 1,000/1,000 with zero errors. The latest run measured 1,911.2 req/s and p95 456 ms, with substantial variance between runs; results and limits are recorded in `docs/performance/AGGREGATE_API_LOCAL_LOAD.md`.

## Current feature status

Tenant isolation is implemented across credential-derived device identity, OBU allowlists, tenant-scoped memory/PostgreSQL access, tenant-qualified Kafka keys, migration 002, tenant-aware protobuf fields, and service-token protection for internal aggregation. The exact checks and limits for this revision are:

The latest feature checkpoint adds PostGIS toll zones, event-time pricing and assessment APIs/UI. Its tagged PostgreSQL integration test exercises geometry validity and boundary handling, entry/re-entry state, crossing segments, tariff timing, duplicate replay, late-event rollback and tenant isolation. On 2026-12-11, local Kafka 4.0.0 happy paths ran from dashboard telemetry through receiver, consumer, authenticated gRPC and PostgreSQL/PostGIS. The full tagged producer/consumer/redrive/DLQ suite also passed. Sustained workloads and a broader outage failure matrix remain open.

The browser client was moved out of the aggregator into `frontend/`. The Go backend no longer serves HTML or assets. The independent Node server proxies only enumerated API routes; HTTP tests cover CSP/static serving, method/path allowlisting, authorization forwarding and path traversal rejection.

- Full unit suite, race detector and `go vet` passed on the current toll checkpoint.
- Complete tagged aggregator PostgreSQL/PostGIS integration passed against fresh isolated PostgreSQL 18/PostGIS 3.7 database `fleettoll_postgis_verify2`.
- `make integration-kafka` passed against local Kafka 4.0.0, including malformed-event DLQ and signed redrive; sustained workload and outage drills remain unverified.
- Authenticated 1,000-call gRPC probe passed with zero errors against the in-memory store. This is not a PostgreSQL load result.
- Security review was adversarial self-review, not an independent audit.

Credential configuration is a prototype shared-secret scheme. Tenant provisioning beyond seeded tenant 1 is manual. Rotation, revocation, TLS/mTLS, centralized audit, rate limits and managed identity remain open. Legacy messages without tenant ID map to tenant 1 for compatibility; remove that fallback before accepting untrusted producers. The local DLQ CLI is not a production operator service; audit-file integrity, operator authorization and replay outcome reconciliation need production-grade replacements. Fleet registry is descriptive and hard-delete only; it does not provision credentials. Financial-grade billing, reconciliation, tracing and production topology remain unimplemented. The dashboard covers all tenant-facing aggregator HTTP operations: telemetry, invoice summary/event history, trips, fleet list/create/delete, toll zones, tariff scheduling and assessment history. Internal gRPC aggregation and privileged DLQ CLI remain outside tenant UI authorization. No 1,000-WebSocket or sustained combined-workload test has run.

## Next implementation sequence

1. Toll/backend gates passed: `go test ./...`, `go test -race ./...`, `go vet ./...`, fresh-database tagged PostgreSQL/PostGIS integration, and `make integration-kafka`. Frontend checks: `node --check frontend/server.mjs`, `node --check frontend/assets/dashboard.js`, and `node --test frontend/server.test.mjs`; the proxy test enumerates every tenant-facing backend route and supported method. HTTP smoke passed for static delivery, backend separation, auth rejection, zone create/list, tariff scheduling and assessment query. Kafka happy-path telemetry produced a visible assessment on 2026-12-11. macOS test linking emitted non-fatal `LC_DYSYMTAB` warnings. No load test or broker-outage drill was run for this slice.
2. Replace prototype shared bearer secrets with managed identity, rotation/revocation, TLS/mTLS, audit events and rate limiting; connect fleet registration to audited device credential provisioning and remove tenant-1 compatibility fallbacks.
3. Verify retry/DLQ/redrive behavior against a real broker; replace local operator assertions and file audit with authenticated, durable recovery controls and outcome tracking.
4. Define retention, backup/restore, pool sizing and low-downtime migration operations.
5. Replace prototype floating-point distance estimates with invoice-grade integer-minor-unit accounting, immutable invoice versions, reversals and reconciliation.
6. Add trace propagation, bounded-cardinality metrics, dashboards, SLOs, 1,000-WebSocket and combined-load runs; profile before tuning.
7. Add failure injection for broker, gRPC and database outages, plus a sustained mixed workload; tagged DLQ/redrive behavior has broker integration coverage but outage recovery and capacity remain open.

Each feature needs a demonstrated RED/GREEN/REFACTOR loop, meaningful unit tests, real integration tests where infrastructure is relevant, a local adversarial review, honest measured performance evidence and a learning guide.
