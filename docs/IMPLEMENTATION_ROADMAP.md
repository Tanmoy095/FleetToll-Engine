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
- [x] Authenticated HTTP point ingestion for browser clients, tenant-scoped recent distance history and an embedded dashboard for telemetry, prototype invoice totals and event history. This surfaces the current distance pipeline; toll-zone/pricing/billing features are not implemented.
- [x] PostgreSQL trip lifecycle using Kafka event time: transactionally start, update and complete trips after a 30-minute idle gap; reject late events; preserve duplicate replay results; expose tenant-scoped recent trips to the dashboard. PostgreSQL integration passed; Kafka-driven execution is pending broker availability.
- [x] Tenant-scoped fleet metadata registry: PostgreSQL composite `(tenant_id, obu_id)` key, authenticated list/create/delete endpoints, and dashboard controls. This does not provision device credentials or alter telemetry allowlists.
- [x] Kafka aggregation retries are bounded to three attempts with context-aware delays. Failed/malformed records are copied unchanged to a configurable dead-letter topic with original key and source topic/partition/offset/error headers. The original Kafka offset commits only after the broker confirms DLQ delivery.
- [x] DLQ inspection and controlled redrive CLI: preview one exact partition/offset by default; verify HMAC provenance bound to original Kafka coordinates, key, payload and timestamp; allow execute only for exhausted aggregation errors; audit operator and DLQ coordinates; publish to a separate redrive topic; restore original event identity in the calculator. Unit coverage passes; real broker redrive integration is pending.
- [x] Earlier local 1,000-concurrent-call gRPC probe against PostgreSQL (2026-11-16): 1,000 successes, zero errors, p95 319.9 ms. This is a one-shot result for the earlier revision, not a tenant-isolation performance result.
- [x] Real PostgreSQL 15 integration checks for calculator replay across a new service instance, baseline continuity, duplicate aggregate writes, event-ID conflict and SQL-shaped input.
- [x] Local 1,000-request concurrency probe for the PostgreSQL-backed HTTP aggregator. The initial implementation produced 53 client timeouts; after reducing the normal insert path from explicit `BEGIN`/insert/`COMMIT` to one parameterized autocommit insert, later runs completed 1,000/1,000 with zero errors. The latest run measured 1,911.2 req/s and p95 456 ms, with substantial variance between runs; results and limits are recorded in `docs/performance/AGGREGATE_API_LOCAL_LOAD.md`.

## Current feature status

Tenant isolation is implemented across credential-derived device identity, OBU allowlists, tenant-scoped memory/PostgreSQL access, tenant-qualified Kafka keys, migration 002, tenant-aware protobuf fields, and service-token protection for internal aggregation. The exact checks and limits for this revision are:

The current checkpoint adds bounded downstream retry, poison-event quarantine, signed DLQ recovery, authenticated HTTP telemetry ingestion, tenant event and trip history, a PostgreSQL fleet registry, and an embedded dashboard. Unit tests cover device auth, tenant derivation, OBU allowlist, strict payload/coordinate checks, fleet/event/trip APIs, embedded assets/security headers, proxy forwarding and stable Kafka event time. PostgreSQL integration verifies event history, trip split/replay/late-event behavior, and fleet CRUD/tenant isolation. The tagged Kafka suite passes its available checks; no sustained real-broker workload or DLQ recovery drill was performed for this checkpoint.

- Full unit suite, race detector, and `go vet` passed.
- Tagged PostgreSQL integration suite passed twice against an isolated local PostgreSQL cluster. It covers migration/backfill, configured-tenant validation, replay, and same OBU/event IDs across tenants.
- The tagged Kafka suite completed its available checks; this is not evidence of a sustained real-broker run or a DLQ recovery drill for the current revision.
- Authenticated 1,000-call gRPC probe passed with zero errors against the in-memory store. This is not a PostgreSQL load result.
- Security review was adversarial self-review, not an independent audit.

Credential configuration is a prototype shared-secret scheme. Tenant provisioning beyond seeded tenant 1 is manual. Rotation, revocation, TLS/mTLS, centralized audit, rate limits and managed identity remain open. Legacy messages without tenant ID map to tenant 1 for compatibility; remove that fallback before accepting untrusted producers. The local DLQ CLI is not a production operator service; audit-file integrity, operator authorization and replay outcome reconciliation need production-grade replacements. Fleet registry is descriptive and hard-delete only; it does not provision credentials. PostGIS, financial-grade billing, reconciliation, tracing and production topology remain unimplemented. The dashboard covers fleet metadata, telemetry, distance invoices and trip history. No 1,000-WebSocket or sustained combined-workload test has run.

## Next implementation sequence

1. Current local gates passed 2026-12-10: `go test ./...`, `go test -race ./...`, `go vet ./...`, tagged PostgreSQL tests against isolated `fleettoll_verify`, tagged Kafka checks, `node --check aggregator/ui/assets/dashboard.js`, and `git diff --check`. macOS test linking emitted non-fatal `LC_DYSYMTAB` warnings. No load test was run for this slice.
2. Replace prototype shared bearer secrets with managed identity, rotation/revocation, TLS/mTLS, audit events and rate limiting; connect fleet registration to audited device credential provisioning and remove tenant-1 compatibility fallbacks.
3. Verify retry/DLQ/redrive behavior against a real broker; replace local operator assertions and file audit with authenticated, durable recovery controls and outcome tracking.
4. Define retention, backup/restore, pool sizing and low-downtime migration operations.
5. Add PostGIS toll zones, boundary semantics, effective-dated tariffs and toll assessment.
6. Replace prototype floating-point amounts with an integer-minor-unit ledger, immutable invoices and reconciliation.
7. Add trace propagation, bounded-cardinality metrics, dashboards, SLOs, 1,000-WebSocket and combined-load runs; profile before tuning.
8. Validate the dashboard against the Kafka-backed local service stack when Docker is available. Continue toll-zone management/geospatial crossing, pricing, durable charge ledger and reconciliation, exposing each completed customer function through the UI.

Each feature needs a demonstrated RED/GREEN/REFACTOR loop, meaningful unit tests, real integration tests where infrastructure is relevant, a local adversarial review, honest measured performance evidence and a learning guide.
