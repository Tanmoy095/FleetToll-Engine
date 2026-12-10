# FleetToll Engine high-level design

**Status:** backend API and separate demo frontend checkpoint as of 2026-12-11. PostgreSQL inbox, trip lifecycle, tenant fleet metadata registry, distance ledger, PostGIS toll zones, event-time tariffs and entry/crossing assessments are implemented when `DATABASE_URL` points to PostGIS-enabled PostgreSQL. The standalone `frontend/` project calls backend APIs through an allowlisted same-origin proxy and exposes fleet metadata, toll configuration, authenticated telemetry, distance totals, trips and toll assessments. Device credential provisioning, immutable financial billing, reconciliation and full production observability remain unimplemented.

## Business purpose

FleetToll is being developed toward a multi-tenant fleet tolling and revenue-assurance platform. Its current backend accepts GPS events, computes distance per OBU, maintains trips, and assesses a tariff when a vehicle enters or crosses a configured polygon. PostgreSQL mode stores replay-safe distance and toll records; prototype distance totals are not a durable financial billing product.

## System context

```mermaid
flowchart LR
  Device[Vehicle device + bearer credential] -->|WebSocket JSON + auth| Receiver[Data receiver]
  Browser[Browser] --> Frontend[Standalone frontend server]
  Frontend -->|allowlisted same-origin API routes| Aggregator[Aggregator API]
  Aggregator -->|authenticated telemetry proxy| Receiver[Data receiver]
  Receiver -->|tenant:OBU keyed telemetry| Kafka[(Kafka)]
  Kafka -->|consumer group| Calculator[Distance calculator]
  Calculator -->|inbox + trip state transaction| DB[(PostgreSQL)]
  Calculator -->|gRPC distance + event ID + GPS point| Aggregator[Aggregator]
  Aggregator -->|distance ledger + PostGIS zone/tariff/assessment| DB
  Calculator -->|confirmed quarantine| DLQ[(Kafka DLQ)]
  Operator[DLQ CLI] -->|preview / signed replay| Redrive[(Kafka redrive topic)]
  Redrive --> Calculator
```

## Current component boundaries

| Component | Responsibility | Owns today | Communication |
|---|---|---|---|
| `data_receiver` | Validate an incoming GPS point and publish it | WebSocket/HTTP ingestion and Kafka producer | WebSocket/HTTP in; Kafka out |
| Kafka | Buffer and distribute telemetry records | Topic partitions and consumer offsets | Keyed event stream |
| `distance_calculator` | Calculate incremental great-circle distance, enforce trip event-time policy, and return saved result on replay | PostgreSQL `processed_telemetry`, `trip_state` and `trips` when configured; otherwise distance-only memory state | Kafka in; gRPC out |
| `aggregator` | Validate/idempotently store distance events, assess toll-zone entry/crossing, and serve tenant queries | PostgreSQL distance/toll ledger, zone geometry, tariff history, and crossing state when configured; otherwise memory distance mode | gRPC internal service; HTTP demo/query API |
| `obu` | Generate sample device traffic | Simulator process | Authenticated WebSocket client; random points are valid-range demo input, not a realistic route |

Tenant isolation and prototype bearer-token authentication are implemented in the telemetry, invoice, toll-zone and internal aggregation paths. A managed identity/auth service, credential rotation, TLS/mTLS, immutable financial billing, reconciliation and tracing/metrics are not implemented. PostgreSQL stores telemetry inbox/baseline, trip lifecycle, fleet metadata, distance events, PostGIS zones, effective tariffs, event identities, vehicle-zone state and toll assessments.

The browser client lives in a separate `frontend/` directory and Node process. It serves static assets with a restrictive CSP and proxies only its declared `/api/*` route allowlist to the backend; the Go aggregator has no HTML or static asset routes. The backend's `/api/telemetry` endpoint forwards to the configured receiver `/telemetry` route, which authenticates the device token and derives tenant identity. Tenant API reads cover distance totals/events, trips, fleet vehicles, toll zones and assessments. Fleet metadata does not provision credentials. Browser tokens stay in page memory. The displayed distance amount remains the prototype `10 × distance` estimate; toll assessments are integer-minor-unit records, not invoices.

## Event workflow

```mermaid
sequenceDiagram
  participant D as Device
  participant R as Receiver
  participant K as Kafka
  participant C as Distance calculator
  participant A as Aggregator
  D->>R: WebSocket telemetry JSON + bearer credential
  R->>R: Validate fields, ranges and frame size
  R->>K: Publish tenant-qualified JSON keyed by tenant/OBU
  K->>C: Deliver record from one partition
  C->>C: Build topic:partition:offset event ID
  C->>DB: Transactionally read tenant inbox, lock tenant/OBU state, apply event-time trip rule, save distance + trip + next point
  C->>A: AggregateDistance RPC (protobuf, includes latitude/longitude), up to 3 attempts
  A->>DB: Transactionally insert unique distance event + toll-event identity
  A->>DB: PostGIS boundary/segment match, event-time tariff selection, update per-zone crossing state and insert assessment
  A-->>C: gRPC success or typed status
  alt aggregation succeeds
    C->>K: Synchronously commit source offset
  else decode/calculation/out-of-order/aggregation fails
    C->>K: Publish original bytes/key + signed source coordinates to DLQ
    K-->>C: Delivery result confirmed
    C->>K: Commit source offset only after DLQ confirmation
  end
  Operator->>K: Inspect exact DLQ offset (preview by default)
  Operator->>K: Replay eligible aggregation failure to separate redrive topic
  K->>C: Verify HMAC and restore original event ID + timestamp
```

Aggregation gets at most three attempts with short bounded delays. After decode, calculation or exhausted aggregation failure, the consumer publishes a copy to `KAFKA_DLQ_TOPIC` (`obudata.dlq` by default). It commits the source offset only after a successful delivery report; if publishing fails or times out, it stops without committing. The DLQ preserves raw value/key and HMAC-signed source topic/partition/offset/timestamp bound to the key and payload. The CLI previews an exact DLQ coordinate; execute mode only accepts exhausted aggregation errors, requires the operator to assert PostgreSQL idempotency, appends a local JSONL audit entry and publishes unchanged event bytes to the separate redrive topic. The calculator accepts signed provenance only on that topic and restores original event identity/timestamp. This is at-least-once quarantine/recovery: duplicate DLQ writes and ambiguous publish acknowledgments remain possible. The CLI is not an authenticated production control plane.

When broker metadata temporarily reports an unknown configured topic or partition during startup, the consumer retries every 250 ms up to 20 times and exits if the topic stays unavailable. This absorbs short metadata propagation delays without creating an unbounded retry loop.

## Data ownership and consistency

- Kafka is the durable event buffer. The producer uses `tenantID:OBUID` as the key; same tenant/vehicle records are assigned to one partition.
- PostgreSQL mode commits the processed-event result and next OBU coordinate in one transaction. A tenant-qualified transaction-scoped advisory lock serializes the read/modify/write for one tenant/OBU.
- The aggregator's event ID primary key makes a distance contribution unique; invoice totals sum the accepted ledger rows.
- Kafka offset commit, PostgreSQL processing and gRPC aggregation do not share one transaction. This is at-least-once delivery with idempotent database effects, not exactly-once processing or financial billing.
- If `DATABASE_URL` is unset, both services use volatile in-memory stores and restart-safe behavior does not apply.

The internal RPC uses the versioned source contract at `api/fleettoll/v1/aggregator.proto`, generated Go bindings and a service bearer token. The transport remains plaintext and should bind only to loopback. The receiver authenticates device bearer credentials, checks OBU allowlists and assigns tenant identity server-side. Invoice HTTP reads authenticate tenant credentials; aggregate HTTP and internal gRPC require the service token. Database primary keys, queries and invoice totals include tenant scope. Tenant 1 is seeded for migration compatibility; other tenant rows are manually provisioned. PostGIS stores validated tenant-owned zones; event-time tariff selection and replay-safe entry/crossing assessments run in the aggregate transaction.

## Scaling and operations

Kafka partitions can distribute different tenant/OBU keys across consumer instances. Per-tenant/OBU ordering is partition-scoped. PostgreSQL shares state across replicas and the tenant-qualified advisory lock protects one tenant/OBU state during rebalances. The consumer handles one record at a time per instance and downstream gRPC latency applies backpressure. No production benchmark establishes a gRPC capacity advantage over HTTP.

The local Compose setup uses a single plaintext Kafka broker and ZooKeeper plus PostgreSQL 15 bound to localhost. It is suitable for local integration checks only. There are no production broker replicas, database backup policy, autoscaling policy, service metrics or traces.

## Security boundaries

- WebSocket payloads are bounded and validated. Device credentials establish tenant identity and constrain accepted OBU IDs; the client still supplies an OBU ID within that allowlist.
- Authentication is shared-secret prototype authentication. No automatic provisioning, rotation, TLS/mTLS, per-service identity, revocation or audit trail exists; compatibility fallback maps legacy missing tenant IDs to tenant 1.
- The gRPC listener defaults to loopback and uses plaintext transport plus a shared service token; changing the bind address can expose credentials and service operations to network interception.
- Kafka has no TLS/SASL credentials or ACLs in the local environment.
- Same-origin validation is a browser defense, not device authentication.
- No TLS termination, rate/connection quotas, credential lifecycle, or audit trail is deployed.

These are open findings in `docs/security/`; no external penetration test is claimed.

## Intended evolution

1. Managed device and operator identity, secret rotation, TLS/mTLS, audit events, rate limits and removal of tenant-1 compatibility fallbacks.
2. Harden operator recovery with durable central audit, authorization, deduplication, replay outcome tracking and real-broker evidence.
3. Device credential provisioning, credential rotation, production TLS/mTLS, immutable financial invoices and reconciliation.
4. Reconciliation workflows, OpenTelemetry, Prometheus/Grafana, SLOs, end-to-end tests, and measured load.

Each step depends on real integration and security evidence; the diagram above remains the source of truth until those components exist.
