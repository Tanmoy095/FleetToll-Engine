# FleetToll Engine

**Start here:** [User manual](docs/USER_MANUAL.md) · [Architecture](docs/architecture/HLD.md) · [Implementation roadmap](docs/IMPLEMENTATION_ROADMAP.md)

FleetToll Engine is a Go portfolio project for tenant-scoped fleet telemetry and prototype toll assessment. It validates GPS points, buffers them through Kafka, calculates trip distance, and uses PostGIS to assess zone charges from event-time tariffs.

I am developing FleetToll to explore a practical logistics and fleet-finance problem: operators need a consistent, auditable way to turn noisy vehicle telemetry into distance and toll assessments. Duplicate events, service restarts, and network failures can otherwise lose or overstate business records. PostgreSQL and Kafka provide replay-safe event handling; tolling rules remain a prototype rather than a production billing platform.

## Current status

| Capability | Status | Evidence / limits |
|---|---|---|
| WebSocket GPS ingestion | Implemented | Bounded frames, strict JSON, coordinate validation, device bearer credentials, tenant derived from credential, OBU allowlist |
| Kafka telemetry publishing | Implemented | tenant/OBU-keyed records, idempotent producer configuration; real-broker integration test |
| Distance calculation | Implemented | Haversine kilometers and per-OBU baseline; volatile fallback remains available when the database is unset |
| Durable replay-safe processing | Implemented in PostgreSQL mode | Inbox result and trip baseline commit in one transaction; real PostgreSQL tests cover replay after a new service instance |
| Trip lifecycle | Implemented in PostgreSQL mode | First event starts a trip; an event-time idle gap over 30 minutes closes it and starts a zero-distance baseline; late points are rejected; tenant-scoped trip history API and dashboard |
| Distance aggregation | Implemented | PostgreSQL event ledger has a unique event ID and sums records for the prototype invoice; duplicate events do not add twice |
| Tenant distance event history | Implemented | Tenant-authenticated, bounded recent-event query backed by PostgreSQL or memory store |
| Fleet registry | Implemented, metadata only | Tenant-scoped vehicle list/create/delete in PostgreSQL and dashboard; does not provision device credentials or change OBU allowlists |
| Internal aggregation RPC | Implemented | Versioned Protocol Buffers contract and gRPC client/server; the Kafka calculator uses gRPC, while HTTP remains for the current demo API |
| Toll zones and pricing | Implemented prototype | Tenant-scoped PostGIS polygons, event-time tariffs, entry/crossing assessment and dashboard configuration/history; requires PostGIS-enabled PostgreSQL |
| Identity and tenant authorization | Implemented prototype | Device and tenant bearer credentials; tenant-scoped calculator state, distance ledger, invoice lookup, Kafka key and internal service RPC; provisioning and production identity remain manual |
| Kafka retry and dead-letter recovery | Implemented; local broker integration passed | Bounded aggregation retries, DLQ quarantine, signed source provenance, preview-first inspection and controlled replay; tagged producer/consumer/redrive/DLQ tests passed against local Kafka on 2026-12-11; sustained workload and production ACLs remain unverified |
| Toll assessment | Implemented prototype | Integer-minor-unit charge snapshots with replay protection; GPS segment matching can misclassify road usage and is not financial billing |
| Financial invoices and reconciliation | Planned | Immutable invoices, corrections, payment collection and external statement matching are not implemented |
| Client-facing demo frontend | Implemented as a separate Node project | `frontend/` owns HTML, CSS, JavaScript, static serving and an allowlisted same-origin API proxy; feature set includes fleet metadata, telemetry, distance totals/events, trips, toll zones, tariffs and assessments |
| Tracing, metrics and dashboards | Planned | Not implemented |
| Large-scale workload | Partial | Historical API probes exist; current DLQ/tenant-auth broker behavior and 1,000-device workload are not verified |

## Architecture

```mermaid
flowchart LR
  Device[Vehicle device + credential] -->|WebSocket JSON + bearer auth| Receiver[Receiver]
  Browser[Browser] --> Frontend[Standalone frontend server]
  Frontend -->|allowlisted same-origin API proxy| Aggregator[Aggregator API]
  Frontend -->|telemetry API| Aggregator
  Aggregator -->|authenticated telemetry proxy| Receiver[Receiver]
  Frontend -->|tenant-authenticated reads| Aggregator
  Receiver -->|Kafka record keyed by tenant/OBU| Kafka[(Kafka)]
  Kafka -->|topic:partition:offset| Calculator[Distance calculator]
  Calculator -->|inbox + trip state transaction| DB[(PostgreSQL)]
  Calculator -->|gRPC distance + event ID| Aggregator[Aggregator]
  Aggregator -->|tenant + event unique ledger| DB
  Aggregator -->|tenant-authenticated| Invoice[Invoice, fleet, trip and toll APIs]
  Calculator -->|commit after gRPC success| Kafka
  Calculator -->|quarantine after bounded failure| DLQ[(Kafka DLQ)]
  Operator[Operator CLI] -->|preview / approved replay| Redrive[(Kafka redrive topic)]
  Redrive --> Calculator
```

### One telemetry event, end to end

1. A device sends a JSON GPS point to `ws://localhost:30000/ws`.
2. The receiver authenticates a device token, checks the OBU allowlist and coordinate ranges, caps each frame at 4 KiB, and publishes with `tenantID:OBUID` as the Kafka key. Kafka keeps a tenant/OBU key's records in one partition; it does not provide global ordering.
3. The consumer forms a stable event identity from the Kafka topic, partition and offset; legacy messages without a tenant ID are temporarily mapped to tenant 1.
4. With `DATABASE_URL` configured, the calculator starts a PostgreSQL transaction, serializes updates for that OBU using a transaction-scoped tenant/OBU advisory lock, checks the tenant-scoped processed-event inbox, and applies the event-time trip boundary. An idle gap over 30 minutes completes the prior trip and starts a new zero-distance baseline; older out-of-order points are rejected. Distance, trip totals, inbox result and next point commit together.
5. Tenant identity comes from a device bearer credential, never the telemetry frame; calculator state is keyed by tenant and OBU. A replay returns the distance saved for that tenant event and does not advance the vehicle baseline again.
6. The calculator sends the event and distance through `AggregatorService.AggregateDistance` over gRPC. The aggregator inserts into a tenant-scoped ledger with a unique `(tenant_id,event_id)` key. Same-ID/same-data delivery within a tenant is a no-op; conflicting reuse is rejected, while separate tenants may use the same event ID.
7. The consumer commits the Kafka offset only after the RPC returns success. If a response is lost, redelivery reuses the inbox result and the aggregate ledger deduplicates it.
8. If aggregation fails after three attempts, the consumer writes the original key and payload plus signed source coordinates to the DLQ, then commits only after broker acknowledgment. `scripts/dlq_redrive` inspects one exact DLQ offset by default. It only permits replay of exhausted aggregation failures, writes an operator audit record, and publishes to a separate redrive topic. The calculator verifies the signature and restores the original event ID and timestamp.

This is at-least-once delivery with idempotent database effects. Kafka, PostgreSQL and gRPC do not share one distributed transaction, so the project does **not** claim end-to-end exactly-once processing.

## Business and technical scope

The business direction is a multi-tenant fleet tolling and revenue-assurance platform. The first engineering slice is intentionally smaller: establish a reliable telemetry-to-distance path before adding financial rules. The current invoice endpoint is a prototype total (`10 × distance`) and uses floating point; it is not a real tariff, currency calculation or immutable financial invoice.

The internal Kafka-to-aggregator call uses gRPC with a versioned Protocol Buffers contract, generated Go client/server code, explicit RPC status codes and a shared service bearer token. HTTP `/aggregate` is service-token protected; tenant APIs require an operator credential. WebSocket devices use scoped bearer tokens. Tenant IDs are resolved from credentials at ingestion and every database key/query includes tenant scope. This remains a local portfolio prototype: credentials are configured as environment JSON, there is no automated provisioning/rotation, and gRPC uses plaintext transport for loopback only. gRPC adds code generation and schema compatibility responsibilities; it is not assumed to be faster for this workload. Kafka buffers telemetry and allows replay across service failures. PostgreSQL is the system of record for trip baselines, processed-event identity, distance events and toll assessments. PostGIS performs tenant-scoped zone matching.

## Repository layout

```text
aggregator/                 Backend HTTP API, gRPC RPC adapter, invoice service and stores
frontend/                   Separate static client and allowlisted API proxy (Node built-ins only)
api/fleettoll/v1/           Protobuf source contract and generated Go bindings
data_receiver/              WebSocket endpoint and Kafka producer
distance_calculator/        Kafka consumer, Haversine calculation, PostgreSQL inbox/state
internal/postgres/          Connection pool setup and embedded schema migrations
scripts/                    Reproducible local API load probe
types/                      Telemetry, distance and invoice contracts
docs/architecture/          HLD, LLD and accepted architecture decisions
docs/learning/              Implementation guides and hands-on learning path
docs/security/              Local security reviews and remaining risks
```

## Run locally

Requirements: Go 1.21+, Node.js 18+, Docker Compose and a local network that permits loopback services. Compose starts Kafka/Zookeeper and PostGIS PostgreSQL; backend services and the standalone frontend run as separate processes. Open `http://localhost:5173/` for the browser UI; backend APIs are on `http://localhost:3000/` and gRPC is loopback-only on port 3001.

```bash
docker compose up -d broker postgres
```

Create the input, dead-letter and redrive topics before starting the calculator (the consumer subscribes to input and redrive at startup):

```bash
for topic in obudata obudata.dlq obudata.redrive; do
  docker compose exec broker kafka-topics --bootstrap-server broker:29092 --create --if-not-exists --topic "$topic" --partitions 1 --replication-factor 1
done
```

PostgreSQL is bound to `127.0.0.1:15432` so it does not collide with a local server on port 5432. The Compose credentials are development-only.

For durable mode, export the same DSN in the calculator and aggregator terminals:

```bash
# Replace all sample values with unique secrets; never commit them.
export FLEETTOLL_TENANT_API_KEYS='[{"token":"replace-with-at-least-32-random-bytes-device","tenant_id":1,"role":"device","obu_ids":[12345]},{"token":"replace-with-at-least-32-random-bytes-operator","tenant_id":1,"role":"tenant"}]'
export AGGREGATOR_GRPC_TOKEN='replace-with-at-least-32-random-bytes-service-token'
export FLEETTOLL_REDRIVE_KEY='replace-with-at-least-32-random-bytes-redrive-key'
export DATABASE_URL='postgres://fleettoll:fleetdev@localhost:15432/fleettoll?sslmode=disable'
```

Then start each service:

```bash
go run ./aggregator -listenaddr 127.0.0.1:3000 -grpc-listenaddr 127.0.0.1:3001
```

In a separate terminal, start the frontend. It serves only `frontend/` assets and proxies an explicit allowlist of API routes to the backend; it does not bundle or compile the Go server.

```bash
cd frontend
npm start
```

Open [http://localhost:5173/](http://localhost:5173/). Set `FLEETTOLL_API_TARGET` in the frontend process only when the backend listens somewhere other than `http://127.0.0.1:3000`.

```bash
KAFKA_BROKERS=localhost:9092 KAFKA_TOPIC=obudata AGGREGATOR_GRPC_TARGET=127.0.0.1:3001 go run ./distance_calculator
```

```bash
KAFKA_BROKERS=localhost:9092 KAFKA_TOPIC=obudata go run ./data_receiver
```

Each service process must receive the required environment variables; export the same tenant-key JSON, gRPC service token, database URL and DLQ signing key in every terminal. The simulator also needs `FLEETTOLL_SIMULATOR_DEVICE_TOKEN` matching one configured device credential. The services read environment variables directly and do not load `.env` files. If `DATABASE_URL` is unset, the calculator and aggregator explicitly use volatile in-memory state; restart-safe behavior then does not apply.

The `FLEETTOLL_TENANT_API_KEYS` JSON supports `device` credentials with an explicit `obu_ids` allowlist and `tenant` credentials for invoice reads. In PostgreSQL mode the configured tenant IDs must already exist in `tenants`; migration seeds tenant 1 as `legacy-local`. Provision additional tenants with an authorized operational process (currently manual SQL). Send the device token as `Authorization: Bearer ...` during the WebSocket handshake. The client frame must not include `tenantID`; the receiver assigns it from the credential.

The frontend accepts one device token and one tenant token from the configured credential set. It keeps them in page memory and clears the password fields after connection. Browser calls stay same-origin to the frontend server, which proxies an explicit API allowlist; the backend's telemetry route forwards the device-authenticated request to the receiver. Tenant reads cover `/invoice`, `/invoice/events`, `/trips`, `/vehicles`, `/toll-zones` and `/toll-assessments`. Event and trip lists are bounded. This demo frontend does not replace a production identity/session system. Financial invoices, reconciliation, device provisioning and DLQ operator administration are not implemented as browser features.

The [user manual](docs/USER_MANUAL.md) explains the business problem, dashboard workflow, backend-to-UI capability map, data interpretation, and operational boundaries. All tenant-facing HTTP API operations currently implemented by the backend are available through the dashboard. Internal gRPC aggregation and audited Kafka DLQ inspection/redrive remain service/operator workflows and are not exposed through tenant browser credentials.

Example telemetry frame:

```json
{"obuID":12345,"lat":23.7806,"long":90.4074}
```

After two valid points for the same OBU, query the prototype invoice:

```bash
curl -H "Authorization: Bearer $TENANT_API_TOKEN" "http://127.0.0.1:3000/invoice?obu=12345"
```

The first point initializes a baseline and contributes zero kilometers. Later points contribute great-circle distance from the preceding accepted point.

## Configuration

| Variable | Default | Purpose |
|---|---|---|
| `KAFKA_BROKERS` | `localhost:9092` | Receiver and calculator broker |
| `KAFKA_TOPIC` | `obudata` | Telemetry topic |
| `KAFKA_CONSUMER_GROUP` | `fleettoll-distance-calculator` | Calculator consumer group |
| `KAFKA_DLQ_TOPIC` | `obudata.dlq` | Quarantine topic for malformed events, out-of-order points and records that fail bounded aggregation retries; provision it before starting the calculator |
| `KAFKA_REDRIVE_TOPIC` | `<KAFKA_TOPIC>.redrive` | Separate replay topic; provision it with at least the input topic's partition count |
| `FLEETTOLL_REDRIVE_KEY` | required | Shared random key of at least 32 bytes used to sign and verify original source metadata |
| `FLEETTOLL_REDRIVE_OPERATOR` | required for CLI | Operator identifier written to the local JSONL audit file |
| `DATA_RECEIVER_HTTP_TARGET` | `http://127.0.0.1:30000` | Receiver destination for dashboard telemetry proxy; caller cannot override it |
| `FLEETTOLL_API_TARGET` | `http://127.0.0.1:3000` | Backend API origin used by the standalone `frontend/server.mjs` reverse proxy |
| `FRONTEND_HOST` | `127.0.0.1` | Frontend bind address |
| `FRONTEND_PORT` | `5173` | Frontend HTTP port |
| `DATABASE_URL` | unset | Enables durable calculator and aggregator PostgreSQL mode |
| `AGGREGATOR_GRPC_TARGET` | `127.0.0.1:3001` | Internal gRPC target used by the distance calculator |
| `FLEETTOLL_TENANT_API_KEYS` | required | JSON array of tenant/device credentials; tokens must have at least 32 bytes |
| `AGGREGATOR_GRPC_TOKEN` | required | Shared internal HTTP/gRPC service bearer token; at least 32 bytes |
| Aggregator `-grpc-listenaddr` | `127.0.0.1:3001` | Authenticated gRPC listen address; keep loopback-only because transport is plaintext |
| `KAFKA_TEST_BROKERS` | `localhost:9092` | Real Kafka integration tests |
| `DATABASE_TEST_URL` | Compose PostgreSQL DSN | Real PostgreSQL integration tests |

## Test and verify

```bash
GOCACHE=/tmp/fleettoll-go-cache go test ./...
GOCACHE=/tmp/fleettoll-go-cache go test -race ./...
GOCACHE=/tmp/fleettoll-go-cache go vet ./...
GOMODCACHE=/tmp/fleettoll-gomodcache GOCACHE=/tmp/fleettoll-go-cache go test ./aggregator ./distance_calculator/client -run '^(TestGRPCAggregator|TestGRPCClient)' -count=1
GOCACHE=/tmp/fleettoll-go-cache make integration-kafka
GOCACHE=/tmp/fleettoll-go-cache make integration-postgres
```

The integration targets require the local Compose dependencies. The PostgreSQL tests exercise actual SQL and transaction behavior, not an in-memory substitute. gRPC transport tests open a real loopback TCP listener and run the generated client against the server adapter. `make integration-kafka` covers keyed publication, real consumer processing, signed redrive identity restoration and DLQ quarantine. Provision the DLQ and redrive topics before starting the consumer.

For the local broker, provision the default quarantine topic before starting the calculator:

```bash
docker exec broker kafka-topics --bootstrap-server localhost:9092 --create --if-not-exists --topic obudata.dlq --partitions 1 --replication-factor 1
docker exec broker kafka-topics --bootstrap-server localhost:9092 --create --if-not-exists --topic obudata.redrive --partitions 1 --replication-factor 1
```

### Inspecting and replaying a dead-letter event

Set `FLEETTOLL_REDRIVE_KEY` to the same private random secret in the calculator and operator shell. Set `FLEETTOLL_REDRIVE_OPERATOR` to the operator identity. The CLI defaults to a metadata and payload-hash preview; it does not print GPS coordinates.

```bash
go run ./scripts/dlq_redrive -partition 0 -offset 12
go run ./scripts/dlq_redrive -partition 0 -offset 12 -execute -confirm-durable-state -audit-file ./private-redrive-audit.jsonl
```

The `-confirm-durable-state` flag is an operator assertion: verify PostgreSQL-backed calculator event idempotency is enabled before replay. Protect the audit file and signing key as operational secrets. A published record still needs outcome verification. This local CLI is a portfolio recovery workflow, not a production control plane or authenticated operator service.

To regenerate protobuf bindings, install the pinned Go plugins with `make install-proto-tools`, ensure `protoc` is on `PATH`, then run `make generate-proto`. Keep field numbers stable; reserve deleted numbers and names. See [ADR-022](docs/architecture/decisions/ADR-022-internal-grpc-aggregator.md) and the [gRPC learning guide](docs/learning/features/08-protobuf-grpc-aggregator.md).

### Historical verification (2026-11-15)

The following checks completed successfully on the development machine at that earlier revision:

- `GOCACHE=/tmp/fleettoll-go-cache go test ./...` — all Go packages passed.
- `GOCACHE=/tmp/fleettoll-go-cache go test -race ./...` — all packages passed; macOS emitted non-fatal linker `LC_DYSYMTAB` warnings for test binaries.
- `GOCACHE=/tmp/fleettoll-go-cache go vet ./...` — passed.
- `make integration-postgres` — replay, persisted baseline, parallel duplicate writes, event-ID conflict and SQL-shaped input passed against PostgreSQL 15.
- `KAFKA_TEST_BROKERS=localhost:9092 make integration-kafka` — real Kafka producer and consumer integration passed.
- Local 1,000-request API probe — final run completed with zero errors; latency and throughput are reported below and in the performance note.

Historical verification on 2026-11-16, before tenant authentication was added, included:

- Focused real-loopback gRPC transport/client tests — passed.
- `go test -race ./...` — passed; macOS emitted non-fatal linker `LC_DYSYMTAB` warnings for two test binaries.
- `go vet ./...` — passed.
- `make integration-postgres` — passed against local PostgreSQL 15, including a generated gRPC client writing/replaying a real ledger event.
- `make integration-kafka` — passed against the running local Kafka broker at that historical revision; this does not cover the signed DLQ redrive path.
- 1,000 concurrent gRPC calls against PostgreSQL — 1,000 succeeded, zero errors, p95 319.9 ms. This is a local one-shot result, not a capacity guarantee; see [`docs/performance/GRPC_AGGREGATOR_LOCAL_LOAD.md`](docs/performance/GRPC_AGGREGATOR_LOCAL_LOAD.md).
- That revision used unauthenticated plaintext gRPC; the 2026-11-17 tenant-auth increment added a shared service bearer token. Plaintext transport and shared-token limits remain; see [`docs/security/GRPC_AGGREGATOR_REVIEW.md`](docs/security/GRPC_AGGREGATOR_REVIEW.md).

### Previously recorded verification (2026-11-17)

- `go test ./...`, `go test -race ./...`, and `go vet ./...` passed.
- PostgreSQL integration passed twice against a temporary PostgreSQL 15 cluster, including tenant migration/backfill, tenant validation, replay and same-ID cross-tenant isolation.
- Kafka integration was unavailable because no broker was listening; prior Kafka results are historical and predate tenant-key/auth changes.
- Authenticated 1,000-call gRPC probe passed with zero errors against the in-memory store only. It is not a PostgreSQL load result; see [the probe report](docs/performance/GRPC_TENANT_AUTH_MEMORY_LOAD.md).
- Security review was an adversarial self-review, not an independent audit.

These checks verify the feature in a local development environment; they are not external penetration-test evidence, a 1,000-WebSocket run, or a production availability/capacity claim.

### Current backend checkpoint (2026-12-10)

- `GOMODCACHE=/tmp/fleettoll-gomodcache GOCACHE=/tmp/fleettoll-go-cache go test ./...` — passed.
- `GOMODCACHE=/tmp/fleettoll-gomodcache GOCACHE=/tmp/fleettoll-go-cache go test -race ./...` — passed; macOS emitted non-fatal linker `LC_DYSYMTAB` warnings for test binaries.
- `GOMODCACHE=/tmp/fleettoll-gomodcache GOCACHE=/tmp/fleettoll-go-cache go vet ./...` — passed.
- Fleet registry checkpoint: full unit, race, vet, PostgreSQL migration/CRUD integration, and tagged Kafka checks passed on 2026-12-10. PostgreSQL fleet tests used the isolated `fleettoll_verify` database. The tagged Kafka suite had no sustained broker workload or DLQ recovery drill.
- Full `go test ./...`, `go test -race ./...` and `go vet ./...` — passed after adding HTTP telemetry ingestion, invoice event history and the dashboard. Race builds emit non-fatal macOS `LC_DYSYMTAB` linker warnings.
- PostgreSQL integration tests — passed against isolated temporary database `fleettoll_verify`; includes tenant-scoped event ordering, trip idle-gap split, replay, late-point rejection, trip-history query, fleet CRUD, duplicate rejection and tenant isolation.
- Dashboard asset/CSP, proxy forwarding, authenticated receiver ingestion, event-history, trip-history and tenant fleet CRUD tests — passed.
- Tagged producer, consumer, signed-redrive identity restoration and malformed-record DLQ tests passed against local Kafka 4.0.0 on 2026-12-11. This does not establish sustained workload capacity, broker-outage recovery or production ACL behavior.
- Current toll checkpoint (2026-12-10): `go test ./...`, `go test -race ./...`, `go vet ./...`, fresh-database tagged PostgreSQL/PostGIS integration (`fleettoll_postgis_verify2`), JavaScript syntax validation and `git diff --check` passed. Race linking emitted non-fatal macOS `LC_DYSYMTAB` warnings.
- HTTP smoke: PostgreSQL-mode dashboard served HTML; missing credentials received 401; zone create/list returned 201/200; tariff scheduling returned 201; assessment history returned 200.
- End-to-end local happy path (2026-12-11): dashboard telemetry proxy returned 202; Kafka delivered a keyed event; calculator persisted trip/inbox state and called authenticated gRPC; PostGIS assessment history returned the expected 500 BDT charge for the demo zone. The tagged DLQ/redrive suite passed; performance/load and the broader outage failure matrix remain unverified. Financial billing and reconciliation remain incomplete. Fleet registration does not provision device credentials or change OBU allowlists.
- Frontend separation checkpoint: UI assets now live only under `frontend/`; backend root and `/assets/*` return 404. `node --test frontend/server.test.mjs` verifies static content/CSP, API allowlist, proxy auth/query/body forwarding, method rejection and traversal handling. API browser calls are proxied same-origin without adding backend CORS.

### Local concurrent API probe

With the aggregator running in PostgreSQL mode:

```bash
GOCACHE=/tmp/fleettoll-go-cache go run ./scripts/aggregate_load.go -users 1000
```

The probe sends one request from each of 1,000 concurrent goroutines and reports throughput, p50/p95/p99 latency and errors. Record the machine, database mode and command when comparing results. This is a local development measurement, not a service-level objective or a WebSocket capacity result.

On 2026-11-15, the final PostgreSQL-backed local run accepted 1,000/1,000 requests at 1,911.2 requests/second with p50 278 ms, p95 456 ms, p99 518 ms, and zero errors. An initial version timed out 53 requests; removing explicit transaction round trips from the one-row insert path let later runs complete without errors. Results varied significantly between runs, so this is a local one-shot observation, not a capacity guarantee. Full results are in [`docs/performance/AGGREGATE_API_LOCAL_LOAD.md`](docs/performance/AGGREGATE_API_LOCAL_LOAD.md).

## Engineering decisions and learning

The [documentation index](docs/README.md) links the current design, security reviews and learning path. The current design, security limits and trade-offs are documented in [`docs/architecture/HLD.md`](docs/architecture/HLD.md), [`docs/architecture/LLD.md`](docs/architecture/LLD.md), and the ADRs. The inbox/transaction walkthrough is in [`docs/learning/features/07-postgres-replay-safety.md`](docs/learning/features/07-postgres-replay-safety.md). The protobuf/gRPC contract and exercises are in [Feature 08](docs/learning/features/08-protobuf-grpc-aggregator.md); tenant authorization and composite-key decisions are in [Feature 09](docs/learning/features/09-tenant-isolation.md); Kafka dead-letter recovery is in [Feature 10](docs/learning/features/10-kafka-dlq-redrive.md); event-time trip lifecycle is in [Feature 12](docs/learning/features/12-postgres-trip-lifecycle.md); fleet registry CRUD is in [Feature 13](docs/learning/features/13-tenant-fleet-registry.md); PostGIS tariff assessment is in [Feature 14](docs/learning/features/14-postgis-toll-assessment.md); Kafka metadata retry is in [Feature 15](docs/learning/features/15-kafka-topic-metadata-retry.md). Test evidence and open findings live under [`docs/security/`](docs/security/) and [`docs/IMPLEMENTATION_ROADMAP.md`](docs/IMPLEMENTATION_ROADMAP.md).

Key concepts to be ready to explain:

- Kafka producer idempotence handles producer retries; it does not by itself deduplicate a business event after consumer replay.
- The tenant-scoped inbox row and per-tenant/OBU baseline must commit in one PostgreSQL transaction or replay can lose or double-count distance.
- A unique `(tenant_id,event_id)` key makes the aggregate write safe to repeat after an ambiguous gRPC response.
- A tenant-qualified advisory lock serializes updates for one tenant/OBU while allowing other tenant/vehicle pairs to proceed concurrently.
- The database transaction and Kafka offset commit are separate, so the honest guarantee is at-least-once delivery plus idempotent effects.

## Remaining backend and delivery roadmap

1. Replace prototype shared bearer secrets with managed tenant/device identity, rotation, TLS/mTLS and auditable onboarding; connect fleet registration to device provisioning and ownership lifecycle.
2. Verify signed DLQ inspection/redrive against a real broker; replace local operator assertions and file audit with authenticated durable recovery controls and outcome reconciliation.
3. Add fleet/vehicle administration and an explicit repair/reordering policy for late events.
4. Harden PostGIS assessment with GPS confidence rules, route context, audited tariff publication and operational correction workflows.
5. Replace prototype floating-point amounts with an integer-minor-unit ledger, immutable invoices and adjustment/reversal semantics; add external statement reconciliation.
6. Add managed identity/credential lifecycle, TLS/mTLS, rate limits, Kafka ACLs and audited administrative operations.
7. Add OpenTelemetry traces, bounded-cardinality metrics, structured logs, dashboards, SLOs and alerts.
8. Add CI, end-to-end failure injection, 1,000 API-user and 1,000-device profiles, combined load, and recovery/soak tests.
9. Extend `frontend/` only as new backend customer APIs are implemented; keep the Go API independent of static UI serving.

The roadmap is a plan, not a completion claim. Fleet metadata administration, a client-facing dashboard, durable trip lifecycle and prototype spatial toll assessment are integrated. Device credential lifecycle, financial billing and reconciliation remain. Each item needs implementation evidence, real integration checks and a security review before its status changes.

### Tenant isolation increment (2026-11-17)

Implemented code and focused tests now cover credential-derived tenant identity, device OBU allowlists, authenticated internal gRPC/aggregate HTTP, tenant-scoped in-memory and PostgreSQL queries, tenant-qualified Kafka keys, and the `002_tenant_scope.sql` migration. Added HTTP regression coverage proving identical OBU and event IDs in two tenants remain isolated. Legacy gRPC requests without `tenant_id` and old Kafka records without `tenantID` map to tenant 1 for migration compatibility. Treat that compatibility path as trusted local ingress; remove it before accepting untrusted producers.

Verification on 2026-11-17: `go test ./...`, `go test -race ./...`, and `go vet ./...` passed. PostgreSQL integration tests passed against a temporary local PostgreSQL cluster, including tenant migration/backfill, tenant validation, replay and same-ID cross-tenant isolation; the PostgreSQL suite was run twice. Kafka integration was not run because no broker was listening. An authenticated 1,000-call gRPC probe passed with zero errors against the in-memory store only (27,898 req/s, p95 34.4 ms); see [the probe report](docs/performance/GRPC_TENANT_AUTH_MEMORY_LOAD.md). The security check was an adversarial self-review, not an independent audit. Earlier 2026-11-16 PostgreSQL/Kafka performance and integration measurements describe the prior revision and are not evidence for tenant-authenticated performance. See [ADR-023](docs/architecture/decisions/ADR-023-tenant-isolation-and-auth.md), [tenant security review](docs/security/TENANT_ISOLATION_REVIEW.md), and [learning exercise 09](docs/learning/features/09-tenant-isolation.md).
