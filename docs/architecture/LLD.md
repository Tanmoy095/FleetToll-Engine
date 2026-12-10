# FleetToll Engine low-level design

**Status:** documents the current implementation as of 2026-12-11: Go backend APIs, prototype bearer authentication, tenant-scoped PostgreSQL persistence, event-time trip lifecycle, fleet metadata CRUD, PostGIS toll assessment, bounded Kafka retries, signed DLQ inspection/redrive, and a separate Node static frontend/API proxy.

## Package map

| Package/path | Important types | Role |
|---|---|---|
| `types` | `OBUData`, `Distance`, `Invoice`, `FleetVehicle`, `TollZone`, `TollAssessment` | JSON and domain contracts shared by current services |
| `data_receiver` | `DataReceiver`, `DataProducer`, `KafkaProducer` | Decode and validate WebSocket frames; publish telemetry |
| `distance_calculator` | `CalculatorServicer`, `CalculatorService`, `PostgresCalculator`, `kafkaConsumer`, `kafkaMessageReader` | Calculate distance, persist trip baseline and inbox when configured, poll/commit Kafka |
| `distance_calculator/client` | `GRPCClient` | Send tenant-qualified distance through authenticated protobuf/gRPC |
| `aggregator` | `Aggregator`, `InvoiceAggregator`, `MemoryStore`, `PostgresStore` | Validate and persist distance totals, serve invoice/history/trip/fleet APIs |
| `frontend` | `server.mjs`, `index.html`, `assets/*` | Serve the standalone browser application and proxy an explicit allowlist of same-origin API routes to the Go backend |

The module path is `github.com/Tanmoy095/FleetToll-Engine`. The application uses composition and small interfaces at the receiver producer and Kafka consumer seams so unit tests can verify behavior without replacing real infrastructure integration tests.

## Current message contracts

Telemetry event:

```json
{"obuID":12345,"lat":23.7806,"long":90.4074}
```

Internal distance event carries `tenantID`, `eventID`, `value`, `obuID`, `unix`, latitude and longitude; gRPC is the calculator path. `/aggregate` accepts the same strict JSON shape behind the shared service bearer token. Telemetry frames omit tenant identity: the receiver sets it from the device credential.

Invoice query: `GET /invoice?obu=12345` returns `obuID`, `totalDistance`, and `totalAmount`. Distance events include Kafka identity for replay safety. Tenant IDs are assigned from configured bearer credentials; a managed device identity service and telemetry schema version are still absent. Invoices lack currency and financial-ledger semantics. These are prototype contracts, not finalized public APIs.

Fleet registry: `GET /vehicles?limit=100`, `POST /vehicles` with `obuID`, `displayName`, `vehicleType`, and `DELETE /vehicles?obu=12345`. The tenant ID is taken from the authenticated operator principal. Migration 004 uses `(tenant_id, obu_id)` as the primary key. Registration does not provision a device credential or mutate the static device OBU allowlist.

Toll administration: `GET/POST /toll-zones`, `POST /toll-tariffs`, and `GET /toll-assessments?obu=<id>&limit=<1..100>`. Zones accept valid GeoJSON Polygon/MultiPolygon geometry. Tariffs have nonoverlapping effective intervals by tenant, zone and vehicle class. The exact class overrides `*`. Assessment amounts and currency are snapshotted in integer minor units; this is not an invoice or payment ledger.

## Receiver implementation

`newWebSocketHandler` wires `/ws` to `DataReceiver.handleWS`. Each HTTP request owns one WebSocket connection and reads text frames sequentially. `SetReadLimit` caps the payload at 4 KiB. `decodeOBUData` uses pointer fields to distinguish missing values from valid zeroes, `DisallowUnknownFields`, and a second decode requiring EOF. `validateOBUData` rejects nonpositive IDs and invalid/non-finite coordinates before producer use.

`KafkaProducer.ProduceData` JSON-encodes the tenant-qualified point, sets `Key` to `tenantID:OBUID`, enqueues one Kafka message, and waits on a delivery channel with a 15-second timer. Producer idempotence and `acks=all` strengthen delivery behavior; they do not provide event-level deduplication.

## Distance consumer implementation

Without `DATABASE_URL`, `CalculatorService` stores `map[vehicleKey]coordinate` keyed by tenant/OBU behind one `sync.Mutex`; this is explicitly volatile local mode. In PostgreSQL mode the consumer detects `EventCalculator` and calls `PostgresCalculator.CalculateEvent(ctx, eventID, data)`. Its transaction acquires `pg_advisory_xact_lock(hashtextextended(tenantID:OBUID))`, checks `processed_telemetry`, reads `trip_state`, calculates using mean Earth radius `6371.0088` km, and writes the event result and next coordinate together. A duplicate event ID returns the saved distance.

`kafkaMessageReader` abstracts only `ReadMessage`, `CommitMessage`, `SubscribeTopics`, and `Close`. `processMessage` derives `eventID` from Kafka topic, partition and offset so a redelivery has a stable key. Production passes Confluent's Kafka consumer. `NewKafkaConsumer` reads brokers and consumer group from environment, turns auto-commit off, subscribes, and uses earliest reset for a new group. `Start(ctx)` owns cleanup. `run(ctx)` polls for up to 250 ms, calls `processMessage`, then commits only after the aggregator reports success. It stops on observed processing or commit failures.

This serial order is intentional for the current small consumer: later records are not processed after an earlier failure. Parallel processing would need per-partition sequencing and careful offset tracking so a later completed record cannot advance a partition past an earlier unfinished one.

## Aggregator HTTP and storage

`newHTTPHandler` mounts `POST /aggregate` and `GET /invoice`. The POST boundary checks method, JSON media type, a 1 MiB maximum body, one strict JSON value, and positive OBU ID / nonnegative finite distance / positive timestamp. The invoice route requires a tenant bearer credential, exactly one positive `obu` parameter and maps `ErrInvoiceNotFound` to 404. `/aggregate` requires the internal service bearer token. The receiver derives tenant identity from the device token; strict frame decoding rejects client-supplied tenant fields.

`InvoiceAggregator` validates event ID (nonblank, at most 512 bytes), positive OBU ID, finite nonnegative distance and positive timestamp. `MemoryStore` is the volatile fallback and keys totals/events by tenant plus OBU/event. `PostgresStore` inserts into `aggregated_distance_events` with `ON CONFLICT (tenant_id, event_id) DO NOTHING`, then checks an existing identity has the same OBU, distance and timestamp; a mismatch returns `ErrEventIDConflict`. Invoice distance is `SUM(distance_km)` filtered by tenant and OBU. Composite tenant-first keys and indexes support scoped lookups. Amount calculation uses `float64` prototype pricing. Migration 002 backfills old rows to tenant 1 and replaces event/OBU primary keys with tenant-composite keys.

## Internal protobuf/gRPC boundary

`api/fleettoll/v1/aggregator.proto` defines `AggregatorService.AggregateDistance` and `GetInvoice`. The Kafka consumer sends `tenant_id`, `event_id`, `obu_id` (`int64`, matching PostgreSQL `BIGINT` capacity), `distance_km`, `event_unix_nano`, latitude and longitude; the gRPC adapter checks that the OBU ID and coordinates are valid and maps fields into `types.Distance`. It delegates to the same `Aggregator` interface used by HTTP and does not duplicate business or persistence logic.

The adapter rejects invalid identifiers, non-positive OBU IDs, negative/non-finite distance and non-positive timestamps with `InvalidArgument`. Event identity conflicts map to `AlreadyExists`, absent invoice to `NotFound`, and storage failures to sanitized `Internal`. The gRPC server caps inbound message size at 1 MiB and requires a shared service bearer token. It binds to `127.0.0.1:3001` by default, while `-grpc-listenaddr` can override the address. Transport is still plaintext; keep it on loopback until TLS/mTLS is implemented.

Generated bindings are committed and reproducible using the pinned plugin versions in `Makefile`. Field numbers are stable wire identifiers: never renumber or reuse them; reserve deleted fields and names. Adding fields is usually wire-compatible, but changing application assumptions still requires compatibility tests. The RPC handler receives a context, but the current domain/store interfaces do not accept one, so cancellation cannot interrupt an in-flight database call yet. The shared internal service token authorizes cross-tenant aggregation; tenant IDs must be generated only by this trusted processor, not accepted directly from untrusted callers.

## Error and cancellation flow

The internal gRPC client attaches a service bearer token and sends tenant identity as a typed protobuf field. HTTP invoice reads use tenant credentials; database lookups remain tenant-scoped. A non-200 response becomes an error. The consumer wraps errors with topic/partition/offset context, retries aggregation three times, then quarantines processing failures in Kafka before advancing the source offset. SIGINT/SIGTERM cancellation is converted into context cancellation by `signal.NotifyContext`; the consumer's bounded poll observes it and closes Kafka clients.

Current edge behavior:

- Broker poll timeout is expected and retries the loop.
- Other broker read errors stop the process.
- `ErrUnknownTopicOrPart` is retried at 250 ms intervals up to 20 times so newly provisioned topic metadata can propagate. The wait is context-cancelable; the consumer returns an error after the bounded retry window if the topic remains absent. A successful record read resets the retry counter.
- Aggregation gets three attempts with 100 ms then 200 ms context-aware waits. The calculation and event identity are created once and reused for every attempt.
- The receiver stamps Kafka records at ingestion; the consumer copies the Kafka timestamp into `Distance.Unix` so redelivery does not alter the aggregate tuple. Timestamp-less legacy records use deterministic sentinel `1` nanosecond after epoch.
- After malformed JSON, calculation/out-of-order failure, or exhausted RPC retries, `kafkaDeadLetterPublisher` writes the original key and raw payload to `KAFKA_DLQ_TOPIC` (default `obudata.dlq`) with HMAC-signed source topic/partition/offset/timestamp, bound to the original key and payload, plus processing-error headers. `run` commits the source offset only after the per-message delivery event succeeds; a failed or timed-out DLQ write leaves the source uncommitted and stops the consumer.
- DLQ delivery and source offset commit are separate operations. An ambiguous delivery result can duplicate the quarantine record on redelivery. The `scripts/dlq_redrive` CLI selects an exact DLQ coordinate, previews by default, and allows only exhausted aggregation failures to publish to a separate redrive topic. The consumer verifies signed provenance from that topic and restores the original event ID/timestamp. Malformed/calculation failures need explicit repair.
- After three gRPC failures, the record is sent to DLQ; PostgreSQL mode replays the saved distance and the tenant-scoped aggregate ledger handles an ambiguous RPC outcome idempotently.
- `GET /invoice/events?obu=<id>&limit=<1..100>` returns recent tenant-scoped distance events ordered by event timestamp then event ID. PostgreSQL uses a bounded query; memory mode sorts matching event values before limiting.
- `GET /trips?obu=<id>&limit=<1..100>` returns tenant-scoped trips ordered newest first. Trip lifecycle is PostgreSQL-only; volatile mode returns an empty list.
- The aggregator does not serve frontend assets. `frontend/server.mjs` serves static files and maps an explicit `/api/*` allowlist to backend endpoints; it forwards Authorization, query and JSON body, rejects unlisted paths/methods and does not enable cross-origin access.
- The backend `/api/telemetry` reverse proxy forwards to the configured receiver's authenticated `POST /telemetry` handler; the destination cannot be selected by the HTTP caller.
- gRPC success followed by a commit error can cause replay; event identity lets both durable stores detect the repeat.
- Cancellation can cancel an in-flight RPC, but current store interfaces do not propagate its context to SQL; the event remains uncommitted and the RPC outcome may be ambiguous.

## Implemented relational schema and future model boundary

`internal/postgres.Open` applies embedded migration files in one transaction each, serializes concurrent startup with a transaction-scoped advisory lock, and records applied filenames in `schema_migrations`. `internal/postgres/migrations/001_distance_events.sql` creates the initial global-key tables:

- `trip_state` is keyed by tenant/OBU and stores the last coordinate, Kafka event time and active trip ID.
- `processed_telemetry` is keyed by tenant/event ID, storing its calculated distance and (for new rows) trip ID.
- `aggregated_distance_events` initially keyed by event ID, storing the distance ledger row.
- `trips` stores event-time start/last/end timestamps, active/completed state, distance and event count. A partial unique index allows one active trip per tenant/OBU.
- Migration 001 creates global keys; migration 002 adds tenant scope and tenant-first indexes; migration 003 adds trip lifecycle tables and links; migration 004 adds tenant-scoped fleet metadata.

The two services share this schema in the local demo. Migration 002 adds a tenant registry, backfills existing rows into tenant 1, changes primary keys to `(tenant_id, obu_id)` or `(tenant_id, event_id)`, and adds tenant-first indexes. Migration 003 adds the event-time trip lifecycle. Migration 004 creates a tenant-owned vehicle metadata table keyed by `(tenant_id, obu_id)`. Vehicle rows do not authorize devices. Older telemetry baselines lack trustworthy source timestamps, so migration 003 creates approximate active trip timestamps and uses ordering sentinel `1`. There is no retention policy, partitioning, financial amount column or immutable invoice record.

- `tenants` and tenant-scoped `fleets`/`vehicles`, with unique constraints matching business identity.
- Durable `telemetry_events`/inbox identity so replay can be detected.
- Fleet/vehicle ownership relationships and explicit operator repair for late telemetry.
- Immutable ledger/invoice rows using integer minor units and currency, with reversal/adjustment semantics.

Migration 005 adds PostGIS zones, effective-dated tariffs, processed toll-event identity and immutable assessment snapshots. Migration 006 stores per-tenant/OBU/zone inside state so a vehicle is charged once per entry. Migration 007 indexes event-time ordering; migration 008 records processing sequence for deterministic segment reconstruction when timestamps tie. `PostgresStore.Insert` atomically writes aggregate distance, toll-event identity, state transitions and assessments under a tenant/OBU advisory lock. Replays return without applying a second state transition or charge. A late event rolls the transaction back.

Financial invoice rows, reversals/adjustments, retention, partitioning and payment reconciliation remain future requirements. Toll assessments are a prototype estimate from sampled GPS points and do not prove road usage.
