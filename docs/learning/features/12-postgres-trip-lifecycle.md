# Feature 12 — PostgreSQL trip lifecycle

**Status:** implemented in PostgreSQL mode; real SQL integration passes; Kafka-backed execution is pending a local broker.

## Business behavior

Distance points now belong to trips. A first accepted point starts a trip and initializes a zero-distance baseline. Subsequent points within 30 minutes add Haversine distance to that trip. If the next point is more than 30 event-time minutes later, the previous trip completes at its last point and the new point starts another trip with zero distance. The system does not count the idle jump as driving. A new point older than the accepted baseline is rejected instead of moving vehicle state backward.

## Transaction and schema

Migration `003_trip_lifecycle.sql` adds:

- `trips`: tenant/OBU, start/last/end times, state, accumulated km and event count.
- `trip_state.active_trip_id` and `last_event_unix`.
- `processed_telemetry.trip_id` for new processed events.
- A partial unique index enforcing one active trip per tenant/OBU.

`PostgresCalculator.CalculateEventAt` uses the original Kafka timestamp. It first acquires the existing transaction-scoped tenant/OBU advisory lock and checks the replay inbox. For a new event, the transaction updates trip, coordinate baseline and processed event together. PostgreSQL rollback prevents a partially applied trip transition. Duplicate event IDs return the saved distance before any trip mutation.

## Ordering and migration caveats

An event older than the latest accepted event is rejected and quarantined by the existing consumer. This is a deliberate policy; buffering/reordering requires a watermark and correction semantics. The trip closes lazily when a later point demonstrates the 30-minute gap. Old `trip_state` rows do not retain original Kafka timestamps, so migration creates approximate active trips from `updated_at` and sets the event-order sentinel to `1` until a new event arrives.

## Client surface

Tenant operators can call `GET /trips?obu=<id>&limit=<1..100>` or view recent trip status, start/last point, distance and event count on the embedded dashboard. The route filters by authenticated tenant and requested OBU. Memory-only mode has no durable trip lifecycle and returns no trip rows.

## TDD and verification

- RED: the tagged integration test initially failed to compile because `CalculateEventAt`, the idle-timeout field, and `ErrOutOfOrderTelemetry` were not implemented.
- GREEN: `DATABASE_TEST_URL='postgres://tanmoy0095@/fleettoll_verify?host=/tmp&sslmode=disable' go test -tags=integration ./distance_calculator -run '^TestPostgresTripLifecycleSplitsIdleGapsAndRejectsLatePoints$' -count=1 -timeout=60s` passed.
- Unit: `go test ./...` passes, including stable event-time forwarding, tenant trip API role/limit checks and dashboard code.
- PostgreSQL: `go test -tags=integration ./aggregator ./distance_calculator -run '^TestPostgres' -count=1 -timeout=60s` passed against the isolated local PostgreSQL database; it covers migration and actual SQL.
- Race/static checks are recorded in the root README for the final checkpoint. No performance test was run.
- Kafka integration could not be executed because Docker is not available and no broker is listening.

## Engineering decisions and residual risks

The unique active-trip index is the final database guard; the advisory lock serializes a vehicle's read/modify/write sequence. The event time, not process clock, defines idle gaps so retries remain deterministic. The threshold is fixed at 30 minutes, late events are not repaired/reordered, trips are not timer-closed, and legacy trip timestamps are approximate. Review [ADR-027](../../architecture/decisions/ADR-027-postgres-trip-lifecycle.md) and the tagged integration scenario before changing those semantics.

This feature adds durable trip sessions only. It does not implement toll-zone crossing, pricing, route matching, fleet management or a financial charge ledger.
