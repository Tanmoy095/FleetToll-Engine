# Feature 11 — Client dashboard and authenticated telemetry API

**Status:** implemented for existing telemetry/distance capabilities; Kafka-backed browser end-to-end run pending.

## What a client can do

At `http://localhost:3000/`, a tenant operator can enter configured tenant and device credentials, choose an OBU, submit GPS points, view a prototype distance/amount summary, and inspect recent distance ledger events. The dashboard is embedded in the aggregator binary and works without a frontend package manager or external CDN.

## Request flow

1. The browser sends telemetry to the aggregator's same-origin `/api/telemetry` proxy using the device bearer credential.
2. The fixed proxy forwards to receiver `POST /telemetry`. The receiver validates the device role, JSON content type and size, required fields, coordinate ranges, server-assigned tenant and OBU allowlist.
3. The existing Kafka producer writes with `tenantID:OBUID` as the message key and waits for broker delivery confirmation.
4. The calculator processes the event and writes distance through the existing idempotent PostgreSQL/gRPC path.
5. The browser polls the authenticated `/invoice` and `/invoice/events` endpoints with a separate tenant operator credential.

## Important implementation points

- `aggregator/dashboard.go` embeds assets, sets the dashboard CSP, serves the root page and restricts reverse proxying to one configured receiver target/path.
- `aggregator/ui/` contains the responsive browser interface. It keeps tokens in JavaScript memory, clears the password fields after use, and uses `textContent` for event IDs rather than injecting server strings as HTML.
- `data_receiver/main.go` adds strict, authenticated HTTP telemetry ingestion that shares the validation and producer behavior of WebSocket ingestion.
- `aggregator/main.go` exposes a tenant-scoped event-history route; `aggregator/store.go` and `aggregator/postgres_store.go` provide deterministic bounded reads.
- `/invoice/events` is ordered by event timestamp and event ID, and its SQL predicate includes tenant and OBU.

## Business and scope

This makes the existing telemetry-to-distance slice demonstrable to an interviewer. The displayed amount is the current prototype `10 × distance` estimate; the system has no toll-zone geospatial assessment, configurable pricing, immutable monetary ledger, or external statement reconciliation. The UI does not claim those features.

## Verification evidence

- RED: `TestHTTPIngestionAuthenticatesAndDerivesTenant` first failed with HTTP 404 on the absent route after sandbox loopback was enabled.
- RED: `TestTenantCanReadOwnDistanceEventHistory` first failed with HTTP 404 for the absent route.
- GREEN: `go test ./aggregator ./data_receiver -count=1` passed after implementation; includes auth/role/OBU/coordinate cases, history response, embedded page/assets/CSP and proxy forwarding.
- PostgreSQL integration: `DATABASE_TEST_URL='postgres://tanmoy0095@/fleettoll_verify?host=/tmp&sslmode=disable' go test -tags=integration ./aggregator -run '^TestPostgresStoreReturnsRecentEventsScopedAndOrdered$' -count=1` passed against an isolated temporary PostgreSQL 14.18 database.
- Refactor: the receiver reuses existing strict telemetry parsing and validation for both WebSocket and HTTP paths; the aggregator proxy has one fixed destination and one fixed path; memory and PostgreSQL stores expose the same bounded history operation.
- Kafka integration for browser ingestion has not run; local Docker/Kafka is unavailable. No performance claim is made.

## Security and remaining work

The static UI is public but contains no credentials. API reads and telemetry writes retain their existing bearer authentication. The narrow proxy does not accept a user-controlled URL. Device tokens are not placed in URL/query strings or local storage. This local shared-secret setup is still a prototype; use managed sessions, TLS, credential revocation, rate limits, and a hardened service network before production. Run the full browser-to-Kafka-to-PostgreSQL flow when broker services are available.
