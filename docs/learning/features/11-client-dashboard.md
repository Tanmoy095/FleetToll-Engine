# Feature 11 — Client dashboard and authenticated telemetry API

**Status:** historical implementation guide. The original embedded layout was separated into `frontend/` by Feature 16; current setup and tests are documented there.

## What a client can do

The current dashboard is at `http://localhost:5173/`. See [Feature 16](16-separate-frontend.md) for the separate frontend server, proxy boundary and current verification. This guide preserves the original API/client behavior and implementation history.

## Request flow

1. The browser sends telemetry to the aggregator's same-origin `/api/telemetry` proxy using the device bearer credential.
2. The fixed proxy forwards to receiver `POST /telemetry`. The receiver validates the device role, JSON content type and size, required fields, coordinate ranges, server-assigned tenant and OBU allowlist.
3. The existing Kafka producer writes with `tenantID:OBUID` as the message key and waits for broker delivery confirmation.
4. The calculator processes the event and writes distance through the existing idempotent PostgreSQL/gRPC path.
5. The browser polls the authenticated `/invoice` and `/invoice/events` endpoints with a separate tenant operator credential.

## Important implementation points

- Current UI files are in `frontend/`, with static serving and allowlisted API proxying in `frontend/server.mjs`.
- `data_receiver/main.go` adds strict, authenticated HTTP telemetry ingestion that shares the validation and producer behavior of WebSocket ingestion.
- `aggregator/main.go` exposes a tenant-scoped event-history route; `aggregator/store.go` and `aggregator/postgres_store.go` provide deterministic bounded reads.
- `/invoice/events` is ordered by event timestamp and event ID, and its SQL predicate includes tenant and OBU.

## Business and scope

The original UI first exposed telemetry-to-distance. The current client also exposes prototype toll zone/tariff administration and assessment history; financial invoices and reconciliation remain unimplemented and are not represented as available workflows.

## Verification evidence

- RED: `TestHTTPIngestionAuthenticatesAndDerivesTenant` first failed with HTTP 404 on the absent route after sandbox loopback was enabled.
- RED: `TestTenantCanReadOwnDistanceEventHistory` first failed with HTTP 404 for the absent route.
- GREEN: `go test ./aggregator ./data_receiver -count=1` passed after implementation; includes auth/role/OBU/coordinate cases, history response, embedded page/assets/CSP and proxy forwarding.
- PostgreSQL integration: `DATABASE_TEST_URL='postgres://tanmoy0095@/fleettoll_verify?host=/tmp&sslmode=disable' go test -tags=integration ./aggregator -run '^TestPostgresStoreReturnsRecentEventsScopedAndOrdered$' -count=1` passed against an isolated temporary PostgreSQL 14.18 database.
- Refactor: the receiver reuses existing strict telemetry parsing and validation for both WebSocket and HTTP paths; the aggregator proxy has one fixed destination and one fixed path; memory and PostgreSQL stores expose the same bounded history operation.
- Kafka integration for browser ingestion has not run; local Docker/Kafka is unavailable. No performance claim is made.

## Security and remaining work

The static UI is public but contains no credentials. API reads and telemetry writes retain their existing bearer authentication. The narrow proxy does not accept a user-controlled URL. Device tokens are not placed in URL/query strings or local storage. This local shared-secret setup is still a prototype; use managed sessions, TLS, credential revocation, rate limits, and a hardened service network before production. Run the full browser-to-Kafka-to-PostgreSQL flow when broker services are available.
