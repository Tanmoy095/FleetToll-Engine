# ADR-026: Client dashboard and authenticated telemetry API

**Status:** Implemented; unit and PostgreSQL integration checks pass; full Kafka end-to-end demo is pending broker availability
**Date:** 2026-12-10

**Superseded in part by:** [ADR-031](ADR-031-standalone-frontend.md). The API/authentication decisions remain current; the embedded asset hosting choice has been replaced by the separate `frontend/` server.

## Context

The backend has authenticated WebSocket telemetry ingestion and a tenant-authenticated invoice API, but a recruiter/client has no browser interface to exercise the working pipeline. A browser also cannot attach arbitrary Authorization headers to a native WebSocket handshake. A demo UI must avoid putting tenant/device secrets in source control or persistent browser storage and must preserve the existing server-side tenant/OBU checks.

## Decision

- Embed static HTML, CSS and JavaScript in the aggregator binary and serve it at `/` on the same origin as the tenant API.
- Add `POST /telemetry` to the receiver. It requires the existing device bearer credential, strict JSON content type/size/schema, server-derived tenant identity and the same OBU allowlist and coordinate checks as WebSocket ingestion. It publishes through the existing Kafka producer and responds only after producer delivery acknowledgment.
- Expose it to the dashboard through one fixed same-origin aggregator proxy route `/api/telemetry`. The request target is configured by `DATA_RECEIVER_HTTP_TARGET`; callers cannot select an arbitrary proxy destination. The receiver remains responsible for authentication and validation.
- Add `GET /invoice/events?obu=...&limit=...` protected by tenant credentials. The query returns at most 100 newest events and scopes SQL by tenant and OBU. Memory mode sorts a matching snapshot before limiting.
- Keep both credential values in JavaScript memory only; clear the password fields after connection and do not use local storage. The static page uses a restrictive content security policy.
- Label the amount as a prototype estimate using the existing `10 × distance` demo rule. Do not represent it as an assessed toll or financial invoice.

## Alternatives

1. Call receiver and aggregator ports directly from the browser. Rejected because that requires cross-origin policy and creates a less simple demo configuration.
2. Put a permanent device token in a query parameter for browser WebSocket. Rejected because URLs can leak into logs/history and the WebSocket API lacks custom headers.
3. Add an unauthenticated telemetry endpoint for the dashboard. Rejected because it would bypass device identity and OBU authorization.
4. Build a separate React toolchain. Deferred to keep a small, reproducible demo with no runtime asset/CDN dependency.

## Consequences and limits

The UI makes existing APIs visible; it does not add toll-zone CRUD, geofencing, tariff management, financial invoices or reconciliation. The in-memory token lifetime is the open tab lifetime and the local auth scheme has no rotation/revocation or browser session issuance. The proxy has no independent auth, so the receiver must remain reachable only on a trusted network and must enforce its device auth; the current default is loopback. The dashboard displays recent distance events, not GPS history. Full end-to-end operation still requires Kafka, PostgreSQL, receiver and aggregator processes.

## Verification

Unit tests cover device authentication, tenant derivation, role/OBU scope, strict payload and coordinate rejection, bounded event-history API, embedded static assets/CSP and proxy path/auth forwarding. A tagged PostgreSQL integration test covers tenant-scoped event-history ordering. The dashboard compiles into the Go service. The full Kafka-backed browser flow has not been executed because Docker is unavailable and no broker is listening.
