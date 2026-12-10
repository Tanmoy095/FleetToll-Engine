# Feature 16: Separate browser frontend from backend APIs

## Business and engineering purpose

The demo must be easy to show without mixing browser files into the Go service. `frontend/` owns the user interface and a small local static/API-proxy server. The Go `aggregator` owns JSON APIs, persistence and gRPC only.

## Data flow

1. The browser loads `frontend/index.html` and `/assets/*` from `http://localhost:5173`.
2. `frontend/assets/dashboard.js` sends same-origin requests to `/api/...`.
3. `frontend/server.mjs` allows only documented routes/methods and forwards bearer credentials, query and body to the Go API at `http://127.0.0.1:3000`.
4. The Go API validates tenant credentials. Its `/api/telemetry` route forwards to the configured receiver, which validates device role, tenant and OBU allowlist before publishing to Kafka.
5. Tenant reads reach the API's invoice/event/trip/fleet/toll routes; the frontend does not access PostgreSQL directly.

## Important files

- `frontend/index.html`, `frontend/assets/dashboard.css`, `dashboard-extras.css`, `dashboard.js`: browser UI.
- `frontend/server.mjs`: static server, CSP/security headers, backend target configuration, API route/method allowlist and reverse proxy.
- `aggregator/main.go`: backend API routes only. The aggregator no longer includes static files.
- `aggregator/dashboard.go`: the backend-owned, fixed-target telemetry proxy to the receiver.

## TDD and verification

- Baseline before the split: the dashboard was embedded by `aggregator/dashboard.go` and served at backend `/` and `/assets/*`.
- The frontend boundary is checked by `TestBackendDoesNotServeFrontendAssets` and Node integration tests.
- `node --check frontend/server.mjs` and `node --check frontend/assets/dashboard.js` validate JavaScript syntax.
- `node --test frontend/server.test.mjs` verifies static delivery and CSP, API routing/body/query/auth forwarding, method/path rejection and traversal handling.
- `go test ./aggregator` verifies backend routes remain separate and the existing API authorization behavior remains intact.
- Full functional smoke must verify tenant UI flows through the frontend port and telemetry can still reach the receiver/Kafka/PostGIS pipeline.

## Security review

| ID | Attack scenario | Result | Severity | Remaining risk |
|---|---|---|---|---|
| UI-01 | Request an unlisted backend path through `/api/admin` | Rejected with 404 by the frontend route allowlist | Low | Keep the route table explicit as APIs are added. |
| UI-02 | Use an unsupported method on a known route | Rejected with 405 and `Allow` header | Low | Backend still independently validates methods. |
| UI-03 | Traverse static root using encoded `..` | Resolved path is checked against the frontend root; returns an error/404 | Low | Re-test if static routing changes. |
| UI-04 | Access backend root and `/assets/*` directly | Backend returns 404; frontend assets exist only on the frontend port | Informational | A reverse proxy in production must preserve this separation. |
| UI-05 | Missing/invalid tenant or device token | Proxy does not authorize; backend/receiver auth rejects the request | Low | Local shared bearer tokens and lack of TLS remain prototype risks. |

No dependency scanner or external penetration test is claimed. The frontend has no third-party npm dependencies. Local integration results are recorded after the current run.

## Trade-offs and interview explanation

This design avoids CORS by keeping the browser's API calls same-origin to the standalone frontend proxy. The API stays responsible for identity and authorization; proxying is routing only. A production deployment would normally put a hardened gateway or static hosting layer in this position.

## Knowledge check

1. Why does the proxy still need an allowlist if the backend authenticates each request? It limits exposed routing surface and prevents the frontend server becoming an arbitrary open proxy.
2. Why does same-origin not replace backend auth? Any client can call the API directly; origin checks are not an identity proof.
3. What changes when adding an API endpoint? Add/verify the backend route, add the frontend method/path mapping, then test authorization and same-origin forwarding.

## Practical exercise

Add a UI-supported GET endpoint to the allowlist with a bounded query parameter. Write the Node proxy test first, then add the backend handler and prove tenant isolation using the existing real PostgreSQL integration test pattern.
