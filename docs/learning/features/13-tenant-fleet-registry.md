# Feature 13: Tenant-scoped fleet registry

## Business problem

Tenant operators need one place to see which OBUs represent their vehicles. The telemetry credential allowlist currently lives in deployment configuration, so this registry records vehicle metadata but does not create credentials or grant a device access.

## Contract and implementation

- `GET /vehicles?limit=...` returns at most 200 vehicles for the bearer credential's tenant.
- `POST /vehicles` accepts `obuID`, `displayName`, and `vehicleType`; duplicate OBU IDs within one tenant return `409`.
- `DELETE /vehicles?obu=...` removes one row in the authenticated tenant; missing rows return `404`.
- PostgreSQL migration 004 creates `(tenant_id, obu_id)` as the primary key and applies basic database checks. All reads and deletes include tenant ID.
- The separate `frontend/` application presents create/list/delete controls and keeps the tenant token in page memory.

## Engineering tradeoffs

Tenant scoping is derived from the credential middleware and never accepted from the request body. A composite key allows tenants to reuse numeric OBU identifiers. The prototype uses hard deletion to keep this small; production vehicle identity needs audited lifecycle changes, transfer semantics, credential rotation, and an operator role distinct from a broad tenant token.

## Verify

`go test ./aggregator` covers authenticated CRUD, duplicate handling, device-role denial, and cross-tenant isolation. The tagged PostgreSQL test checks migration-backed CRUD and tenant filtering when `DATABASE_TEST_URL` is set. Frontend JavaScript syntax is checked with `node --check frontend/assets/dashboard.js`.
