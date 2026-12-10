# ADR-028: Tenant-scoped fleet registry

**Status:** Accepted for the portfolio prototype (2026-12-10)

## Context

Operators need to inspect and maintain the vehicles associated with a tenant. The existing device credentials and OBU allowlists are configured separately; the new registry must not imply that registering a vehicle provisions credentials or authorizes telemetry.

## Decision

Store fleet metadata in PostgreSQL under composite key `(tenant_id, obu_id)`. Expose tenant-authenticated `GET /vehicles`, `POST /vehicles`, and `DELETE /vehicles?obu=...`. Use the authenticated principal for tenant scope; reject device credentials for fleet administration. Provide an in-memory implementation for local unit tests and volatile mode.

## Consequences

- Identical OBU numbers can exist in different tenants without colliding or leaking through list/delete queries.
- Vehicle metadata is visible in the embedded dashboard, which supports add, list, and remove.
- Registration does not change static device authentication, OBU allowlists, or telemetry acceptance. Credential provisioning and lifecycle remain future work.
- The registry stores descriptive metadata only; ownership transfers, audit history, soft deletion, and vehicle lifecycle state are not implemented.
