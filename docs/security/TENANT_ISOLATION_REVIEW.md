# Tenant isolation and authentication review

**Date:** 2026-12-10 (fleet-registry and PostGIS toll addendum)
**Scope:** tenant-aware telemetry ingestion, Kafka identity, calculator persistence, aggregator HTTP/gRPC boundaries, invoice reads, fleet CRUD, and toll-zone/tariff/assessment APIs. This is an engineering review, not an external penetration test.

## Controls reviewed

- WebSocket route rejects absent/unknown bearer credentials. Only device-role credentials can send telemetry; the payload OBU ID must be in the credential allowlist. The receiver assigns the tenant ID; strict JSON rejects `tenantID` from a device frame.
- Invoice route requires a credential. Only tenant-role credentials can read; lookup uses authenticated tenant ID and requested OBU ID.
- Aggregate HTTP and internal gRPC enforce the service bearer token. Token length is checked at startup and comparisons use SHA-256 digests with constant-time compare.
- Postgres access paths, composite keys and the Kafka key include tenant identity. Startup validates configured tenant IDs in PostgreSQL.
- Regression tests prove same OBU and event ID can coexist in two tenants and invoice totals remain isolated; missing/wrong/device-role invoice credentials are rejected.
- Fleet `GET`/`POST`/`DELETE` derives tenant scope from the authenticated principal; PostgreSQL filters by tenant and uses `(tenant_id, obu_id)` as the registry primary key. Regression checks cover cross-tenant visibility, duplicate IDs and device-role denial.
- Toll zone and tariff APIs derive tenant scope from the operator credential. Zone reads and spatial assessment query by tenant; PostGIS validates stored geometries. Toll event identity, inside-state and assessment uniqueness are tenant-scoped, and a tenant/OBU transaction lock serializes events. Integration coverage checks cross-tenant isolation, boundary/crossing behavior and replay idempotency.

## Findings and residual risks

| ID | Severity | Status | Finding |
|---|---|---|---|
| TEN-01 | High before remote exposure | Open | Shared bearer credentials are configured as plaintext environment values. Rotation, revocation, secret-manager integration, TLS/mTLS and audit are absent. Keep the gRPC listener loopback-only and terminate TLS before any remote HTTP exposure. |
| TEN-02 | Medium | Open | The internal service token grants cross-tenant aggregate authority. Only the trusted calculator should possess it; no caller-level tenant allowlist exists at this boundary. |
| TEN-03 | Medium | Open | Old Kafka/protobuf messages without tenant ID map to tenant 1. This aids local compatibility but can misclassify untrusted legacy traffic. Remove after data migration and producer upgrade. |
| TEN-04 | Medium | Open | Tenant provisioning is currently manual SQL and credential changes require coordinated environment updates/restarts. There is no lifecycle/audit API. |
| TEN-05 | Medium | Open | No explicit rate limit or maximum WebSocket session duration is added in this increment; credential brute force and resource exhaustion require deployment controls. |
| TEN-06 | Low | Open | Credentials are hashed in memory but raw tokens remain in process environment/config memory and are not individually revocable without restart. |
| TEN-07 | Medium | Open | Fleet registry permits hard deletion with no audit record or operator sub-role; metadata management is not connected to device credential provisioning. Add auditable lifecycle and authorization before operational use. |
| TEN-08 | Medium | Open | Toll assessment trusts GPS samples and configured polygons; it cannot prove that the vehicle used the tolled road. Spoofed/noisy coordinates or sparse samples can create false or missed charges. Add confidence checks, map/road context and an audited correction workflow before financial use. |

## Verification status

Current toll addendum verified 2026-12-10/11: `go test ./...`, `go test -race ./...`, `go vet ./...`, and full tagged aggregator PostgreSQL/PostGIS integration passed against a fresh isolated database. HTTP smoke verified dashboard delivery, auth rejection and tenant toll zone/tariff/assessment routes. A local Kafka 4.0.0 happy path reached the toll assessment ledger through receiver, calculator and gRPC. The tagged DLQ/redrive drill and performance test were not run. Earlier verification notes below apply to their stated revision. This remains an adversarial self-review, not an independent or external audit.
