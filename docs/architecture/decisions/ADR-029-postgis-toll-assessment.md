# ADR-029: PostGIS toll zones and event-time assessments

**Status:** Accepted for the portfolio prototype (2026-12-10)

## Context

Distance-only totals do not model toll plazas or area-based tolling. The service now receives the last accepted GPS point alongside the distance event. A charge must be deterministic across Kafka retries, tenant-scoped, and based on the tariff effective when the telemetry event occurred.

## Decision

- Store tenant-owned `MultiPolygon` zones in PostGIS with SRID 4326, validate GeoJSON polygons on insertion, and index geometry with GiST.
- Use `ST_Covers(zone, point)` so a point on the boundary is treated as inside. Use `ST_Intersects(zone, segment)` to catch a vehicle segment that crosses a narrow zone between GPS samples.
- Assess on outside-to-inside entry or a segment crossing. Keep per-tenant/OBU/zone inside state to avoid charging once per GPS ping while a vehicle remains inside.
- Store tariff versions with integer minor units, ISO-style 3-letter currency, effective interval, and a PostgreSQL exclusion constraint preventing overlapping intervals for the same tenant/zone/vehicle class.
- Resolve event and tariff state in the same PostgreSQL transaction as the idempotent distance event insert. A transaction-scoped tenant/OBU advisory lock serializes state changes; the telemetry inbox key prevents replay from generating another charge.
- Send latitude/longitude in additive protobuf fields 6 and 7. Existing fields retain their numbers and meaning.

## Consequences and limits

- Every event, including events outside zones, is recorded in `processed_toll_events` so replay has a stable result.
- The first point observed inside a zone counts as entry because no earlier location is known. Segments that begin and end outside can still be charged if they intersect the polygon.
- A zone may be configured with multiple currency classes; overlapping zones can each create one charge. Route matching relies on GPS sample segments and cannot prove actual road use or distinguish a nearby frontage road.
- This is toll assessment, not financial billing. Immutable invoice documents, adjustments/reversals, payment collection, reconciliation, legal tariff approvals and external geofence validation remain future work.
- PostGIS and `btree_gist` are required in PostgreSQL mode. Docker Compose uses the official `postgis/postgis:15-3.7` image; schema migration 005 onward installs the required extensions.
