# Feature 14: PostGIS toll-zone assessment

## Business problem

Distance-only billing cannot represent bridge, tunnel, or congestion-zone tolls. This feature lets a tenant define a polygon and event-time tariff, then records a tenant-scoped charge when an accepted vehicle location enters or crosses that zone.

## End-to-end flow

1. The browser dashboard sends telemetry to the receiver.
2. Kafka preserves per-tenant/OBU ordering. The distance calculator attaches the accepted point coordinates to the existing distance event.
3. Additive protobuf fields 6 and 7 carry latitude and longitude through the authenticated gRPC call.
4. The aggregator transaction writes the distance event, records the toll-event identity, obtains a tenant/OBU advisory lock, evaluates PostGIS geometry and event-time tariff, updates inside/outside state, and writes any charges.
5. Kafka offset commit happens only after the aggregator succeeds. Replays read the existing event identity and do not write another charge.

## API and dashboard

- `GET /toll-zones`: current tenant's zones and the active default (`*`) rate.
- `POST /toll-zones`: create a GeoJSON Polygon/MultiPolygon and initial tariff. The request includes `name`, `geometry`, `vehicleType`, `amountMinor`, `currency`; `effectiveFrom` is optional and defaults to now.
- `POST /toll-tariffs`: schedule a tariff for `zoneID`, `vehicleType`, `amountMinor`, `currency`, and RFC3339 `effectiveFrom`.
- `GET /toll-assessments?obu=<id>&limit=<1..100>`: recent charges for the authenticated tenant and OBU.
- The embedded dashboard provides zone creation, tariff scheduling, and the recent assessment ledger. Telemetry publishing remains connected to the receiver/Kafka stack; without those services it reports an ingestion failure instead of fabricating an assessment.

## Spatial and pricing rules

- Coordinates use GeoJSON longitude/latitude order and SRID 4326.
- `ST_Covers` includes the polygon boundary; `ST_Intersects` detects a segment that crosses the zone between samples.
- A first observed point inside counts as entry. Subsequent points inside do not charge again. A point outside resets the vehicle-zone state; a later entry can charge again.
- Each zone has an independent charge state. A point or segment can charge multiple overlapping zones.
- Tariffs are selected at Kafka event time. An exact vehicle-class rate overrides `*`; otherwise the default rate applies.
- Amounts are integer currency minor units. The assessment row snapshots amount, currency, tariff ID and event ID.

## Verification

`TestPostgresTollAssessmentUsesCoveredGeometryAndEventTimeTariff` runs against real PostGIS. It covers a boundary point, staying inside without repeat charge, exiting and re-entering under a later tariff, an outside point, segment crossing, event replay, late-event rollback, invalid geometry, tariff overlap rejection, and tenant isolation. gRPC unit tests verify latitude/longitude survive protobuf serialization. Full test/race/vet gates are recorded in the roadmap for the checkpoint that includes this feature.

On 2026-12-11, the local happy path was exercised through the embedded dashboard proxy, Kafka 4.0.0, the receiver, calculator, authenticated gRPC and PostgreSQL/PostGIS. The assessment API then returned a 500 BDT charge for the configured Dhaka demo zone. This is a local integration smoke, not the tagged DLQ/redrive drill or a load test.

## Tradeoffs and open work

Point/segment matching is a prototype: GPS noise, map matching, parallel frontage roads, GPS spoofing, and sampling gaps can produce false tolls or missed crossings. Production systems need road/network context, confidence rules, correction workflows, audited tariff publishing, immutable billing, reconciliation, and field verification. The first point inside a zone is treated as an entry because the system has no prior location.
