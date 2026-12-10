# FleetToll User Manual

FleetToll is a portfolio demonstration of a fleet telemetry and toll-assessment workflow. This manual explains the problem it models, how to use the local dashboard, what each screen does, and which operations remain engineering-only.

## The problem FleetToll models

Fleet operators receive location updates from many vehicles. Those updates can be duplicated, delayed, or delivered while a service is restarting. A distance or toll record should not be lost or counted twice just because delivery was repeated. Operators also need to connect an assessed charge to the vehicle, zone, tariff, and telemetry event that caused it.

FleetToll demonstrates a path from an authenticated GPS point to a durable distance record and a toll assessment. Kafka buffers telemetry; the distance calculator processes it; PostgreSQL stores tenant-scoped event and trip state; PostGIS matches points to toll zones; and the aggregator exposes tenant-authorized records to this browser dashboard. This is an engineering prototype, not a payment processor or production fleet-management product.

## Start and open the dashboard

Follow the repository [README](../README.md#run-locally) to start the required local services and configure credentials. The browser client is a separate project in `frontend/` and the Go API runs separately.

- Dashboard: `http://localhost:5173/`
- Frontend API proxy: same origin, under `/api/`
- Go aggregator HTTP API: `http://localhost:3000/` (service API; it does not serve the web page)
- Device ingestion: the dashboard sends authenticated HTTP telemetry through the local proxy. The receiver also supports a WebSocket endpoint for non-browser clients.

The dashboard requires a tenant operator token, a device token, and an OBU ID allowed by that device token. These credentials are configured by the operator; the repository does not ship working secrets. The page holds the tokens in memory for the current tab and clears the password fields after connection. Reloading the page requires reconnecting.

## Typical workflow

1. **Connect a workspace.** Enter the tenant operator token, device token, and an OBU ID. The operator credential authorizes tenant-scoped reads and configuration. The device token authorizes telemetry for its configured OBU allowlist.
2. **Review the fleet.** The fleet registry lists vehicles belonging to the authenticated tenant. Register a vehicle with OBU ID, display name, and vehicle type. Remove a registry record with its row action. Registry metadata does not provision device credentials or expand the device token's OBU allowlist.
3. **Configure a toll zone.** Enter a unique zone name, GeoJSON Polygon or MultiPolygon in longitude/latitude order (WGS84), vehicle class, currency, and the initial amount in minor units. The zone and its initial tariff are saved in PostgreSQL/PostGIS.
4. **Schedule a tariff change.** Choose a zone and vehicle class, amount in minor units, currency, and effective date/time. Events are assessed using the tariff effective at the event timestamp. Do not schedule overlapping periods for the same zone and class.
5. **Send telemetry.** Set latitude and longitude and choose **Publish location**. **Simulate next point** moves longitude east by 0.001 degrees and publishes another point. The first accepted point establishes the distance baseline; later accepted points contribute great-circle distance. A point covered by a toll zone can create an assessment. Repeated delivery of the same event identity is protected by the backend's idempotency rules.
6. **Review results.** Refresh or reconnect to read the distance estimate, recent event ledger, trips, fleet registry, zones, and toll-assessment ledger. Trips close after the configured event-time idle gap. A zone charge is associated with the triggering event and tariff.

## Dashboard and backend capability map

Every tenant-facing HTTP operation currently implemented by the Go aggregator has a dashboard path through the frontend's same-origin allowlist:

| User task | Dashboard area | Backend operation |
|---|---|---|
| Submit a device location | Live telemetry | `POST /api/telemetry` |
| View prototype distance and amount summary | Overview | `GET /invoice?obu=…` |
| Inspect recent distance events | Distance ledger | `GET /invoice/events?obu=…&limit=…` |
| Review trip lifecycle and totals | Recent vehicle trips | `GET /trips?obu=…&limit=…` |
| List, register, or remove tenant vehicle metadata | Fleet registry | `GET`, `POST`, `DELETE /vehicles` |
| List or create a toll zone and its initial tariff | Tolling configuration | `GET`, `POST /toll-zones` |
| Schedule an event-time tariff | Tolling configuration | `POST /toll-tariffs` |
| Review recent toll assessments | Assessment ledger | `GET /toll-assessments?obu=…&limit=…` |

The frontend server maps only these routes and methods. Requests retain the user's bearer credential and are scoped by the backend to its tenant/OBU authorization. This avoids exposing the aggregator's internal gRPC port or allowing browser code to choose arbitrary backend URLs.

### Backend capabilities intentionally kept out of the client UI

The following are internal service or operator workflows rather than tenant dashboard actions:

- `AggregatorService.AggregateDistance` (gRPC) and service-token-protected `POST /aggregate` are calculator-to-aggregator interfaces. They are not user actions and are not proxied to the browser.
- Kafka DLQ inspection and signed redrive are performed with `scripts/dlq_redrive`. Redrive requires selecting a precise DLQ offset, validating signed provenance, confirming durable PostgreSQL idempotency, and writing an operator audit file. It is intentionally not an unaudited browser button.
- Device credential provisioning, rotation, and changes to OBU allowlists are manual operational configuration. Fleet registry edits do not change authentication policy.
- Kafka topic administration, schema/migration operations, and service startup are performed by the operator using the documented command line and Compose workflow.

These controls are not tenant-facing backend features; adding them to the UI would require a separate privileged operator identity, authorization model, audit design, and review.

## Understanding the numbers

- **Distance** is calculated from consecutive accepted GPS points using great-circle distance. GPS error and implausible routes can make it differ from road distance.
- **Prototype estimate** uses the current demonstration rule documented beside the metric. It is not a final invoice, currency conversion, payment request, or accounting record.
- **Toll amount** is represented in integer minor units and uses the zone/tariff snapshot selected for the event. For BDT, an amount of `500` means 500 poisha (5 taka), not 500 taka.
- **Event time** determines trip ordering and tariff selection. A late point older than the active baseline may be rejected or quarantined according to the processing path.
- **Delivery semantics** are at-least-once. Kafka, PostgreSQL, and gRPC do not share one distributed transaction; the system uses event identity and idempotent database writes to make retries safe.

## Troubleshooting

| Symptom | Likely cause | What to check |
|---|---|---|
| Dashboard does not load | Frontend server is stopped | Run `npm start` from `frontend/` and open port 5173. |
| Workspace connection is rejected | Wrong token, wrong credential role, or tenant mismatch | Check `FLEETTOLL_TENANT_API_KEYS` and use the tenant-role token in the operator field. |
| Telemetry returns an error | Device token does not allow this OBU, receiver is stopped, or Kafka is unavailable | Check device `obu_ids`, receiver logs, broker health, and the browser's telemetry message. |
| Telemetry is accepted but ledger does not change | Kafka consumer may be starting, retrying metadata, or unable to reach the aggregator | Check calculator logs, consumer group/topic setup, and gRPC target/token. Refresh after processing recovers. |
| Toll zone or tariff operations fail | Aggregator is using memory mode, PostgreSQL is unavailable, or PostGIS migration is missing | Set `DATABASE_URL`, start the Compose PostgreSQL service, and check migrations and aggregator logs. |
| No assessment appears | The point did not enter a matching enabled zone, vehicle class does not match, or no tariff was effective at event time | Check the GeoJSON coordinates, class, tariff effective time, and assessment ledger. |
| Fleet record exists but device cannot send | Fleet registry metadata does not provision credentials | Configure the device credential and OBU allowlist separately. |

## Current scope and limitations

The dashboard demonstrates fleet metadata, telemetry submission, distance events, trip history, toll zones, tariffs, and toll assessments. It does not provide financial invoice issuance, payment collection, reconciliation, device provisioning, production identity/session management, observability dashboards, or privileged DLQ administration. The local sample credentials and Compose passwords are for development only. Do not use this prototype for real toll collection or financial decisions.

For architecture, test evidence, known gaps, and planned work, see the [project README](../README.md), [architecture docs](architecture/), and [implementation roadmap](IMPLEMENTATION_ROADMAP.md).
