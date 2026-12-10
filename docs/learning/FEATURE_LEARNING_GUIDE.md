# Feature learning guide

The current implementation guides include [Feature 13: tenant fleet registry](features/13-tenant-fleet-registry.md), [Feature 14: PostGIS toll-zone assessment](features/14-postgis-toll-assessment.md), [Feature 15: bounded Kafka topic metadata retry](features/15-kafka-topic-metadata-retry.md), and [Feature 16: separate frontend](features/16-separate-frontend.md).

## Distance calculation: Haversine and per-vehicle state

### Business behavior

Each valid GPS point is compared only with the previous accepted point for the same tenant/OBU pair. Both tenant and OBU IDs must be positive. The first point initializes state and contributes zero kilometers. Subsequent points add great-circle distance in kilometers, using a mean Earth radius of 6,371.0088 km. A latitude outside `[-90, 90]`, longitude outside `[-180, 180]`, NaN, or infinity is rejected before state changes.

### Why Haversine

Latitude and longitude are angles, not planar distances. A one-degree longitude change is about 111 km at the equator, but progressively shorter toward the poles. Haversine converts the angular difference to an arc along a spherical Earth; it is suitable for this platform's distance accumulation and avoids treating degrees as kilometers. It remains a spherical approximation, not ellipsoidal survey-grade geodesy.

### Go concepts in this implementation

- `map[tenantOBU]coordinate` associates each tenant/OBU pair with its most recent accepted point. A single slice shared by all vehicles caused cross-vehicle contamination.
- `sync.Mutex` protects both lookup and update as one critical section. Without it concurrent Kafka processing could race or overwrite state inconsistently.
- Validation occurs before taking the lock and before state mutation, so rejected input cannot poison the next distance calculation.
- `math.Atan2` computes the central angle robustly. The Haversine intermediate is clamped to `[0, 1]` to account for floating-point rounding near antipodal points.
- The algorithm is O(1) per GPS point and retains O(number of active tenant/OBU pairs) in-memory state. Memory mode is lost on restart; PostgreSQL mode persists trip state and inbox results.

### Test evidence

`distance_calculator/service_test.go` covers first-point zero distance, same-position zero distance, a known one-degree equatorial arc, interleaved vehicles, invalid coordinate boundaries, non-finite input, and concurrent independent vehicle initialization. Focused RED/GREEN and race-test results are recorded in `TESTING_AND_TDD.md`.

### Current limitation

The PostgreSQL calculator applies an event-time ordering policy and splits a trip after an idle gap over 30 minutes; see [Feature 12](features/12-postgres-trip-lifecycle.md). Those lifecycle guarantees are PostgreSQL-only: local in-memory mode remains volatile and does not expose durable trips. Kafka broker authentication/ACLs, managed device identity, state bounds, credential lifecycle, and external penetration testing remain outstanding.

## Internal protobuf/gRPC aggregation

The current Kafka-to-aggregator call uses the versioned generated contract described in [Feature 08](features/08-protobuf-grpc-aggregator.md). Authenticated HTTP `/aggregate` and tenant-scoped `/invoice` remain for manual inspection. Review the feature guide before editing the wire schema; field numbers are compatibility identifiers. It also includes focused interview questions on error mapping, deadlines, idempotency and transport trade-offs.

## Tenant fleet registry

Feature 13 describes tenant-derived scoping, composite database keys, CRUD error behavior and the important separation between vehicle metadata and device credential provisioning: [tenant fleet registry](features/13-tenant-fleet-registry.md).

# Testing and TDD

## Haversine distance slice

### RED

Command: `GOCACHE=/tmp/fleettoll-go-cache go test -vet=off ./distance_calculator -run 'TestCalculatorService' -count=1`

Expected: failures demonstrate incorrect degree-as-distance behavior, cross-OBU state, and acceptance of invalid coordinates.

Actual: failed as expected. One degree along the equator returned `1` instead of about `111.1949266` km; interleaved OBU state returned `9` instead of `111.1949266` km; all invalid coordinate cases were accepted. `-vet=off` isolated the intended test failures from an unrelated pre-existing vet failure in the consumer logger.

A separate adversarial regression test was then added for OBU IDs `0` and `-1`.

Command: `GOCACHE=/tmp/fleettoll-go-cache go test -vet=off ./distance_calculator -run 'TestCalculatorServiceRejectsInvalidOBUIdentity' -count=1`

Actual: failed as expected because both identities were accepted before the fix.

### GREEN

Implemented validated coordinates, per-OBU previous-point state protected by a mutex, and Haversine kilometers.

Command: `GOCACHE=/tmp/fleettoll-go-cache go test ./distance_calculator -run 'TestCalculatorService' -count=1`

Actual: passed.

### REFACTOR and broader checks

Corrected `logrus.Errorf` formatting in `distance_calculator/consumer.go`, ran gofmt, and added concurrent OBU initialization coverage.

Commands and actual results:

- `GOCACHE=/tmp/fleettoll-go-cache go test -race ./...` — passed for all packages. The linker emitted a macOS `LC_DYSYMTAB` warning, but command exit status was 0.
- `GOCACHE=/tmp/fleettoll-go-cache go vet ./...` — passed.
- `GOCACHE=/tmp/fleettoll-go-cache make tdd PKG=./distance_calculator TEST=TestCalculatorServiceCalculatesHaversineKilometers` — passed; confirms the required Make target works for focused tests.

The new `make tdd PKG=... TEST=...` target runs a focused named Go test; it is a convenience command, not proof of RED/GREEN by itself.

## Remaining verification

No real Kafka or end-to-end test was run for this feature. The calculation path is a pure in-process service, and its state behavior has unit and race coverage; the consumer-to-aggregator delivery boundary still lacks infrastructure-backed integration tests. No penetration test, load test, or 1,000-device workload was run. This feature is therefore **IMPLEMENTED BUT NOT FULLY VERIFIED** under the master prompt's completion criteria.

## Adversarial review notes

Executed unit probes for latitude/longitude bounds, NaN, and invalid OBU IDs; all are rejected before state mutation after the fix. The in-memory map is protected by a mutex and was exercised under the race detector. The receiver now authenticates device credentials and scopes OBU IDs; the Kafka consumer still trusts broker payloads. A direct broker writer can spoof tenant/OBU data because Kafka ACLs are absent. Managed identity, bounded state lifecycle, broker controls and external review remain open. No external penetration test was performed.

## Tenant identity and authorization

Study the end-to-end tenant identity implementation, composite PostgreSQL keys, auth roles, protobuf field compatibility and open security limits in [Feature 09](features/09-tenant-isolation.md). Complete the private review exercises before changing this boundary.

The current recovery and client-demo additions are documented in [Feature 10: signed Kafka DLQ redrive](features/10-kafka-dlq-redrive.md) and [Feature 11: client dashboard and authenticated telemetry API](features/11-client-dashboard.md). Personal interview assignments remain in a local ignored directory and are not published.

PostgreSQL-backed trip segmentation, event-time boundaries and out-of-order handling are documented in [Feature 12](features/12-postgres-trip-lifecycle.md).
