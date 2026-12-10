# Documentation guide

This index describes what each documentation area covers. Current implementation status is maintained in the root README and `IMPLEMENTATION_ROADMAP.md`. Older ADRs and feature notes preserve the reasoning/evidence from the date they were written; they now link to the later decisions that supersede them.

## Start here

- [Project overview, setup, configuration, verification, status and roadmap](../README.md)
- [User manual: problem, dashboard workflows, feature map and troubleshooting](USER_MANUAL.md)
- [Implementation roadmap and latest verification gates](IMPLEMENTATION_ROADMAP.md)
- [High-level architecture](architecture/HLD.md)
- [Low-level design and current contracts](architecture/LLD.md)
- [Tenant isolation and authentication decision](architecture/decisions/ADR-023-tenant-isolation-and-auth.md)

## Architecture decisions

- [HTTP validation boundary](architecture/decisions/ADR-016-aggregator-http-boundary.md)
- [WebSocket connection lifecycle](architecture/decisions/ADR-017-websocket-connection-isolation.md)
- [Tenant/OBU Kafka key](architecture/decisions/ADR-018-keyed-kafka-telemetry-publishing.md)
- [Legacy HTTP client](architecture/decisions/ADR-019-context-aware-aggregator-client.md)
- [Kafka offset lifecycle](architecture/decisions/ADR-020-kafka-consumer-offset-lifecycle.md)
- [PostgreSQL replay safety](architecture/decisions/ADR-021-postgres-inbox-and-idempotent-distance-ledger.md)
- [Protobuf/gRPC contract](architecture/decisions/ADR-022-internal-grpc-aggregator.md)
- [Tenant isolation/auth](architecture/decisions/ADR-023-tenant-isolation-and-auth.md)
- [Bounded Kafka retries and dead-letter quarantine](architecture/decisions/ADR-024-kafka-retry-and-dead-letter-quarantine.md)
- [Signed Kafka DLQ inspection and controlled redrive](architecture/decisions/ADR-025-signed-dlq-redrive.md)
- [Embedded client dashboard and API boundary](architecture/decisions/ADR-026-client-dashboard-api-boundary.md)
- [PostgreSQL event-time trip lifecycle](architecture/decisions/ADR-027-postgres-trip-lifecycle.md)
- [Tenant-scoped fleet registry](architecture/decisions/ADR-028-tenant-fleet-registry.md)
- [PostGIS toll assessment and event-time tariffs](architecture/decisions/ADR-029-postgis-toll-assessment.md)
- [Separate frontend and backend API proxy](architecture/decisions/ADR-031-standalone-frontend.md)
- [Bounded Kafka topic-metadata retries](architecture/decisions/ADR-030-bounded-kafka-topic-metadata-retry.md)
- [Data receiver setup and telemetry contract](../data_receiver/Readme.md)

Current fleet registry behavior, tradeoffs and verification: [Feature 13](learning/features/13-tenant-fleet-registry.md).
Current geofence/tariff behavior and verification: [Feature 14](learning/features/14-postgis-toll-assessment.md).
Current Kafka topic metadata retry behavior and verification: [Feature 15](learning/features/15-kafka-topic-metadata-retry.md).

## Learning and assignments

- [Feature learning guide](learning/FEATURE_LEARNING_GUIDE.md)
- [Testing and TDD evidence](learning/TESTING_AND_TDD.md)
- [Foundational and tenant-isolation exercises](learning/NEXT_ENGINEERING_EXERCISES.md)
- [Feature 02: aggregator HTTP boundary](learning/features/02-aggregator-http-boundary.md)
- [Feature 03: WebSocket ingestion](learning/features/03-websocket-ingestion.md)
- [Feature 04: Kafka producer](learning/features/04-kafka-producer.md)
- [Feature 05: legacy HTTP client](learning/features/05-distance-aggregator-http-client.md)
- [Feature 06: Kafka consumer lifecycle](learning/features/06-kafka-consumer-lifecycle.md)
- [Feature 07: PostgreSQL replay safety](learning/features/07-postgres-replay-safety.md)
- [Feature 08: protobuf/gRPC](learning/features/08-protobuf-grpc-aggregator.md)
- [Feature 09: tenant isolation](learning/features/09-tenant-isolation.md)
- [Feature 10: Kafka DLQ redrive](learning/features/10-kafka-dlq-redrive.md)
- [Feature 11: client dashboard and telemetry API](learning/features/11-client-dashboard.md)
- [Feature 16: separate frontend](learning/features/16-separate-frontend.md)
- [Feature 12: PostgreSQL trip lifecycle](learning/features/12-postgres-trip-lifecycle.md)

Private interview assignments and answer notes live under `docs/learning/personal/`, which `.gitignore` excludes. The public feature guides document the implementation and engineering decisions without publishing personal answer notes.

## Security and performance evidence

- [HTTP API review](security/HTTP_API_REVIEW.md)
- [WebSocket review](security/WEBSOCKET_REVIEW.md)
- [Kafka review](security/KAFKA_REVIEW.md)
- [PostgreSQL replay review](security/POSTGRES_REPLAY_REVIEW.md)
- [gRPC review](security/GRPC_AGGREGATOR_REVIEW.md)
- [Current tenant-isolation review](security/TENANT_ISOLATION_REVIEW.md)
- [Historical PostgreSQL-backed HTTP probe](performance/AGGREGATE_API_LOCAL_LOAD.md)
- [Historical PostgreSQL-backed gRPC probe](performance/GRPC_AGGREGATOR_LOCAL_LOAD.md)
- [Latest authenticated in-memory gRPC probe](performance/GRPC_TENANT_AUTH_MEMORY_LOAD.md)

Security reviews are code-level engineering reviews, not external audits. Performance reports state the store mode and workload; do not compare unlike runs as if they represent the same capacity. Backend implementation is ongoing. The DLQ redrive slice has local broker evidence but still needs outage and sustained-load testing. The separate client exposes implemented fleet, telemetry, trip, toll-zone, tariff and assessment workflows; billing, reconciliation and device provisioning remain incomplete.
