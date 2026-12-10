# ADR-027: Event-time trip lifecycle in PostgreSQL

**Status:** Implemented; PostgreSQL integration tests pass; broker-driven execution pending
**Date:** 2026-12-10

## Context

The distance calculator had one rolling coordinate baseline per tenant/OBU but no concept of a trip. Long idle gaps were treated as driven distance between the last point before parking and the next point after restart. There was also no persisted trip history for a tenant operator to inspect. Kafka timestamps are stable across consumer retries and redrive, so they can anchor trip boundaries without using processing wall-clock time.

## Decision

- Add a tenant-owned `trips` table with start/last/end event timestamps, active/completed status, distance and event count.
- Keep one active trip per tenant/OBU, enforced by a partial unique index. `trip_state` stores the active trip ID, current coordinate and last accepted Kafka timestamp.
- Within the same existing advisory-lock transaction, check the processed-event inbox, reject a point older than the current event-time baseline, and apply the trip transition.
- The first point starts a trip with zero distance. A point more than 30 minutes after the last accepted point completes the old trip at its last point, starts a new trip at the incoming point, resets the coordinate baseline, and contributes zero distance across the idle gap.
- A point within the idle window calculates Haversine distance, increments the active trip and updates baseline, event inbox and trip summary in one transaction.
- A duplicate event returns its saved distance before applying out-of-order or trip-transition logic. An out-of-order new event is rejected and follows the consumer's existing DLQ path.
- Expose tenant-scoped trip history from the aggregator and the dashboard; the list is bounded to 100 records.
- Migration 003 backfills existing baselines into active legacy trips. Their event time is unknown, so it uses sentinel `1` for ordering and approximates trip timestamps from the existing row's `updated_at`.

## Alternatives

1. Bridge the distance across an idle gap. Rejected because a parked vehicle can make an arbitrarily large jump that should not count as travel.
2. Use processing wall-clock time for session boundaries. Rejected because replay timing can change whether an event starts a trip.
3. Buffer and reorder late events. Deferred because it requires a lateness window, watermark, partition ordering contract, and retroactive distance/toll correction semantics. This version rejects late points instead of moving a baseline backward.
4. Close trips using a timer worker. Deferred because it adds a scheduler and distributed leader/locking concerns. This implementation completes a trip lazily when the next point proves an idle gap.

## Trade-offs and limits

The 30-minute cutoff is a prototype policy and is not configurable per tenant/fleet. Trip completion is lazy; a vehicle that never sends another point remains active. Legacy timestamps are approximate. Volatile calculator mode still computes distance but does not create durable trip history; `/trips` returns an empty list in memory mode. No GPS outlier filter, trip manual-close endpoint, route matching, toll crossings or monetary charges are included.

## Security and operations

All trip reads are scoped by tenant and OBU. SQL uses bound parameters and a hard 1..100 query limit. The database enforces one active trip per tenant/OBU and status/end-time consistency. Rollback preserves baseline/inbox/trip consistency on a failed statement. Retention, archival and tenant provisioning remain operational work.

## Verification

The tagged PostgreSQL scenario covers first-point baseline, within-trip distance, idle-gap split, duplicate replay, out-of-order rejection and completed/active status counts. A separate PostgreSQL integration query verifies tenant isolation and newest-first trip history. Consumer unit coverage verifies the stable Kafka/redrive timestamp is passed into the durable calculator. Broker-driven processing remains unverified because the local Docker daemon/Kafka broker is unavailable.
