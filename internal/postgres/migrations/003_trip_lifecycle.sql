CREATE TABLE IF NOT EXISTS trips (
    trip_id BIGSERIAL PRIMARY KEY,
    tenant_id BIGINT NOT NULL REFERENCES tenants(tenant_id),
    obu_id BIGINT NOT NULL CHECK (obu_id > 0),
    started_at TIMESTAMPTZ NOT NULL,
    last_event_at TIMESTAMPTZ NOT NULL,
    ended_at TIMESTAMPTZ,
    status TEXT NOT NULL CHECK (status IN ('active', 'completed')),
    total_distance_km DOUBLE PRECISION NOT NULL DEFAULT 0 CHECK (total_distance_km >= 0),
    event_count BIGINT NOT NULL DEFAULT 0 CHECK (event_count >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK ((status = 'active' AND ended_at IS NULL) OR (status = 'completed' AND ended_at IS NOT NULL))
);

CREATE INDEX IF NOT EXISTS trips_tenant_obu_started_idx
    ON trips (tenant_id, obu_id, started_at DESC, trip_id DESC);

ALTER TABLE trip_state ADD COLUMN IF NOT EXISTS last_event_unix BIGINT NOT NULL DEFAULT 1;
ALTER TABLE trip_state ADD COLUMN IF NOT EXISTS active_trip_id BIGINT REFERENCES trips(trip_id);
ALTER TABLE processed_telemetry ADD COLUMN IF NOT EXISTS trip_id BIGINT REFERENCES trips(trip_id);

-- Existing baselines have no trustworthy event-time or trip history. Preserve
-- them as active legacy trips and use timestamp 1 as an ordering sentinel.
INSERT INTO trips (tenant_id, obu_id, started_at, last_event_at, status, total_distance_km, event_count)
SELECT tenant_id, obu_id, updated_at, updated_at, 'active', 0, 0
FROM trip_state
WHERE active_trip_id IS NULL;

UPDATE trip_state AS state
SET active_trip_id = trip.trip_id
FROM trips AS trip
WHERE state.active_trip_id IS NULL
  AND trip.tenant_id = state.tenant_id
  AND trip.obu_id = state.obu_id
  AND trip.status = 'active';

ALTER TABLE trip_state ALTER COLUMN active_trip_id SET NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS trips_one_active_per_vehicle_idx
    ON trips (tenant_id, obu_id) WHERE status = 'active';
CREATE INDEX IF NOT EXISTS processed_telemetry_trip_idx ON processed_telemetry (trip_id) WHERE trip_id IS NOT NULL;
