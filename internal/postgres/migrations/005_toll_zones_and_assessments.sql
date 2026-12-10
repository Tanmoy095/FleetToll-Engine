CREATE EXTENSION IF NOT EXISTS postgis;
CREATE EXTENSION IF NOT EXISTS btree_gist;

ALTER TABLE aggregated_distance_events
    ADD COLUMN IF NOT EXISTS latitude DOUBLE PRECISION CHECK (latitude BETWEEN -90 AND 90),
    ADD COLUMN IF NOT EXISTS longitude DOUBLE PRECISION CHECK (longitude BETWEEN -180 AND 180);

CREATE TABLE IF NOT EXISTS toll_zones (
    zone_id BIGSERIAL PRIMARY KEY,
    tenant_id BIGINT NOT NULL REFERENCES tenants(tenant_id),
    zone_name TEXT NOT NULL CHECK (length(btrim(zone_name)) BETWEEN 1 AND 120),
    geom geometry(MultiPolygon, 4326) NOT NULL,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, zone_id),
    CHECK (NOT ST_IsEmpty(geom) AND ST_IsValid(geom))
);

CREATE INDEX IF NOT EXISTS toll_zones_geom_gist ON toll_zones USING GIST (geom);
CREATE INDEX IF NOT EXISTS toll_zones_tenant_enabled_idx ON toll_zones (tenant_id, enabled, zone_id);
CREATE UNIQUE INDEX IF NOT EXISTS toll_zones_tenant_name_uq ON toll_zones (tenant_id, lower(zone_name));

CREATE TABLE IF NOT EXISTS toll_tariffs (
    tariff_id BIGSERIAL PRIMARY KEY,
    tenant_id BIGINT NOT NULL,
    zone_id BIGINT NOT NULL,
    vehicle_type TEXT NOT NULL DEFAULT '*' CHECK (vehicle_type = '*' OR vehicle_type = lower(vehicle_type)),
    amount_minor BIGINT NOT NULL CHECK (amount_minor >= 0),
    currency CHAR(3) NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    effective_from TIMESTAMPTZ NOT NULL,
    effective_to TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (effective_to IS NULL OR effective_to > effective_from),
    UNIQUE (tenant_id, zone_id, tariff_id),
    FOREIGN KEY (tenant_id, zone_id) REFERENCES toll_zones (tenant_id, zone_id),
    EXCLUDE USING GIST (
        tenant_id WITH =,
        zone_id WITH =,
        vehicle_type WITH =,
        tstzrange(effective_from, effective_to, '[)') WITH &&
    )
);

CREATE INDEX IF NOT EXISTS toll_tariffs_lookup_idx
    ON toll_tariffs (tenant_id, zone_id, vehicle_type, effective_from DESC);

CREATE TABLE IF NOT EXISTS processed_toll_events (
    tenant_id BIGINT NOT NULL REFERENCES tenants(tenant_id),
    event_id TEXT NOT NULL,
    obu_id BIGINT NOT NULL CHECK (obu_id > 0),
    latitude DOUBLE PRECISION NOT NULL CHECK (latitude BETWEEN -90 AND 90),
    longitude DOUBLE PRECISION NOT NULL CHECK (longitude BETWEEN -180 AND 180),
    event_unix BIGINT NOT NULL CHECK (event_unix > 0),
    vehicle_type TEXT NOT NULL DEFAULT '*',
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, event_id)
);

CREATE TABLE IF NOT EXISTS toll_assessments (
    assessment_id BIGSERIAL PRIMARY KEY,
    tenant_id BIGINT NOT NULL,
    event_id TEXT NOT NULL,
    zone_id BIGINT NOT NULL,
    tariff_id BIGINT NOT NULL,
    amount_minor BIGINT NOT NULL CHECK (amount_minor >= 0),
    currency CHAR(3) NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    assessed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, event_id, zone_id),
    FOREIGN KEY (tenant_id, event_id) REFERENCES processed_toll_events (tenant_id, event_id),
    FOREIGN KEY (tenant_id, zone_id, tariff_id) REFERENCES toll_tariffs (tenant_id, zone_id, tariff_id)
);

CREATE INDEX IF NOT EXISTS toll_assessments_tenant_event_idx
    ON toll_assessments (tenant_id, event_id);

