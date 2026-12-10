CREATE TABLE IF NOT EXISTS vehicle_toll_zone_state (
    tenant_id BIGINT NOT NULL REFERENCES tenants(tenant_id),
    obu_id BIGINT NOT NULL CHECK (obu_id > 0),
    zone_id BIGINT NOT NULL,
    is_inside BOOLEAN NOT NULL,
    last_event_unix BIGINT NOT NULL CHECK (last_event_unix > 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, obu_id, zone_id),
    FOREIGN KEY (tenant_id, zone_id) REFERENCES toll_zones (tenant_id, zone_id)
);
