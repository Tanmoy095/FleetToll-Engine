CREATE TABLE IF NOT EXISTS fleet_vehicles (
    tenant_id BIGINT NOT NULL REFERENCES tenants(tenant_id),
    obu_id BIGINT NOT NULL CHECK (obu_id > 0),
    display_name TEXT NOT NULL CHECK (length(btrim(display_name)) BETWEEN 1 AND 120),
    vehicle_type TEXT NOT NULL CHECK (length(btrim(vehicle_type)) BETWEEN 1 AND 60),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, obu_id)
);

CREATE INDEX IF NOT EXISTS fleet_vehicles_tenant_name_idx
    ON fleet_vehicles (tenant_id, display_name, obu_id);
