CREATE INDEX IF NOT EXISTS processed_toll_vehicle_event_time_idx
    ON processed_toll_events (tenant_id, obu_id, event_unix DESC, event_id DESC)
    INCLUDE (latitude, longitude);
