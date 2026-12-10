ALTER TABLE processed_toll_events
    ADD COLUMN IF NOT EXISTS processed_sequence BIGINT GENERATED ALWAYS AS IDENTITY;

CREATE UNIQUE INDEX IF NOT EXISTS processed_toll_event_sequence_uq
    ON processed_toll_events (processed_sequence);

CREATE INDEX IF NOT EXISTS processed_toll_vehicle_sequence_idx
    ON processed_toll_events (tenant_id, obu_id, processed_sequence DESC)
    INCLUDE (latitude, longitude, event_unix);
