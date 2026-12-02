-- +goose Up
ALTER TABLE shipment_outbox
    ADD COLUMN trace_parent TEXT NOT NULL DEFAULT '';

-- +goose Down
ALTER TABLE shipment_outbox
    DROP COLUMN IF EXISTS trace_parent;
