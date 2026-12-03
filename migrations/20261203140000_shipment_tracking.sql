-- +goose Up
ALTER TABLE shipments
    ADD COLUMN carrier TEXT,
    ADD COLUMN tracking_number TEXT;

-- +goose Down
ALTER TABLE shipments
    DROP COLUMN IF EXISTS carrier,
    DROP COLUMN IF EXISTS tracking_number;
