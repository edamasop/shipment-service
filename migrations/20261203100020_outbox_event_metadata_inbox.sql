-- +goose Up
ALTER TABLE shipment_outbox
    ADD COLUMN event_id TEXT NOT NULL DEFAULT '',
    ADD COLUMN correlation_id TEXT NOT NULL DEFAULT '',
    ADD COLUMN causation_id TEXT NOT NULL DEFAULT '';

CREATE INDEX idx_shipment_outbox_event_id
    ON shipment_outbox (event_id)
    WHERE event_id <> '';

CREATE TABLE inbox_events (
    consumer     TEXT NOT NULL,
    event_id     TEXT NOT NULL,
    event_type   TEXT NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer, event_id)
);

CREATE INDEX idx_inbox_events_processed_at ON inbox_events (processed_at);

-- +goose Down
DROP TABLE IF EXISTS inbox_events;
DROP INDEX IF EXISTS idx_shipment_outbox_event_id;
ALTER TABLE shipment_outbox
    DROP COLUMN IF EXISTS event_id,
    DROP COLUMN IF EXISTS correlation_id,
    DROP COLUMN IF EXISTS causation_id;
