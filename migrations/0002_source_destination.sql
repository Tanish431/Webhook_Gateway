-- A source belongs to the destination its events are delivered to.
ALTER TABLE sources
    ADD COLUMN destination_id BIGINT NOT NULL REFERENCES destinations(id);
