-- Phase 3/4: alert scheduling and payload, plus circuit breaker state.

ALTER TABLE alerts_outbox
    ADD COLUMN next_attempt_at TIMESTAMPTZ,
    ADD COLUMN payload JSONB;

CREATE INDEX alerts_outbox_due_idx
    ON alerts_outbox (next_attempt_at)
    WHERE sent_at IS NULL;

-- Circuit breaker state per destination. Kept in Postgres so every worker
-- sees the same state and it survives restarts.
CREATE TABLE destination_breaker (
    destination_id       BIGINT PRIMARY KEY REFERENCES destinations(id) ON DELETE CASCADE,
    state                TEXT NOT NULL DEFAULT 'closed'
        CHECK (state IN ('closed', 'open', 'half_open')),
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    opened_at            TIMESTAMPTZ,
    next_probe_at        TIMESTAMPTZ,
    probe_until          TIMESTAMPTZ,
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);
