-- Initial schema for the webhook gateway.
--
-- Postgres is the source of truth for every durable thing: sources,
-- destinations, the event inbox, per-attempt delivery records, per-key
-- bookkeeping and the alert outbox. Redis state (locks, timers, breaker) is
-- rebuildable and lives nowhere in this schema.

-- Provider configs. One row per webhook provider (stripe, razorpay, github).
CREATE TABLE sources (
    id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    provider       TEXT        NOT NULL UNIQUE,
    route          TEXT        NOT NULL UNIQUE,
    signing_secret TEXT        NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Delivery config per customer backend.
CREATE TABLE destinations (
    id                     BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name                   TEXT        NOT NULL UNIQUE,
    url                    TEXT        NOT NULL,
    timeout_ms             INTEGER     NOT NULL DEFAULT 5000  CHECK (timeout_ms > 0),
    max_attempts           INTEGER     NOT NULL DEFAULT 5     CHECK (max_attempts > 0),
    base_delay_ms          INTEGER     NOT NULL DEFAULT 1000  CHECK (base_delay_ms >= 0),
    max_delay_ms           INTEGER     NOT NULL DEFAULT 300000 CHECK (max_delay_ms >= base_delay_ms),
    failure_policy         TEXT        NOT NULL DEFAULT 'park_then_dlq'
        CHECK (failure_policy IN ('park_then_dlq', 'park_forever', 'immediate_dlq')),
    park_timeout_seconds   INTEGER     NOT NULL DEFAULT 3600  CHECK (park_timeout_seconds > 0),
    concurrency_cap        INTEGER     NOT NULL DEFAULT 16    CHECK (concurrency_cap > 0),
    gateway_signing_secret TEXT        NOT NULL,
    paused                 BOOLEAN     NOT NULL DEFAULT false,
    created_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at             TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- The durable inbox: every accepted event and its delivery state.
CREATE TABLE events (
    id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_id       BIGINT      NOT NULL REFERENCES sources(id),
    destination_id  BIGINT      NOT NULL REFERENCES destinations(id),
    provider        TEXT        NOT NULL,
    event_id        TEXT        NOT NULL,
    event_type      TEXT        NOT NULL,
    ordering_key    TEXT        NOT NULL,
    raw_payload     BYTEA       NOT NULL,
    received_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    state           TEXT        NOT NULL DEFAULT 'pending'
        CHECK (state IN ('received', 'pending', 'in_flight', 'retry_wait', 'parked', 'dead_letter', 'delivered')),
    attempt_count   INTEGER     NOT NULL DEFAULT 0,
    next_attempt_at TIMESTAMPTZ,
    park_deadline   TIMESTAMPTZ,
    last_error      TEXT,
    delivered_at    TIMESTAMPTZ,
    UNIQUE (provider, event_id)
);

-- Dispatcher lookups: active events whose next_attempt_at has passed.
CREATE INDEX events_active_schedule_idx
    ON events (state, next_attempt_at)
    WHERE state IN ('pending', 'retry_wait', 'parked', 'in_flight');

-- Worker lookups: oldest pending event for a (destination, ordering key).
CREATE INDEX events_key_order_idx
    ON events (destination_id, ordering_key, id)
    WHERE state IN ('pending', 'in_flight', 'retry_wait', 'parked');

-- One row per delivery attempt.
CREATE TABLE deliveries (
    id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id      BIGINT      NOT NULL REFERENCES events(id),
    attempt_number INTEGER    NOT NULL CHECK (attempt_number > 0),
    fencing_token BIGINT      NOT NULL,
    started_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    ended_at      TIMESTAMPTZ,
    http_status   SMALLINT,
    latency_ms    INTEGER,
    error         TEXT,
    UNIQUE (event_id, attempt_number)
);

-- Re-seeding fencing counters after a Redis restart scans the highest token.
CREATE INDEX deliveries_fencing_token_idx ON deliveries (fencing_token DESC);

-- Per ordering key bookkeeping. The key is scoped to a destination.
CREATE TABLE key_state (
    destination_id     BIGINT      NOT NULL REFERENCES destinations(id),
    ordering_key       TEXT        NOT NULL,
    last_fencing_token BIGINT      NOT NULL DEFAULT 0,
    blocked            BOOLEAN     NOT NULL DEFAULT false,
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (destination_id, ordering_key)
);

-- Alerts are written in the same transaction as the state change that caused
-- them (outbox pattern) and sent asynchronously by the notifier.
CREATE TABLE alerts_outbox (
    id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    type           TEXT        NOT NULL,
    scope          TEXT        NOT NULL CHECK (scope IN ('event', 'key', 'destination')),
    event_id       BIGINT      REFERENCES events(id),
    ordering_key   TEXT,
    destination_id BIGINT      REFERENCES destinations(id),
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    sent_at        TIMESTAMPTZ,
    attempts       INTEGER     NOT NULL DEFAULT 0,
    last_error     TEXT,
    results        JSONB
);

CREATE INDEX alerts_outbox_pending_idx ON alerts_outbox (created_at) WHERE sent_at IS NULL;
