-- Retry budget base: attempt_count stays monotonic (so delivery attempt
-- numbers remain unique), while retry_base marks where the current retry
-- budget started. Manual release/replay and breaker recovery set
-- retry_base = attempt_count to grant a fresh budget without reusing a
-- delivery attempt number.
ALTER TABLE events ADD COLUMN retry_base INTEGER NOT NULL DEFAULT 0;
