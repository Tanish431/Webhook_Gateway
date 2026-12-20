-- Phase 2: lease deadline for in-flight events.
--
-- A worker claims an event under a Redis key lock and sets lease_expires_at.
-- Its heartbeat renews both the Redis lock TTL and this deadline. The
-- dispatcher reclaims in-flight events whose lease has passed, so a stopped
-- or killed worker cannot strand an event forever. Completion writes are
-- also guarded by the fencing token in key_state.
ALTER TABLE events ADD COLUMN lease_expires_at TIMESTAMPTZ;
