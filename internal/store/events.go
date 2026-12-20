package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// ErrStaleFencingToken means the caller's fencing token is older than the
// highest token recorded for the key, so its result must be discarded.
var ErrStaleFencingToken = errors.New("stale fencing token")

// ErrKeyBlocked means the ordering key is parked/blocked and must not deliver.
var ErrKeyBlocked = errors.New("ordering key is blocked")

// Source is a configured webhook provider.
type Source struct {
	ID            int64
	Provider      string
	Route         string
	SigningSecret string
	DestinationID int64
}

// Destination is a customer backend the gateway delivers events to.
type Destination struct {
	ID                   int64
	Name                 string
	URL                  string
	TimeoutMs            int
	GatewaySigningSecret string
	Paused               bool
}

// Event is one stored webhook event.
type Event struct {
	ID            int64
	SourceID      int64
	DestinationID int64
	Provider      string
	EventID       string
	EventType     string
	OrderingKey   string
	RawPayload    []byte
	State         string
	AttemptCount  int
}

// NewEvent is the input to InsertEvent.
type NewEvent struct {
	SourceID      int64
	DestinationID int64
	Provider      string
	EventID       string
	EventType     string
	OrderingKey   string
	RawPayload    []byte
}

// KeyRef identifies an ordering key scoped to a destination.
type KeyRef struct {
	DestinationID int64
	OrderingKey   string
}

// SourceByRoute looks up a source by its URL path segment.
func (s *Store) SourceByRoute(ctx context.Context, route string) (Source, error) {
	var src Source
	err := s.pool.QueryRow(ctx, `
		SELECT id, provider, route, signing_secret, destination_id
		FROM sources
		WHERE route = $1`, route,
	).Scan(&src.ID, &src.Provider, &src.Route, &src.SigningSecret, &src.DestinationID)
	if errors.Is(err, pgx.ErrNoRows) {
		return Source{}, ErrNotFound
	}
	if err != nil {
		return Source{}, fmt.Errorf("source by route %q: %w", route, err)
	}
	return src, nil
}

// DestinationByID loads a destination's delivery configuration.
func (s *Store) DestinationByID(ctx context.Context, id int64) (Destination, error) {
	var d Destination
	err := s.pool.QueryRow(ctx, `
		SELECT id, name, url, timeout_ms, gateway_signing_secret, paused
		FROM destinations
		WHERE id = $1`, id,
	).Scan(&d.ID, &d.Name, &d.URL, &d.TimeoutMs, &d.GatewaySigningSecret, &d.Paused)
	if errors.Is(err, pgx.ErrNoRows) {
		return Destination{}, ErrNotFound
	}
	if err != nil {
		return Destination{}, fmt.Errorf("destination %d: %w", id, err)
	}
	return d, nil
}

// InsertEvent stores an accepted event. On a duplicate (same provider and
// event id) it returns inserted=false and nil error, without storing again.
func (s *Store) InsertEvent(ctx context.Context, e NewEvent) (id int64, inserted bool, err error) {
	err = s.pool.QueryRow(ctx, `
		INSERT INTO events (source_id, destination_id, provider, event_id, event_type, ordering_key, raw_payload)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (provider, event_id) DO NOTHING
		RETURNING id`,
		e.SourceID, e.DestinationID, e.Provider, e.EventID, e.EventType, e.OrderingKey, e.RawPayload,
	).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("insert event %s/%s: %w", e.Provider, e.EventID, err)
	}
	return id, true, nil
}

// FencingFloor returns the highest fencing token already recorded for a key,
// from both key_state and the deliveries history. The lock manager's acquire
// script takes this as a floor so tokens stay monotonic across Redis restarts.
func (s *Store) FencingFloor(ctx context.Context, destinationID int64, orderingKey string) (int64, error) {
	var floor int64
	err := s.pool.QueryRow(ctx, `
		SELECT GREATEST(
			COALESCE((SELECT last_fencing_token FROM key_state
			          WHERE destination_id = $1 AND ordering_key = $2), 0),
			COALESCE((SELECT MAX(d.fencing_token)
			          FROM deliveries d
			          JOIN events e ON e.id = d.event_id
			          WHERE e.destination_id = $1 AND e.ordering_key = $2), 0)
		)`, destinationID, orderingKey,
	).Scan(&floor)
	if err != nil {
		return 0, fmt.Errorf("fencing floor %d/%s: %w", destinationID, orderingKey, err)
	}
	return floor, nil
}

// ReserveFencingToken records a newly acquired lock's fencing token in
// key_state, rejecting tokens older than the recorded one and blocked keys.
// Recording it at acquisition time (not only when an event is claimed) makes
// stale workers' completion writes fail immediately after another worker
// takes over the expired lock.
func (s *Store) ReserveFencingToken(ctx context.Context, destinationID int64, orderingKey string, token int64) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `
		INSERT INTO key_state (destination_id, ordering_key, last_fencing_token)
		VALUES ($1, $2, 0)
		ON CONFLICT (destination_id, ordering_key) DO NOTHING`,
		destinationID, orderingKey,
	); err != nil {
		return fmt.Errorf("reserve fencing token: ensure key_state: %w", err)
	}

	var last int64
	var blocked bool
	if err := tx.QueryRow(ctx, `
		SELECT last_fencing_token, blocked
		FROM key_state
		WHERE destination_id = $1 AND ordering_key = $2
		FOR UPDATE`, destinationID, orderingKey,
	).Scan(&last, &blocked); err != nil {
		return fmt.Errorf("reserve fencing token: lock key_state: %w", err)
	}
	if blocked {
		return ErrKeyBlocked
	}
	if token < last {
		return ErrStaleFencingToken
	}
	if token > last {
		if _, err := tx.Exec(ctx, `
			UPDATE key_state
			SET last_fencing_token = $3, updated_at = now()
			WHERE destination_id = $1 AND ordering_key = $2`,
			destinationID, orderingKey, token,
		); err != nil {
			return fmt.Errorf("reserve fencing token: update: %w", err)
		}
	}
	return tx.Commit(ctx)
}

// ClaimEventForKey takes the oldest due pending event for a key, marks it
// in_flight with a lease deadline, and increments its attempt count. The
// caller must hold the key lock with fencingToken; a newer token or a blocked
// key rejects the claim.
func (s *Store) ClaimEventForKey(ctx context.Context, destinationID int64, orderingKey string, fencingToken int64, lease time.Duration) (Event, bool, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Event{}, false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var token int64
	var blocked bool
	if err := tx.QueryRow(ctx, `
		SELECT last_fencing_token, blocked
		FROM key_state
		WHERE destination_id = $1 AND ordering_key = $2
		FOR UPDATE`, destinationID, orderingKey,
	).Scan(&token, &blocked); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Event{}, false, ErrStaleFencingToken
		}
		return Event{}, false, fmt.Errorf("claim event: key_state: %w", err)
	}
	if blocked {
		return Event{}, false, ErrKeyBlocked
	}
	if token != fencingToken {
		return Event{}, false, ErrStaleFencingToken
	}

	var e Event
	err = tx.QueryRow(ctx, `
		SELECT id, source_id, destination_id, provider, event_id, event_type,
		       ordering_key, raw_payload, state, attempt_count
		FROM events
		WHERE destination_id = $1 AND ordering_key = $2
		  AND state = 'pending'
		  AND (next_attempt_at IS NULL OR next_attempt_at <= now())
		ORDER BY id
		LIMIT 1
		FOR UPDATE SKIP LOCKED`, destinationID, orderingKey,
	).Scan(&e.ID, &e.SourceID, &e.DestinationID, &e.Provider, &e.EventID, &e.EventType,
		&e.OrderingKey, &e.RawPayload, &e.State, &e.AttemptCount)
	if errors.Is(err, pgx.ErrNoRows) {
		if err := tx.Commit(ctx); err != nil {
			return Event{}, false, err
		}
		return Event{}, false, nil
	}
	if err != nil {
		return Event{}, false, fmt.Errorf("claim event: select: %w", err)
	}

	if err := tx.QueryRow(ctx, `
		UPDATE events
		SET state = 'in_flight',
		    attempt_count = attempt_count + 1,
		    next_attempt_at = NULL,
		    lease_expires_at = now() + ($2 * interval '1 millisecond')
		WHERE id = $1
		RETURNING attempt_count`,
		e.ID, lease.Milliseconds(),
	).Scan(&e.AttemptCount); err != nil {
		return Event{}, false, fmt.Errorf("claim event: update: %w", err)
	}
	e.State = "in_flight"
	if err := tx.Commit(ctx); err != nil {
		return Event{}, false, err
	}
	return e, true, nil
}

// ExtendLease pushes an in-flight event's lease deadline out. It fails with
// ErrStaleFencingToken if the caller no longer owns the key's fencing token.
func (s *Store) ExtendLease(ctx context.Context, eventID int64, fencingToken int64, lease time.Duration) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE events e
		SET lease_expires_at = now() + ($3 * interval '1 millisecond')
		FROM key_state ks
		WHERE e.id = $1
		  AND e.state = 'in_flight'
		  AND ks.destination_id = e.destination_id
		  AND ks.ordering_key = e.ordering_key
		  AND ks.last_fencing_token = $2`,
		eventID, fencingToken, lease.Milliseconds(),
	)
	if err != nil {
		return fmt.Errorf("extend lease: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return ErrStaleFencingToken
	}
	return nil
}

// guardFencingToken verifies, inside a transaction, that the event is still
// in_flight and the caller's token is still the key's current token.
func guardFencingToken(ctx context.Context, tx pgx.Tx, eventID int64, fencingToken int64) error {
	var ok bool
	if err := tx.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1
			FROM events e
			JOIN key_state ks
			  ON ks.destination_id = e.destination_id
			 AND ks.ordering_key = e.ordering_key
			WHERE e.id = $1
			  AND e.state = 'in_flight'
			  AND ks.last_fencing_token = $2
		)`, eventID, fencingToken,
	).Scan(&ok); err != nil {
		return fmt.Errorf("check fencing token: %w", err)
	}
	if !ok {
		return ErrStaleFencingToken
	}
	return nil
}

// MarkDelivered records the successful attempt and marks the event delivered
// in one transaction. It returns ErrStaleFencingToken if the caller lost the
// key lock to a newer token while the attempt was running.
func (s *Store) MarkDelivered(ctx context.Context, eventID int64, attemptNumber int, fencingToken int64, startedAt, endedAt time.Time, httpStatus int, latencyMS int) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if err := guardFencingToken(ctx, tx, eventID, fencingToken); err != nil {
		return err
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO deliveries (event_id, attempt_number, fencing_token, started_at, ended_at, http_status, latency_ms)
		VALUES ($1, $2, $3, $4, $5, $6, $7)`,
		eventID, attemptNumber, fencingToken, startedAt, endedAt, statusValue(httpStatus), latencyMS,
	); err != nil {
		return fmt.Errorf("insert delivery: %w", err)
	}
	tag, err := tx.Exec(ctx, `
		UPDATE events
		SET state = 'delivered', delivered_at = $2, last_error = NULL, lease_expires_at = NULL
		WHERE id = $1`, eventID, endedAt)
	if err != nil {
		return fmt.Errorf("mark delivered: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("mark delivered: event %d not found", eventID)
	}
	return tx.Commit(ctx)
}

// MarkAttemptFailed records the failed attempt and returns the event to
// pending with next_attempt_at=retryAt. It returns ErrStaleFencingToken if
// the caller lost the key lock while the attempt was running.
//
// Phase 2 placeholder: the fixed retry delay and unconditional return to
// pending are replaced in phase 3 by exponential backoff, retry_wait, parking
// and the per-destination failure policy.
func (s *Store) MarkAttemptFailed(ctx context.Context, eventID int64, attemptNumber int, fencingToken int64, startedAt, endedAt time.Time, httpStatus int, latencyMS int, errMsg string, retryAt time.Time) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if err := guardFencingToken(ctx, tx, eventID, fencingToken); err != nil {
		return err
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO deliveries (event_id, attempt_number, fencing_token, started_at, ended_at, http_status, latency_ms, error)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		eventID, attemptNumber, fencingToken, startedAt, endedAt, statusValue(httpStatus), latencyMS, errMsg,
	); err != nil {
		return fmt.Errorf("insert failed delivery: %w", err)
	}
	tag, err := tx.Exec(ctx, `
		UPDATE events
		SET state = 'pending', next_attempt_at = $2, last_error = $3, lease_expires_at = NULL
		WHERE id = $1`, eventID, retryAt, errMsg)
	if err != nil {
		return fmt.Errorf("reschedule event: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("reschedule event: event %d not found", eventID)
	}
	return tx.Commit(ctx)
}

// DueKeys returns distinct (destination, key) pairs that have pending events
// whose next_attempt_at has passed and whose key is not blocked.
func (s *Store) DueKeys(ctx context.Context, limit int) ([]KeyRef, error) {
	if limit <= 0 {
		limit = 1000
	}
	rows, err := s.pool.Query(ctx, `
		SELECT DISTINCT e.destination_id, e.ordering_key
		FROM events e
		LEFT JOIN key_state ks
		  ON ks.destination_id = e.destination_id
		 AND ks.ordering_key = e.ordering_key
		WHERE e.state = 'pending'
		  AND (e.next_attempt_at IS NULL OR e.next_attempt_at <= now())
		  AND COALESCE(ks.blocked, false) = false
		ORDER BY e.destination_id, e.ordering_key
		LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("due keys: %w", err)
	}
	defer rows.Close()

	var keys []KeyRef
	for rows.Next() {
		var k KeyRef
		if err := rows.Scan(&k.DestinationID, &k.OrderingKey); err != nil {
			return nil, fmt.Errorf("scan due key: %w", err)
		}
		keys = append(keys, k)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate due keys: %w", err)
	}
	return keys, nil
}

// ReclaimExpiredLeases returns in_flight events whose lease has expired to
// pending so another worker can redeliver them. It returns the affected keys
// so the dispatcher can add them to the ready set.
func (s *Store) ReclaimExpiredLeases(ctx context.Context) ([]KeyRef, error) {
	rows, err := s.pool.Query(ctx, `
		UPDATE events
		SET state = 'pending', lease_expires_at = NULL
		WHERE state = 'in_flight'
		  AND (lease_expires_at IS NULL OR lease_expires_at < now())
		RETURNING destination_id, ordering_key`)
	if err != nil {
		return nil, fmt.Errorf("reclaim expired leases: %w", err)
	}
	defer rows.Close()

	var keys []KeyRef
	for rows.Next() {
		var k KeyRef
		if err := rows.Scan(&k.DestinationID, &k.OrderingKey); err != nil {
			return nil, fmt.Errorf("scan reclaimed key: %w", err)
		}
		keys = append(keys, k)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate reclaimed keys: %w", err)
	}
	return keys, nil
}

// UpsertDestination creates or updates a destination by name and returns its id.
func (s *Store) UpsertDestination(ctx context.Context, name, url, signingSecret string) (int64, error) {
	var id int64
	err := s.pool.QueryRow(ctx, `
		INSERT INTO destinations (name, url, gateway_signing_secret)
		VALUES ($1, $2, $3)
		ON CONFLICT (name) DO UPDATE
		SET url = EXCLUDED.url,
		    gateway_signing_secret = EXCLUDED.gateway_signing_secret,
		    updated_at = now()
		RETURNING id`, name, url, signingSecret,
	).Scan(&id)
	if err != nil {
		return 0, fmt.Errorf("upsert destination %q: %w", name, err)
	}
	return id, nil
}

// UpsertSource creates or updates a provider source and returns its id.
func (s *Store) UpsertSource(ctx context.Context, providerName, route, signingSecret string, destinationID int64) (int64, error) {
	var id int64
	err := s.pool.QueryRow(ctx, `
		INSERT INTO sources (provider, route, signing_secret, destination_id)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (provider) DO UPDATE
		SET route = EXCLUDED.route,
		    signing_secret = EXCLUDED.signing_secret,
		    destination_id = EXCLUDED.destination_id
		RETURNING id`, providerName, route, signingSecret, destinationID,
	).Scan(&id)
	if err != nil {
		return 0, fmt.Errorf("upsert source %q: %w", providerName, err)
	}
	return id, nil
}

func statusValue(code int) *int16 {
	if code == 0 {
		return nil
	}
	v := int16(code)
	return &v
}
