package store

import (
	"context"
	"encoding/json"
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
	ID                   int64         `json:"id"`
	Name                 string        `json:"name"`
	URL                  string        `json:"url"`
	TimeoutMs            int           `json:"timeout_ms"`
	GatewaySigningSecret string        `json:"-"`
	Paused               bool          `json:"paused"`
	MaxAttempts          int           `json:"max_attempts"`
	BaseDelay            time.Duration `json:"-"`
	MaxDelay             time.Duration `json:"-"`
	FailurePolicy        string        `json:"failure_policy"`
	ParkTimeout          time.Duration `json:"-"`
	ConcurrencyCap       int           `json:"concurrency_cap"`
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
	// RetryBase is AttemptCount at the start of the current retry budget.
	// Attempts used in the current budget = AttemptCount - RetryBase.
	RetryBase int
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

// SourceByProvider looks up a source by provider name (stripe, razorpay, github).
func (s *Store) SourceByProvider(ctx context.Context, providerName string) (Source, error) {
	var src Source
	err := s.pool.QueryRow(ctx, `
		SELECT id, provider, route, signing_secret, destination_id
		FROM sources
		WHERE provider = $1`, providerName,
	).Scan(&src.ID, &src.Provider, &src.Route, &src.SigningSecret, &src.DestinationID)
	if errors.Is(err, pgx.ErrNoRows) {
		return Source{}, ErrNotFound
	}
	if err != nil {
		return Source{}, fmt.Errorf("source by provider %q: %w", providerName, err)
	}
	return src, nil
}

// DestinationByID loads a destination's delivery configuration.
func (s *Store) DestinationByID(ctx context.Context, id int64) (Destination, error) {
	var d Destination
	var baseMS, maxMS, parkMS int
	err := s.pool.QueryRow(ctx, `
		SELECT id, name, url, timeout_ms, gateway_signing_secret, paused,
		       max_attempts, base_delay_ms, max_delay_ms, failure_policy,
		       park_timeout_seconds, concurrency_cap
		FROM destinations
		WHERE id = $1`, id,
	).Scan(&d.ID, &d.Name, &d.URL, &d.TimeoutMs, &d.GatewaySigningSecret, &d.Paused,
		&d.MaxAttempts, &baseMS, &maxMS, &d.FailurePolicy, &parkMS, &d.ConcurrencyCap)
	if errors.Is(err, pgx.ErrNoRows) {
		return Destination{}, ErrNotFound
	}
	if err != nil {
		return Destination{}, fmt.Errorf("destination %d: %w", id, err)
	}
	d.BaseDelay = time.Duration(baseMS) * time.Millisecond
	d.MaxDelay = time.Duration(maxMS) * time.Millisecond
	d.ParkTimeout = time.Duration(parkMS) * time.Second
	if d.MaxAttempts <= 0 {
		d.MaxAttempts = 1
	}
	if d.ConcurrencyCap <= 0 {
		d.ConcurrencyCap = 16
	}
	if d.FailurePolicy == "" {
		d.FailurePolicy = "park_then_dlq"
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

	// Head-of-line blocking: only the oldest active event for the key may be
	// claimed, and only when it is pending and due. A retry_wait, parked or
	// in_flight head event keeps every later event for the key waiting behind
	// it even when the key is not blocked yet.
	var e Event
	var headDue bool
	err = tx.QueryRow(ctx, `
		SELECT id, source_id, destination_id, provider, event_id, event_type,
		       ordering_key, raw_payload, state, attempt_count, retry_base,
		       (next_attempt_at IS NULL OR next_attempt_at <= now())
		FROM events
		WHERE destination_id = $1 AND ordering_key = $2
		  AND state IN ('pending', 'retry_wait', 'parked', 'in_flight')
		ORDER BY id
		LIMIT 1
		FOR UPDATE`, destinationID, orderingKey,
	).Scan(&e.ID, &e.SourceID, &e.DestinationID, &e.Provider, &e.EventID, &e.EventType,
		&e.OrderingKey, &e.RawPayload, &e.State, &e.AttemptCount, &e.RetryBase, &headDue)
	if errors.Is(err, pgx.ErrNoRows) {
		if err := tx.Commit(ctx); err != nil {
			return Event{}, false, err
		}
		return Event{}, false, nil
	}
	if err != nil {
		return Event{}, false, fmt.Errorf("claim event: select: %w", err)
	}
	if e.State != "pending" || !headDue {
		if err := tx.Commit(ctx); err != nil {
			return Event{}, false, err
		}
		return Event{}, false, nil
	}

	if err := tx.QueryRow(ctx, `
		UPDATE events
		SET state = 'in_flight',
		    attempt_count = attempt_count + 1,
		    next_attempt_at = NULL,
		    park_deadline = NULL,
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

// eventGuard carries the event identity needed for guarded writes.
type eventGuard struct {
	DestinationID   int64
	OrderingKey     string
	ProviderEventID string
}

// lockAndGuardEvent locks the event row and verifies, inside a transaction,
// that the event is still in_flight and the caller's token is still the key's
// current token.
func lockAndGuardEvent(ctx context.Context, tx pgx.Tx, eventID int64, fencingToken int64) (eventGuard, error) {
	var g eventGuard
	var state string
	err := tx.QueryRow(ctx, `
		SELECT destination_id, ordering_key, event_id, state
		FROM events
		WHERE id = $1
		FOR UPDATE`, eventID,
	).Scan(&g.DestinationID, &g.OrderingKey, &g.ProviderEventID, &state)
	if errors.Is(err, pgx.ErrNoRows) {
		return eventGuard{}, ErrStaleFencingToken
	}
	if err != nil {
		return eventGuard{}, fmt.Errorf("lock event: %w", err)
	}
	if state != "in_flight" {
		return eventGuard{}, ErrStaleFencingToken
	}

	var current int64
	err = tx.QueryRow(ctx, `
		SELECT last_fencing_token
		FROM key_state
		WHERE destination_id = $1 AND ordering_key = $2
		FOR UPDATE`, g.DestinationID, g.OrderingKey,
	).Scan(&current)
	if errors.Is(err, pgx.ErrNoRows) {
		return eventGuard{}, ErrStaleFencingToken
	}
	if err != nil {
		return eventGuard{}, fmt.Errorf("check fencing token: %w", err)
	}
	if current != fencingToken {
		return eventGuard{}, ErrStaleFencingToken
	}
	return g, nil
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

	if _, err := lockAndGuardEvent(ctx, tx, eventID, fencingToken); err != nil {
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
		SET state = 'delivered', delivered_at = $2, last_error = NULL,
		    lease_expires_at = NULL, next_attempt_at = NULL, park_deadline = NULL
		WHERE id = $1`, eventID, endedAt)
	if err != nil {
		return fmt.Errorf("mark delivered: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("mark delivered: event %d not found", eventID)
	}
	return tx.Commit(ctx)
}

// AttemptFailure is the input to RecordAttemptFailure.
type AttemptFailure struct {
	EventID       int64
	AttemptNumber int
	// AttemptsUsed is the number of attempts used in the current retry
	// budget (AttemptNumber - RetryBase); compared against MaxAttempts.
	AttemptsUsed int
	FencingToken int64
	StartedAt    time.Time
	EndedAt      time.Time
	HTTPStatus   int
	LatencyMS    int
	ErrMsg       string
	// NextRetryAt is used when retries remain (attempt < MaxAttempts).
	NextRetryAt time.Time
	// Destination retry policy.
	MaxAttempts   int
	FailurePolicy string
	// ParkDeadline is set for park_then_dlq; nil for park_forever.
	ParkDeadline *time.Time
}

// FailureOutcome reports where the failed event ended up.
type FailureOutcome struct {
	State        string // retry_wait, parked, dead_letter
	RetryAt      *time.Time
	ParkDeadline *time.Time
}

// RecordAttemptFailure records the failed attempt and moves the event along
// the failure path in one transaction: retry_wait with backoff while attempts
// remain, or parked (key blocked, warning alert) / dead_letter (critical
// alert) when the retry budget is exhausted, according to the destination's
// failure policy. Alert rows are written in the same transaction (outbox).
func (s *Store) RecordAttemptFailure(ctx context.Context, f AttemptFailure) (FailureOutcome, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return FailureOutcome{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	g, err := lockAndGuardEvent(ctx, tx, f.EventID, f.FencingToken)
	if err != nil {
		return FailureOutcome{}, err
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO deliveries (event_id, attempt_number, fencing_token, started_at, ended_at, http_status, latency_ms, error)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		f.EventID, f.AttemptNumber, f.FencingToken, f.StartedAt, f.EndedAt,
		statusValue(f.HTTPStatus), f.LatencyMS, f.ErrMsg,
	); err != nil {
		return FailureOutcome{}, fmt.Errorf("insert failed delivery: %w", err)
	}

	destName, err := destinationName(ctx, tx, g.DestinationID)
	if err != nil {
		return FailureOutcome{}, err
	}

	used := f.AttemptsUsed
	if used <= 0 {
		used = f.AttemptNumber
	}
	var out FailureOutcome
	if used >= f.MaxAttempts {
		policy := f.FailurePolicy
		if policy == "" {
			policy = "park_then_dlq"
		}
		if policy == "immediate_dlq" {
			if _, err := tx.Exec(ctx, `
				UPDATE events
				SET state = 'dead_letter', next_attempt_at = NULL, park_deadline = NULL,
				    last_error = $2, lease_expires_at = NULL
				WHERE id = $1`, f.EventID, f.ErrMsg,
			); err != nil {
				return FailureOutcome{}, fmt.Errorf("move to dlq: %w", err)
			}
			out.State = "dead_letter"
			msg := fmt.Sprintf("Event %s for ordering key %s was moved to the dead-letter queue after %d attempts: %s",
				g.ProviderEventID, g.OrderingKey, used, f.ErrMsg)
			if err := insertAlert(ctx, tx, "event_dead_lettered", "event", &f.EventID, &g.OrderingKey, g.DestinationID,
				alertDetails{
					Severity:        "critical",
					Message:         msg,
					EventID:         g.ProviderEventID,
					OrderingKey:     g.OrderingKey,
					DestinationID:   g.DestinationID,
					DestinationName: destName,
					Attempts:        used,
					Error:           f.ErrMsg,
					Policy:          policy,
				}); err != nil {
				return FailureOutcome{}, err
			}
		} else {
			if _, err := tx.Exec(ctx, `
				UPDATE events
				SET state = 'parked', next_attempt_at = NULL, park_deadline = $2,
				    last_error = $3, lease_expires_at = NULL
				WHERE id = $1`, f.EventID, f.ParkDeadline, f.ErrMsg,
			); err != nil {
				return FailureOutcome{}, fmt.Errorf("park event: %w", err)
			}
			if _, err := tx.Exec(ctx, `
				INSERT INTO key_state (destination_id, ordering_key, last_fencing_token, blocked)
				VALUES ($1, $2, 0, true)
				ON CONFLICT (destination_id, ordering_key) DO UPDATE
				SET blocked = true, updated_at = now()`,
				g.DestinationID, g.OrderingKey,
			); err != nil {
				return FailureOutcome{}, fmt.Errorf("block key: %w", err)
			}
			out.State = "parked"
			out.ParkDeadline = f.ParkDeadline
			msg := fmt.Sprintf("Event %s for ordering key %s was parked after %d attempts: %s",
				g.ProviderEventID, g.OrderingKey, used, f.ErrMsg)
			if f.ParkDeadline != nil {
				msg += fmt.Sprintf(" (park deadline %s)", f.ParkDeadline.UTC().Format(time.RFC3339))
			}
			if err := insertAlert(ctx, tx, "event_parked", "key", &f.EventID, &g.OrderingKey, g.DestinationID,
				alertDetails{
					Severity:        "warning",
					Message:         msg,
					EventID:         g.ProviderEventID,
					OrderingKey:     g.OrderingKey,
					DestinationID:   g.DestinationID,
					DestinationName: destName,
					Attempts:        used,
					Error:           f.ErrMsg,
					Policy:          policy,
					ParkDeadline:    f.ParkDeadline,
				}); err != nil {
				return FailureOutcome{}, err
			}
		}
	} else {
		if _, err := tx.Exec(ctx, `
			UPDATE events
			SET state = 'retry_wait', next_attempt_at = $2, park_deadline = NULL,
			    last_error = $3, lease_expires_at = NULL
			WHERE id = $1`, f.EventID, f.NextRetryAt, f.ErrMsg,
		); err != nil {
			return FailureOutcome{}, fmt.Errorf("schedule retry: %w", err)
		}
		retryAt := f.NextRetryAt
		out.State = "retry_wait"
		out.RetryAt = &retryAt
	}
	if err := tx.Commit(ctx); err != nil {
		return FailureOutcome{}, err
	}
	return out, nil
}

// DueKeys returns distinct (destination, key) pairs that have due pending
// events whose key is not blocked, whose destination is not paused, and whose
// breaker allows delivery: closed, or half-open with no probe in flight.
func (s *Store) DueKeys(ctx context.Context, limit int) ([]KeyRef, error) {
	if limit <= 0 {
		limit = 1000
	}
	rows, err := s.pool.Query(ctx, `
		SELECT DISTINCT e.destination_id, e.ordering_key
		FROM events e
		JOIN destinations d ON d.id = e.destination_id
		LEFT JOIN key_state ks
		  ON ks.destination_id = e.destination_id
		 AND ks.ordering_key = e.ordering_key
		LEFT JOIN destination_breaker b ON b.destination_id = e.destination_id
		WHERE e.state = 'pending'
		  AND (e.next_attempt_at IS NULL OR e.next_attempt_at <= now())
		  AND COALESCE(ks.blocked, false) = false
		  AND d.paused = false
		  AND (
			b.destination_id IS NULL
			OR b.state = 'closed'
			OR (b.state = 'half_open' AND (b.probe_until IS NULL OR b.probe_until <= now()))
		  )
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

// PromoteRetries moves due retry_wait events back to pending so workers can
// claim them. It returns the affected keys for the ready set.
func (s *Store) PromoteRetries(ctx context.Context) ([]KeyRef, error) {
	rows, err := s.pool.Query(ctx, `
		UPDATE events
		SET state = 'pending'
		WHERE state = 'retry_wait'
		  AND next_attempt_at IS NOT NULL
		  AND next_attempt_at <= now()
		RETURNING destination_id, ordering_key`)
	if err != nil {
		return nil, fmt.Errorf("promote retries: %w", err)
	}
	defer rows.Close()

	var keys []KeyRef
	for rows.Next() {
		var k KeyRef
		if err := rows.Scan(&k.DestinationID, &k.OrderingKey); err != nil {
			return nil, fmt.Errorf("scan promoted key: %w", err)
		}
		keys = append(keys, k)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate promoted keys: %w", err)
	}
	return keys, nil
}

// ExpireParked moves parked events whose park deadline has passed to
// dead_letter, unblocks their keys when no other parked event remains, and
// writes the critical alert in the same transaction. It returns the keys it
// unblocked so the dispatcher can re-enqueue their remaining events.
func (s *Store) ExpireParked(ctx context.Context) ([]KeyRef, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	type expired struct {
		id, destID      int64
		orderingKey     string
		providerEventID string
		attempts        int
	}
	rows, err := tx.Query(ctx, `
		SELECT id, destination_id, ordering_key, event_id, attempt_count
		FROM events
		WHERE state = 'parked'
		  AND park_deadline IS NOT NULL
		  AND park_deadline <= now()
		FOR UPDATE SKIP LOCKED`)
	if err != nil {
		return nil, fmt.Errorf("select expired parked: %w", err)
	}
	var list []expired
	for rows.Next() {
		var e expired
		if err := rows.Scan(&e.id, &e.destID, &e.orderingKey, &e.providerEventID, &e.attempts); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan expired parked: %w", err)
		}
		list = append(list, e)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("iterate expired parked: %w", err)
	}
	rows.Close()

	var unblocked []KeyRef
	for _, e := range list {
		destName, err := destinationName(ctx, tx, e.destID)
		if err != nil {
			return nil, err
		}
		eventID := e.id
		key := e.orderingKey
		msg := fmt.Sprintf("Event %s for ordering key %s moved to the dead-letter queue after its park timeout (%d attempts)",
			e.providerEventID, e.orderingKey, e.attempts)
		if _, err := tx.Exec(ctx, `
			UPDATE events
			SET state = 'dead_letter', park_deadline = NULL, lease_expires_at = NULL
			WHERE id = $1`, e.id,
		); err != nil {
			return nil, fmt.Errorf("expire parked event %d: %w", e.id, err)
		}
		if err := insertAlert(ctx, tx, "event_dead_lettered", "event", &eventID, &key, e.destID,
			alertDetails{
				Severity:        "critical",
				Message:         msg,
				EventID:         e.providerEventID,
				OrderingKey:     e.orderingKey,
				DestinationID:   e.destID,
				DestinationName: destName,
				Attempts:        e.attempts,
				Policy:          "park_then_dlq",
			}); err != nil {
			return nil, err
		}
		tag, err := tx.Exec(ctx, `
			UPDATE key_state ks
			SET blocked = false, updated_at = now()
			WHERE ks.destination_id = $1 AND ks.ordering_key = $2
			  AND NOT EXISTS (
				SELECT 1 FROM events e
				WHERE e.destination_id = $1 AND e.ordering_key = $2 AND e.state = 'parked'
			  )`, e.destID, e.orderingKey,
		)
		if err != nil {
			return nil, fmt.Errorf("unblock key after dlq: %w", err)
		}
		if tag.RowsAffected() == 1 {
			unblocked = append(unblocked, KeyRef{DestinationID: e.destID, OrderingKey: e.orderingKey})
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return unblocked, nil
}

// alertDetails is stored in alerts_outbox.payload for the notifier and admins.
type alertDetails struct {
	Severity        string     `json:"severity"`
	Message         string     `json:"message"`
	EventID         string     `json:"event_id,omitempty"`
	OrderingKey     string     `json:"ordering_key,omitempty"`
	DestinationID   int64      `json:"destination_id,omitempty"`
	DestinationName string     `json:"destination_name,omitempty"`
	Attempts        int        `json:"attempts,omitempty"`
	Error           string     `json:"error,omitempty"`
	Policy          string     `json:"policy,omitempty"`
	ParkDeadline    *time.Time `json:"park_deadline,omitempty"`
	AffectedKeys    int        `json:"affected_keys,omitempty"`
	ReleasedKeys    int        `json:"released_keys,omitempty"`
}

func insertAlert(ctx context.Context, tx pgx.Tx, alertType, scope string, eventID *int64, orderingKey *string, destinationID int64, details alertDetails) error {
	raw, err := json.Marshal(details)
	if err != nil {
		return fmt.Errorf("marshal alert payload: %w", err)
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO alerts_outbox (type, scope, event_id, ordering_key, destination_id, payload)
		VALUES ($1, $2, $3, $4, $5, $6)`,
		alertType, scope, eventID, orderingKey, destinationID, string(raw),
	)
	if err != nil {
		return fmt.Errorf("insert alert %s: %w", alertType, err)
	}
	return nil
}

func destinationName(ctx context.Context, tx pgx.Tx, id int64) (string, error) {
	var name string
	if err := tx.QueryRow(ctx, `SELECT name FROM destinations WHERE id = $1`, id).Scan(&name); err != nil {
		return "", fmt.Errorf("destination name %d: %w", id, err)
	}
	return name, nil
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
