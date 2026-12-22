package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// EventFilter narrows ListEvents.
type EventFilter struct {
	State         string
	DestinationID int64
	OrderingKey   string
	Limit         int
}

// AdminEvent is an event row joined with its destination name, used by the
// admin CLI, API and dashboard.
type AdminEvent struct {
	ID              int64      `json:"id"`
	EventID         string     `json:"event_id"`
	Provider        string     `json:"provider"`
	EventType       string     `json:"event_type"`
	OrderingKey     string     `json:"ordering_key"`
	DestinationID   int64      `json:"destination_id"`
	DestinationName string     `json:"destination_name"`
	State           string     `json:"state"`
	AttemptCount    int        `json:"attempt_count"`
	NextAttemptAt   *time.Time `json:"next_attempt_at"`
	ParkDeadline    *time.Time `json:"park_deadline"`
	LastError       *string    `json:"last_error"`
	ReceivedAt      time.Time  `json:"received_at"`
	DeliveredAt     *time.Time `json:"delivered_at"`
}

// DeliveryView is one delivery attempt record.
type DeliveryView struct {
	ID            int64      `json:"id"`
	EventID       int64      `json:"event_id"`
	AttemptNumber int        `json:"attempt_number"`
	FencingToken  int64      `json:"fencing_token"`
	StartedAt     time.Time  `json:"started_at"`
	EndedAt       *time.Time `json:"ended_at"`
	HTTPStatus    *int16     `json:"http_status"`
	LatencyMS     *int       `json:"latency_ms"`
	Error         *string    `json:"error"`
}

// KeyView is one key_state row with event counts.
type KeyView struct {
	DestinationID    int64     `json:"destination_id"`
	DestinationName  string    `json:"destination_name"`
	OrderingKey      string    `json:"ordering_key"`
	LastFencingToken int64     `json:"last_fencing_token"`
	Blocked          bool      `json:"blocked"`
	UpdatedAt        time.Time `json:"updated_at"`
	ParkedEvents     int64     `json:"parked_events"`
	PendingEvents    int64     `json:"pending_events"`
	RetryEvents      int64     `json:"retry_events"`
}

// DestinationView is a destination with its breaker state and queue depth.
type DestinationView struct {
	Destination
	BreakerState        string     `json:"breaker_state"`
	ConsecutiveFailures int        `json:"consecutive_failures"`
	NextProbeAt         *time.Time `json:"next_probe_at,omitempty"`
	PendingEvents       int64      `json:"pending_events"`
	InFlightEvents      int64      `json:"in_flight_events"`
	TotalEvents         int64      `json:"total_events"`
	DeliveredEvents     int64      `json:"delivered_events"`
}

// ListEvents returns recent events, filtered and ordered newest first.
func (s *Store) ListEvents(ctx context.Context, f EventFilter) ([]AdminEvent, error) {
	if f.Limit <= 0 || f.Limit > 500 {
		f.Limit = 100
	}
	args := []any{}
	where := "WHERE 1=1"
	add := func(cond string, val any) {
		args = append(args, val)
		where += fmt.Sprintf(" AND "+cond, len(args))
	}
	if f.State != "" {
		add("e.state = $%d", f.State)
	}
	if f.DestinationID > 0 {
		add("e.destination_id = $%d", f.DestinationID)
	}
	if f.OrderingKey != "" {
		add("e.ordering_key = $%d", f.OrderingKey)
	}
	args = append(args, f.Limit)
	rows, err := s.pool.Query(ctx, fmt.Sprintf(`
		SELECT e.id, e.event_id, e.provider, e.event_type, e.ordering_key,
		       e.destination_id, d.name, e.state, e.attempt_count,
		       e.next_attempt_at, e.park_deadline, e.last_error, e.received_at, e.delivered_at
		FROM events e
		JOIN destinations d ON d.id = e.destination_id
		%s
		ORDER BY e.id DESC
		LIMIT $%d`, where, len(args)), args...)
	if err != nil {
		return nil, fmt.Errorf("list events: %w", err)
	}
	defer rows.Close()
	var out []AdminEvent
	for rows.Next() {
		var e AdminEvent
		var next, park, delivered sql.NullTime
		var lastErr sql.NullString
		if err := rows.Scan(&e.ID, &e.EventID, &e.Provider, &e.EventType, &e.OrderingKey,
			&e.DestinationID, &e.DestinationName, &e.State, &e.AttemptCount,
			&next, &park, &lastErr, &e.ReceivedAt, &delivered); err != nil {
			return nil, fmt.Errorf("scan event: %w", err)
		}
		e.NextAttemptAt = nullTime(next)
		e.ParkDeadline = nullTime(park)
		e.DeliveredAt = nullTime(delivered)
		if lastErr.Valid {
			v := lastErr.String
			e.LastError = &v
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// ListDeliveries returns every attempt recorded for an event.
func (s *Store) ListDeliveries(ctx context.Context, eventID int64) ([]DeliveryView, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, event_id, attempt_number, fencing_token, started_at, ended_at,
		       http_status, latency_ms, error
		FROM deliveries
		WHERE event_id = $1
		ORDER BY attempt_number`, eventID)
	if err != nil {
		return nil, fmt.Errorf("list deliveries: %w", err)
	}
	defer rows.Close()
	var out []DeliveryView
	for rows.Next() {
		var d DeliveryView
		var ended sql.NullTime
		var status sql.NullInt16
		var latency sql.NullInt32
		var errMsg sql.NullString
		if err := rows.Scan(&d.ID, &d.EventID, &d.AttemptNumber, &d.FencingToken,
			&d.StartedAt, &ended, &status, &latency, &errMsg); err != nil {
			return nil, fmt.Errorf("scan delivery: %w", err)
		}
		d.EndedAt = nullTime(ended)
		if status.Valid {
			v := status.Int16
			d.HTTPStatus = &v
		}
		if latency.Valid {
			v := int(latency.Int32)
			d.LatencyMS = &v
		}
		if errMsg.Valid {
			v := errMsg.String
			d.Error = &v
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

// ListKeys returns key_state rows, optionally only blocked keys.
func (s *Store) ListKeys(ctx context.Context, blockedOnly bool) ([]KeyView, error) {
	query := `
		SELECT ks.destination_id, d.name, ks.ordering_key, ks.last_fencing_token,
		       ks.blocked, ks.updated_at,
		       (SELECT count(*) FROM events e WHERE e.destination_id = ks.destination_id
		          AND e.ordering_key = ks.ordering_key AND e.state = 'parked'),
		       (SELECT count(*) FROM events e WHERE e.destination_id = ks.destination_id
		          AND e.ordering_key = ks.ordering_key AND e.state = 'pending'),
		       (SELECT count(*) FROM events e WHERE e.destination_id = ks.destination_id
		          AND e.ordering_key = ks.ordering_key AND e.state = 'retry_wait')
		FROM key_state ks
		JOIN destinations d ON d.id = ks.destination_id`
	if blockedOnly {
		query += ` WHERE ks.blocked = true`
	}
	query += ` ORDER BY ks.destination_id, ks.ordering_key LIMIT 500`
	rows, err := s.pool.Query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("list keys: %w", err)
	}
	defer rows.Close()
	var out []KeyView
	for rows.Next() {
		var k KeyView
		if err := rows.Scan(&k.DestinationID, &k.DestinationName, &k.OrderingKey,
			&k.LastFencingToken, &k.Blocked, &k.UpdatedAt,
			&k.ParkedEvents, &k.PendingEvents, &k.RetryEvents); err != nil {
			return nil, fmt.Errorf("scan key: %w", err)
		}
		out = append(out, k)
	}
	return out, rows.Err()
}

// ListDestinations returns destinations with breaker state and queue counts.
func (s *Store) ListDestinations(ctx context.Context) ([]DestinationView, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT d.id, d.name, d.url, d.timeout_ms, d.gateway_signing_secret, d.paused,
		       d.max_attempts, d.base_delay_ms, d.max_delay_ms, d.failure_policy,
		       d.park_timeout_seconds, d.concurrency_cap,
		       COALESCE(b.state, 'closed'), COALESCE(b.consecutive_failures, 0), b.next_probe_at,
		       (SELECT count(*) FROM events e WHERE e.destination_id = d.id AND e.state = 'pending'),
		       (SELECT count(*) FROM events e WHERE e.destination_id = d.id AND e.state = 'in_flight'),
		       (SELECT count(*) FROM events e WHERE e.destination_id = d.id),
		       (SELECT count(*) FROM events e WHERE e.destination_id = d.id AND e.state = 'delivered')
		FROM destinations d
		LEFT JOIN destination_breaker b ON b.destination_id = d.id
		ORDER BY d.id`)
	if err != nil {
		return nil, fmt.Errorf("list destinations: %w", err)
	}
	defer rows.Close()
	var out []DestinationView
	for rows.Next() {
		var v DestinationView
		var baseMS, maxMS, parkMS int
		var nextProbe sql.NullTime
		if err := rows.Scan(&v.ID, &v.Name, &v.URL, &v.TimeoutMs, &v.GatewaySigningSecret, &v.Paused,
			&v.MaxAttempts, &baseMS, &maxMS, &v.FailurePolicy, &parkMS, &v.ConcurrencyCap,
			&v.BreakerState, &v.ConsecutiveFailures, &nextProbe,
			&v.PendingEvents, &v.InFlightEvents, &v.TotalEvents, &v.DeliveredEvents); err != nil {
			return nil, fmt.Errorf("scan destination: %w", err)
		}
		v.BaseDelay = time.Duration(baseMS) * time.Millisecond
		v.MaxDelay = time.Duration(maxMS) * time.Millisecond
		v.ParkTimeout = time.Duration(parkMS) * time.Second
		v.NextProbeAt = nullTime(nextProbe)
		// Never expose signing secrets through the admin API.
		v.GatewaySigningSecret = ""
		out = append(out, v)
	}
	return out, rows.Err()
}

// ReleaseKey unblocks a parked key and returns its parked events to pending
// with a fresh attempt budget. It returns the number of events released.
func (s *Store) ReleaseKey(ctx context.Context, destinationID int64, orderingKey string) (int, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	tag, err := tx.Exec(ctx, `
		UPDATE key_state
		SET blocked = false, updated_at = now()
		WHERE destination_id = $1 AND ordering_key = $2`, destinationID, orderingKey)
	if err != nil {
		return 0, fmt.Errorf("release key: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return 0, ErrNotFound
	}
	rows, err := tx.Query(ctx, `
		UPDATE events
		SET state = 'pending', retry_base = attempt_count, park_deadline = NULL,
		    next_attempt_at = now(), last_error = NULL, lease_expires_at = NULL
		WHERE destination_id = $1 AND ordering_key = $2 AND state = 'parked'
		RETURNING id`, destinationID, orderingKey)
	if err != nil {
		return 0, fmt.Errorf("release parked events: %w", err)
	}
	released := 0
	for rows.Next() {
		released++
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, fmt.Errorf("count released events: %w", err)
	}
	rows.Close()
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return released, nil
}

// ReplayEvent moves a dead-lettered (or parked) event back to pending with a
// fresh attempt budget and unblocks its key. It returns the event's key.
func (s *Store) ReplayEvent(ctx context.Context, eventID int64) (KeyRef, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return KeyRef{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var ref KeyRef
	var state string
	err = tx.QueryRow(ctx, `
		SELECT destination_id, ordering_key, state
		FROM events
		WHERE id = $1
		FOR UPDATE`, eventID,
	).Scan(&ref.DestinationID, &ref.OrderingKey, &state)
	if errors.Is(err, pgx.ErrNoRows) {
		return KeyRef{}, ErrNotFound
	}
	if err != nil {
		return KeyRef{}, fmt.Errorf("replay event: lock: %w", err)
	}
	if state != "dead_letter" && state != "parked" {
		return KeyRef{}, fmt.Errorf("replay event: event %d is %s, only dead_letter or parked events can be replayed", eventID, state)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE events
		SET state = 'pending', retry_base = attempt_count, park_deadline = NULL,
		    next_attempt_at = now(), last_error = NULL, lease_expires_at = NULL,
		    delivered_at = NULL
		WHERE id = $1`, eventID,
	); err != nil {
		return KeyRef{}, fmt.Errorf("replay event: update: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE key_state
		SET blocked = false, updated_at = now()
		WHERE destination_id = $1 AND ordering_key = $2
		  AND NOT EXISTS (
			SELECT 1 FROM events e
			WHERE e.destination_id = $1 AND e.ordering_key = $2 AND e.state = 'parked'
		  )`, ref.DestinationID, ref.OrderingKey,
	); err != nil {
		return KeyRef{}, fmt.Errorf("replay event: unblock key: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return KeyRef{}, err
	}
	return ref, nil
}

// SetDestinationPaused pauses or resumes deliveries to a destination.
func (s *Store) SetDestinationPaused(ctx context.Context, destID int64, paused bool) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE destinations
		SET paused = $2, updated_at = now()
		WHERE id = $1`, destID, paused)
	if err != nil {
		return fmt.Errorf("set destination paused: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// Overview is the dashboard summary returned by GET /api/overview.
type Overview struct {
	EventsByState   map[string]int64  `json:"events_by_state"`
	ParkedKeys      int64             `json:"parked_keys"`
	AlertsPending   int64             `json:"alerts_pending"`
	AlertsSent      int64             `json:"alerts_sent"`
	Destinations    []DestinationView `json:"destinations"`
	TotalDeliveries int64             `json:"total_deliveries"`
}

// GetOverview gathers the dashboard summary in a few queries.
func (s *Store) GetOverview(ctx context.Context) (Overview, error) {
	ov := Overview{EventsByState: map[string]int64{}}
	rows, err := s.pool.Query(ctx, `SELECT state, count(*) FROM events GROUP BY state`)
	if err != nil {
		return ov, fmt.Errorf("overview events: %w", err)
	}
	for rows.Next() {
		var state string
		var n int64
		if err := rows.Scan(&state, &n); err != nil {
			rows.Close()
			return ov, fmt.Errorf("scan overview event: %w", err)
		}
		ov.EventsByState[state] = n
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return ov, fmt.Errorf("iterate overview events: %w", err)
	}
	rows.Close()

	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM key_state WHERE blocked = true`).Scan(&ov.ParkedKeys); err != nil {
		return ov, fmt.Errorf("overview parked keys: %w", err)
	}
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM alerts_outbox WHERE sent_at IS NULL`).Scan(&ov.AlertsPending); err != nil {
		return ov, fmt.Errorf("overview alerts pending: %w", err)
	}
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM alerts_outbox WHERE sent_at IS NOT NULL`).Scan(&ov.AlertsSent); err != nil {
		return ov, fmt.Errorf("overview alerts sent: %w", err)
	}
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM deliveries`).Scan(&ov.TotalDeliveries); err != nil {
		return ov, fmt.Errorf("overview deliveries: %w", err)
	}
	ov.Destinations, err = s.ListDestinations(ctx)
	if err != nil {
		return ov, err
	}
	return ov, nil
}

// Alert is one alert outbox row.
type Alert struct {
	ID            int64           `json:"id"`
	Type          string          `json:"type"`
	Scope         string          `json:"scope"`
	EventRowID    *int64          `json:"event_row_id,omitempty"`
	OrderingKey   *string         `json:"ordering_key,omitempty"`
	DestinationID *int64          `json:"destination_id,omitempty"`
	CreatedAt     time.Time       `json:"created_at"`
	SentAt        *time.Time      `json:"sent_at"`
	Attempts      int             `json:"attempts"`
	LastError     *string         `json:"last_error"`
	NextAttemptAt *time.Time      `json:"next_attempt_at"`
	Payload       json.RawMessage `json:"payload,omitempty"`
	Results       json.RawMessage `json:"results,omitempty"`
}

func scanAlerts(rows pgx.Rows) ([]Alert, error) {
	defer rows.Close()
	var out []Alert
	for rows.Next() {
		var a Alert
		var eventRow, destID sql.NullInt64
		var key, lastErr sql.NullString
		var sentAt, nextAt sql.NullTime
		var payload, results string
		if err := rows.Scan(&a.ID, &a.Type, &a.Scope, &eventRow, &key, &destID,
			&a.CreatedAt, &sentAt, &a.Attempts, &lastErr, &nextAt,
			&payload, &results); err != nil {
			return nil, fmt.Errorf("scan alert: %w", err)
		}
		if eventRow.Valid {
			v := eventRow.Int64
			a.EventRowID = &v
		}
		if destID.Valid {
			v := destID.Int64
			a.DestinationID = &v
		}
		if key.Valid {
			v := key.String
			a.OrderingKey = &v
		}
		if lastErr.Valid {
			v := lastErr.String
			a.LastError = &v
		}
		a.SentAt = nullTime(sentAt)
		a.NextAttemptAt = nullTime(nextAt)
		if payload != "" {
			a.Payload = json.RawMessage(payload)
		}
		if results != "" && results != "null" {
			a.Results = json.RawMessage(results)
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

const alertColumns = `
	id, type, scope, event_id, ordering_key, destination_id, created_at,
	sent_at, attempts, last_error, next_attempt_at,
	COALESCE(payload, '{}'::jsonb)::text, COALESCE(results, 'null'::jsonb)::text`

// DueAlerts returns unsent alerts whose retry time has come.
func (s *Store) DueAlerts(ctx context.Context, limit int) ([]Alert, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := s.pool.Query(ctx, `
		SELECT `+alertColumns+`
		FROM alerts_outbox
		WHERE sent_at IS NULL
		  AND (next_attempt_at IS NULL OR next_attempt_at <= now())
		ORDER BY id
		LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("due alerts: %w", err)
	}
	return scanAlerts(rows)
}

// ListAlerts returns the newest alerts first for the admin API.
func (s *Store) ListAlerts(ctx context.Context, limit int) ([]Alert, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	rows, err := s.pool.Query(ctx, `
		SELECT `+alertColumns+`
		FROM alerts_outbox
		ORDER BY id DESC
		LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("list alerts: %w", err)
	}
	return scanAlerts(rows)
}

// MarkAlertSent records a successful send.
func (s *Store) MarkAlertSent(ctx context.Context, id int64, results any) error {
	raw := "null"
	if results != nil {
		b, err := json.Marshal(results)
		if err != nil {
			return fmt.Errorf("marshal alert results: %w", err)
		}
		raw = string(b)
	}
	_, err := s.pool.Exec(ctx, `
		UPDATE alerts_outbox
		SET sent_at = now(), attempts = attempts + 1, last_error = NULL,
		    next_attempt_at = NULL, results = $2
		WHERE id = $1`, id, raw)
	if err != nil {
		return fmt.Errorf("mark alert sent: %w", err)
	}
	return nil
}

// MarkAlertFailed records a failed send and schedules the next retry.
func (s *Store) MarkAlertFailed(ctx context.Context, id int64, errMsg string, nextAttemptAt time.Time) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE alerts_outbox
		SET attempts = attempts + 1, last_error = $2, next_attempt_at = $3
		WHERE id = $1`, id, errMsg, nextAttemptAt)
	if err != nil {
		return fmt.Errorf("mark alert failed: %w", err)
	}
	return nil
}

func nullTime(t sql.NullTime) *time.Time {
	if !t.Valid {
		return nil
	}
	v := t.Time
	return &v
}
