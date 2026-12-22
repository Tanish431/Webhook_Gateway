package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// BreakerConfig controls when a destination's breaker opens and how long it
// waits before allowing a probe.
type BreakerConfig struct {
	FailureThreshold int
	Cooldown         time.Duration
}

func (c BreakerConfig) threshold() int {
	if c.FailureThreshold > 0 {
		return c.FailureThreshold
	}
	return 5
}

func (c BreakerConfig) cooldown() time.Duration {
	if c.Cooldown > 0 {
		return c.Cooldown
	}
	return 30 * time.Second
}

// BreakerState is a row of destination_breaker.
type BreakerState struct {
	DestinationID       int64
	State               string
	ConsecutiveFailures int
	OpenedAt            *time.Time
	NextProbeAt         *time.Time
	ProbeUntil          *time.Time
}

// BreakerDecision tells a worker what it may do for a destination right now.
type BreakerDecision string

const (
	// BreakerAllow: the breaker is closed, deliver normally.
	BreakerAllow BreakerDecision = "allow"
	// BreakerProbe: this worker claims the single half-open probe slot.
	BreakerProbe BreakerDecision = "probe"
	// BreakerDeny: the breaker is open or a probe is already in flight.
	BreakerDeny BreakerDecision = "deny"
)

// BreakerTransition reports a breaker state change caused by one delivery
// attempt.
type BreakerTransition struct {
	Changed      bool
	State        string
	Opened       bool
	Recovered    bool
	ReleasedKeys int
	AffectedKeys int
}

// BreakerAllow returns whether an attempt may run for the destination now.
// A closed breaker allows. An open breaker denies (the dispatcher moves open
// breakers to half_open when their probe time arrives). A half_open breaker
// lets exactly one worker claim the probe slot until probe_until passes.
func (s *Store) BreakerAllow(ctx context.Context, destID int64, probeLease time.Duration) (BreakerDecision, error) {
	if probeLease <= 0 {
		probeLease = 30 * time.Second
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return "", err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `
		INSERT INTO destination_breaker (destination_id)
		VALUES ($1)
		ON CONFLICT (destination_id) DO NOTHING`, destID,
	); err != nil {
		return "", fmt.Errorf("ensure breaker row: %w", err)
	}
	var state string
	var probeUntil *time.Time
	var dbNow time.Time
	if err := tx.QueryRow(ctx, `
		SELECT state, probe_until, now()
		FROM destination_breaker
		WHERE destination_id = $1
		FOR UPDATE`, destID,
	).Scan(&state, &probeUntil, &dbNow); err != nil {
		return "", fmt.Errorf("read breaker: %w", err)
	}

	var decision BreakerDecision
	switch state {
	case "closed":
		decision = BreakerAllow
	case "open":
		decision = BreakerDeny
	case "half_open":
		if probeUntil != nil && probeUntil.After(dbNow) {
			decision = BreakerDeny
		} else {
			if _, err := tx.Exec(ctx, `
				UPDATE destination_breaker
				SET probe_until = now() + ($2 * interval '1 millisecond'), updated_at = now()
				WHERE destination_id = $1`, destID, probeLease.Milliseconds(),
			); err != nil {
				return "", fmt.Errorf("claim probe slot: %w", err)
			}
			decision = BreakerProbe
		}
	default:
		decision = BreakerDeny
	}
	if err := tx.Commit(ctx); err != nil {
		return "", err
	}
	return decision, nil
}

// BreakerAbortProbe frees the half-open probe slot when the worker was
// granted a probe but had no event to deliver, so another worker can try.
func (s *Store) BreakerAbortProbe(ctx context.Context, destID int64) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE destination_breaker
		SET probe_until = NULL, updated_at = now()
		WHERE destination_id = $1 AND state = 'half_open'`, destID)
	if err != nil {
		return fmt.Errorf("abort probe: %w", err)
	}
	return nil
}

// BreakerRecord feeds one delivery attempt outcome into the destination's
// breaker:
//   - success while half_open closes the breaker, raises a recovery alert and
//     automatically releases parked keys (except under park_forever);
//   - failure while closed opens the breaker once consecutive failures reach
//     the threshold, raising one destination-level alert;
//   - failure while half_open reopens the breaker for another cooldown.
func (s *Store) BreakerRecord(ctx context.Context, destID int64, success bool, cfg BreakerConfig, lastErr string) (BreakerTransition, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return BreakerTransition{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `
		INSERT INTO destination_breaker (destination_id)
		VALUES ($1)
		ON CONFLICT (destination_id) DO NOTHING`, destID,
	); err != nil {
		return BreakerTransition{}, fmt.Errorf("ensure breaker row: %w", err)
	}
	var state string
	var failures int
	var dbNow time.Time
	if err := tx.QueryRow(ctx, `
		SELECT state, consecutive_failures, now()
		FROM destination_breaker
		WHERE destination_id = $1
		FOR UPDATE`, destID,
	).Scan(&state, &failures, &dbNow); err != nil {
		return BreakerTransition{}, fmt.Errorf("read breaker: %w", err)
	}
	destName, err := destinationName(ctx, tx, destID)
	if err != nil {
		return BreakerTransition{}, err
	}

	var tr BreakerTransition
	if success {
		switch state {
		case "closed":
			if failures != 0 {
				if _, err := tx.Exec(ctx, `
					UPDATE destination_breaker
					SET consecutive_failures = 0, updated_at = now()
					WHERE destination_id = $1`, destID,
				); err != nil {
					return BreakerTransition{}, fmt.Errorf("reset failures: %w", err)
				}
			}
			tr.State = "closed"
		case "half_open":
			if _, err := tx.Exec(ctx, `
				UPDATE destination_breaker
				SET state = 'closed', consecutive_failures = 0, opened_at = NULL,
				    next_probe_at = NULL, probe_until = NULL, updated_at = now()
				WHERE destination_id = $1`, destID,
			); err != nil {
				return BreakerTransition{}, fmt.Errorf("close breaker: %w", err)
			}

			// Release parked events automatically, except for destinations
			// configured park_forever (those need a person to release them).
			var policy string
			if err := tx.QueryRow(ctx, `SELECT failure_policy FROM destinations WHERE id = $1`, destID).Scan(&policy); err != nil {
				return BreakerTransition{}, fmt.Errorf("destination policy: %w", err)
			}
			releasedKeys := make(map[string]struct{})
			if policy != "park_forever" {
				rows, err := tx.Query(ctx, `
					UPDATE events
					SET state = 'pending', retry_base = attempt_count, next_attempt_at = now(),
					    park_deadline = NULL, last_error = NULL, lease_expires_at = NULL
					WHERE destination_id = $1 AND state = 'parked'
					RETURNING ordering_key`, destID,
				)
				if err != nil {
					return BreakerTransition{}, fmt.Errorf("release parked on recovery: %w", err)
				}
				for rows.Next() {
					var key string
					if err := rows.Scan(&key); err != nil {
						rows.Close()
						return BreakerTransition{}, fmt.Errorf("scan released key: %w", err)
					}
					releasedKeys[key] = struct{}{}
				}
				if err := rows.Err(); err != nil {
					rows.Close()
					return BreakerTransition{}, fmt.Errorf("iterate released keys: %w", err)
				}
				rows.Close()
				for key := range releasedKeys {
					if _, err := tx.Exec(ctx, `
						UPDATE key_state
						SET blocked = false, updated_at = now()
						WHERE destination_id = $1 AND ordering_key = $2`, destID, key,
					); err != nil {
						return BreakerTransition{}, fmt.Errorf("unblock released key: %w", err)
					}
				}
			}

			msg := fmt.Sprintf("Circuit breaker closed for destination %s after a successful probe", destName)
			if len(releasedKeys) > 0 {
				msg += fmt.Sprintf("; released %d parked key(s)", len(releasedKeys))
			}
			if err := insertAlert(ctx, tx, "breaker_closed", "destination", nil, nil, destID,
				alertDetails{
					Severity:        "info",
					Message:         msg,
					DestinationID:   destID,
					DestinationName: destName,
					ReleasedKeys:    len(releasedKeys),
				}); err != nil {
				return BreakerTransition{}, err
			}
			tr = BreakerTransition{
				Changed:      true,
				State:        "closed",
				Recovered:    true,
				ReleasedKeys: len(releasedKeys),
			}
		default: // open: a late success from an attempt that started before opening
			tr.State = "open"
		}
	} else {
		newFailures := failures + 1
		switch state {
		case "closed":
			if newFailures >= cfg.threshold() {
				var affected int
				if err := tx.QueryRow(ctx, `
					SELECT count(DISTINCT ordering_key)
					FROM events
					WHERE destination_id = $1
					  AND state IN ('pending', 'retry_wait', 'parked', 'in_flight')`, destID,
				).Scan(&affected); err != nil {
					return BreakerTransition{}, fmt.Errorf("count affected keys: %w", err)
				}
				if _, err := tx.Exec(ctx, `
					UPDATE destination_breaker
					SET state = 'open', consecutive_failures = $2, opened_at = now(),
					    next_probe_at = now() + ($3 * interval '1 millisecond'),
					    probe_until = NULL, updated_at = now()
					WHERE destination_id = $1`, destID, newFailures, cfg.cooldown().Milliseconds(),
				); err != nil {
					return BreakerTransition{}, fmt.Errorf("open breaker: %w", err)
				}
				msg := fmt.Sprintf("Circuit breaker opened for destination %s after %d consecutive failures (%d affected key(s)): %s",
					destName, newFailures, affected, lastErr)
				if err := insertAlert(ctx, tx, "breaker_opened", "destination", nil, nil, destID,
					alertDetails{
						Severity:        "critical",
						Message:         msg,
						DestinationID:   destID,
						DestinationName: destName,
						AffectedKeys:    affected,
						Error:           lastErr,
					}); err != nil {
					return BreakerTransition{}, err
				}
				tr = BreakerTransition{
					Changed:      true,
					State:        "open",
					Opened:       true,
					AffectedKeys: affected,
				}
			} else {
				if _, err := tx.Exec(ctx, `
					UPDATE destination_breaker
					SET consecutive_failures = $2, updated_at = now()
					WHERE destination_id = $1`, destID, newFailures,
				); err != nil {
					return BreakerTransition{}, fmt.Errorf("increment failures: %w", err)
				}
				tr.State = "closed"
			}
		case "half_open":
			if _, err := tx.Exec(ctx, `
				UPDATE destination_breaker
				SET state = 'open', consecutive_failures = $2, opened_at = now(),
				    next_probe_at = now() + ($3 * interval '1 millisecond'),
				    probe_until = NULL, updated_at = now()
				WHERE destination_id = $1`, destID, newFailures, cfg.cooldown().Milliseconds(),
			); err != nil {
				return BreakerTransition{}, fmt.Errorf("reopen breaker: %w", err)
			}
			tr = BreakerTransition{Changed: true, State: "open"}
		default: // open
			if _, err := tx.Exec(ctx, `
				UPDATE destination_breaker
				SET consecutive_failures = $2, updated_at = now()
				WHERE destination_id = $1`, destID, newFailures,
			); err != nil {
				return BreakerTransition{}, fmt.Errorf("increment failures: %w", err)
			}
			tr.State = "open"
		}
	}
	_ = dbNow

	if err := tx.Commit(ctx); err != nil {
		return BreakerTransition{}, err
	}
	return tr, nil
}

// PrepareBreakerProbes moves open breakers whose probe time has come to
// half_open, and releases one parked event for the destination (except under
// park_forever) so a probe has something to deliver. It returns the released
// keys for the ready set; pending keys are handled by DueKeys.
func (s *Store) PrepareBreakerProbes(ctx context.Context) ([]KeyRef, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	rows, err := tx.Query(ctx, `
		SELECT destination_id
		FROM destination_breaker
		WHERE state = 'open'
		  AND (next_probe_at IS NULL OR next_probe_at <= now())
		FOR UPDATE SKIP LOCKED`)
	if err != nil {
		return nil, fmt.Errorf("select due breakers: %w", err)
	}
	var destIDs []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan due breaker: %w", err)
		}
		destIDs = append(destIDs, id)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("iterate due breakers: %w", err)
	}
	rows.Close()

	var keys []KeyRef
	for _, destID := range destIDs {
		if _, err := tx.Exec(ctx, `
			UPDATE destination_breaker
			SET state = 'half_open', probe_until = NULL, updated_at = now()
			WHERE destination_id = $1`, destID,
		); err != nil {
			return nil, fmt.Errorf("start half-open: %w", err)
		}

		var eventID int64
		var key string
		err := tx.QueryRow(ctx, `
			SELECT e.id, e.ordering_key
			FROM events e
			JOIN destinations d ON d.id = e.destination_id
			WHERE e.destination_id = $1
			  AND e.state = 'parked'
			  AND d.failure_policy <> 'park_forever'
			ORDER BY e.id
			LIMIT 1
			FOR UPDATE OF e SKIP LOCKED`, destID,
		).Scan(&eventID, &key)
		if errors.Is(err, pgx.ErrNoRows) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("select parked probe event: %w", err)
		}
		if _, err := tx.Exec(ctx, `
			UPDATE events
			SET state = 'pending', next_attempt_at = now(), park_deadline = NULL,
			    lease_expires_at = NULL
			WHERE id = $1`, eventID,
		); err != nil {
			return nil, fmt.Errorf("release parked probe event: %w", err)
		}
		if _, err := tx.Exec(ctx, `
			UPDATE key_state
			SET blocked = false, updated_at = now()
			WHERE destination_id = $1 AND ordering_key = $2
			  AND NOT EXISTS (
				SELECT 1 FROM events e
				WHERE e.destination_id = $1 AND e.ordering_key = $2 AND e.state = 'parked'
			  )`, destID, key,
		); err != nil {
			return nil, fmt.Errorf("unblock probe key: %w", err)
		}
		keys = append(keys, KeyRef{DestinationID: destID, OrderingKey: key})
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return keys, nil
}

// ListBreakers returns breaker rows keyed by destination id.
func (s *Store) ListBreakers(ctx context.Context) (map[int64]BreakerState, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT destination_id, state, consecutive_failures, opened_at, next_probe_at, probe_until
		FROM destination_breaker`)
	if err != nil {
		return nil, fmt.Errorf("list breakers: %w", err)
	}
	defer rows.Close()
	out := make(map[int64]BreakerState)
	for rows.Next() {
		var b BreakerState
		var openedAt, nextProbeAt, probeUntil sql.NullTime
		if err := rows.Scan(&b.DestinationID, &b.State, &b.ConsecutiveFailures, &openedAt, &nextProbeAt, &probeUntil); err != nil {
			return nil, fmt.Errorf("scan breaker: %w", err)
		}
		if openedAt.Valid {
			t := openedAt.Time
			b.OpenedAt = &t
		}
		if nextProbeAt.Valid {
			t := nextProbeAt.Time
			b.NextProbeAt = &t
		}
		if probeUntil.Valid {
			t := probeUntil.Time
			b.ProbeUntil = &t
		}
		out[b.DestinationID] = b
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate breakers: %w", err)
	}
	return out, nil
}
