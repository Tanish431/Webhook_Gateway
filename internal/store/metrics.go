package store

import (
	"context"
	"fmt"
	"time"
)

// MetricsSnapshot is the database-derived view of gateway health exposed as
// Prometheus gauges. It is cheap enough to compute on each scrape.
type MetricsSnapshot struct {
	EventsByState        map[string]int64
	ParkedKeys           int64
	AlertsPending        int64
	TotalDeliveries      int64
	FailedDeliveries     int64
	Retries              int64
	Breakers             map[string]string // destination name -> state
	LatencyP50           float64           // ms
	LatencyP90           float64
	LatencyP95           float64
	LatencyP99           float64
	OldestPendingSeconds float64
}

// MetricsSnapshot gathers the database-derived metrics.
func (s *Store) MetricsSnapshot(ctx context.Context) (MetricsSnapshot, error) {
	snap := MetricsSnapshot{
		EventsByState: map[string]int64{},
		Breakers:      map[string]string{},
	}
	rows, err := s.pool.Query(ctx, `SELECT state, count(*) FROM events GROUP BY state`)
	if err != nil {
		return snap, fmt.Errorf("metrics events: %w", err)
	}
	for rows.Next() {
		var state string
		var n int64
		if err := rows.Scan(&state, &n); err != nil {
			rows.Close()
			return snap, err
		}
		snap.EventsByState[state] = n
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return snap, err
	}
	rows.Close()

	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM key_state WHERE blocked = true`).Scan(&snap.ParkedKeys); err != nil {
		return snap, fmt.Errorf("metrics parked keys: %w", err)
	}
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM alerts_outbox WHERE sent_at IS NULL`).Scan(&snap.AlertsPending); err != nil {
		return snap, fmt.Errorf("metrics alerts pending: %w", err)
	}
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM deliveries`).Scan(&snap.TotalDeliveries); err != nil {
		return snap, fmt.Errorf("metrics deliveries: %w", err)
	}
	if err := s.pool.QueryRow(ctx, `
		SELECT count(*) FROM deliveries
		WHERE http_status IS NULL OR http_status < 200 OR http_status >= 300`).Scan(&snap.FailedDeliveries); err != nil {
		return snap, fmt.Errorf("metrics failed deliveries: %w", err)
	}
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM deliveries WHERE attempt_number > 1`).Scan(&snap.Retries); err != nil {
		return snap, fmt.Errorf("metrics retries: %w", err)
	}
	if err := s.pool.QueryRow(ctx, `
		SELECT
			COALESCE(percentile_cont(0.50) WITHIN GROUP (ORDER BY latency_ms), 0),
			COALESCE(percentile_cont(0.90) WITHIN GROUP (ORDER BY latency_ms), 0),
			COALESCE(percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms), 0),
			COALESCE(percentile_cont(0.99) WITHIN GROUP (ORDER BY latency_ms), 0)
		FROM deliveries WHERE latency_ms IS NOT NULL`).
		Scan(&snap.LatencyP50, &snap.LatencyP90, &snap.LatencyP95, &snap.LatencyP99); err != nil {
		return snap, fmt.Errorf("metrics latency: %w", err)
	}
	var oldest *time.Time
	if err := s.pool.QueryRow(ctx, `
		SELECT min(received_at) FROM events
		WHERE state IN ('pending', 'retry_wait', 'parked')`).Scan(&oldest); err != nil {
		return snap, fmt.Errorf("metrics oldest pending: %w", err)
	}
	if oldest != nil {
		snap.OldestPendingSeconds = time.Since(*oldest).Seconds()
	}

	brows, err := s.pool.Query(ctx, `
		SELECT d.name, COALESCE(b.state, 'closed')
		FROM destinations d
		LEFT JOIN destination_breaker b ON b.destination_id = d.id`)
	if err != nil {
		return snap, fmt.Errorf("metrics breakers: %w", err)
	}
	defer brows.Close()
	for brows.Next() {
		var name, state string
		if err := brows.Scan(&name, &state); err != nil {
			return snap, err
		}
		snap.Breakers[name] = state
	}
	return snap, brows.Err()
}
