// Package dispatch implements the dispatcher and sweeper: it finds ordering
// keys with due events, adds them to the Redis ready-key set, and reclaims
// in-flight events whose worker lease expired (a crashed or stalled worker).
// Phase 3 adds retry_wait/parked deadline transitions here.
package dispatch

import (
	"context"
	"log/slog"
	"time"

	"github.com/Tanish431/webhook-gateway/internal/lock"
	"github.com/Tanish431/webhook-gateway/internal/store"
)

const defaultInterval = 500 * time.Millisecond

// Dispatcher sweeps Postgres on an interval and feeds the ready set.
type Dispatcher struct {
	Store    *store.Store
	Locks    *lock.Manager
	Interval time.Duration
	Log      *slog.Logger
}

// Stats summarises one sweep.
type Stats struct {
	Reclaimed int
	Ready     int
}

// Run sweeps until ctx is cancelled. A clean shutdown returns nil.
func (d *Dispatcher) Run(ctx context.Context) error {
	interval := d.Interval
	if interval <= 0 {
		interval = defaultInterval
	}
	for {
		if _, err := d.Sweep(ctx); err != nil && ctx.Err() == nil {
			d.log().Error("dispatcher: sweep failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(interval):
		}
	}
}

// Sweep performs one pass: reclaim expired in-flight leases, then enqueue all
// keys with due pending events into the ready set.
func (d *Dispatcher) Sweep(ctx context.Context) (Stats, error) {
	var stats Stats

	reclaimed, err := d.Store.ReclaimExpiredLeases(ctx)
	if err != nil {
		return stats, err
	}
	stats.Reclaimed = len(reclaimed)

	due, err := d.Store.DueKeys(ctx, 1000)
	if err != nil {
		return stats, err
	}

	keys := make([]lock.ReadyKey, 0, len(reclaimed)+len(due))
	for _, k := range reclaimed {
		keys = append(keys, lock.ReadyKey{DestinationID: k.DestinationID, OrderingKey: k.OrderingKey})
	}
	for _, k := range due {
		keys = append(keys, lock.ReadyKey{DestinationID: k.DestinationID, OrderingKey: k.OrderingKey})
	}
	if err := d.Locks.AddReadyKeys(ctx, keys); err != nil {
		return stats, err
	}
	stats.Ready = len(keys)

	if stats.Reclaimed > 0 {
		d.log().Warn("dispatcher: reclaimed expired in-flight events", "count", stats.Reclaimed)
	}
	return stats, nil
}

func (d *Dispatcher) log() *slog.Logger {
	if d.Log != nil {
		return d.Log
	}
	return slog.Default()
}
