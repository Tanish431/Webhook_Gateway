// Package dispatch implements the dispatcher and sweeper: it finds ordering
// keys with due events, adds them to the Redis ready-key set, moves events
// along the retry/park/DLQ deadlines, reclaims abandoned in-flight work and
// prepares half-open breaker probes.
package dispatch

import (
	"context"
	"log/slog"
	"time"

	"github.com/Tanish431/webhook-gateway/internal/lock"
	"github.com/Tanish431/webhook-gateway/internal/metrics"
	"github.com/Tanish431/webhook-gateway/internal/store"
)

const defaultInterval = 500 * time.Millisecond

// Dispatcher sweeps Postgres on an interval and feeds the ready set.
type Dispatcher struct {
	Store    *store.Store
	Locks    *lock.Manager
	Interval time.Duration
	Log      *slog.Logger
	Metrics  *metrics.Registry
}

// Stats summarises one sweep.
type Stats struct {
	Reclaimed  int
	Promoted   int
	DeadLetter int
	ProbeKeys  int
	Ready      int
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

// Sweep performs one pass:
//  1. move due retry_wait events back to pending,
//  2. turn open breakers whose probe time has come into half_open and release
//     one parked event for the probe,
//  3. move parked events past their park deadline to dead_letter,
//  4. reclaim expired in-flight leases,
//  5. enqueue all keys with due pending events into the ready set.
func (d *Dispatcher) Sweep(ctx context.Context) (Stats, error) {
	var stats Stats

	promoted, err := d.Store.PromoteRetries(ctx)
	if err != nil {
		return stats, err
	}
	stats.Promoted = len(promoted)

	probeKeys, err := d.Store.PrepareBreakerProbes(ctx)
	if err != nil {
		return stats, err
	}
	stats.ProbeKeys = len(probeKeys)

	unblocked, err := d.Store.ExpireParked(ctx)
	if err != nil {
		return stats, err
	}
	stats.DeadLetter = len(unblocked)

	reclaimed, err := d.Store.ReclaimExpiredLeases(ctx)
	if err != nil {
		return stats, err
	}
	stats.Reclaimed = len(reclaimed)

	due, err := d.Store.DueKeys(ctx, 1000)
	if err != nil {
		return stats, err
	}

	seen := make(map[lock.ReadyKey]struct{})
	keys := make([]lock.ReadyKey, 0, len(reclaimed)+len(due)+len(promoted)+len(probeKeys))
	add := func(list []store.KeyRef) {
		for _, k := range list {
			rk := lock.ReadyKey{DestinationID: k.DestinationID, OrderingKey: k.OrderingKey}
			if _, dup := seen[rk]; dup {
				continue
			}
			seen[rk] = struct{}{}
			keys = append(keys, rk)
		}
	}
	add(reclaimed)
	add(promoted)
	add(probeKeys)
	add(due)
	if err := d.Locks.AddReadyKeys(ctx, keys); err != nil {
		return stats, err
	}
	stats.Ready = len(keys)

	if d.Metrics != nil {
		d.Metrics.Counter("gw_dispatcher_sweeps_total", "Dispatcher sweeps run.").Inc()
		if stats.Promoted > 0 {
			d.Metrics.Counter("gw_dispatcher_promoted_total", "retry_wait events promoted to pending.").Add(float64(stats.Promoted))
		}
		if stats.Reclaimed > 0 {
			d.Metrics.Counter("gw_dispatcher_reclaimed_total", "Expired in-flight events reclaimed.").Add(float64(stats.Reclaimed))
		}
		if stats.DeadLetter > 0 {
			d.Metrics.Counter("gw_dispatcher_dlq_total", "Keys unblocked after parked events moved to the DLQ.").Add(float64(stats.DeadLetter))
		}
		if stats.ProbeKeys > 0 {
			d.Metrics.Counter("gw_dispatcher_probes_total", "Parked events released for half-open breaker probes.").Add(float64(stats.ProbeKeys))
		}
	}

	if stats.Reclaimed > 0 {
		d.log().Warn("dispatcher: reclaimed expired in-flight events", "count", stats.Reclaimed)
	}
	if stats.DeadLetter > 0 {
		d.log().Warn("dispatcher: parked events moved to dead-letter queue", "count", stats.DeadLetter)
	}
	return stats, nil
}

func (d *Dispatcher) log() *slog.Logger {
	if d.Log != nil {
		return d.Log
	}
	return slog.Default()
}
