// Package deliver implements delivery workers: pop a ready key, acquire its
// lock (receiving a fencing token), deliver that key's events one at a time
// while a heartbeat renews the lock, record the result, and feed the outcome
// into the retry/parking/DLQ lifecycle and the destination circuit breaker.
package deliver

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/Tanish431/webhook-gateway/internal/lock"
	"github.com/Tanish431/webhook-gateway/internal/metrics"
	"github.com/Tanish431/webhook-gateway/internal/retry"
	"github.com/Tanish431/webhook-gateway/internal/signing"
	"github.com/Tanish431/webhook-gateway/internal/store"
)

// Delivery contract headers.
const (
	HeaderEventID      = "X-Webhook-Event-Id"
	HeaderOrderingKey  = "X-Webhook-Ordering-Key"
	HeaderFencingToken = "X-Webhook-Fencing-Token"
	HeaderAttempt      = "X-Webhook-Attempt"
	HeaderSignature    = "X-Webhook-Signature"
)

// Worker delivers events for one ordering key at a time.
type Worker struct {
	Store        *store.Store
	Locks        *lock.Manager
	Client       *http.Client
	WorkerID     string
	LockTTL      time.Duration
	PollInterval time.Duration
	Log          *slog.Logger
	Now          func() time.Time
	// Rand returns a value in [0,1) for retry jitter; nil uses math/rand.
	Rand func() float64
	// Breaker controls the per-destination circuit breaker.
	Breaker store.BreakerConfig
	// Metrics, when set, receives worker counters and histograms.
	Metrics *metrics.Registry
}

// NewWorkerID returns a unique owner id for this worker process (hostname,
// pid and random suffix) so lock ownership is distinguishable.
func NewWorkerID() string {
	host, _ := os.Hostname()
	if host == "" {
		host = "worker"
	}
	var b [4]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%s-%d-%s", host, os.Getpid(), hex.EncodeToString(b[:]))
}

// Run pops ready keys until ctx is cancelled. A clean shutdown returns nil.
func (w *Worker) Run(ctx context.Context) error {
	poll := w.PollInterval
	if poll <= 0 {
		poll = 500 * time.Millisecond
	}
	for {
		processed, err := w.ProcessNext(ctx)
		if err != nil && ctx.Err() == nil {
			w.log().Error("worker: processing failed", "error", err)
		}
		if err != nil {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(poll):
			}
			continue
		}
		if processed {
			continue
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(poll):
		}
	}
}

type attemptOutcome int

const (
	outcomeDelivered attemptOutcome = iota
	outcomeFailed
	outcomeLost
)

// ProcessNext pops one ready key, acquires its lock and processes that key's
// due events in order until it has none left or an attempt fails. It returns
// false when the ready set was empty.
func (w *Worker) ProcessNext(ctx context.Context) (bool, error) {
	ready, ok, err := w.Locks.PopReadyKey(ctx)
	if err != nil {
		return false, err
	}
	if !ok {
		return false, nil
	}
	destID, key := ready.DestinationID, ready.OrderingKey
	popTime := time.Now()

	dest, err := w.Store.DestinationByID(ctx, destID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			w.log().Warn("worker: destination not found, dropping ready key", "destination_id", destID, "ordering_key", key)
			return true, nil
		}
		return true, err
	}
	if dest.Paused {
		return true, nil
	}

	// The floor read from Postgres keeps fencing tokens monotonic even if
	// Redis lost its cached counters.
	floor, err := w.Store.FencingFloor(ctx, destID, key)
	if err != nil {
		return true, err
	}
	owner := w.WorkerID
	if owner == "" {
		owner = NewWorkerID()
	}
	token, acquired, err := w.Locks.Acquire(ctx, destID, key, owner, floor)
	if err != nil {
		return true, err
	}
	if !acquired {
		// Another worker owns this key right now; the dispatcher will re-add
		// the key on a later sweep if it still has due work.
		return true, nil
	}
	if w.Metrics != nil {
		w.Metrics.Histogram("gw_worker_lock_wait_ms", "Time from popping a ready key to acquiring its lock.",
			metrics.DefaultLatencyBuckets).Observe(float64(time.Since(popTime).Milliseconds()))
	}

	defer func() {
		relCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		stillOwned, err := w.Locks.Release(relCtx, destID, key, owner, token)
		if err != nil {
			w.log().Warn("worker: release lock failed", "destination_id", destID, "ordering_key", key, "error", err)
		} else if !stillOwned {
			w.log().Info("worker: lock already lost before release", "destination_id", destID, "ordering_key", key, "token", token)
		}
	}()

	// Concurrency cap: limit how many keys a destination can have in flight
	// across all workers.
	slotMember := owner + ":" + strconv.FormatInt(token, 10)
	slotOK, err := w.Locks.AcquireSlot(ctx, destID, slotMember, dest.ConcurrencyCap, w.lockTTL())
	if err != nil {
		return true, err
	}
	if !slotOK {
		w.log().Debug("worker: destination at concurrency cap", "destination_id", destID, "ordering_key", key, "cap", dest.ConcurrencyCap)
		return true, nil
	}
	defer func() {
		relCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := w.Locks.ReleaseSlot(relCtx, destID, slotMember); err != nil {
			w.log().Warn("worker: release concurrency slot failed", "destination_id", destID, "error", err)
		}
	}()

	if err := w.Store.ReserveFencingToken(ctx, destID, key, token); err != nil {
		if errors.Is(err, store.ErrKeyBlocked) || errors.Is(err, store.ErrStaleFencingToken) {
			w.log().Info("worker: key not claimable", "destination_id", destID, "ordering_key", key, "token", token, "error", err)
			return true, nil
		}
		return true, err
	}

	probeLease := w.lockTTL() + time.Duration(dest.TimeoutMs)*time.Millisecond + 5*time.Second
	for {
		decision, err := w.Store.BreakerAllow(ctx, destID, probeLease)
		if err != nil {
			return true, err
		}
		if decision == store.BreakerDeny {
			w.log().Debug("worker: breaker does not allow delivery", "destination_id", destID, "ordering_key", key)
			return true, nil
		}

		ev, found, err := w.Store.ClaimEventForKey(ctx, destID, key, token, w.lockTTL())
		if err != nil {
			if errors.Is(err, store.ErrKeyBlocked) || errors.Is(err, store.ErrStaleFencingToken) {
				w.log().Info("worker: key no longer owned at claim", "destination_id", destID, "ordering_key", key, "token", token, "error", err)
				return true, nil
			}
			return true, err
		}
		if !found {
			if decision == store.BreakerProbe {
				if err := w.Store.BreakerAbortProbe(ctx, destID); err != nil {
					w.log().Warn("worker: abort probe failed", "destination_id", destID, "error", err)
				}
			}
			return true, nil
		}

		outcome, err := w.deliverEvent(ctx, dest, key, owner, token, slotMember, ev)
		if err != nil {
			return true, err
		}
		switch outcome {
		case outcomeDelivered:
			// Continue with the next event for the same key under the same lock.
		case outcomeFailed, outcomeLost:
			// Release the lock; later events for the key wait behind the
			// failed one, and the dispatcher re-adds the key when due.
			return true, nil
		}
	}
}

func (w *Worker) deliverEvent(ctx context.Context, dest store.Destination, orderingKey, owner string, token int64, slotMember string, ev store.Event) (attemptOutcome, error) {
	recordCtx, cancelRecord := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelRecord()

	destID := dest.ID
	lease := w.lockTTL()
	attemptCtx, cancelAttempt := context.WithCancel(ctx)
	defer cancelAttempt()

	hbCtx, cancelHB := context.WithCancel(context.Background())
	var lost atomic.Bool
	hbDone := make(chan struct{})
	go func() {
		defer close(hbDone)
		ticker := time.NewTicker(w.heartbeatInterval())
		defer ticker.Stop()
		for {
			select {
			case <-hbCtx.Done():
				return
			case <-ticker.C:
				renewCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				owned, err := w.Locks.Renew(renewCtx, destID, orderingKey, owner, token)
				cancel()
				if err != nil {
					w.log().Warn("heartbeat: renew failed", "event_id", ev.EventID, "token", token, "error", err)
					lost.Store(true)
					cancelAttempt()
					return
				}
				if !owned {
					w.log().Warn("heartbeat: lock lost", "event_id", ev.EventID, "token", token)
					lost.Store(true)
					cancelAttempt()
					return
				}
				extCtx, cancelExt := context.WithTimeout(context.Background(), 2*time.Second)
				err = w.Store.ExtendLease(extCtx, ev.ID, token, lease)
				cancelExt()
				if err != nil {
					if errors.Is(err, store.ErrStaleFencingToken) {
						w.log().Warn("heartbeat: fencing token superseded", "event_id", ev.EventID, "token", token)
						lost.Store(true)
						cancelAttempt()
						return
					}
					w.log().Warn("heartbeat: extend lease failed", "event_id", ev.EventID, "error", err)
				}
				// Keep the destination concurrency slot alive too.
				slotCtx, cancelSlot := context.WithTimeout(context.Background(), 2*time.Second)
				_, _ = w.Locks.RenewSlot(slotCtx, destID, slotMember, lease)
				cancelSlot()
			}
		}
	}()

	started := w.now()
	res := w.attempt(attemptCtx, dest, ev, token)
	ended := w.now()
	cancelHB()
	<-hbDone

	if lost.Load() {
		w.log().Warn("delivery abandoned: lock or lease lost during attempt",
			"event_id", ev.EventID, "ordering_key", ev.OrderingKey, "token", token)
		w.countAttempt("lost")
		return outcomeLost, nil
	}

	latencyMS := int(ended.Sub(started).Milliseconds())
	if res.success {
		err := w.Store.MarkDelivered(recordCtx, ev.ID, ev.AttemptCount, token,
			started, ended, res.status, latencyMS)
		if errors.Is(err, store.ErrStaleFencingToken) {
			w.logLostLock(ev, token)
			w.countAttempt("lost")
			return outcomeLost, nil
		}
		if err != nil {
			return outcomeLost, err
		}
		w.recordBreaker(recordCtx, dest, true, "")
		w.countAttempt("delivered")
		if w.Metrics != nil {
			w.Metrics.Histogram("gw_worker_delivery_latency_ms", "Per-attempt delivery latency in milliseconds.",
				metrics.DefaultLatencyBuckets).Observe(float64(latencyMS))
		}
		w.log().Info("event delivered",
			"event_id", ev.EventID,
			"ordering_key", ev.OrderingKey,
			"attempt", ev.AttemptCount,
			"fencing_token", token,
			"status", res.status,
			"latency_ms", latencyMS,
		)
		return outcomeDelivered, nil
	}

	errMsg := res.errMsg
	if errMsg == "" {
		errMsg = fmt.Sprintf("destination returned HTTP %d", res.status)
	}

	nextDelay := retry.Delay(ev.AttemptCount, dest.BaseDelay, dest.MaxDelay, func() float64 { return w.rnd() })
	if res.hasRetryAfter {
		nextDelay = res.retryAfter
		if dest.MaxDelay > 0 && nextDelay > dest.MaxDelay {
			nextDelay = dest.MaxDelay
		}
	}
	f := store.AttemptFailure{
		EventID:       ev.ID,
		AttemptNumber: ev.AttemptCount,
		AttemptsUsed:  ev.AttemptCount - ev.RetryBase,
		FencingToken:  token,
		StartedAt:     started,
		EndedAt:       ended,
		HTTPStatus:    res.status,
		LatencyMS:     latencyMS,
		ErrMsg:        errMsg,
		NextRetryAt:   ended.Add(nextDelay),
		MaxAttempts:   dest.MaxAttempts,
		FailurePolicy: dest.FailurePolicy,
	}
	if dest.FailurePolicy == "park_then_dlq" {
		pd := ended.Add(dest.ParkTimeout)
		f.ParkDeadline = &pd
	}
	outcome, err := w.Store.RecordAttemptFailure(recordCtx, f)
	if errors.Is(err, store.ErrStaleFencingToken) {
		w.logLostLock(ev, token)
		w.countAttempt("lost")
		return outcomeLost, nil
	}
	if err != nil {
		return outcomeLost, err
	}
	tr := w.recordBreaker(recordCtx, dest, false, errMsg)
	w.countAttempt("failed")
	if w.Metrics != nil {
		w.Metrics.Histogram("gw_worker_delivery_latency_ms", "Per-attempt delivery latency in milliseconds.",
			metrics.DefaultLatencyBuckets).Observe(float64(latencyMS))
		if outcome.State == "retry_wait" {
			w.Metrics.Counter("gw_worker_retries_total", "Failed attempts rescheduled for retry.").Inc()
		}
	}
	w.log().Warn("delivery attempt failed",
		"event_id", ev.EventID,
		"ordering_key", ev.OrderingKey,
		"attempt", ev.AttemptCount,
		"fencing_token", token,
		"status", res.status,
		"error", errMsg,
		"event_state", outcome.State,
		"retry_at", outcome.RetryAt,
		"park_deadline", outcome.ParkDeadline,
		"breaker_state", tr.State,
		"breaker_recovered", tr.Recovered,
	)
	return outcomeFailed, nil
}

func (w *Worker) recordBreaker(ctx context.Context, dest store.Destination, success bool, errMsg string) store.BreakerTransition {
	tr, err := w.Store.BreakerRecord(ctx, dest.ID, success, w.Breaker, errMsg)
	if err != nil {
		w.log().Warn("worker: breaker record failed", "destination_id", dest.ID, "error", err)
		return store.BreakerTransition{}
	}
	if tr.Opened {
		w.log().Warn("breaker opened", "destination_id", dest.ID, "affected_keys", tr.AffectedKeys)
	}
	if tr.Recovered {
		w.log().Info("breaker closed", "destination_id", dest.ID, "released_keys", tr.ReleasedKeys)
	}
	return tr
}

func (w *Worker) countAttempt(result string) {
	if w.Metrics != nil {
		w.Metrics.Counter("gw_worker_attempts_total", "Delivery attempts by result.", "result").Inc(result)
	}
	if result == "lost" && w.Metrics != nil {
		w.Metrics.Counter("gw_worker_lock_lost_total", "Delivery results discarded because the lock or lease was lost.").Inc()
	}
}

func (w *Worker) logLostLock(ev store.Event, token int64) {
	w.log().Warn("stale delivery result discarded",
		"event_id", ev.EventID, "ordering_key", ev.OrderingKey, "token", token)
}

type attemptResult struct {
	success       bool
	status        int
	errMsg        string
	retryAfter    time.Duration
	hasRetryAfter bool
}

// attempt performs one HTTP POST to the destination. The body is the original
// provider payload; the gateway re-signs it with the destination's gateway
// signing secret and a fresh timestamp.
func (w *Worker) attempt(ctx context.Context, dest store.Destination, ev store.Event, token int64) attemptResult {
	timeout := time.Duration(dest.TimeoutMs) * time.Millisecond
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, dest.URL, bytes.NewReader(ev.RawPayload))
	if err != nil {
		return attemptResult{errMsg: err.Error()}
	}
	signedAt := w.now()
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(HeaderEventID, ev.EventID)
	req.Header.Set(HeaderOrderingKey, ev.OrderingKey)
	req.Header.Set(HeaderFencingToken, strconv.FormatInt(token, 10))
	req.Header.Set(HeaderAttempt, strconv.Itoa(ev.AttemptCount))
	req.Header.Set(HeaderSignature, signing.Sign(dest.GatewaySigningSecret, signedAt, ev.RawPayload))

	resp, err := w.client().Do(req)
	if err != nil {
		return attemptResult{errMsg: err.Error()}
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return attemptResult{success: true, status: resp.StatusCode}
	}
	res := attemptResult{status: resp.StatusCode}
	if resp.StatusCode == http.StatusTooManyRequests {
		if d := retry.ParseRetryAfter(resp.Header.Get("Retry-After"), w.now()); d > 0 {
			res.retryAfter = d
			res.hasRetryAfter = true
		}
	}
	return res
}

func (w *Worker) lockTTL() time.Duration {
	if w.LockTTL > 0 {
		return w.LockTTL
	}
	if w.Locks != nil && w.Locks.TTL() > 0 {
		return w.Locks.TTL()
	}
	return lock.DefaultTTL
}

func (w *Worker) heartbeatInterval() time.Duration {
	interval := w.lockTTL() / 3
	if interval < 20*time.Millisecond {
		interval = 20 * time.Millisecond
	}
	return interval
}

func (w *Worker) client() *http.Client {
	if w.Client != nil {
		return w.Client
	}
	return http.DefaultClient
}

func (w *Worker) now() time.Time {
	if w.Now != nil {
		return w.Now()
	}
	return time.Now()
}

func (w *Worker) rnd() float64 {
	if w.Rand != nil {
		return w.Rand()
	}
	return retry.Rand()
}

func (w *Worker) log() *slog.Logger {
	if w.Log != nil {
		return w.Log
	}
	return slog.Default()
}
