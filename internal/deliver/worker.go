// Package deliver implements delivery workers: pop a ready key, acquire its
// lock (receiving a fencing token), deliver that key's events one at a time
// while a heartbeat renews the lock, record the result.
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

// failureRetryDelay is a phase 2 placeholder. Phase 3 replaces it with
// exponential backoff with jitter, parking and the destination failure policy.
const failureRetryDelay = time.Second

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

	if err := w.Store.ReserveFencingToken(ctx, destID, key, token); err != nil {
		if errors.Is(err, store.ErrKeyBlocked) || errors.Is(err, store.ErrStaleFencingToken) {
			w.log().Info("worker: key not claimable", "destination_id", destID, "ordering_key", key, "token", token, "error", err)
			return true, nil
		}
		return true, err
	}

	lease := w.lockTTL()
	for {
		ev, found, err := w.Store.ClaimEventForKey(ctx, destID, key, token, lease)
		if err != nil {
			if errors.Is(err, store.ErrKeyBlocked) || errors.Is(err, store.ErrStaleFencingToken) {
				w.log().Info("worker: key no longer owned at claim", "destination_id", destID, "ordering_key", key, "token", token, "error", err)
				return true, nil
			}
			return true, err
		}
		if !found {
			return true, nil
		}

		outcome, err := w.deliverEvent(ctx, destID, key, owner, token, ev)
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

func (w *Worker) deliverEvent(ctx context.Context, destID int64, orderingKey, owner string, token int64, ev store.Event) (attemptOutcome, error) {
	recordCtx, cancelRecord := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelRecord()

	dest, err := w.Store.DestinationByID(ctx, ev.DestinationID)
	if err != nil {
		now := w.now()
		markErr := w.Store.MarkAttemptFailed(recordCtx, ev.ID, ev.AttemptCount, token,
			now, now, 0, 0, "destination not found", now.Add(failureRetryDelay))
		if errors.Is(markErr, store.ErrStaleFencingToken) {
			w.logLostLock(ev, token)
			return outcomeLost, nil
		}
		if markErr != nil {
			return outcomeLost, markErr
		}
		return outcomeFailed, fmt.Errorf("event %d: destination %d: %w", ev.ID, ev.DestinationID, err)
	}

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
		return outcomeLost, nil
	}

	latencyMS := int(ended.Sub(started).Milliseconds())
	if res.success {
		err := w.Store.MarkDelivered(recordCtx, ev.ID, ev.AttemptCount, token,
			started, ended, res.status, latencyMS)
		if errors.Is(err, store.ErrStaleFencingToken) {
			w.logLostLock(ev, token)
			return outcomeLost, nil
		}
		if err != nil {
			return outcomeLost, err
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
	retryAt := ended.Add(failureRetryDelay)
	err = w.Store.MarkAttemptFailed(recordCtx, ev.ID, ev.AttemptCount, token,
		started, ended, res.status, latencyMS, errMsg, retryAt)
	if errors.Is(err, store.ErrStaleFencingToken) {
		w.logLostLock(ev, token)
		return outcomeLost, nil
	}
	if err != nil {
		return outcomeLost, err
	}
	w.log().Warn("delivery attempt failed",
		"event_id", ev.EventID,
		"ordering_key", ev.OrderingKey,
		"attempt", ev.AttemptCount,
		"fencing_token", token,
		"status", res.status,
		"error", errMsg,
		"retry_at", retryAt,
	)
	return outcomeFailed, nil
}

func (w *Worker) logLostLock(ev store.Event, token int64) {
	w.log().Warn("stale delivery result discarded",
		"event_id", ev.EventID, "ordering_key", ev.OrderingKey, "token", token)
}

type attemptResult struct {
	success bool
	status  int
	errMsg  string
}

// attempt performs one HTTP POST to the destination. The body is the original
// provider payload; the gateway re-signs it with the destination's gateway
// signing secret and a fresh timestamp (the provider's signature is never
// forwarded, because its timestamp would be stale on late retries).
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
	return attemptResult{status: resp.StatusCode}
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

func (w *Worker) log() *slog.Logger {
	if w.Log != nil {
		return w.Log
	}
	return slog.Default()
}
