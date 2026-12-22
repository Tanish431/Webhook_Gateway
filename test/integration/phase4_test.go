package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Tanish431/webhook-gateway/internal/deliver"
	"github.com/Tanish431/webhook-gateway/internal/dispatch"
	"github.com/Tanish431/webhook-gateway/internal/lock"
	"github.com/Tanish431/webhook-gateway/internal/notify"
	"github.com/Tanish431/webhook-gateway/internal/sink"
	"github.com/Tanish431/webhook-gateway/internal/store"
)

// TestBreakerOpensAndRecoversWithParkedKeys drives a destination outage:
// consecutive failures open the breaker (one destination-level alert),
// further keys are not attempted while it is open, and after the cooldown a
// successful half-open probe closes the breaker, raises a recovery alert and
// automatically releases parked keys.
func TestBreakerOpensAndRecoversWithParkedKeys(t *testing.T) {
	pool, st := setup(t)
	ctx := context.Background()
	locks := lock.NewManager(setupRedis(t), 3*time.Second)

	s := sink.New(testGatewaySecret)
	s.SetStatus(http.StatusInternalServerError)
	sinkServer := httptest.NewServer(s)
	t.Cleanup(sinkServer.Close)

	destID, err := st.UpsertDestination(ctx, "default", sinkServer.URL+"/webhook", testGatewaySecret)
	if err != nil {
		t.Fatalf("upsert destination: %v", err)
	}
	sourceID, err := st.UpsertSource(ctx, "stripe", "stripe", testStripeSecret, destID)
	if err != nil {
		t.Fatalf("upsert source: %v", err)
	}
	mustExec(t, pool, `
		UPDATE destinations
		SET max_attempts = 1, base_delay_ms = 5, max_delay_ms = 10,
		    failure_policy = 'park_then_dlq', park_timeout_seconds = 60
		WHERE id = $1`, destID)

	keys := []string{"key_a", "key_b", "key_c"}
	ids := make([]int64, len(keys))
	for i, k := range keys {
		ids[i] = insertTestEvent(t, st, sourceID, destID, fmt.Sprintf("evt_br_%d", i), k)
	}

	runCtx, cancel := context.WithCancel(ctx)
	stop := startPipeline(t, runCtx, st, locks, 1, store.BreakerConfig{
		FailureThreshold: 2,
		Cooldown:         200 * time.Millisecond,
	})
	defer func() { cancel(); stop() }()

	// Two failures open the breaker.
	waitFor(t, 5*time.Second, func() bool {
		var state string
		if err := pool.QueryRow(ctx, `SELECT state FROM destination_breaker WHERE destination_id = $1`, destID).Scan(&state); err != nil {
			return false
		}
		return state == "open"
	})

	// Exactly two sink attempts so far: the third key is not attempted while open.
	if got := len(s.Records()); got != 2 {
		t.Fatalf("sink attempts while breaker open = %d, want 2", got)
	}
	pendingKeys := 0
	for _, id := range ids {
		if eventState(t, pool, id) == "pending" {
			pendingKeys++
		}
	}
	if pendingKeys != 1 {
		t.Fatalf("pending events = %d, want 1 (the key that has not been attempted)", pendingKeys)
	}

	// One destination-level breaker alert, not one per key.
	var opened, closed int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM alerts_outbox WHERE type = 'breaker_opened'`).Scan(&opened); err != nil {
		t.Fatalf("count breaker_opened: %v", err)
	}
	if opened != 1 {
		t.Fatalf("breaker_opened alerts = %d, want 1", opened)
	}

	// Destination recovers. After the cooldown the dispatcher prepares a
	// half-open probe; the probe succeeds, closes the breaker, releases the
	// parked keys and all events are delivered.
	s.SetStatus(http.StatusOK)
	for _, id := range ids {
		waitEventState(t, pool, id, "delivered", 5*time.Second)
	}

	var breakerState string
	if err := pool.QueryRow(ctx, `SELECT state FROM destination_breaker WHERE destination_id = $1`, destID).Scan(&breakerState); err != nil {
		t.Fatalf("breaker state: %v", err)
	}
	if breakerState != "closed" {
		t.Fatalf("breaker state after recovery = %q, want closed", breakerState)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM alerts_outbox WHERE type = 'breaker_closed'`).Scan(&closed); err != nil {
		t.Fatalf("count breaker_closed: %v", err)
	}
	if closed != 1 {
		t.Fatalf("breaker_closed alerts = %d, want 1", closed)
	}

	records := s.Records()
	if len(records) != 5 {
		for _, r := range records {
			t.Logf("record event=%s key=%s status=%d attempt=%d token=%d started=%s finished=%s",
				r.EventID, r.OrderingKey, r.Status, r.Attempt, r.FencingToken, r.ReceivedAt.Format("15:04:05.000"), r.FinishedAt.Format("15:04:05.000"))
		}
		rows, _ := pool.Query(ctx, `SELECT e.event_id, e.state, e.attempt_count, e.park_deadline, e.next_attempt_at, e.last_error, d.attempt_number, d.fencing_token, d.http_status FROM events e LEFT JOIN deliveries d ON d.event_id = e.id ORDER BY e.id, d.attempt_number`)
		if rows != nil {
			for rows.Next() {
				var eid, st string
				var ac int
				var pd, na *time.Time
				var le *string
				var an int
				var ft int64
				var hs *int16
				if err := rows.Scan(&eid, &st, &ac, &pd, &na, &le, &an, &ft, &hs); err == nil {
					t.Logf("db event=%s state=%s attempts=%d park=%v next=%v err=%v | delivery attempt=%d token=%d status=%v", eid, st, ac, pd, na, le, an, ft, hs)
				}
			}
			rows.Close()
		}
		t.Fatalf("sink records = %d, want 5 (2 failed + 3 delivered)", len(records))
	}
	successes := 0
	for _, rec := range records {
		if rec.Status == http.StatusOK && rec.SignatureValid {
			successes++
		}
	}
	if successes != 3 {
		t.Fatalf("successful deliveries = %d, want 3", successes)
	}
}

// TestConcurrencyCap verifies that the per-destination concurrency cap is
// enforced across several workers.
func TestConcurrencyCap(t *testing.T) {
	pool, st := setup(t)
	ctx := context.Background()
	locks := lock.NewManager(setupRedis(t), 3*time.Second)

	s := sink.New(testGatewaySecret)
	s.SetDelay(60 * time.Millisecond)
	sinkServer := httptest.NewServer(s)
	t.Cleanup(sinkServer.Close)

	destID, err := st.UpsertDestination(ctx, "default", sinkServer.URL+"/webhook", testGatewaySecret)
	if err != nil {
		t.Fatalf("upsert destination: %v", err)
	}
	sourceID, err := st.UpsertSource(ctx, "stripe", "stripe", testStripeSecret, destID)
	if err != nil {
		t.Fatalf("upsert source: %v", err)
	}
	mustExec(t, pool, `UPDATE destinations SET concurrency_cap = 1 WHERE id = $1`, destID)

	var ids []int64
	for i := 0; i < 4; i++ {
		ids = append(ids, insertTestEvent(t, st, sourceID, destID,
			fmt.Sprintf("evt_cap_%d", i), fmt.Sprintf("cus_cap_%d", i)))
	}

	runCtx, cancel := context.WithCancel(ctx)
	stop := startPipeline(t, runCtx, st, locks, 3, store.BreakerConfig{FailureThreshold: 100, Cooldown: time.Second})
	defer func() { cancel(); stop() }()

	for _, id := range ids {
		waitEventState(t, pool, id, "delivered", 10*time.Second)
	}
	if got := s.MaxConcurrent(); got > 1 {
		t.Fatalf("max concurrent deliveries = %d, want <= 1 (concurrency_cap=1)", got)
	}
	if got := s.MaxConcurrent(); got < 1 {
		t.Fatalf("max concurrent deliveries = %d, want at least 1", got)
	}
	if got := len(s.Records()); got != 4 {
		t.Fatalf("sink records = %d, want 4", got)
	}
}

// TestNotifierRetries checks that the notifier retries a failed alert send with
// backoff, records the failure, and marks the alert sent after a later success.
func TestNotifierRetries(t *testing.T) {
	pool, st := setup(t)
	ctx := context.Background()
	locks := lock.NewManager(setupRedis(t), 3*time.Second)

	s := sink.New(testGatewaySecret)
	s.SetStatus(http.StatusInternalServerError)
	sinkServer := httptest.NewServer(s)
	t.Cleanup(sinkServer.Close)

	destID, err := st.UpsertDestination(ctx, "default", sinkServer.URL+"/webhook", testGatewaySecret)
	if err != nil {
		t.Fatalf("upsert destination: %v", err)
	}
	sourceID, err := st.UpsertSource(ctx, "stripe", "stripe", testStripeSecret, destID)
	if err != nil {
		t.Fatalf("upsert source: %v", err)
	}
	mustExec(t, pool, `
		UPDATE destinations
		SET max_attempts = 1, base_delay_ms = 5, max_delay_ms = 10,
		    failure_policy = 'park_forever'
		WHERE id = $1`, destID)

	evID := insertTestEvent(t, st, sourceID, destID, "evt_alert_1", "cus_alert")
	d := &dispatch.Dispatcher{Store: st, Locks: locks, Interval: 10 * time.Millisecond, Log: quietLog()}
	if _, err := d.Sweep(ctx); err != nil {
		t.Fatalf("sweep: %v", err)
	}
	w := &deliver.Worker{
		Store: st, Locks: locks, WorkerID: "worker-alert", LockTTL: 3 * time.Second,
		PollInterval: 10 * time.Millisecond, Log: quietLog(),
		Breaker: store.BreakerConfig{FailureThreshold: 100, Cooldown: time.Second},
	}
	if processed, err := w.ProcessNext(ctx); err != nil || !processed {
		t.Fatalf("process: processed=%v err=%v", processed, err)
	}
	waitEventState(t, pool, evID, "parked", 3*time.Second)

	var fail atomic.Bool
	fail.Store(true)
	var received atomic.Int32
	alertSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received.Add(1)
		if fail.Load() {
			http.Error(w, "down", http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(alertSrv.Close)

	n := &notify.Notifier{
		Store: st, WebhookURL: alertSrv.URL, Interval: 5 * time.Millisecond,
		BaseDelay: 5 * time.Millisecond, MaxDelay: 10 * time.Millisecond, Log: quietLog(),
	}
	if _, err := n.RunOnce(ctx); err != nil {
		t.Fatalf("first run once: %v", err)
	}
	var sentAt *time.Time
	var attempts int
	var lastErr *string
	var nextAt *time.Time
	if err := pool.QueryRow(ctx, `
		SELECT sent_at, attempts, last_error, next_attempt_at
		FROM alerts_outbox WHERE type = 'event_parked'`).Scan(&sentAt, &attempts, &lastErr, &nextAt); err != nil {
		t.Fatalf("query alert: %v", err)
	}
	if sentAt != nil {
		t.Fatal("alert marked sent despite webhook failure")
	}
	if attempts != 1 || lastErr == nil || nextAt == nil {
		t.Fatalf("after failed send: attempts=%d last_error=%v next_attempt_at=%v", attempts, lastErr, nextAt)
	}

	fail.Store(false)
	time.Sleep(20 * time.Millisecond)
	if _, err := n.RunOnce(ctx); err != nil {
		t.Fatalf("second run once: %v", err)
	}
	var results string
	if err := pool.QueryRow(ctx, `
		SELECT sent_at, attempts, last_error, results::text
		FROM alerts_outbox WHERE type = 'event_parked'`).Scan(&sentAt, &attempts, &lastErr, &results); err != nil {
		t.Fatalf("query alert after retry: %v", err)
	}
	if sentAt == nil || attempts != 2 || lastErr != nil {
		t.Fatalf("after successful retry: sent_at=%v attempts=%d last_error=%v", sentAt, attempts, lastErr)
	}
	var resultList []notify.TargetResult
	if err := json.Unmarshal([]byte(results), &resultList); err != nil {
		t.Fatalf("unmarshal results: %v", err)
	}
	if len(resultList) != 1 || !resultList[0].OK || resultList[0].Target != "webhook" {
		t.Fatalf("unexpected results: %+v", resultList)
	}
	if received.Load() != 2 {
		t.Fatalf("alert webhook received %d requests, want 2", received.Load())
	}
}
