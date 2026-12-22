package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Tanish431/webhook-gateway/internal/deliver"
	"github.com/Tanish431/webhook-gateway/internal/dispatch"
	"github.com/Tanish431/webhook-gateway/internal/lock"
	"github.com/Tanish431/webhook-gateway/internal/notify"
	"github.com/Tanish431/webhook-gateway/internal/sink"
	"github.com/Tanish431/webhook-gateway/internal/store"
)

func mustExec(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), sql, args...); err != nil {
		t.Fatalf("exec %q: %v", sql, err)
	}
}

func insertTestEvent(t *testing.T, st *store.Store, sourceID, destID int64, eventID, key string) int64 {
	t.Helper()
	body := []byte(fmt.Sprintf(`{"id":%q,"key":%q}`, eventID, key))
	id, inserted, err := st.InsertEvent(context.Background(), store.NewEvent{
		SourceID:      sourceID,
		DestinationID: destID,
		Provider:      "stripe",
		EventID:       eventID,
		EventType:     "payment_intent.succeeded",
		OrderingKey:   key,
		RawPayload:    body,
	})
	if err != nil || !inserted {
		t.Fatalf("insert %s: inserted=%v err=%v", eventID, inserted, err)
	}
	return id
}

func eventState(t *testing.T, pool *pgxpool.Pool, eventRowID int64) string {
	t.Helper()
	var state string
	if err := pool.QueryRow(context.Background(), `SELECT state FROM events WHERE id = $1`, eventRowID).Scan(&state); err != nil {
		t.Fatalf("event state: %v", err)
	}
	return state
}

func waitEventState(t *testing.T, pool *pgxpool.Pool, eventRowID int64, want string, timeout time.Duration) {
	t.Helper()
	waitFor(t, timeout, func() bool {
		var state string
		if err := pool.QueryRow(context.Background(), `SELECT state FROM events WHERE id = $1`, eventRowID).Scan(&state); err != nil {
			return false
		}
		return state == want
	})
}

func startPipeline(t *testing.T, ctx context.Context, st *store.Store, locks *lock.Manager, workers int, breaker store.BreakerConfig) (stop func()) {
	t.Helper()
	d := &dispatch.Dispatcher{Store: st, Locks: locks, Interval: 15 * time.Millisecond, Log: quietLog()}
	errs := make(chan error, workers+1)
	go func() { errs <- d.Run(ctx) }()
	for i := 0; i < workers; i++ {
		w := &deliver.Worker{
			Store:        st,
			Locks:        locks,
			WorkerID:     fmt.Sprintf("worker-%d", i+1),
			LockTTL:      3 * time.Second,
			PollInterval: 10 * time.Millisecond,
			Log:          quietLog(),
			Breaker:      breaker,
			Rand:         func() float64 { return 1 }, // deterministic upper-bound jitter
		}
		go func() { errs <- w.Run(ctx) }()
	}
	var once bool
	return func() {
		if once {
			return
		}
		once = true
		for i := 0; i < workers+1; i++ {
			select {
			case err := <-errs:
				if err != nil {
					t.Errorf("pipeline component error: %v", err)
				}
			case <-time.After(3 * time.Second):
				t.Errorf("pipeline component did not stop")
			}
		}
	}
}

// TestRetryParkDlqReplay exercises the full failure ladder: retry_wait after a
// failed attempt, parking + key block + warning alert when attempts are
// exhausted, dead-letter + key unblock + critical alert after the park timeout,
// delivery of the next event for the key, and manual replay of the dead event.
func TestRetryParkDlqReplay(t *testing.T) {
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
		SET max_attempts = 2, base_delay_ms = 10, max_delay_ms = 20,
		    failure_policy = 'park_then_dlq', park_timeout_seconds = 1
		WHERE id = $1`, destID)

	key := "cus_poison"
	ev1 := insertTestEvent(t, st, sourceID, destID, "evt_poison_1", key)
	ev2 := insertTestEvent(t, st, sourceID, destID, "evt_poison_2", key)

	runCtx, cancel := context.WithCancel(ctx)
	stop := startPipeline(t, runCtx, st, locks, 1, store.BreakerConfig{FailureThreshold: 100, Cooldown: time.Second})
	defer func() { cancel(); stop() }()

	// After two failed attempts the event is parked and the key is blocked.
	waitEventState(t, pool, ev1, "parked", 5*time.Second)
	var blocked bool
	if err := pool.QueryRow(ctx, `SELECT blocked FROM key_state WHERE destination_id = $1 AND ordering_key = $2`, destID, key).Scan(&blocked); err != nil {
		t.Fatalf("key_state: %v", err)
	}
	if !blocked {
		t.Fatal("key should be blocked while its event is parked")
	}
	if state := eventState(t, pool, ev2); state != "pending" {
		t.Fatalf("second event state = %q, want pending behind the parked event", state)
	}
	var attempts int
	if err := pool.QueryRow(ctx, `SELECT attempt_count FROM events WHERE id = $1`, ev1).Scan(&attempts); err != nil {
		t.Fatalf("attempt_count: %v", err)
	}
	if attempts != 2 {
		t.Fatalf("attempt_count = %d, want 2", attempts)
	}
	var deliveryCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM deliveries d JOIN events e ON e.id = d.event_id WHERE e.id = $1`, ev1).Scan(&deliveryCount); err != nil {
		t.Fatalf("delivery count: %v", err)
	}
	if deliveryCount != 2 {
		t.Fatalf("delivery rows for first event = %d, want 2", deliveryCount)
	}
	var parkedAlerts int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM alerts_outbox WHERE type = 'event_parked' AND ordering_key = $1`, key).Scan(&parkedAlerts); err != nil {
		t.Fatalf("count parked alerts: %v", err)
	}
	if parkedAlerts != 1 {
		t.Fatalf("event_parked alerts = %d, want 1", parkedAlerts)
	}
	var payload string
	if err := pool.QueryRow(ctx, `SELECT payload::text FROM alerts_outbox WHERE type = 'event_parked'`).Scan(&payload); err != nil {
		t.Fatalf("parked alert payload: %v", err)
	}
	var detail struct {
		Severity string `json:"severity"`
		Message  string `json:"message"`
	}
	if err := json.Unmarshal([]byte(payload), &detail); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if detail.Severity != "warning" || !strings.Contains(detail.Message, "evt_poison_1") {
		t.Fatalf("unexpected parked alert payload: %+v", detail)
	}
	// The second event must not have been attempted while the key was blocked.
	for _, rec := range s.Records() {
		if rec.EventID == "evt_poison_2" {
			for _, r := range s.Records() {
				t.Logf("record event=%s attempt=%d status=%d token=%d at=%s", r.EventID, r.Attempt, r.Status, r.FencingToken, r.ReceivedAt.Format("15:04:05.000"))
			}
			rows, _ := pool.Query(ctx, `SELECT id, event_id, state, attempt_count, retry_base, next_attempt_at, park_deadline, last_error FROM events ORDER BY id`)
			for rows.Next() {
				var id int64
				var eid, st string
				var ac, rb int
				var na, pd *time.Time
				var le *string
				_ = rows.Scan(&id, &eid, &st, &ac, &rb, &na, &pd, &le)
				t.Logf("db id=%d event=%s state=%s attempts=%d base=%d next=%v park=%v err=%v", id, eid, st, ac, rb, na, pd, le)
			}
			rows.Close()
			t.Fatalf("second event was attempted while the key was parked/blocked")
		}
	}

	// Park timeout elapses: event moves to DLQ, key unblocks, critical alert.
	waitEventState(t, pool, ev1, "dead_letter", 5*time.Second)
	if err := pool.QueryRow(ctx, `SELECT blocked FROM key_state WHERE destination_id = $1 AND ordering_key = $2`, destID, key).Scan(&blocked); err != nil {
		t.Fatalf("key_state: %v", err)
	}
	if blocked {
		t.Fatal("key should be unblocked after its parked event moves to the DLQ")
	}
	var dlqAlerts int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM alerts_outbox WHERE type = 'event_dead_lettered' AND ordering_key = $1`, key).Scan(&dlqAlerts); err != nil {
		t.Fatalf("count dlq alerts: %v", err)
	}
	if dlqAlerts != 1 {
		t.Fatalf("event_dead_lettered alerts = %d, want 1", dlqAlerts)
	}

	// Destination recovers; the second event is delivered after the DLQ.
	s.SetStatus(http.StatusOK)
	waitEventState(t, pool, ev2, "delivered", 5*time.Second)

	// Replay the dead event; it gets a fresh budget and is delivered.
	if _, err := st.ReplayEvent(ctx, ev1); err != nil {
		t.Fatalf("replay: %v", err)
	}
	waitEventState(t, pool, ev1, "delivered", 5*time.Second)
	var replayedAttempts int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM deliveries WHERE event_id = $1 AND http_status = 200`, ev1).Scan(&replayedAttempts); err != nil {
		t.Fatalf("count successful replays: %v", err)
	}
	if replayedAttempts != 1 {
		t.Fatalf("successful delivery rows for replayed event = %d, want 1", replayedAttempts)
	}

	// The notifier drains the outbox to a webhook target.
	var got []map[string]any
	var gotMu = make(chan struct{}, 1)
	alertSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err == nil {
			gotMu <- struct{}{}
			got = append(got, body)
			<-gotMu
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(alertSrv.Close)
	n := &notify.Notifier{Store: st, WebhookURL: alertSrv.URL, Interval: 10 * time.Millisecond, Log: quietLog()}
	sent, err := n.RunOnce(ctx)
	if err != nil {
		t.Fatalf("notifier run: %v", err)
	}
	if sent < 2 {
		t.Fatalf("notifier sent %d alerts, want at least 2", sent)
	}
	var unsent int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM alerts_outbox WHERE sent_at IS NULL`).Scan(&unsent); err != nil {
		t.Fatalf("count unsent: %v", err)
	}
	if unsent != 0 {
		t.Fatalf("unsent alerts after notifier = %d, want 0", unsent)
	}
	var sentAlert struct {
		Type     string `json:"type"`
		Severity string `json:"severity"`
		Message  string `json:"message"`
	}
	raw, err := json.Marshal(got[0])
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if err := json.Unmarshal(raw, &sentAlert); err != nil {
		t.Fatalf("unmarshal sent alert: %v", err)
	}
	if sentAlert.Type == "" || sentAlert.Severity == "" || sentAlert.Message == "" {
		t.Fatalf("unexpected webhook alert payload: %+v", sentAlert)
	}
}

// TestReleaseParkedKeyForever checks park_forever: the key stays blocked until
// an operator releases it, later events wait behind it, and no park deadline
// moves the event to the DLQ automatically.
func TestReleaseParkedKeyForever(t *testing.T) {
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
		    failure_policy = 'park_forever', park_timeout_seconds = 60
		WHERE id = $1`, destID)

	key := "cus_forever"
	ev1 := insertTestEvent(t, st, sourceID, destID, "evt_f1", key)
	ev2 := insertTestEvent(t, st, sourceID, destID, "evt_f2", key)

	runCtx, cancel := context.WithCancel(ctx)
	stop := startPipeline(t, runCtx, st, locks, 1, store.BreakerConfig{FailureThreshold: 100, Cooldown: time.Second})
	defer func() { cancel(); stop() }()

	waitEventState(t, pool, ev1, "parked", 5*time.Second)
	var parkDeadline *time.Time
	if err := pool.QueryRow(ctx, `SELECT park_deadline FROM events WHERE id = $1`, ev1).Scan(&parkDeadline); err != nil {
		t.Fatalf("park_deadline: %v", err)
	}
	if parkDeadline != nil {
		t.Fatalf("park_forever event has park_deadline %v, want NULL", parkDeadline)
	}
	time.Sleep(150 * time.Millisecond)
	if state := eventState(t, pool, ev1); state != "parked" {
		t.Fatalf("park_forever event state = %q after wait, want parked", state)
	}
	if state := eventState(t, pool, ev2); state != "pending" {
		t.Fatalf("second event state = %q, want pending behind blocked key", state)
	}

	// Operator releases the key after the destination recovers.
	s.SetStatus(http.StatusOK)
	released, err := st.ReleaseKey(ctx, destID, key)
	if err != nil {
		t.Fatalf("release key: %v", err)
	}
	if released != 1 {
		t.Fatalf("released events = %d, want 1", released)
	}
	waitEventState(t, pool, ev1, "delivered", 5*time.Second)
	waitEventState(t, pool, ev2, "delivered", 5*time.Second)

	// ev2 was never attempted before release.
	var ev2Attempts int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM deliveries WHERE event_id = $1`, ev2).Scan(&ev2Attempts); err != nil {
		t.Fatalf("ev2 deliveries: %v", err)
	}
	if ev2Attempts != 1 {
		t.Fatalf("second event delivery attempts = %d, want 1 (only after release)", ev2Attempts)
	}
}

// TestRetryAfterRespected checks that a 429 response uses the Retry-After
// delay for next_attempt_at instead of the normal backoff.
func TestRetryAfterRespected(t *testing.T) {
	pool, st := setup(t)
	ctx := context.Background()
	locks := lock.NewManager(setupRedis(t), 3*time.Second)

	s := sink.New(testGatewaySecret)
	s.SetStatus(http.StatusTooManyRequests)
	s.RetryAfter = "2"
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
		SET max_attempts = 3, base_delay_ms = 1, max_delay_ms = 5000
		WHERE id = $1`, destID)

	evID := insertTestEvent(t, st, sourceID, destID, "evt_429", "cus_429")

	d := &dispatch.Dispatcher{Store: st, Locks: locks, Interval: 10 * time.Millisecond, Log: quietLog()}
	if _, err := d.Sweep(ctx); err != nil {
		t.Fatalf("sweep: %v", err)
	}
	w := &deliver.Worker{
		Store: st, Locks: locks, WorkerID: "worker-429", LockTTL: 3 * time.Second,
		PollInterval: 10 * time.Millisecond, Log: quietLog(),
		Breaker: store.BreakerConfig{FailureThreshold: 100, Cooldown: time.Second},
	}
	before := time.Now()
	processed, err := w.ProcessNext(ctx)
	if err != nil || !processed {
		t.Fatalf("process next: processed=%v err=%v", processed, err)
	}
	var state string
	var nextAttempt *time.Time
	if err := pool.QueryRow(ctx, `SELECT state, next_attempt_at FROM events WHERE id = $1`, evID).Scan(&state, &nextAttempt); err != nil {
		t.Fatalf("query event: %v", err)
	}
	if state != "retry_wait" {
		t.Fatalf("state = %q, want retry_wait", state)
	}
	if nextAttempt == nil || nextAttempt.Before(before.Add(1500*time.Millisecond)) {
		t.Fatalf("next_attempt_at = %v, want about Retry-After (2s) after %v", nextAttempt, before)
	}
}
