// Package integration holds phase end-to-end tests against real Postgres.
// Set TEST_DATABASE_URL to override the default compose database; the test is
// skipped if Postgres is unreachable.
package integration

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/Tanish431/webhook-gateway/internal/deliver"
	"github.com/Tanish431/webhook-gateway/internal/dispatch"
	"github.com/Tanish431/webhook-gateway/internal/ingest"
	"github.com/Tanish431/webhook-gateway/internal/lock"
	"github.com/Tanish431/webhook-gateway/internal/signing"
	"github.com/Tanish431/webhook-gateway/internal/sink"
	"github.com/Tanish431/webhook-gateway/internal/store"
	"github.com/Tanish431/webhook-gateway/migrations"
)

const (
	testStripeSecret    = "whsec_stripe_integration"
	testGatewaySecret   = "whsec_gateway_integration"
	defaultTestPostgres = "postgres://gateway:gateway@localhost:5433/gateway?sslmode=disable"
	defaultTestRedis    = "localhost:6379"
	testRedisDB         = 15
)

func setup(t testing.TB) (*pgxpool.Pool, *store.Store) {
	t.Helper()
	dbURL := os.Getenv("TEST_DATABASE_URL")
	if dbURL == "" {
		dbURL = defaultTestPostgres
	}
	ctx := context.Background()
	pool, err := store.Connect(ctx, dbURL)
	if err != nil {
		t.Skipf("postgres unavailable at %s: %v", dbURL, err)
	}
	t.Cleanup(pool.Close)
	if _, err := store.Migrate(ctx, pool, migrations.FS); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if _, err := pool.Exec(ctx, `TRUNCATE alerts_outbox, deliveries, events, key_state, sources, destinations RESTART IDENTITY CASCADE`); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	return pool, store.New(pool)
}

// setupRedis connects to the test Redis logical DB and flushes it so lock and
// ready-set state from an earlier run cannot leak in. Skips if unreachable.
func setupRedis(t testing.TB) *redis.Client {
	t.Helper()
	addr := os.Getenv("TEST_REDIS_ADDR")
	if addr == "" {
		addr = defaultTestRedis
	}
	ctx := context.Background()
	rdb, err := lock.Connect(ctx, addr, "", testRedisDB)
	if err != nil {
		t.Skipf("redis unavailable at %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = rdb.Close() })
	if err := rdb.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("flush redis test db: %v", err)
	}
	return rdb
}

func quietLog() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func stripeEventBody(eventID, eventType, customer string) string {
	return `{"id":"` + eventID + `","type":"` + eventType + `","created":1700000000,"data":{"object":{"id":"obj_1","customer":"` + customer + `"}}}`
}

func postStripe(t *testing.T, baseURL, route, body, secret string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, baseURL+"/webhooks/"+route, strings.NewReader(body))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Stripe-Signature", signing.Sign(secret, time.Now(), []byte(body)))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(respBody)
}

func waitFor(t testing.TB, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("condition not met before timeout")
}

func TestIngestAndDeliverStripeEvents(t *testing.T) {
	pool, st := setup(t)
	ctx := context.Background()

	s := sink.New(testGatewaySecret)
	sinkServer := httptest.NewServer(s)
	t.Cleanup(sinkServer.Close)

	destID, err := st.UpsertDestination(ctx, "default", sinkServer.URL+"/webhook", testGatewaySecret)
	if err != nil {
		t.Fatalf("upsert destination: %v", err)
	}
	if _, err := st.UpsertSource(ctx, "stripe", "stripe", testStripeSecret, destID); err != nil {
		t.Fatalf("upsert source: %v", err)
	}

	mux := http.NewServeMux()
	mux.Handle("POST /webhooks/{route}", &ingest.Handler{Store: st, Log: quietLog()})
	api := httptest.NewServer(mux)
	t.Cleanup(api.Close)

	body1 := stripeEventBody("evt_1", "payment_intent.succeeded", "cus_1")
	body2 := stripeEventBody("evt_2", "payment_intent.succeeded", "cus_1")

	// Accepted events return 200.
	if status, resp := postStripe(t, api.URL, "stripe", body1, testStripeSecret); status != http.StatusOK || !strings.Contains(resp, "accepted") {
		t.Fatalf("first event: status=%d body=%q", status, resp)
	}
	if status, resp := postStripe(t, api.URL, "stripe", body2, testStripeSecret); status != http.StatusOK || !strings.Contains(resp, "accepted") {
		t.Fatalf("second event: status=%d body=%q", status, resp)
	}

	// Duplicate is acknowledged and not stored again.
	if status, resp := postStripe(t, api.URL, "stripe", body1, testStripeSecret); status != http.StatusOK || !strings.Contains(resp, "duplicate") {
		t.Fatalf("duplicate: status=%d body=%q", status, resp)
	}

	// Bad signature is rejected and not stored.
	if status, _ := postStripe(t, api.URL, "stripe", stripeEventBody("evt_bad", "x", "cus_1"), "wrong_secret"); status != http.StatusUnauthorized {
		t.Fatalf("bad signature: status=%d, want 401", status)
	}

	// Unknown route is 404.
	if status, _ := postStripe(t, api.URL, "nope", body1, testStripeSecret); status != http.StatusNotFound {
		t.Fatalf("unknown route: status=%d, want 404", status)
	}

	var stored int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM events`).Scan(&stored); err != nil {
		t.Fatalf("count events: %v", err)
	}
	if stored != 2 {
		t.Fatalf("stored events = %d, want 2", stored)
	}

	// Run the dispatcher and a worker until both events are delivered.
	locks := lock.NewManager(setupRedis(t), 5*time.Second)
	d := &dispatch.Dispatcher{Store: st, Locks: locks, Interval: 20 * time.Millisecond, Log: quietLog()}
	w := &deliver.Worker{
		Store:        st,
		Locks:        locks,
		WorkerID:     "test-worker",
		LockTTL:      5 * time.Second,
		PollInterval: 25 * time.Millisecond,
		Log:          quietLog(),
	}
	workerCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	ddDone := make(chan error, 1)
	wDone := make(chan error, 1)
	go func() { ddDone <- d.Run(workerCtx) }()
	go func() { wDone <- w.Run(workerCtx) }()

	waitFor(t, 5*time.Second, func() bool {
		var n int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM events WHERE state = 'delivered'`).Scan(&n); err != nil {
			return false
		}
		return n == 2
	})
	cancel()
	for name, ch := range map[string]chan error{"dispatcher": ddDone, "worker": wDone} {
		select {
		case err := <-ch:
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("%s did not stop after cancel", name)
		}
	}

	records := s.Records()
	if len(records) != 2 {
		t.Fatalf("sink received %d records, want 2", len(records))
	}
	for i, want := range []struct{ eventID, body string }{{"evt_1", body1}, {"evt_2", body2}} {
		rec := records[i]
		if rec.EventID != want.eventID {
			t.Errorf("record %d event id = %q, want %q (arrival order)", i, rec.EventID, want.eventID)
		}
		if rec.OrderingKey != "cus_1" {
			t.Errorf("record %d ordering key = %q", i, rec.OrderingKey)
		}
		if string(rec.Body) != want.body {
			t.Errorf("record %d body = %q, want original payload %q", i, rec.Body, want.body)
		}
		if rec.Attempt != 1 {
			t.Errorf("record %d attempt = %d, want 1", i, rec.Attempt)
		}
		if rec.FencingToken <= 0 {
			t.Errorf("record %d fencing token = %d, want a positive token", i, rec.FencingToken)
		}
		if !rec.SignatureValid {
			t.Errorf("record %d gateway signature invalid", i)
		}
		if rec.Status != http.StatusOK {
			t.Errorf("record %d status = %d, want 200", i, rec.Status)
		}
	}

	// Durable attempt records.
	rows, err := pool.Query(ctx, `
		SELECT event_id, attempt_number, fencing_token, http_status, error
		FROM deliveries
		ORDER BY id`)
	if err != nil {
		t.Fatalf("query deliveries: %v", err)
	}
	defer rows.Close()
	var deliveries int
	for rows.Next() {
		var eventID int64
		var attempt int
		var token int64
		var status *int16
		var errMsg *string
		if err := rows.Scan(&eventID, &attempt, &token, &status, &errMsg); err != nil {
			t.Fatalf("scan delivery: %v", err)
		}
		if attempt != 1 || token <= 0 || status == nil || *status != 200 || errMsg != nil {
			t.Errorf("unexpected delivery row: event=%d attempt=%d token=%d status=%v err=%v",
				eventID, attempt, token, status, errMsg)
		}
		deliveries++
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate deliveries: %v", err)
	}
	if deliveries != 2 {
		t.Fatalf("delivery rows = %d, want 2", deliveries)
	}

	var deliveredNotNull int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM events
		WHERE state = 'delivered' AND delivered_at IS NOT NULL AND last_error IS NULL`).Scan(&deliveredNotNull); err != nil {
		t.Fatalf("check delivered events: %v", err)
	}
	if deliveredNotNull != 2 {
		t.Fatalf("delivered events with delivered_at = %d, want 2", deliveredNotNull)
	}
}

func TestFailedAttemptIsRecordedAndRescheduled(t *testing.T) {
	pool, st := setup(t)
	ctx := context.Background()

	// Destination fails every delivery with 500.
	s := sink.New(testGatewaySecret)
	s.Status = http.StatusInternalServerError
	sinkServer := httptest.NewServer(s)
	t.Cleanup(sinkServer.Close)

	destID, err := st.UpsertDestination(ctx, "default", sinkServer.URL+"/webhook", testGatewaySecret)
	if err != nil {
		t.Fatalf("upsert destination: %v", err)
	}
	if _, err := st.UpsertSource(ctx, "stripe", "stripe", testStripeSecret, destID); err != nil {
		t.Fatalf("upsert source: %v", err)
	}

	mux := http.NewServeMux()
	mux.Handle("POST /webhooks/{route}", &ingest.Handler{Store: st, Log: quietLog()})
	api := httptest.NewServer(mux)
	t.Cleanup(api.Close)

	body := stripeEventBody("evt_fail", "payment_intent.succeeded", "cus_9")
	if status, resp := postStripe(t, api.URL, "stripe", body, testStripeSecret); status != http.StatusOK || !strings.Contains(resp, "accepted") {
		t.Fatalf("ingest: status=%d body=%q", status, resp)
	}

	locks := lock.NewManager(setupRedis(t), 5*time.Second)
	d := &dispatch.Dispatcher{Store: st, Locks: locks, Interval: 10 * time.Millisecond, Log: quietLog()}
	if _, err := d.Sweep(ctx); err != nil {
		t.Fatalf("dispatcher sweep: %v", err)
	}
	w := &deliver.Worker{
		Store:        st,
		Locks:        locks,
		WorkerID:     "test-worker",
		LockTTL:      5 * time.Second,
		PollInterval: 10 * time.Millisecond,
		Log:          quietLog(),
	}
	processed, err := w.ProcessNext(ctx)
	if err != nil {
		t.Fatalf("process next: %v", err)
	}
	if !processed {
		t.Fatal("expected one event to be processed")
	}

	var state string
	var attemptCount int
	var nextAttemptAt *time.Time
	var lastError *string
	if err := pool.QueryRow(ctx, `
		SELECT state, attempt_count, next_attempt_at, last_error
		FROM events WHERE event_id = 'evt_fail'`,
	).Scan(&state, &attemptCount, &nextAttemptAt, &lastError); err != nil {
		t.Fatalf("query event: %v", err)
	}
	if state != "retry_wait" {
		t.Errorf("state = %q, want retry_wait (backoff scheduled after the first failure)", state)
	}
	if attemptCount != 1 {
		t.Errorf("attempt_count = %d, want 1", attemptCount)
	}
	if nextAttemptAt == nil || !nextAttemptAt.After(time.Now()) {
		t.Errorf("next_attempt_at = %v, want a future retry time", nextAttemptAt)
	}
	if lastError == nil || !strings.Contains(*lastError, "500") {
		t.Errorf("last_error = %v, want it to mention HTTP 500", lastError)
	}

	var status *int16
	var errMsg *string
	if err := pool.QueryRow(ctx, `
		SELECT d.http_status, d.error
		FROM deliveries d JOIN events e ON e.id = d.event_id
		WHERE e.event_id = 'evt_fail' AND d.attempt_number = 1`,
	).Scan(&status, &errMsg); err != nil {
		t.Fatalf("query delivery: %v", err)
	}
	if status == nil || *status != 500 {
		t.Errorf("delivery http_status = %v, want 500", status)
	}
	if errMsg == nil || !strings.Contains(*errMsg, "500") {
		t.Errorf("delivery error = %v, want it to mention HTTP 500", errMsg)
	}
	records := s.Records()
	if len(records) != 1 || !records[0].SignatureValid {
		t.Fatalf("sink records = %d (valid signature required), want 1", len(records))
	}
}
