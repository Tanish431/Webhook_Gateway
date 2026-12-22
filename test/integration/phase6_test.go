package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Tanish431/webhook-gateway/internal/adminapi"
	"github.com/Tanish431/webhook-gateway/internal/deliver"
	"github.com/Tanish431/webhook-gateway/internal/dispatch"
	"github.com/Tanish431/webhook-gateway/internal/ingest"
	"github.com/Tanish431/webhook-gateway/internal/lock"
	"github.com/Tanish431/webhook-gateway/internal/signing"
	"github.com/Tanish431/webhook-gateway/internal/sink"
	"github.com/Tanish431/webhook-gateway/internal/store"
	"github.com/Tanish431/webhook-gateway/internal/web"
)

// TestDuplicateFlood posts the same signed Stripe event many times in parallel:
// exactly one copy is stored and all requests return 200.
func TestDuplicateFlood(t *testing.T) {
	pool, st := setup(t)
	ctx := context.Background()

	destID, err := st.UpsertDestination(ctx, "default", "http://127.0.0.1:1/unused", testGatewaySecret)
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

	body := stripeEventBody("evt_flood", "payment_intent.succeeded", "cus_flood")
	const n = 30
	var wg sync.WaitGroup
	var mu sync.Mutex
	accepted, duplicate := 0, 0
	statuses := make([]int, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			status, resp := postStripe(t, api.URL, "stripe", body, testStripeSecret)
			statuses[i] = status
			mu.Lock()
			defer mu.Unlock()
			if strings.Contains(resp, "accepted") {
				accepted++
			} else if strings.Contains(resp, "duplicate") {
				duplicate++
			}
		}(i)
	}
	wg.Wait()
	for i, s := range statuses {
		if s != http.StatusOK {
			t.Fatalf("request %d status = %d, want 200", i, s)
		}
	}
	if accepted != 1 || duplicate != n-1 {
		t.Fatalf("accepted=%d duplicate=%d, want 1 and %d", accepted, duplicate, n-1)
	}
	var stored int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM events WHERE event_id = 'evt_flood'`).Scan(&stored); err != nil {
		t.Fatalf("count events: %v", err)
	}
	if stored != 1 {
		t.Fatalf("stored events = %d, want 1", stored)
	}
}

// TestRedisFlushRebuildsFencingTokens simulates a Redis state loss mid-flight:
// the ready set and cached counter disappear, the dispatcher rebuilds the
// ready set from Postgres, and the next delivery still gets a higher fencing
// token because the acquire floor comes from Postgres.
func TestRedisFlushRebuildsFencingTokens(t *testing.T) {
	pool, st := setup(t)
	ctx := context.Background()
	rdb := setupRedis(t)
	locks := lock.NewManager(rdb, 3*time.Second)

	s := sink.New(testGatewaySecret)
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

	key := "cus_redis"
	ev1 := insertTestEvent(t, st, sourceID, destID, "evt_redis_1", key)

	d := &dispatch.Dispatcher{Store: st, Locks: locks, Interval: 10 * time.Millisecond, Log: quietLog()}
	worker := &deliver.Worker{Store: st, Locks: locks, WorkerID: "worker-redis", LockTTL: 3 * time.Second, PollInterval: 10 * time.Millisecond, Log: quietLog()}
	if _, err := d.Sweep(ctx); err != nil {
		t.Fatalf("first sweep: %v", err)
	}
	if processed, err := worker.ProcessNext(ctx); err != nil || !processed {
		t.Fatalf("first process: processed=%v err=%v", processed, err)
	}
	waitEventState(t, pool, ev1, "delivered", 3*time.Second)

	// Wipe all Redis state (locks, counters, ready set).
	if err := rdb.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("flush redis: %v", err)
	}
	ev2 := insertTestEvent(t, st, sourceID, destID, "evt_redis_2", key)
	if _, err := d.Sweep(ctx); err != nil {
		t.Fatalf("sweep after flush: %v", err)
	}
	if processed, err := worker.ProcessNext(ctx); err != nil || !processed {
		t.Fatalf("second process: processed=%v err=%v", processed, err)
	}
	waitEventState(t, pool, ev2, "delivered", 3*time.Second)

	records := s.Records()
	if len(records) != 2 {
		t.Fatalf("sink records = %d, want 2", len(records))
	}
	if records[1].FencingToken <= records[0].FencingToken {
		t.Fatalf("fencing token after Redis flush = %d, want > %d (floor from Postgres)",
			records[1].FencingToken, records[0].FencingToken)
	}
}

// TestAdminAPIAndDashboard exercises the dashboard JSON API, the demo event
// endpoint, pause/resume, replay and static asset serving.
func TestAdminAPIAndDashboard(t *testing.T) {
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
	if _, err := st.UpsertSource(ctx, "stripe", "stripe", testStripeSecret, destID); err != nil {
		t.Fatalf("upsert source: %v", err)
	}
	mustExec(t, pool, `UPDATE destinations SET max_attempts = 1, failure_policy = 'park_forever' WHERE id = $1`, destID)

	ingestHandler := &ingest.Handler{Store: st, Log: quietLog()}
	mux := http.NewServeMux()
	mux.Handle("POST /webhooks/{route}", ingestHandler)
	(&adminapi.Handler{Store: st, Ingest: ingestHandler, Log: quietLog(), Demo: true}).Register(mux)
	mux.Handle("/", web.Handler())
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	get := func(path string) (int, []byte) {
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		defer resp.Body.Close()
		buf := make([]byte, 0, 4096)
		tmp := make([]byte, 4096)
		for {
			n, err := resp.Body.Read(tmp)
			buf = append(buf, tmp[:n]...)
			if err != nil {
				break
			}
		}
		return resp.StatusCode, buf
	}

	// Dashboard HTML and assets are served.
	if status, body := get("/"); status != http.StatusOK || !strings.Contains(string(body), "Webhook Gateway") {
		t.Fatalf("GET / status=%d", status)
	}
	if status, _ := get("/static/app.js"); status != http.StatusOK {
		t.Fatalf("GET /static/app.js status=%d", status)
	}

	// Demo endpoint sends a signed event through real ingest.
	resp, err := http.Post(srv.URL+"/api/demo/events", "application/json",
		strings.NewReader(`{"key":"cus_api","count":1}`))
	if err != nil {
		t.Fatalf("demo post: %v", err)
	}
	var demoResp struct {
		Sent     int   `json:"sent"`
		Statuses []int `json:"statuses"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&demoResp)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || demoResp.Sent != 1 || len(demoResp.Statuses) != 1 || demoResp.Statuses[0] != 200 {
		t.Fatalf("demo response: status=%d body=%+v", resp.StatusCode, demoResp)
	}

	// Process the event once: it fails and parks (max_attempts=1, park_forever).
	d := &dispatch.Dispatcher{Store: st, Locks: locks, Interval: 10 * time.Millisecond, Log: quietLog()}
	if _, err := d.Sweep(ctx); err != nil {
		t.Fatalf("sweep: %v", err)
	}
	w := &deliver.Worker{
		Store: st, Locks: locks, WorkerID: "worker-api", LockTTL: 3 * time.Second,
		PollInterval: 10 * time.Millisecond, Log: quietLog(),
		Breaker: store.BreakerConfig{FailureThreshold: 100, Cooldown: time.Second},
	}
	if processed, err := w.ProcessNext(ctx); err != nil || !processed {
		t.Fatalf("process: processed=%v err=%v", processed, err)
	}

	// Events API shows the parked event and its destination.
	status, body := get("/api/events?state=parked")
	if status != http.StatusOK {
		t.Fatalf("GET events status=%d", status)
	}
	var events []store.AdminEvent
	if err := json.Unmarshal(body, &events); err != nil || len(events) != 1 || events[0].State != "parked" {
		t.Fatalf("parked events: %v err=%v", string(body), err)
	}
	eventRowID := events[0].ID

	// Keys API lists the blocked key; overview counts it.
	_, keysBody := get("/api/keys?blocked=true")
	var keys []store.KeyView
	if err := json.Unmarshal(keysBody, &keys); err != nil || len(keys) != 1 || keys[0].OrderingKey != "cus_api" {
		t.Fatalf("blocked keys: %v err=%v", string(keysBody), err)
	}
	_, ovBody := get("/api/overview")
	var ov store.Overview
	if err := json.Unmarshal(ovBody, &ov); err != nil || ov.ParkedKeys != 1 || ov.EventsByState["parked"] != 1 {
		t.Fatalf("overview: %v err=%v", string(ovBody), err)
	}

	// Deliveries endpoint for the event.
	status, body = get(fmt.Sprintf("/api/events/%d/deliveries", eventRowID))
	if status != http.StatusOK || !strings.Contains(string(body), `"http_status":500`) {
		t.Fatalf("GET deliveries status=%d body=%s", status, body)
	}

	// Pause and resume the destination.
	pauseResp, err := http.Post(fmt.Sprintf("%s/api/destinations/%d/pause", srv.URL, destID), "application/json", nil)
	if err != nil || pauseResp.StatusCode != http.StatusOK {
		t.Fatalf("pause: %v %v", err, pauseResp)
	}
	pauseResp.Body.Close()
	_, destsBody := get("/api/destinations")
	var dests []store.DestinationView
	if err := json.Unmarshal(destsBody, &dests); err != nil || len(dests) != 1 || !dests[0].Paused {
		t.Fatalf("destinations after pause: %s err=%v", destsBody, err)
	}
	resumeResp, err := http.Post(fmt.Sprintf("%s/api/destinations/%d/resume", srv.URL, destID), "application/json", nil)
	if err != nil || resumeResp.StatusCode != http.StatusOK {
		t.Fatalf("resume: %v %v", err, resumeResp)
	}
	resumeResp.Body.Close()

	// Replay the parked event through the API: it goes back to pending.
	replayResp, err := http.Post(fmt.Sprintf("%s/api/events/%d/replay", srv.URL, eventRowID), "application/json", nil)
	if err != nil {
		t.Fatalf("replay post: %v", err)
	}
	replayResp.Body.Close()
	if replayResp.StatusCode != http.StatusOK {
		t.Fatalf("replay status = %d, want 200", replayResp.StatusCode)
	}
	if state := eventState(t, pool, eventRowID); state != "pending" {
		t.Fatalf("event state after replay = %q, want pending", state)
	}

	// Alerts endpoint lists the park alert created in the same transaction.
	_, alertsBody := get("/api/alerts")
	if !strings.Contains(string(alertsBody), "event_parked") {
		t.Fatalf("alerts body missing event_parked: %s", alertsBody)
	}
}

var _ = signing.Sign
