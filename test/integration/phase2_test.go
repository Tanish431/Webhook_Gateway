package integration

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Tanish431/webhook-gateway/internal/deliver"
	"github.com/Tanish431/webhook-gateway/internal/dispatch"
	"github.com/Tanish431/webhook-gateway/internal/lock"
	"github.com/Tanish431/webhook-gateway/internal/sink"
	"github.com/Tanish431/webhook-gateway/internal/store"
)

// TestMultiWorkerPerKeySerialization runs one dispatcher and three workers
// against two interleaved ordering keys and checks the delivery invariants:
// arrival order per key, no overlapping deliveries per key, and fencing
// tokens that are positive, non-decreasing per key, and recorded in Postgres.
func TestMultiWorkerPerKeySerialization(t *testing.T) {
	pool, st := setup(t)
	ctx := context.Background()
	rdb := setupRedis(t)
	locks := lock.NewManager(rdb, 2*time.Second)

	s := sink.New(testGatewaySecret)
	s.Delay = 30 * time.Millisecond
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

	// Interleave the two keys so global id order differs from per-key order.
	insertOrder := []struct {
		key     string
		eventID string
	}{
		{"cus_1", "evt_1"},
		{"cus_2", "evt_2"},
		{"cus_1", "evt_3"},
		{"cus_2", "evt_4"},
		{"cus_1", "evt_5"},
		{"cus_2", "evt_6"},
	}
	for _, e := range insertOrder {
		body := []byte(fmt.Sprintf(`{"id":%q,"key":%q}`, e.eventID, e.key))
		_, inserted, err := st.InsertEvent(ctx, store.NewEvent{
			SourceID:      sourceID,
			DestinationID: destID,
			Provider:      "stripe",
			EventID:       e.eventID,
			EventType:     "payment_intent.succeeded",
			OrderingKey:   e.key,
			RawPayload:    body,
		})
		if err != nil || !inserted {
			t.Fatalf("insert %s: inserted=%v err=%v", e.eventID, inserted, err)
		}
	}

	d := &dispatch.Dispatcher{Store: st, Locks: locks, Interval: 15 * time.Millisecond, Log: quietLog()}
	workerCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	errs := make(chan error, 4)
	go func() { errs <- d.Run(workerCtx) }()
	for _, id := range []string{"worker-1", "worker-2", "worker-3"} {
		w := &deliver.Worker{
			Store:        st,
			Locks:        locks,
			WorkerID:     id,
			LockTTL:      2 * time.Second,
			PollInterval: 15 * time.Millisecond,
			Log:          quietLog(),
		}
		go func() { errs <- w.Run(workerCtx) }()
	}

	waitFor(t, 10*time.Second, func() bool {
		var n int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM events WHERE state = 'delivered'`).Scan(&n); err != nil {
			return false
		}
		return n == len(insertOrder)
	})
	cancel()
	for i := 0; i < 4; i++ {
		select {
		case err := <-errs:
			if err != nil {
				t.Fatalf("component stopped with error: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("component did not stop after cancel")
		}
	}

	records := s.Records()
	if len(records) != len(insertOrder) {
		t.Fatalf("sink received %d deliveries, want %d", len(records), len(insertOrder))
	}

	wantOrder := map[string][]string{
		"cus_1": {"evt_1", "evt_3", "evt_5"},
		"cus_2": {"evt_2", "evt_4", "evt_6"},
	}
	gotOrder := map[string][]string{}
	lastFinished := map[string]time.Time{}
	tokensByEvent := map[string]int64{}
	for _, rec := range records {
		if rec.FencingToken <= 0 {
			t.Errorf("event %s fencing token = %d, want positive", rec.EventID, rec.FencingToken)
		}
		if !rec.SignatureValid || rec.Status != http.StatusOK {
			t.Errorf("event %s signature_valid=%v status=%d", rec.EventID, rec.SignatureValid, rec.Status)
		}
		gotOrder[rec.OrderingKey] = append(gotOrder[rec.OrderingKey], rec.EventID)
		if prev, ok := lastFinished[rec.OrderingKey]; ok && rec.ReceivedAt.Before(prev) {
			t.Errorf("overlapping deliveries for key %s: %s received at %s before previous finished at %s",
				rec.OrderingKey, rec.EventID, rec.ReceivedAt, prev)
		}
		lastFinished[rec.OrderingKey] = rec.FinishedAt
		tokensByEvent[rec.EventID] = rec.FencingToken
	}

	for key, want := range wantOrder {
		got := gotOrder[key]
		if len(got) != len(want) {
			t.Fatalf("key %s delivered %v, want %v", key, got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Errorf("key %s arrival order = %v, want %v", key, got, want)
				break
			}
		}
	}

	// Fencing tokens per key never decrease.
	lastToken := map[string]int64{}
	for _, rec := range records {
		if prev := lastToken[rec.OrderingKey]; rec.FencingToken < prev {
			t.Errorf("key %s fencing token decreased: %d -> %d", rec.OrderingKey, prev, rec.FencingToken)
		}
		lastToken[rec.OrderingKey] = rec.FencingToken
	}

	// Postgres recorded the same token that the destination saw.
	rows, err := pool.Query(ctx, `
		SELECT e.event_id, d.fencing_token, d.attempt_number
		FROM deliveries d JOIN events e ON e.id = d.event_id`)
	if err != nil {
		t.Fatalf("query deliveries: %v", err)
	}
	defer rows.Close()
	seen := 0
	for rows.Next() {
		var eventID string
		var token int64
		var attempt int
		if err := rows.Scan(&eventID, &token, &attempt); err != nil {
			t.Fatalf("scan delivery: %v", err)
		}
		if token != tokensByEvent[eventID] {
			t.Errorf("event %s DB token %d != sink token %d", eventID, token, tokensByEvent[eventID])
		}
		if attempt != 1 {
			t.Errorf("event %s attempt = %d, want 1", eventID, attempt)
		}
		seen++
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate deliveries: %v", err)
	}
	if seen != len(insertOrder) {
		t.Fatalf("delivery rows = %d, want %d", seen, len(insertOrder))
	}
}

// TestStaleWorkerResultRejected simulates a worker whose lock expired and was
// taken over by another worker: the stale worker cannot renew, its completion
// write is rejected by the fencing guard, and a new worker redelivers the
// reclaimed event under a higher token.
func TestStaleWorkerResultRejected(t *testing.T) {
	pool, st := setup(t)
	ctx := context.Background()
	rdb := setupRedis(t)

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
	const key = "cus_stale"
	eventID, inserted, err := st.InsertEvent(ctx, store.NewEvent{
		SourceID:      sourceID,
		DestinationID: destID,
		Provider:      "stripe",
		EventID:       "evt_stale",
		EventType:     "payment_intent.succeeded",
		OrderingKey:   key,
		RawPayload:    []byte(`{"id":"evt_stale"}`),
	})
	if err != nil || !inserted {
		t.Fatalf("insert event: inserted=%v err=%v", inserted, err)
	}

	// Worker A acquires the key and claims the event under token 1.
	shortLocks := lock.NewManager(rdb, 150*time.Millisecond)
	floor, err := st.FencingFloor(ctx, destID, key)
	if err != nil {
		t.Fatalf("floor: %v", err)
	}
	token1, ok, err := shortLocks.Acquire(ctx, destID, key, "worker-a", floor)
	if err != nil || !ok {
		t.Fatalf("acquire A: ok=%v err=%v", ok, err)
	}
	if err := st.ReserveFencingToken(ctx, destID, key, token1); err != nil {
		t.Fatalf("reserve A: %v", err)
	}
	ev, found, err := st.ClaimEventForKey(ctx, destID, key, token1, 150*time.Millisecond)
	if err != nil || !found || ev.ID != eventID {
		t.Fatalf("claim A: found=%v err=%v", found, err)
	}

	// Worker A stalls past its lock TTL and lease.
	time.Sleep(250 * time.Millisecond)

	// Worker B acquires the expired lock with a higher token.
	floor, err = st.FencingFloor(ctx, destID, key)
	if err != nil {
		t.Fatalf("floor after expiry: %v", err)
	}
	if floor != token1 {
		t.Fatalf("floor after A = %d, want %d", floor, token1)
	}
	token2, ok, err := shortLocks.Acquire(ctx, destID, key, "worker-b", floor)
	if err != nil || !ok {
		t.Fatalf("acquire B: ok=%v err=%v", ok, err)
	}
	if token2 <= token1 {
		t.Fatalf("token B = %d, want > token A %d", token2, token1)
	}
	if err := st.ReserveFencingToken(ctx, destID, key, token2); err != nil {
		t.Fatalf("reserve B: %v", err)
	}

	// The stalled worker wakes up and tries to record success with its stale
	// token: the fencing guard rejects it and no delivery row is written.
	now := time.Now()
	err = st.MarkDelivered(ctx, eventID, 1, token1, now, now, 200, 1)
	if !errors.Is(err, store.ErrStaleFencingToken) {
		t.Fatalf("stale MarkDelivered err = %v, want ErrStaleFencingToken", err)
	}
	if ok, err := shortLocks.Renew(ctx, destID, key, "worker-a", token1); err != nil || ok {
		t.Fatalf("stale renew: ok=%v err=%v", ok, err)
	}
	var deliveryRows int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM deliveries`).Scan(&deliveryRows); err != nil {
		t.Fatalf("count deliveries: %v", err)
	}
	if deliveryRows != 0 {
		t.Fatalf("deliveries after stale write = %d, want 0", deliveryRows)
	}
	var state string
	if err := pool.QueryRow(ctx, `SELECT state FROM events WHERE id = $1`, eventID).Scan(&state); err != nil {
		t.Fatalf("event state: %v", err)
	}
	if state != "in_flight" {
		t.Fatalf("event state after stale write = %q, want in_flight", state)
	}

	// B releases; its claim never happened, so the lease expires and the
	// dispatcher reclaims the event. A normal worker then delivers it under a
	// token higher than both earlier tokens.
	if ok, err := shortLocks.Release(ctx, destID, key, "worker-b", token2); err != nil || !ok {
		t.Fatalf("release B: ok=%v err=%v", ok, err)
	}
	locks := lock.NewManager(rdb, 5*time.Second)
	d := &dispatch.Dispatcher{Store: st, Locks: locks, Interval: 10 * time.Millisecond, Log: quietLog()}
	if _, err := d.Sweep(ctx); err != nil {
		t.Fatalf("sweep: %v", err)
	}
	w := &deliver.Worker{
		Store:        st,
		Locks:        locks,
		WorkerID:     "worker-c",
		LockTTL:      5 * time.Second,
		PollInterval: 10 * time.Millisecond,
		Log:          quietLog(),
	}
	processed, err := w.ProcessNext(ctx)
	if err != nil || !processed {
		t.Fatalf("process reclaimed event: processed=%v err=%v", processed, err)
	}

	if err := pool.QueryRow(ctx, `SELECT state FROM events WHERE id = $1`, eventID).Scan(&state); err != nil {
		t.Fatalf("event state: %v", err)
	}
	if state != "delivered" {
		t.Fatalf("event state = %q, want delivered", state)
	}
	var token int64
	var attempt int
	if err := pool.QueryRow(ctx, `
		SELECT d.fencing_token, d.attempt_number
		FROM deliveries d WHERE d.event_id = $1`, eventID,
	).Scan(&token, &attempt); err != nil {
		t.Fatalf("delivery row: %v", err)
	}
	if token <= token2 || token <= token1 {
		t.Fatalf("redelivery token = %d, want > %d and > %d", token, token1, token2)
	}
	if attempt != 2 {
		t.Fatalf("redelivery attempt = %d, want 2", attempt)
	}
	records := s.Records()
	if len(records) != 1 || records[0].EventID != "evt_stale" || records[0].FencingToken != token {
		t.Fatalf("unexpected sink records: %+v", records)
	}
}
