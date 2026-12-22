package integration

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Tanish431/webhook-gateway/internal/deliver"
	"github.com/Tanish431/webhook-gateway/internal/dispatch"
	"github.com/Tanish431/webhook-gateway/internal/ingest"
	"github.com/Tanish431/webhook-gateway/internal/lock"
	"github.com/Tanish431/webhook-gateway/internal/signing"
	"github.com/Tanish431/webhook-gateway/internal/sink"
)

const (
	testRazorpaySecret = "rzp_webhook_secret"
	testGitHubSecret   = "gh_webhook_secret"
)

func postRaw(t *testing.T, baseURL, path, body string, headers map[string]string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, baseURL+path, strings.NewReader(body))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func TestRazorpayAndGitHubIngestAndDelivery(t *testing.T) {
	pool, st := setup(t)
	ctx := context.Background()
	locks := lock.NewManager(setupRedis(t), 3*time.Second)

	s := sink.New(testGatewaySecret)
	sinkServer := httptest.NewServer(s)
	t.Cleanup(sinkServer.Close)

	destID, err := st.UpsertDestination(ctx, "default", sinkServer.URL+"/webhook", testGatewaySecret)
	if err != nil {
		t.Fatalf("upsert destination: %v", err)
	}
	if _, err := st.UpsertSource(ctx, "razorpay", "razorpay", testRazorpaySecret, destID); err != nil {
		t.Fatalf("upsert razorpay source: %v", err)
	}
	if _, err := st.UpsertSource(ctx, "github", "github", testGitHubSecret, destID); err != nil {
		t.Fatalf("upsert github source: %v", err)
	}

	mux := http.NewServeMux()
	mux.Handle("POST /webhooks/{route}", &ingest.Handler{Store: st, Log: quietLog()})
	api := httptest.NewServer(mux)
	t.Cleanup(api.Close)

	// Razorpay: valid signature, customer_id ordering key.
	rzpBody := `{"entity":"event","event":"payment.captured","created_at":1700000000,"payload":{"payment":{"entity":{"id":"pay_1","order_id":"order_1","customer_id":"cust_rzp"}}}}`
	rzpH := map[string]string{
		"X-Razorpay-Signature": signing.HMACHex(testRazorpaySecret, []byte(rzpBody)),
		"X-Razorpay-Event-Id":  "evt_rzp_1",
	}
	if status, resp := postRaw(t, api.URL, "/webhooks/razorpay", rzpBody, rzpH); status != http.StatusOK || !strings.Contains(resp, "accepted") {
		t.Fatalf("razorpay ingest: status=%d body=%q", status, resp)
	}
	// Bad Razorpay signature is rejected and not stored.
	if status, _ := postRaw(t, api.URL, "/webhooks/razorpay", rzpBody, map[string]string{
		"X-Razorpay-Signature": signing.HMACHex("wrong", []byte(rzpBody)),
		"X-Razorpay-Event-Id":  "evt_rzp_bad",
	}); status != http.StatusUnauthorized {
		t.Fatalf("bad razorpay signature status = %d, want 401", status)
	}

	// GitHub: valid sha256= signature, repo ordering key, action suffix.
	ghBody := `{"action":"opened","repository":{"full_name":"acme/widgets"},"sender":{"login":"alice"}}`
	ghH := map[string]string{
		"X-Hub-Signature-256": "sha256=" + signing.HMACHex(testGitHubSecret, []byte(ghBody)),
		"X-GitHub-Event":      "issues",
		"X-GitHub-Delivery":   "gh-delivery-1",
	}
	if status, resp := postRaw(t, api.URL, "/webhooks/github", ghBody, ghH); status != http.StatusOK || !strings.Contains(resp, "accepted") {
		t.Fatalf("github ingest: status=%d body=%q", status, resp)
	}
	// Bad GitHub signature is rejected.
	if status, _ := postRaw(t, api.URL, "/webhooks/github", ghBody, map[string]string{
		"X-Hub-Signature-256": "sha256=" + signing.HMACHex("wrong", []byte(ghBody)),
		"X-GitHub-Event":      "issues",
		"X-GitHub-Delivery":   "gh-delivery-bad",
	}); status != http.StatusUnauthorized {
		t.Fatalf("bad github signature status = %d, want 401", status)
	}

	// Verify stored envelopes.
	rows, err := pool.Query(ctx, `SELECT provider, event_id, event_type, ordering_key FROM events ORDER BY id`)
	if err != nil {
		t.Fatalf("query events: %v", err)
	}
	defer rows.Close()
	type row struct{ provider, eventID, eventType, key string }
	var stored []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.provider, &r.eventID, &r.eventType, &r.key); err != nil {
			t.Fatalf("scan event: %v", err)
		}
		stored = append(stored, r)
	}
	if len(stored) != 2 {
		t.Fatalf("stored events = %d, want 2", len(stored))
	}
	if stored[0] != (row{"razorpay", "evt_rzp_1", "payment.captured", "cust_rzp"}) {
		t.Fatalf("razorpay row = %+v", stored[0])
	}
	if stored[1] != (row{"github", "gh-delivery-1", "issues.opened", "acme/widgets"}) {
		t.Fatalf("github row = %+v", stored[1])
	}

	// Deliver both through the normal pipeline; bodies stay byte-identical.
	d := &dispatch.Dispatcher{Store: st, Locks: locks, Interval: 15 * time.Millisecond, Log: quietLog()}
	w1 := &deliver.Worker{Store: st, Locks: locks, WorkerID: "w1", LockTTL: 3 * time.Second, PollInterval: 10 * time.Millisecond, Log: quietLog()}
	w2 := &deliver.Worker{Store: st, Locks: locks, WorkerID: "w2", LockTTL: 3 * time.Second, PollInterval: 10 * time.Millisecond, Log: quietLog()}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	errs := make(chan error, 3)
	go func() { errs <- d.Run(runCtx) }()
	go func() { errs <- w1.Run(runCtx) }()
	go func() { errs <- w2.Run(runCtx) }()

	waitFor(t, 5*time.Second, func() bool {
		var n int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM events WHERE state = 'delivered'`).Scan(&n); err != nil {
			return false
		}
		return n == 2
	})
	cancel()
	for i := 0; i < 3; i++ {
		select {
		case err := <-errs:
			if err != nil {
				t.Fatalf("component error: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("component did not stop")
		}
	}

	records := s.Records()
	if len(records) != 2 {
		t.Fatalf("sink records = %d, want 2", len(records))
	}
	byEvent := map[string]sink.Record{}
	for _, rec := range records {
		if !rec.SignatureValid || rec.Status != http.StatusOK {
			t.Fatalf("record %s: signature_valid=%v status=%d", rec.EventID, rec.SignatureValid, rec.Status)
		}
		byEvent[rec.EventID] = rec
	}
	if rec, ok := byEvent["evt_rzp_1"]; !ok || rec.OrderingKey != "cust_rzp" || string(rec.Body) != rzpBody {
		t.Fatalf("razorpay delivery mismatch: %+v", rec)
	}
	if rec, ok := byEvent["gh-delivery-1"]; !ok || rec.OrderingKey != "acme/widgets" || string(rec.Body) != ghBody {
		t.Fatalf("github delivery mismatch: %+v", rec)
	}
}
