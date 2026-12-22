package integration

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Tanish431/webhook-gateway/internal/ingest"
	"github.com/Tanish431/webhook-gateway/internal/signing"
)

// BenchmarkIngestAccepted measures the ingest fast path (signature verify +
// Postgres dedupe insert + 200) through the real HTTP handler, without a
// destination call. It reports one iteration per accepted event.
func BenchmarkIngestAccepted(b *testing.B) {
	_, st := setup(b)
	ctx := context.Background()

	destID, err := st.UpsertDestination(ctx, "default", "http://127.0.0.1:1/unused", testGatewaySecret)
	if err != nil {
		b.Fatalf("upsert destination: %v", err)
	}
	if _, err := st.UpsertSource(ctx, "stripe", "stripe", testStripeSecret, destID); err != nil {
		b.Fatalf("upsert source: %v", err)
	}
	mux := http.NewServeMux()
	mux.Handle("POST /webhooks/{route}", &ingest.Handler{Store: st, Log: quietLog()})
	api := httptest.NewServer(mux)
	b.Cleanup(api.Close)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		raw := fmt.Sprintf(
			`{"id":"evt_bench_%d","type":"payment_intent.succeeded","created":1700000000,"data":{"object":{"id":"obj_1","customer":"cus_bench_%d"}}}`,
			i, i%100)
		req, err := http.NewRequest(http.MethodPost, api.URL+"/webhooks/stripe", strings.NewReader(raw))
		if err != nil {
			b.Fatalf("new request: %v", err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Stripe-Signature", signing.Sign(testStripeSecret, time.Now(), []byte(raw)))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			b.Fatalf("post: %v", err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			b.Fatalf("status = %d, want 200", resp.StatusCode)
		}
	}
}
