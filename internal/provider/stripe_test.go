package provider

import (
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/Tanish431/webhook-gateway/internal/signing"
)

const testStripeSecret = "whsec_stripe_test"

func stripeRequest(body string, signedAt time.Time) (*http.Request, *Stripe) {
	req, _ := http.NewRequest(http.MethodPost, "/webhooks/stripe", nil)
	req.Header.Set("Stripe-Signature", signing.Sign(testStripeSecret, signedAt, []byte(body)))
	adapter := NewStripe(testStripeSecret, 5*time.Minute)
	adapter.now = func() time.Time { return signedAt.Add(10 * time.Second) }
	return req, adapter
}

func TestStripeParseValidEvent(t *testing.T) {
	body := `{"id":"evt_123","type":"payment_intent.succeeded","created":1700000000,"data":{"object":{"id":"pi_1","customer":"cus_42"}}}`
	req, adapter := stripeRequest(body, time.Now())

	env, err := adapter.Parse(req.Header, []byte(body))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if env.EventID != "evt_123" {
		t.Errorf("event id = %q", env.EventID)
	}
	if env.EventType != "payment_intent.succeeded" {
		t.Errorf("event type = %q", env.EventType)
	}
	if env.OrderingKey != "cus_42" {
		t.Errorf("ordering key = %q, want customer id", env.OrderingKey)
	}
	if got := env.Timestamp.Unix(); got != 1700000000 {
		t.Errorf("timestamp = %d, want provider created time", got)
	}
	if string(env.RawBody) != body {
		t.Errorf("raw body was not preserved")
	}
}

func TestStripeOrderingKeyFallbacks(t *testing.T) {
	cases := []struct {
		name string
		body string
		want string
	}{
		{
			name: "object id when no customer",
			body: `{"id":"evt_1","type":"customer.created","created":1700000000,"data":{"object":{"id":"cus_9"}}}`,
			want: "cus_9",
		},
		{
			name: "event id when no object",
			body: `{"id":"evt_2","type":"ping","created":1700000000}`,
			want: "evt_2",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req, adapter := stripeRequest(tc.body, time.Now())
			env, err := adapter.Parse(req.Header, []byte(tc.body))
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			if env.OrderingKey != tc.want {
				t.Fatalf("ordering key = %q, want %q", env.OrderingKey, tc.want)
			}
		})
	}
}

func TestStripeParseRejectsBadSignature(t *testing.T) {
	body := `{"id":"evt_123","type":"x","created":1700000000,"data":{"object":{"id":"pi_1"}}}`
	req, adapter := stripeRequest(body, time.Now())
	req.Header.Set("Stripe-Signature", signing.Sign("wrong_secret", time.Now(), []byte(body)))

	_, err := adapter.Parse(req.Header, []byte(body))
	if !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("err = %v, want ErrInvalidSignature", err)
	}
}

func TestStripeParseRejectsMalformedPayload(t *testing.T) {
	body := `not json`
	req, adapter := stripeRequest(body, time.Now())

	_, err := adapter.Parse(req.Header, []byte(body))
	if !errors.Is(err, ErrMalformedPayload) {
		t.Fatalf("err = %v, want ErrMalformedPayload", err)
	}
}
