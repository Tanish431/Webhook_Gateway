package provider

import (
	"errors"
	"net/http"
	"testing"

	"github.com/Tanish431/webhook-gateway/internal/signing"
)

func TestRazorpayParse(t *testing.T) {
	secret := "rzp_webhook_secret"
	body := []byte(`{
		"entity":"event",
		"event":"payment.captured",
		"created_at":1700000000,
		"payload":{
			"payment":{"entity":{"id":"pay_123","order_id":"order_456","customer_id":"cust_789"}}
		}
	}`)
	h := http.Header{}
	h.Set("X-Razorpay-Signature", signing.HMACHex(secret, body))
	h.Set("X-Razorpay-Event-Id", "evt_rzp_1")

	a := NewRazorpay(secret)
	env, err := a.Parse(h, body)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if env.EventID != "evt_rzp_1" || env.EventType != "payment.captured" || env.OrderingKey != "cust_789" {
		t.Fatalf("unexpected envelope: %+v", env)
	}
	if string(env.RawBody) != string(body) {
		t.Fatal("raw body was not preserved")
	}
	if env.Timestamp.Unix() != 1700000000 {
		t.Fatalf("timestamp = %v", env.Timestamp)
	}

	// Bad signature.
	h2 := http.Header{}
	h2.Set("X-Razorpay-Signature", signing.HMACHex("wrong", body))
	if _, err := a.Parse(h2, body); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("bad signature err = %v, want ErrInvalidSignature", err)
	}

	// Deterministic fallback id when no event id header or body id is present.
	h3 := http.Header{}
	h3.Set("X-Razorpay-Signature", signing.HMACHex(secret, body))
	env3, err := a.Parse(h3, body)
	if err != nil {
		t.Fatalf("parse fallback: %v", err)
	}
	if env3.EventID == "" || env3.EventID[:7] != "sha256:" {
		t.Fatalf("fallback event id = %q", env3.EventID)
	}
	env4, _ := a.Parse(h3, body)
	if env3.EventID != env4.EventID {
		t.Fatal("fallback event id is not deterministic")
	}

	// Malformed JSON.
	bad := []byte(`not json`)
	hb := http.Header{}
	hb.Set("X-Razorpay-Signature", signing.HMACHex(secret, bad))
	if _, err := a.Parse(hb, bad); !errors.Is(err, ErrMalformedPayload) {
		t.Fatalf("malformed err = %v, want ErrMalformedPayload", err)
	}
}

func TestGitHubParse(t *testing.T) {
	secret := "gh_webhook_secret"
	body := []byte(`{
		"action":"opened",
		"repository":{"full_name":"acme/widgets"},
		"sender":{"login":"alice"}
	}`)
	h := http.Header{}
	h.Set("X-Hub-Signature-256", "sha256="+signing.HMACHex(secret, body))
	h.Set("X-GitHub-Event", "issues")
	h.Set("X-GitHub-Delivery", "delivery-guid-1")

	a := NewGitHub(secret)
	env, err := a.Parse(h, body)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if env.EventID != "delivery-guid-1" || env.EventType != "issues.opened" || env.OrderingKey != "acme/widgets" {
		t.Fatalf("unexpected envelope: %+v", env)
	}
	if string(env.RawBody) != string(body) {
		t.Fatal("raw body was not preserved")
	}

	// Bad signature.
	h2 := http.Header{}
	h2.Set("X-Hub-Signature-256", "sha256="+signing.HMACHex("wrong", body))
	h2.Set("X-GitHub-Event", "issues")
	if _, err := a.Parse(h2, body); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("bad signature err = %v, want ErrInvalidSignature", err)
	}

	// Missing event header.
	h3 := http.Header{}
	h3.Set("X-Hub-Signature-256", "sha256="+signing.HMACHex(secret, body))
	if _, err := a.Parse(h3, body); !errors.Is(err, ErrMalformedPayload) {
		t.Fatalf("missing event header err = %v, want ErrMalformedPayload", err)
	}

	// Ordering key falls back to sender login.
	pingBody := []byte(`{"zen":"hi","sender":{"login":"bob"}}`)
	h4 := http.Header{}
	h4.Set("X-Hub-Signature-256", "sha256="+signing.HMACHex(secret, pingBody))
	h4.Set("X-GitHub-Event", "ping")
	env4, err := a.Parse(h4, pingBody)
	if err != nil {
		t.Fatalf("parse ping: %v", err)
	}
	if env4.OrderingKey != "bob" || env4.EventType != "ping" {
		t.Fatalf("unexpected ping envelope: %+v", env4)
	}
}

func TestProviderFor(t *testing.T) {
	for _, name := range []string{"stripe", "razorpay", "github"} {
		a, err := For(name, "secret")
		if err != nil || a.Provider() != name {
			t.Fatalf("For(%q) = %v, %v", name, a, err)
		}
	}
	if _, err := For("unknown", "secret"); !errors.Is(err, ErrUnknownProvider) {
		t.Fatalf("unknown provider err = %v", err)
	}
}
