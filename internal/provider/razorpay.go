package provider

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"time"

	"github.com/Tanish431/webhook-gateway/internal/signing"
)

// Razorpay implements Adapter for Razorpay webhooks.
//
// Razorpay signs the raw body with HMAC-SHA256 and sends the hex digest in
// the X-Razorpay-Signature header. The payload has no guaranteed unique event
// id, so the adapter uses X-Razorpay-Event-Id or a body "id" when present and
// otherwise a SHA-256 of the raw body: identical retries deduplicate cleanly.
//
// Ordering key rule (documented fallback):
//  1. first non-empty customer_id in any entity of the payload
//  2. first non-empty order_id
//  3. first non-empty entity id
//  4. the event id itself
type Razorpay struct {
	secret string
	now    func() time.Time
}

func NewRazorpay(secret string) *Razorpay {
	return &Razorpay{secret: secret, now: time.Now}
}

func (r *Razorpay) Provider() string { return "razorpay" }

func (r *Razorpay) Parse(header http.Header, rawBody []byte) (Envelope, error) {
	if err := signing.VerifyHMACHex(r.secret, rawBody, header.Get("X-Razorpay-Signature")); err != nil {
		return Envelope{}, fmt.Errorf("%w: %v", ErrInvalidSignature, err)
	}

	var payload struct {
		ID        string `json:"id"`
		Entity    string `json:"entity"`
		Event     string `json:"event"`
		CreatedAt int64  `json:"created_at"`
		Payload   map[string]struct {
			Entity map[string]any `json:"entity"`
		} `json:"payload"`
	}
	if err := json.Unmarshal(rawBody, &payload); err != nil {
		return Envelope{}, fmt.Errorf("%w: %v", ErrMalformedPayload, err)
	}
	if payload.Event == "" {
		return Envelope{}, fmt.Errorf("%w: missing event type", ErrMalformedPayload)
	}

	eventID := header.Get("X-Razorpay-Event-Id")
	if eventID == "" {
		eventID = payload.ID
	}
	if eventID == "" {
		sum := sha256.Sum256(rawBody)
		eventID = "sha256:" + hex.EncodeToString(sum[:])
	}

	orderingKey := razorpayOrderingKey(payload.Payload)
	if orderingKey == "" {
		orderingKey = eventID
	}

	ts := r.now()
	if payload.CreatedAt > 0 {
		ts = time.Unix(payload.CreatedAt, 0).UTC()
	}
	return Envelope{
		EventID:     eventID,
		EventType:   payload.Event,
		OrderingKey: orderingKey,
		Timestamp:   ts,
		RawBody:     append([]byte(nil), rawBody...),
	}, nil
}

func razorpayOrderingKey(entities map[string]struct {
	Entity map[string]any `json:"entity"`
}) string {
	names := make([]string, 0, len(entities))
	for name := range entities {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, field := range []string{"customer_id", "order_id", "id"} {
		for _, name := range names {
			if v, ok := entities[name].Entity[field].(string); ok && v != "" {
				return v
			}
		}
	}
	return ""
}
