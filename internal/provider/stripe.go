package provider

import (
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/Tanish431/webhook-gateway/internal/signing"
)

// Stripe implements Adapter for Stripe webhooks.
//
// Stripe signs with HMAC-SHA256 over "<t>.<raw body>" and sends the result in
// the Stripe-Signature header as "t=...,v1=...".
type Stripe struct {
	secret    string
	tolerance time.Duration
	now       func() time.Time
}

func NewStripe(secret string, tolerance time.Duration) *Stripe {
	return &Stripe{secret: secret, tolerance: tolerance, now: time.Now}
}

func (s *Stripe) Provider() string { return "stripe" }

// Parse verifies the Stripe-Signature header and extracts the envelope.
//
// Ordering key rule (documented fallback per event type):
//  1. data.object.customer when present (normal case; one key per customer)
//  2. data.object.id when the event has no customer
//  3. the event id itself if the payload has neither
func (s *Stripe) Parse(header http.Header, rawBody []byte) (Envelope, error) {
	sigTime, err := signing.Verify(
		s.secret,
		header.Get("Stripe-Signature"),
		rawBody,
		s.tolerance,
		s.now(),
	)
	if err != nil {
		return Envelope{}, fmt.Errorf("%w: %v", ErrInvalidSignature, err)
	}

	var payload struct {
		ID      string `json:"id"`
		Type    string `json:"type"`
		Created int64  `json:"created"`
		Data    struct {
			Object struct {
				ID       string `json:"id"`
				Customer string `json:"customer"`
			} `json:"object"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rawBody, &payload); err != nil {
		return Envelope{}, fmt.Errorf("%w: %v", ErrMalformedPayload, err)
	}
	if payload.ID == "" || payload.Type == "" {
		return Envelope{}, fmt.Errorf("%w: missing event id or type", ErrMalformedPayload)
	}

	orderingKey := payload.Data.Object.Customer
	if orderingKey == "" {
		orderingKey = payload.Data.Object.ID
	}
	if orderingKey == "" {
		orderingKey = payload.ID
	}

	ts := sigTime
	if payload.Created > 0 {
		ts = time.Unix(payload.Created, 0).UTC()
	}

	return Envelope{
		EventID:     payload.ID,
		EventType:   payload.Type,
		OrderingKey: orderingKey,
		Timestamp:   ts,
		RawBody:     append([]byte(nil), rawBody...),
	}, nil
}
