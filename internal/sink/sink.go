// Package sink is a mock destination used by tests and local demos. It records
// every delivery it receives (headers, body, fencing token, timing) and can
// verify the gateway's signature, acting as the test oracle for the design's
// delivery invariants.
package sink

import (
	"io"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/Tanish431/webhook-gateway/internal/deliver"
	"github.com/Tanish431/webhook-gateway/internal/signing"
)

const signatureTolerance = 5 * time.Minute

// Record is one received delivery.
type Record struct {
	EventID        string      `json:"event_id"`
	OrderingKey    string      `json:"ordering_key"`
	FencingToken   int64       `json:"fencing_token"`
	Attempt        int         `json:"attempt"`
	Body           []byte      `json:"body"`
	Headers        http.Header `json:"headers"`
	ReceivedAt     time.Time   `json:"received_at"`
	FinishedAt     time.Time   `json:"finished_at"`
	Status         int         `json:"status"`
	SignatureValid bool        `json:"signature_valid"`
}

// Sink is an http.Handler recording every delivery.
type Sink struct {
	// GatewaySecret, when set, enables verification of X-Webhook-Signature.
	// Deliveries with an invalid signature are answered 401.
	GatewaySecret string
	// Delay simulates destination processing latency.
	Delay time.Duration
	// Status overrides the response status (0 means 200).
	Status int

	mu      sync.Mutex
	records []Record
}

func New(gatewaySecret string) *Sink {
	return &Sink{GatewaySecret: gatewaySecret}
}

func (s *Sink) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 4<<20))
	if err != nil {
		http.Error(w, "cannot read body", http.StatusBadRequest)
		return
	}
	received := time.Now()

	rec := Record{
		EventID:     r.Header.Get(deliver.HeaderEventID),
		OrderingKey: r.Header.Get(deliver.HeaderOrderingKey),
		Attempt:     atoiOrZero(r.Header.Get(deliver.HeaderAttempt)),
		Body:        body,
		Headers:     r.Header.Clone(),
		ReceivedAt:  received,
	}
	rec.FencingToken, _ = strconv.ParseInt(r.Header.Get(deliver.HeaderFencingToken), 10, 64)

	status := s.Status
	if status == 0 {
		status = http.StatusOK
	}
	rec.SignatureValid = true
	if s.GatewaySecret != "" {
		if _, err := signing.Verify(s.GatewaySecret, r.Header.Get(deliver.HeaderSignature), body, signatureTolerance, received); err != nil {
			rec.SignatureValid = false
			status = http.StatusUnauthorized
		}
	}

	if s.Delay > 0 {
		select {
		case <-r.Context().Done():
			status = http.StatusRequestTimeout
		case <-time.After(s.Delay):
		}
	}

	rec.Status = status
	rec.FinishedAt = time.Now()
	s.mu.Lock()
	s.records = append(s.records, rec)
	s.mu.Unlock()

	w.WriteHeader(status)
}

// Records returns a copy of everything received so far, in arrival order.
func (s *Sink) Records() []Record {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Record, len(s.records))
	copy(out, s.records)
	return out
}

func atoiOrZero(v string) int {
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0
	}
	return n
}
