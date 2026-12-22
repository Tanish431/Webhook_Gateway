// Package provider contains the provider adapters: each one verifies a
// provider's webhook signature and extracts the common event envelope.
package provider

import (
	"errors"
	"fmt"
	"net/http"
	"time"
)

var (
	ErrInvalidSignature = errors.New("invalid signature")
	ErrMalformedPayload = errors.New("malformed payload")
	ErrUnknownProvider  = errors.New("unknown provider")
)

// Envelope is the provider-independent event shape produced by every adapter.
type Envelope struct {
	EventID     string
	EventType   string
	OrderingKey string
	Timestamp   time.Time
	RawBody     []byte
}

// Adapter verifies and parses one provider's webhook requests.
type Adapter interface {
	Provider() string
	Parse(header http.Header, rawBody []byte) (Envelope, error)
}

const defaultStripeTolerance = 5 * time.Minute

// For returns the adapter for a provider name, configured with its signing
// secret. Unknown providers are a configuration error.
func For(providerName, signingSecret string) (Adapter, error) {
	switch providerName {
	case "stripe":
		return NewStripe(signingSecret, defaultStripeTolerance), nil
	case "razorpay":
		return NewRazorpay(signingSecret), nil
	case "github":
		return NewGitHub(signingSecret), nil
	default:
		return nil, fmt.Errorf("%w: %q", ErrUnknownProvider, providerName)
	}
}
