package provider

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Tanish431/webhook-gateway/internal/signing"
)

// GitHub implements Adapter for GitHub webhooks.
//
// GitHub signs the raw body with HMAC-SHA256 and sends it in the
// X-Hub-Signature-256 header as "sha256=<hex>". The event type is in
// X-GitHub-Event (for example "push" or "issues", suffixed with the payload
// "action" when present) and the unique delivery id is X-GitHub-Delivery.
//
// Ordering key rule (documented fallback):
//  1. repository.full_name
//  2. organization.login
//  3. sender.login
//  4. installation.id
//  5. the delivery id itself
type GitHub struct {
	secret string
	now    func() time.Time
}

func NewGitHub(secret string) *GitHub {
	return &GitHub{secret: secret, now: time.Now}
}

func (g *GitHub) Provider() string { return "github" }

func (g *GitHub) Parse(header http.Header, rawBody []byte) (Envelope, error) {
	sig := strings.TrimPrefix(header.Get("X-Hub-Signature-256"), "sha256=")
	if err := signing.VerifyHMACHex(g.secret, rawBody, sig); err != nil {
		return Envelope{}, fmt.Errorf("%w: %v", ErrInvalidSignature, err)
	}

	eventName := header.Get("X-GitHub-Event")
	if eventName == "" {
		return Envelope{}, fmt.Errorf("%w: missing X-GitHub-Event header", ErrMalformedPayload)
	}

	var payload struct {
		Action     string `json:"action"`
		Repository struct {
			FullName string `json:"full_name"`
		} `json:"repository"`
		Organization struct {
			Login string `json:"login"`
		} `json:"organization"`
		Sender struct {
			Login string `json:"login"`
		} `json:"sender"`
		Installation struct {
			ID int64 `json:"id"`
		} `json:"installation"`
	}
	if err := json.Unmarshal(rawBody, &payload); err != nil {
		return Envelope{}, fmt.Errorf("%w: %v", ErrMalformedPayload, err)
	}

	eventID := header.Get("X-GitHub-Delivery")
	if eventID == "" {
		sum := sha256.Sum256(rawBody)
		eventID = "sha256:" + hex.EncodeToString(sum[:])
	}

	eventType := eventName
	if payload.Action != "" {
		eventType += "." + payload.Action
	}

	orderingKey := payload.Repository.FullName
	if orderingKey == "" {
		orderingKey = payload.Organization.Login
	}
	if orderingKey == "" {
		orderingKey = payload.Sender.Login
	}
	if orderingKey == "" && payload.Installation.ID > 0 {
		orderingKey = strconv.FormatInt(payload.Installation.ID, 10)
	}
	if orderingKey == "" {
		orderingKey = eventID
	}

	return Envelope{
		EventID:     eventID,
		EventType:   eventType,
		OrderingKey: orderingKey,
		Timestamp:   g.now(),
		RawBody:     append([]byte(nil), rawBody...),
	}, nil
}
