// Package ingest implements the fast path: verify the provider signature,
// store the raw event in Postgres, return 200. It never calls a destination.
package ingest

import (
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/Tanish431/webhook-gateway/internal/metrics"
	"github.com/Tanish431/webhook-gateway/internal/provider"
	"github.com/Tanish431/webhook-gateway/internal/store"
)

const maxBodyBytes = 2 << 20 // 2 MiB

// Handler serves POST /webhooks/{route}.
type Handler struct {
	Store   *store.Store
	Log     *slog.Logger
	Metrics *metrics.Registry
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	log := h.Log
	if log == nil {
		log = slog.Default()
	}
	start := time.Now()
	result := "error"
	defer func() {
		if h.Metrics == nil {
			return
		}
		h.Metrics.Counter("gw_ingest_requests_total", "Ingest requests by result.", "result").Inc(result)
		if result == "accepted" || result == "duplicate" {
			h.Metrics.Histogram("gw_ingest_ack_latency_ms", "Ingest acknowledgement latency in milliseconds.",
				metrics.DefaultLatencyBuckets).Observe(float64(time.Since(start).Milliseconds()))
		}
	}()

	route := r.PathValue("route")
	if route == "" {
		// Direct handler calls (for example the demo API) do not go through a
		// ServeMux, so derive the route from the URL path.
		route = strings.TrimPrefix(r.URL.Path, "/webhooks/")
	}

	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			result = "too_large"
			http.Error(w, "payload too large", http.StatusRequestEntityTooLarge)
			return
		}
		result = "bad_request"
		http.Error(w, "cannot read body", http.StatusBadRequest)
		return
	}

	src, err := h.Store.SourceByRoute(r.Context(), route)
	if errors.Is(err, store.ErrNotFound) {
		result = "unknown_route"
		http.Error(w, "unknown route", http.StatusNotFound)
		return
	}
	if err != nil {
		log.Error("ingest: source lookup failed", "route", route, "error", err)
		http.Error(w, "storage unavailable", http.StatusInternalServerError)
		return
	}

	adapter, err := provider.For(src.Provider, src.SigningSecret)
	if err != nil {
		log.Error("ingest: source has unknown provider", "route", route, "provider", src.Provider, "error", err)
		http.Error(w, "source misconfigured", http.StatusInternalServerError)
		return
	}

	env, err := adapter.Parse(r.Header, body)
	switch {
	case errors.Is(err, provider.ErrInvalidSignature):
		result = "bad_signature"
		log.Debug("ingest: invalid signature", "route", route, "error", err)
		http.Error(w, "invalid signature", http.StatusUnauthorized)
		return
	case errors.Is(err, provider.ErrMalformedPayload):
		result = "malformed"
		http.Error(w, "malformed payload", http.StatusBadRequest)
		return
	case err != nil:
		result = "verify_error"
		log.Error("ingest: verify failed", "route", route, "error", err)
		http.Error(w, "cannot verify payload", http.StatusBadRequest)
		return
	}

	_, inserted, err := h.Store.InsertEvent(r.Context(), store.NewEvent{
		SourceID:      src.ID,
		DestinationID: src.DestinationID,
		Provider:      src.Provider,
		EventID:       env.EventID,
		EventType:     env.EventType,
		OrderingKey:   env.OrderingKey,
		RawPayload:    env.RawBody,
	})
	if err != nil {
		log.Error("ingest: store failed", "provider", src.Provider, "event_id", env.EventID, "error", err)
		http.Error(w, "storage unavailable", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	if !inserted {
		result = "duplicate"
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"duplicate"}` + "\n"))
		return
	}
	result = "accepted"
	log.Info("event accepted",
		"provider", src.Provider,
		"event_id", env.EventID,
		"event_type", env.EventType,
		"ordering_key", env.OrderingKey,
	)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"accepted"}` + "\n"))
}
