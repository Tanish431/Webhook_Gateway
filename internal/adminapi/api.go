// Package adminapi implements the JSON admin API used by the dashboard and
// by operators: overview, events, keys, deliveries, alerts, destination
// pause/resume, key release, event replay, and a local demo event generator.
//
// The admin API has no authentication and is intended for local development
// and demos. Do not expose it on the public internet.
package adminapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"time"

	"github.com/Tanish431/webhook-gateway/internal/ingest"
	"github.com/Tanish431/webhook-gateway/internal/signing"
	"github.com/Tanish431/webhook-gateway/internal/store"
)

// Handler serves /api/*.
type Handler struct {
	Store  *store.Store
	Ingest http.Handler
	Log    *slog.Logger
	Demo   bool
}

// Register wires the admin routes onto mux.
func (h *Handler) Register(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/overview", h.handleOverview)
	mux.HandleFunc("GET /api/destinations", h.handleDestinations)
	mux.HandleFunc("POST /api/destinations/{id}/pause", h.handlePause(true))
	mux.HandleFunc("POST /api/destinations/{id}/resume", h.handlePause(false))
	mux.HandleFunc("GET /api/events", h.handleEvents)
	mux.HandleFunc("GET /api/events/{id}/deliveries", h.handleDeliveries)
	mux.HandleFunc("POST /api/events/{id}/replay", h.handleReplay)
	mux.HandleFunc("GET /api/keys", h.handleKeys)
	mux.HandleFunc("POST /api/keys/release", h.handleReleaseKey)
	mux.HandleFunc("GET /api/alerts", h.handleAlerts)
	if h.Demo {
		mux.HandleFunc("POST /api/demo/events", h.handleDemoEvent)
	}
}

func (h *Handler) handleOverview(w http.ResponseWriter, r *http.Request) {
	ov, err := h.Store.GetOverview(r.Context())
	if err != nil {
		h.storeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, ov)
}

func (h *Handler) handleDestinations(w http.ResponseWriter, r *http.Request) {
	dests, err := h.Store.ListDestinations(r.Context())
	if err != nil {
		h.storeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, dests)
}

func (h *Handler) handlePause(paused bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
		if err != nil || id <= 0 {
			writeError(w, http.StatusBadRequest, "invalid destination id")
			return
		}
		if err := h.Store.SetDestinationPaused(r.Context(), id, paused); err != nil {
			if errors.Is(err, store.ErrNotFound) {
				writeError(w, http.StatusNotFound, "destination not found")
				return
			}
			h.storeError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"destination_id": id, "paused": paused})
	}
}

func (h *Handler) handleEvents(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	f := store.EventFilter{
		State:       q.Get("state"),
		OrderingKey: q.Get("ordering_key"),
	}
	if raw := q.Get("destination_id"); raw != "" {
		if id, err := strconv.ParseInt(raw, 10, 64); err == nil && id > 0 {
			f.DestinationID = id
		}
	}
	if raw := q.Get("limit"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			f.Limit = n
		}
	}
	events, err := h.Store.ListEvents(r.Context(), f)
	if err != nil {
		h.storeError(w, err)
		return
	}
	if events == nil {
		events = []store.AdminEvent{}
	}
	writeJSON(w, http.StatusOK, events)
}

func (h *Handler) handleDeliveries(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		writeError(w, http.StatusBadRequest, "invalid event id")
		return
	}
	rows, err := h.Store.ListDeliveries(r.Context(), id)
	if err != nil {
		h.storeError(w, err)
		return
	}
	if rows == nil {
		rows = []store.DeliveryView{}
	}
	writeJSON(w, http.StatusOK, rows)
}

func (h *Handler) handleReplay(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		writeError(w, http.StatusBadRequest, "invalid event id")
		return
	}
	ref, err := h.Store.ReplayEvent(r.Context(), id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, "event not found")
			return
		}
		writeError(w, http.StatusConflict, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"replayed":       id,
		"destination_id": ref.DestinationID,
		"ordering_key":   ref.OrderingKey,
	})
}

func (h *Handler) handleKeys(w http.ResponseWriter, r *http.Request) {
	blockedOnly := r.URL.Query().Get("blocked") == "true"
	keys, err := h.Store.ListKeys(r.Context(), blockedOnly)
	if err != nil {
		h.storeError(w, err)
		return
	}
	if keys == nil {
		keys = []store.KeyView{}
	}
	writeJSON(w, http.StatusOK, keys)
}

type releaseKeyRequest struct {
	DestinationID int64  `json:"destination_id"`
	OrderingKey   string `json:"ordering_key"`
}

func (h *Handler) handleReleaseKey(w http.ResponseWriter, r *http.Request) {
	var req releaseKeyRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if req.DestinationID <= 0 || req.OrderingKey == "" {
		writeError(w, http.StatusBadRequest, "destination_id and ordering_key are required")
		return
	}
	n, err := h.Store.ReleaseKey(r.Context(), req.DestinationID, req.OrderingKey)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, "key not found")
			return
		}
		h.storeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"destination_id":  req.DestinationID,
		"ordering_key":    req.OrderingKey,
		"released_events": n,
	})
}

func (h *Handler) handleAlerts(w http.ResponseWriter, r *http.Request) {
	limit := 100
	if raw := r.URL.Query().Get("limit"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			limit = n
		}
	}
	alerts, err := h.Store.ListAlerts(r.Context(), limit)
	if err != nil {
		h.storeError(w, err)
		return
	}
	if alerts == nil {
		alerts = []store.Alert{}
	}
	writeJSON(w, http.StatusOK, alerts)
}

type demoRequest struct {
	Key     string `json:"key"`
	Count   int    `json:"count"`
	Type    string `json:"type"`
	EventID string `json:"event_id"`
}

// handleDemoEvent creates signed Stripe events and sends them through the
// real ingest handler, so the dashboard can exercise the whole pipeline.
func (h *Handler) handleDemoEvent(w http.ResponseWriter, r *http.Request) {
	if h.Ingest == nil {
		writeError(w, http.StatusServiceUnavailable, "ingest handler not configured")
		return
	}
	var req demoRequest
	_ = json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&req)
	if req.Key == "" {
		req.Key = "cus_demo"
	}
	if req.Type == "" {
		req.Type = "payment_intent.succeeded"
	}
	if req.Count <= 0 {
		req.Count = 1
	}
	if req.Count > 20 {
		req.Count = 20
	}
	src, err := h.Store.SourceByProvider(r.Context(), "stripe")
	if err != nil {
		writeError(w, http.StatusBadRequest, "seed a Stripe source first (make seed)")
		return
	}
	statuses := make([]int, 0, req.Count)
	for i := 0; i < req.Count; i++ {
		eventID := req.EventID
		if eventID == "" {
			eventID = fmt.Sprintf("evt_demo_%d_%d", time.Now().UnixNano(), i)
		}
		body := fmt.Sprintf(`{"id":%q,"type":%q,"created":%d,"data":{"object":{"id":"obj_demo","customer":%q}}}`,
			eventID, req.Type, time.Now().Unix(), req.Key)
		httpReq, err := http.NewRequestWithContext(r.Context(), http.MethodPost, "/webhooks/"+src.Route, strings.NewReader(body))
		if err != nil {
			h.storeError(w, err)
			return
		}
		httpReq.Header.Set("Content-Type", "application/json")
		httpReq.Header.Set("Stripe-Signature", signing.Sign(src.SigningSecret, time.Now(), []byte(body)))
		rec := httptest.NewRecorder()
		h.Ingest.ServeHTTP(rec, httpReq)
		statuses = append(statuses, rec.Code)
	}
	writeJSON(w, http.StatusOK, map[string]any{"sent": req.Count, "statuses": statuses})
}

func (h *Handler) storeError(w http.ResponseWriter, err error) {
	log := h.Log
	if log == nil {
		log = slog.Default()
	}
	log.Error("admin api error", "error", err)
	writeError(w, http.StatusInternalServerError, "storage error")
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

// Compile-time check that ingest.Handler satisfies http.Handler.
var _ http.Handler = (*ingest.Handler)(nil)
