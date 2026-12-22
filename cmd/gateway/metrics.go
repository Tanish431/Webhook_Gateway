package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/Tanish431/webhook-gateway/internal/metrics"
	"github.com/Tanish431/webhook-gateway/internal/prommetrics"
	"github.com/Tanish431/webhook-gateway/internal/store"
)

// metricsHandler serves process-local metrics from reg plus database-derived
// gauges (queue depth, parked/DLQ counts, breaker states, delivery counts).
func metricsHandler(reg *metrics.Registry, st *store.Store) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		if reg != nil {
			reg.Write(w)
		}
		if st != nil {
			ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
			defer cancel()
			if snap, err := st.MetricsSnapshot(ctx); err == nil {
				_, _ = io.WriteString(w, prommetrics.Render(snap))
			}
		}
	})
}

// startMetricsServer starts an optional extra HTTP listener for /metrics on
// worker, dispatcher and notifier processes. It returns immediately.
func startMetricsServer(ctx context.Context, addr string, reg *metrics.Registry, st *store.Store, log *slog.Logger) {
	if addr == "" {
		return
	}
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", metricsHandler(reg, st))
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		log.Info("metrics listening", "addr", addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Warn("metrics server stopped", "error", err)
		}
	}()
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()
}
