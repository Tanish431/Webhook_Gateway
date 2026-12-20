package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/Tanish431/webhook-gateway/internal/config"
	"github.com/Tanish431/webhook-gateway/internal/sink"
)

// runSink runs the mock destination for local manual testing. POSTs go to
// /webhook; GET /records returns everything received so far as JSON.
func runSink(ctx context.Context, cfg config.Config, log *slog.Logger) error {
	s := sink.New(cfg.SinkSigningSecret)

	mux := http.NewServeMux()
	mux.Handle("POST /webhook", s)
	mux.HandleFunc("GET /records", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(s.Records())
	})

	srv := &http.Server{
		Addr:              cfg.SinkAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		log.Info("sink listening", "addr", cfg.SinkAddr, "signature_check", cfg.SinkSigningSecret != "")
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return srv.Shutdown(shutdownCtx)
}
