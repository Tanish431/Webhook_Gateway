package main

import (
	"context"
	"errors"
	"log/slog"

	"github.com/Tanish431/webhook-gateway/internal/config"
	"github.com/Tanish431/webhook-gateway/internal/store"
)

// runSeed upserts one Stripe source and one destination from the environment.
// It exists so phase 1 can be exercised end to end before admin configuration
// commands exist.
func runSeed(ctx context.Context, cfg config.Config, log *slog.Logger) error {
	if cfg.StripeSigningSecret == "" || cfg.DestinationURL == "" || cfg.DestinationSigningSecret == "" {
		return errors.New("seed requires STRIPE_SIGNING_SECRET, DESTINATION_URL and DESTINATION_SIGNING_SECRET")
	}

	pool, err := store.Connect(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	st := store.New(pool)

	destID, err := st.UpsertDestination(ctx, cfg.DestinationName, cfg.DestinationURL, cfg.DestinationSigningSecret)
	if err != nil {
		return err
	}
	srcID, err := st.UpsertSource(ctx, "stripe", cfg.StripeRoute, cfg.StripeSigningSecret, destID)
	if err != nil {
		return err
	}
	log.Info("seeded",
		"source_id", srcID,
		"provider", "stripe",
		"route", cfg.StripeRoute,
		"destination_id", destID,
		"destination_name", cfg.DestinationName,
		"destination_url", cfg.DestinationURL,
	)
	return nil
}
