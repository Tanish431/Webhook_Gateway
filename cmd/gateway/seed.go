package main

import (
	"context"
	"errors"
	"log/slog"

	"github.com/Tanish431/webhook-gateway/internal/config"
	"github.com/Tanish431/webhook-gateway/internal/store"
)

// runSeed upserts the configured provider sources and one destination from
// the environment. It exists so the gateway can be exercised end to end
// before admin configuration commands exist.
func runSeed(ctx context.Context, cfg config.Config, log *slog.Logger) error {
	if cfg.StripeSigningSecret == "" && cfg.RazorpaySigningSecret == "" && cfg.GitHubSigningSecret == "" {
		return errors.New("seed requires at least one of STRIPE_SIGNING_SECRET, RAZORPAY_SIGNING_SECRET, GITHUB_SIGNING_SECRET")
	}
	if cfg.DestinationURL == "" || cfg.DestinationSigningSecret == "" {
		return errors.New("seed requires DESTINATION_URL and DESTINATION_SIGNING_SECRET")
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
	log.Info("seeded destination", "destination_id", destID, "destination_name", cfg.DestinationName, "destination_url", cfg.DestinationURL)

	seed := func(providerName, route, secret string) {
		if secret == "" {
			return
		}
		srcID, err := st.UpsertSource(ctx, providerName, route, secret, destID)
		if err != nil {
			log.Error("seed source failed", "provider", providerName, "error", err)
			return
		}
		log.Info("seeded source", "source_id", srcID, "provider", providerName, "route", route, "destination_id", destID)
	}
	seed("stripe", cfg.StripeRoute, cfg.StripeSigningSecret)
	seed("razorpay", cfg.RazorpayRoute, cfg.RazorpaySigningSecret)
	seed("github", cfg.GitHubRoute, cfg.GitHubSigningSecret)
	return nil
}
