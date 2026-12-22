package main

import (
	"context"
	"log/slog"

	"github.com/Tanish431/webhook-gateway/internal/config"
	"github.com/Tanish431/webhook-gateway/internal/metrics"
	"github.com/Tanish431/webhook-gateway/internal/notify"
	"github.com/Tanish431/webhook-gateway/internal/store"
)

func runNotifier(ctx context.Context, cfg config.Config, log *slog.Logger) error {
	pool, err := store.Connect(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	st := store.New(pool)
	reg := metrics.NewRegistry()
	startMetricsServer(ctx, cfg.MetricsAddr, reg, st, log)

	n := &notify.Notifier{
		Store:           st,
		WebhookURL:      cfg.AlertWebhookURL,
		SlackWebhookURL: cfg.SlackWebhookURL,
		Interval:        cfg.NotifierInterval,
		Log:             log,
		Metrics:         reg,
	}
	log.Info("notifier started",
		"interval", cfg.NotifierInterval.String(),
		"webhook", cfg.AlertWebhookURL != "",
		"slack", cfg.SlackWebhookURL != "",
	)
	err = n.Run(ctx)
	log.Info("notifier stopped")
	return err
}
