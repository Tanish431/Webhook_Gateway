package main

import (
	"context"
	"log/slog"

	"github.com/Tanish431/webhook-gateway/internal/config"
	"github.com/Tanish431/webhook-gateway/internal/dispatch"
	"github.com/Tanish431/webhook-gateway/internal/lock"
	"github.com/Tanish431/webhook-gateway/internal/metrics"
	"github.com/Tanish431/webhook-gateway/internal/store"
)

func runDispatcher(ctx context.Context, cfg config.Config, log *slog.Logger) error {
	pool, err := store.Connect(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	rdb, err := lock.Connect(ctx, cfg.RedisAddr, cfg.RedisPassword, cfg.RedisDB)
	if err != nil {
		return err
	}
	defer rdb.Close()

	st := store.New(pool)
	reg := metrics.NewRegistry()
	startMetricsServer(ctx, cfg.MetricsAddr, reg, st, log)

	d := &dispatch.Dispatcher{
		Store:    st,
		Locks:    lock.NewManager(rdb, cfg.LockTTL),
		Interval: cfg.DispatchInterval,
		Log:      log,
		Metrics:  reg,
	}
	log.Info("dispatcher started", "interval", cfg.DispatchInterval.String())
	err = d.Run(ctx)
	log.Info("dispatcher stopped")
	return err
}
