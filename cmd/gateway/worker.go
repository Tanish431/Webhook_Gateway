package main

import (
	"context"
	"log/slog"
	"time"

	"github.com/Tanish431/webhook-gateway/internal/config"
	"github.com/Tanish431/webhook-gateway/internal/deliver"
	"github.com/Tanish431/webhook-gateway/internal/lock"
	"github.com/Tanish431/webhook-gateway/internal/store"
)

func runWorker(ctx context.Context, cfg config.Config, log *slog.Logger) error {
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

	w := &deliver.Worker{
		Store:        store.New(pool),
		Locks:        lock.NewManager(rdb, cfg.LockTTL),
		WorkerID:     deliver.NewWorkerID(),
		LockTTL:      cfg.LockTTL,
		PollInterval: 500 * time.Millisecond,
		Log:          log,
	}
	log.Info("worker started",
		"worker_id", w.WorkerID,
		"lock_ttl", cfg.LockTTL.String(),
		"poll_interval", w.PollInterval.String(),
	)
	err = w.Run(ctx)
	log.Info("worker stopped", "worker_id", w.WorkerID)
	return err
}
