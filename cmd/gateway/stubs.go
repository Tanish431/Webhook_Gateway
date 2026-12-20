package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"

	"github.com/Tanish431/webhook-gateway/internal/config"
	"github.com/Tanish431/webhook-gateway/internal/lock"
	"github.com/Tanish431/webhook-gateway/internal/store"
)

// runStub is the placeholder loop for a component that is not built yet. It
// verifies both stores are reachable and then blocks until shutdown, so the
// process wiring (signals, config, connectivity) is exercised from phase 0.
func runStub(ctx context.Context, cfg config.Config, log *slog.Logger, name, nextPhase string) error {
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

	log.Info("component ready (stub)", "component", name, "implemented_in", nextPhase)
	<-ctx.Done()
	log.Info("shutting down", "component", name)
	return nil
}

func runAdmin(args []string) {
	if len(args) == 0 {
		fmt.Fprint(os.Stderr, `admin commands (not implemented yet, arriving in phases 3-4):
  list-parked         list parked keys and their events
  release-key <key>   unblock a parked key
  replay-event <id>   move a dead-lettered event back to pending
  pause-destination <id>  stop delivering to a destination
`)
		os.Exit(2)
	}
	fmt.Fprintf(os.Stderr, "admin %q is not implemented yet\n", args[0])
	os.Exit(1)
}
