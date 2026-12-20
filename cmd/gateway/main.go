// Command gateway is the single binary for every webhook gateway component.
// Each subcommand runs one component as its own process so they can be scaled,
// killed and paused independently (important for chaos testing).
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/Tanish431/webhook-gateway/internal/config"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintln(os.Stderr, "config error:", err)
		os.Exit(1)
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: cfg.LogLevel}))

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var runErr error
	switch os.Args[1] {
	case "migrate":
		runErr = runMigrate(ctx, cfg, log)
	case "api":
		runErr = runAPI(ctx, cfg, log)
	case "dispatcher":
		runErr = runDispatcher(ctx, cfg, log)
	case "worker":
		runErr = runWorker(ctx, cfg, log)
	case "notifier":
		runErr = runStub(ctx, cfg, log, "notifier", "phase 4 (breaker, caps, alert outbox)")

	case "seed":
		runErr = runSeed(ctx, cfg, log)
	case "sink":
		runErr = runSink(ctx, cfg, log)
	case "admin":
		runAdmin(os.Args[2:])
	case "help", "-h", "--help":
		usage()
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n\n", os.Args[1])
		usage()
		os.Exit(2)
	}

	if runErr != nil {
		log.Error("fatal", "subcommand", os.Args[1], "error", runErr)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `gateway - webhook gateway

Usage: gateway <subcommand>

Subcommands:
  migrate      Apply pending Postgres migrations and exit
  api          Ingest API + health endpoints
  dispatcher   Find ready keys and move events along deadlines
  worker       Claim keys and deliver events to destinations
  notifier     Send alerts from the outbox
  admin        Operational commands (release, replay, pause)
  seed         Upsert one Stripe source + destination from env (dev bootstrap)
  sink         Run a local mock destination on SINK_ADDR for manual testing
`)
}
