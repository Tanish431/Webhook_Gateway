package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"

	"github.com/Tanish431/webhook-gateway/internal/config"
	"github.com/Tanish431/webhook-gateway/internal/store"
)

func adminUsage() {
	fmt.Fprint(os.Stderr, `gateway admin <command> [args]

Commands:
  list-parked [destination_id]      list blocked keys and their parked events
  list-dlq [destination_id]         list dead-lettered events
  release-key <dest_id> <key>       unblock a parked key and retry its event
  replay-event <event_row_id>       move a dead-lettered event back to pending
  pause-destination <dest_id>       stop delivering to a destination
  resume-destination <dest_id>      resume deliveries to a destination
  list-alerts [limit]               show recent rows from the alert outbox
`)
}

func runAdmin(ctx context.Context, cfg config.Config, log *slog.Logger, args []string) error {
	if len(args) == 0 {
		adminUsage()
		return errors.New("missing admin command")
	}
	pool, err := store.Connect(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	st := store.New(pool)
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")

	parseDestID := func(arg string) (int64, error) {
		id, err := strconv.ParseInt(arg, 10, 64)
		if err != nil || id <= 0 {
			return 0, fmt.Errorf("destination id must be a positive integer, got %q", arg)
		}
		return id, nil
	}

	switch args[0] {
	case "list-parked":
		var destID int64
		if len(args) > 1 {
			if destID, err = parseDestID(args[1]); err != nil {
				return err
			}
		}
		keys, err := st.ListKeys(ctx, true)
		if err != nil {
			return err
		}
		if destID > 0 {
			filtered := keys[:0]
			for _, k := range keys {
				if k.DestinationID == destID {
					filtered = append(filtered, k)
				}
			}
			keys = filtered
		}
		events, err := st.ListEvents(ctx, store.EventFilter{State: "parked", DestinationID: destID, Limit: 200})
		if err != nil {
			return err
		}
		return enc.Encode(map[string]any{"blocked_keys": keys, "parked_events": events})
	case "list-dlq":
		var destID int64
		if len(args) > 1 {
			if destID, err = parseDestID(args[1]); err != nil {
				return err
			}
		}
		events, err := st.ListEvents(ctx, store.EventFilter{State: "dead_letter", DestinationID: destID, Limit: 200})
		if err != nil {
			return err
		}
		return enc.Encode(events)
	case "release-key":
		if len(args) < 3 {
			return errors.New("usage: gateway admin release-key <dest_id> <ordering_key>")
		}
		destID, err := parseDestID(args[1])
		if err != nil {
			return err
		}
		n, err := st.ReleaseKey(ctx, destID, args[2])
		if err != nil {
			return err
		}
		log.Info("key released", "destination_id", destID, "ordering_key", args[2], "released_events", n)
		return enc.Encode(map[string]any{"released_events": n})
	case "replay-event":
		if len(args) < 2 {
			return errors.New("usage: gateway admin replay-event <event_row_id>")
		}
		eventRowID, err := strconv.ParseInt(args[1], 10, 64)
		if err != nil || eventRowID <= 0 {
			return fmt.Errorf("event row id must be a positive integer, got %q", args[1])
		}
		ref, err := st.ReplayEvent(ctx, eventRowID)
		if err != nil {
			return err
		}
		log.Info("event replayed", "event_row_id", eventRowID, "destination_id", ref.DestinationID, "ordering_key", ref.OrderingKey)
		return enc.Encode(map[string]any{"replayed": eventRowID, "destination_id": ref.DestinationID, "ordering_key": ref.OrderingKey})
	case "pause-destination", "resume-destination":
		if len(args) < 2 {
			return fmt.Errorf("usage: gateway admin %s <dest_id>", args[0])
		}
		destID, err := parseDestID(args[1])
		if err != nil {
			return err
		}
		paused := args[0] == "pause-destination"
		if err := st.SetDestinationPaused(ctx, destID, paused); err != nil {
			return err
		}
		log.Info("destination updated", "destination_id", destID, "paused", paused)
		return enc.Encode(map[string]any{"destination_id": destID, "paused": paused})
	case "list-alerts":
		limit := 50
		if len(args) > 1 {
			if n, err := strconv.Atoi(args[1]); err == nil && n > 0 {
				limit = n
			}
		}
		alerts, err := st.ListAlerts(ctx, limit)
		if err != nil {
			return err
		}
		return enc.Encode(alerts)
	default:
		adminUsage()
		return fmt.Errorf("unknown admin command %q", args[0])
	}
}
