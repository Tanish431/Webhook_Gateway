// Package prommetrics renders database-derived gateway state as Prometheus
// gauges (queue depth, parked/DLQ counts, breaker state, delivery counts).
package prommetrics

import (
	"fmt"
	"sort"
	"strings"

	"github.com/Tanish431/webhook-gateway/internal/store"
)

var stateOrder = []string{"pending", "in_flight", "retry_wait", "parked", "dead_letter", "delivered"}

// Render converts a store snapshot to Prometheus text gauge lines.
func Render(snap store.MetricsSnapshot) string {
	var b strings.Builder

	b.WriteString("# HELP gw_events Events by state.\n# TYPE gw_events gauge\n")
	seen := map[string]bool{}
	for _, st := range stateOrder {
		fmt.Fprintf(&b, "gw_events{state=%q} %d\n", st, snap.EventsByState[st])
		seen[st] = true
	}
	var extra []string
	for st := range snap.EventsByState {
		if !seen[st] {
			extra = append(extra, st)
		}
	}
	sort.Strings(extra)
	for _, st := range extra {
		fmt.Fprintf(&b, "gw_events{state=%q} %d\n", st, snap.EventsByState[st])
	}

	b.WriteString("# HELP gw_parked_keys Ordering keys currently blocked by a parked event.\n# TYPE gw_parked_keys gauge\n")
	fmt.Fprintf(&b, "gw_parked_keys %d\n", snap.ParkedKeys)

	b.WriteString("# HELP gw_alerts_pending Unsent alert outbox rows.\n# TYPE gw_alerts_pending gauge\n")
	fmt.Fprintf(&b, "gw_alerts_pending %d\n", snap.AlertsPending)

	b.WriteString("# HELP gw_deliveries_total Delivery attempts recorded.\n# TYPE gw_deliveries_total gauge\n")
	fmt.Fprintf(&b, "gw_deliveries_total %d\n", snap.TotalDeliveries)

	b.WriteString("# HELP gw_delivery_failures_total Failed delivery attempts recorded.\n# TYPE gw_delivery_failures_total gauge\n")
	fmt.Fprintf(&b, "gw_delivery_failures_total %d\n", snap.FailedDeliveries)

	b.WriteString("# HELP gw_retries_total Delivery attempts after the first attempt.\n# TYPE gw_retries_total gauge\n")
	fmt.Fprintf(&b, "gw_retries_total %d\n", snap.Retries)

	b.WriteString("# HELP gw_delivery_latency_ms Delivery latency quantiles from recorded attempts.\n# TYPE gw_delivery_latency_ms gauge\n")
	fmt.Fprintf(&b, "gw_delivery_latency_ms{quantile=\"0.5\"} %g\n", snap.LatencyP50)
	fmt.Fprintf(&b, "gw_delivery_latency_ms{quantile=\"0.9\"} %g\n", snap.LatencyP90)
	fmt.Fprintf(&b, "gw_delivery_latency_ms{quantile=\"0.95\"} %g\n", snap.LatencyP95)
	fmt.Fprintf(&b, "gw_delivery_latency_ms{quantile=\"0.99\"} %g\n", snap.LatencyP99)

	b.WriteString("# HELP gw_oldest_pending_seconds Age of the oldest undelivered event.\n# TYPE gw_oldest_pending_seconds gauge\n")
	fmt.Fprintf(&b, "gw_oldest_pending_seconds %g\n", snap.OldestPendingSeconds)

	b.WriteString("# HELP gw_breaker_state Destination circuit breaker state (0 closed, 1 open, 2 half_open).\n# TYPE gw_breaker_state gauge\n")
	names := make([]string, 0, len(snap.Breakers))
	for n := range snap.Breakers {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, name := range names {
		val := 0
		switch snap.Breakers[name] {
		case "open":
			val = 1
		case "half_open":
			val = 2
		}
		fmt.Fprintf(&b, "gw_breaker_state{destination=%q} %d\n", name, val)
	}
	return b.String()
}
