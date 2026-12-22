// Package notify implements the notifier: it reads alerts from the
// alerts_outbox table and delivers them to a generic webhook and/or a Slack
// incoming webhook, with its own exponential-backoff retries. Delivery never
// blocks event delivery because it runs in a separate process.
package notify

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/Tanish431/webhook-gateway/internal/metrics"
	"github.com/Tanish431/webhook-gateway/internal/retry"
	"github.com/Tanish431/webhook-gateway/internal/store"
)

// Notifier polls the alert outbox and sends alerts.
type Notifier struct {
	Store           *store.Store
	WebhookURL      string
	SlackWebhookURL string
	Client          *http.Client
	Interval        time.Duration
	BaseDelay       time.Duration
	MaxDelay        time.Duration
	Log             *slog.Logger
	Metrics         *metrics.Registry
	Now             func() time.Time
}

type alertPayload struct {
	Severity        string `json:"severity"`
	Message         string `json:"message"`
	EventID         string `json:"event_id"`
	OrderingKey     string `json:"ordering_key"`
	DestinationID   int64  `json:"destination_id"`
	DestinationName string `json:"destination_name"`
	AffectedKeys    int    `json:"affected_keys"`
	ReleasedKeys    int    `json:"released_keys"`
}

// TargetResult is stored in alerts_outbox.results for each send attempt.
type TargetResult struct {
	Target string `json:"target"`
	OK     bool   `json:"ok"`
	Status int    `json:"status,omitempty"`
	Error  string `json:"error,omitempty"`
}

// Run polls until ctx is cancelled.
func (n *Notifier) Run(ctx context.Context) error {
	interval := n.Interval
	if interval <= 0 {
		interval = time.Second
	}
	for {
		if _, err := n.RunOnce(ctx); err != nil && ctx.Err() == nil {
			n.log().Error("notifier: run once failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(interval):
		}
	}
}

// RunOnce sends every due alert. It returns how many alerts were sent.
func (n *Notifier) RunOnce(ctx context.Context) (int, error) {
	alerts, err := n.Store.DueAlerts(ctx, 50)
	if err != nil {
		return 0, err
	}
	sent := 0
	for _, a := range alerts {
		if ctx.Err() != nil {
			return sent, nil
		}
		results, sendErr := n.send(ctx, a)
		if sendErr == nil {
			if err := n.Store.MarkAlertSent(ctx, a.ID, results); err != nil {
				return sent, err
			}
			sent++
			if n.Metrics != nil {
				n.Metrics.Counter("gw_notifier_alerts_sent_total", "Alerts delivered to all targets.").Inc()
			}
			n.log().Info("alert sent", "alert_id", a.ID, "type", a.Type)
			continue
		}
		next := n.now().Add(retry.Delay(a.Attempts+1, n.baseDelay(), n.maxDelay(), nil))
		if err := n.Store.MarkAlertFailed(ctx, a.ID, sendErr.Error(), next); err != nil {
			return sent, err
		}
		if n.Metrics != nil {
			n.Metrics.Counter("gw_notifier_alerts_failed_total", "Alert send attempts that failed.").Inc()
		}
		n.log().Warn("alert send failed; will retry",
			"alert_id", a.ID, "type", a.Type, "attempts", a.Attempts+1, "next_attempt_at", next, "error", sendErr)
	}
	return sent, nil
}

func (n *Notifier) send(ctx context.Context, a store.Alert) ([]TargetResult, error) {
	var p alertPayload
	if len(a.Payload) > 0 {
		_ = json.Unmarshal(a.Payload, &p)
	}
	if p.Message == "" {
		p.Message = fmt.Sprintf("Alert %s (%s)", a.Type, a.Scope)
	}
	if p.Severity == "" {
		p.Severity = severityForType(a.Type)
	}

	type target struct {
		name string
		url  string
		body any
	}
	var targets []target
	if n.WebhookURL != "" {
		targets = append(targets, target{
			name: "webhook",
			url:  n.WebhookURL,
			body: map[string]any{
				"id":             a.ID,
				"type":           a.Type,
				"scope":          a.Scope,
				"severity":       p.Severity,
				"message":        p.Message,
				"event_id":       p.EventID,
				"ordering_key":   p.OrderingKey,
				"destination_id": p.DestinationID,
				"destination":    p.DestinationName,
				"affected_keys":  p.AffectedKeys,
				"released_keys":  p.ReleasedKeys,
				"created_at":     a.CreatedAt,
				"details":        json.RawMessage(a.Payload),
			},
		})
	}
	if n.SlackWebhookURL != "" {
		text := fmt.Sprintf("[%s] %s", strings.ToUpper(p.Severity), p.Message)
		targets = append(targets, target{
			name: "slack",
			url:  n.SlackWebhookURL,
			body: map[string]any{"text": text},
		})
	}
	if len(targets) == 0 {
		// Development fallback: log the alert and mark it sent so the outbox
		// does not grow forever when no alert channel is configured.
		n.log().Warn("alert (no channel configured, logged only)",
			"type", a.Type, "scope", a.Scope, "severity", p.Severity, "message", p.Message,
			"ordering_key", p.OrderingKey, "event_id", p.EventID, "destination", p.DestinationName)
		return []TargetResult{{Target: "log", OK: true}}, nil
	}

	var results []TargetResult
	var errs []string
	for _, t := range targets {
		body, err := json.Marshal(t.body)
		if err != nil {
			results = append(results, TargetResult{Target: t.name, Error: err.Error()})
			errs = append(errs, t.name+": "+err.Error())
			continue
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.url, bytes.NewReader(body))
		if err != nil {
			results = append(results, TargetResult{Target: t.name, Error: err.Error()})
			errs = append(errs, t.name+": "+err.Error())
			continue
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := n.client().Do(req)
		if err != nil {
			results = append(results, TargetResult{Target: t.name, Error: err.Error()})
			errs = append(errs, t.name+": "+err.Error())
			continue
		}
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 16<<10))
		resp.Body.Close()
		ok := resp.StatusCode >= 200 && resp.StatusCode < 300
		tr := TargetResult{Target: t.name, OK: ok, Status: resp.StatusCode}
		if !ok {
			tr.Error = fmt.Sprintf("HTTP %d", resp.StatusCode)
			errs = append(errs, fmt.Sprintf("%s: HTTP %d", t.name, resp.StatusCode))
		}
		results = append(results, tr)
	}
	if len(errs) > 0 {
		return results, fmt.Errorf("alert targets failed: %s", strings.Join(errs, "; "))
	}
	return results, nil
}

func severityForType(t string) string {
	switch t {
	case "event_parked":
		return "warning"
	case "event_dead_lettered", "breaker_opened":
		return "critical"
	default:
		return "info"
	}
}

func (n *Notifier) baseDelay() time.Duration {
	if n.BaseDelay > 0 {
		return n.BaseDelay
	}
	return time.Second
}

func (n *Notifier) maxDelay() time.Duration {
	if n.MaxDelay > 0 {
		return n.MaxDelay
	}
	return 5 * time.Minute
}

func (n *Notifier) client() *http.Client {
	if n.Client != nil {
		return n.Client
	}
	return http.DefaultClient
}

func (n *Notifier) now() time.Time {
	if n.Now != nil {
		return n.Now()
	}
	return time.Now()
}

func (n *Notifier) log() *slog.Logger {
	if n.Log != nil {
		return n.Log
	}
	return slog.Default()
}
