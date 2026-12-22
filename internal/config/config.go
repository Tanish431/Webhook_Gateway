// Package config loads gateway configuration from environment variables.
//
// Defaults match deploy/docker-compose.yml (Postgres on 5433 to avoid clashing
// with a local Postgres on 5432, Redis on 6379).
package config

import (
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds the process configuration shared by every subcommand.
type Config struct {
	DatabaseURL   string
	RedisAddr     string
	RedisPassword string
	RedisDB       int
	HTTPAddr      string
	LogLevel      slog.Level

	// LockTTL is the Redis key-lock lifetime; workers renew it via heartbeat
	// and the dispatcher reclaims events whose lease passed.
	LockTTL time.Duration
	// DispatchInterval is how often the dispatcher sweeps Postgres.
	DispatchInterval time.Duration

	// BreakerFailureThreshold is the number of consecutive failed delivery
	// attempts that opens a destination's circuit breaker; BreakerCooldown is
	// how long it stays open before a half-open probe is allowed.
	BreakerFailureThreshold int
	BreakerCooldown         time.Duration

	// Notifier sends alerts from the outbox to a webhook and/or Slack.
	NotifierInterval time.Duration
	AlertWebhookURL  string
	SlackWebhookURL  string

	// MetricsAddr, when set, serves /metrics on a separate HTTP listener for
	// worker, dispatcher and notifier processes. The API always serves
	// /metrics on HTTPAddr.
	MetricsAddr string

	// Used by `gateway seed` (phase 1 bootstrap of one Stripe source and one
	// destination; later replaced by admin commands / proper configuration).
	StripeSigningSecret      string
	StripeRoute              string
	RazorpaySigningSecret    string
	RazorpayRoute            string
	GitHubSigningSecret      string
	GitHubRoute              string
	DestinationName          string
	DestinationURL           string
	DestinationSigningSecret string

	// Used by the dev `gateway sink` subcommand.
	SinkAddr          string
	SinkSigningSecret string
}

// Load reads configuration from the environment, applying defaults.
func Load() (Config, error) {
	cfg := Config{
		DatabaseURL:      getenv("DATABASE_URL", "postgres://gateway:gateway@localhost:5433/gateway?sslmode=disable"),
		RedisAddr:        getenv("REDIS_ADDR", "localhost:6379"),
		RedisPassword:    os.Getenv("REDIS_PASSWORD"),
		HTTPAddr:         getenv("HTTP_ADDR", ":8080"),
		LogLevel:         slog.LevelInfo,
		LockTTL:          30 * time.Second,
		DispatchInterval: 500 * time.Millisecond,

		BreakerFailureThreshold: 5,
		BreakerCooldown:         30 * time.Second,
		NotifierInterval:        time.Second,
		AlertWebhookURL:         os.Getenv("ALERT_WEBHOOK_URL"),
		SlackWebhookURL:         os.Getenv("SLACK_WEBHOOK_URL"),
		MetricsAddr:             os.Getenv("METRICS_ADDR"),

		StripeSigningSecret:      os.Getenv("STRIPE_SIGNING_SECRET"),
		StripeRoute:              getenv("STRIPE_ROUTE", "stripe"),
		RazorpaySigningSecret:    os.Getenv("RAZORPAY_SIGNING_SECRET"),
		RazorpayRoute:            getenv("RAZORPAY_ROUTE", "razorpay"),
		GitHubSigningSecret:      os.Getenv("GITHUB_SIGNING_SECRET"),
		GitHubRoute:              getenv("GITHUB_ROUTE", "github"),
		DestinationName:          getenv("DESTINATION_NAME", "default"),
		DestinationURL:           os.Getenv("DESTINATION_URL"),
		DestinationSigningSecret: os.Getenv("DESTINATION_SIGNING_SECRET"),

		SinkAddr:          getenv("SINK_ADDR", ":9000"),
		SinkSigningSecret: os.Getenv("SINK_SIGNING_SECRET"),
	}

	if raw := os.Getenv("REDIS_DB"); raw != "" {
		db, err := strconv.Atoi(raw)
		if err != nil {
			return Config{}, fmt.Errorf("REDIS_DB must be an integer: %w", err)
		}
		cfg.RedisDB = db
	}

	if raw := os.Getenv("LOCK_TTL_MS"); raw != "" {
		ms, err := strconv.Atoi(raw)
		if err != nil || ms <= 0 {
			return Config{}, fmt.Errorf("LOCK_TTL_MS must be a positive integer")
		}
		cfg.LockTTL = time.Duration(ms) * time.Millisecond
	}
	if raw := os.Getenv("DISPATCH_INTERVAL_MS"); raw != "" {
		ms, err := strconv.Atoi(raw)
		if err != nil || ms <= 0 {
			return Config{}, fmt.Errorf("DISPATCH_INTERVAL_MS must be a positive integer")
		}
		cfg.DispatchInterval = time.Duration(ms) * time.Millisecond
	}
	if raw := os.Getenv("BREAKER_FAILURE_THRESHOLD"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n <= 0 {
			return Config{}, fmt.Errorf("BREAKER_FAILURE_THRESHOLD must be a positive integer")
		}
		cfg.BreakerFailureThreshold = n
	}
	if raw := os.Getenv("BREAKER_COOLDOWN_MS"); raw != "" {
		ms, err := strconv.Atoi(raw)
		if err != nil || ms <= 0 {
			return Config{}, fmt.Errorf("BREAKER_COOLDOWN_MS must be a positive integer")
		}
		cfg.BreakerCooldown = time.Duration(ms) * time.Millisecond
	}
	if raw := os.Getenv("NOTIFIER_INTERVAL_MS"); raw != "" {
		ms, err := strconv.Atoi(raw)
		if err != nil || ms <= 0 {
			return Config{}, fmt.Errorf("NOTIFIER_INTERVAL_MS must be a positive integer")
		}
		cfg.NotifierInterval = time.Duration(ms) * time.Millisecond
	}

	switch lvl := strings.ToLower(getenv("LOG_LEVEL", "info")); lvl {
	case "debug":
		cfg.LogLevel = slog.LevelDebug
	case "info":
		cfg.LogLevel = slog.LevelInfo
	case "warn":
		cfg.LogLevel = slog.LevelWarn
	case "error":
		cfg.LogLevel = slog.LevelError
	default:
		return Config{}, fmt.Errorf("LOG_LEVEL must be one of debug, info, warn, error (got %q)", lvl)
	}

	return cfg, nil
}

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
