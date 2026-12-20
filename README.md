# Webhook Gateway

Accepts webhooks from providers (Stripe first, then Razorpay and GitHub), stores
them durably in Postgres, and delivers them to a customer backend one at a time
per ordering key, with retries, parking, a dead-letter queue, per-destination
circuit breaking and alerts.

## Status

| Phase | Scope | State |
|---|---|---|
| 0 | Scaffold: module, config, compose, migrations, subcommands | done |
| 1 | Stripe ingest, inbox dedupe, single worker, mock sink | done |
| 2 | Redis lock manager (Lua), fencing tokens, heartbeat renewal | done |
| 3 | Retries/backoff, parking, DLQ, admin release & replay | not started |
| 4 | Circuit breaker, concurrency caps, alert outbox, notifier | not started |
| 5 | Razorpay + GitHub adapters | not started |
| 6 | Metrics, chaos tests, benchmarks, SQS FIFO baseline | not started |

## Quickstart

```sh
make up        # Postgres on 5433, Redis on 6379
make migrate   # applies migrations/*.sql (tracked in schema_migrations)

# Manual demo (several terminals, or background each one):
cp .env.example .env
make sink        # mock destination on :9000, records at GET /records
make seed        # upserts one Stripe source + one destination from .env
make api         # ingest on :8080; GET /healthz, GET /readyz
make dispatcher  # feeds due keys to Redis and reclaims expired leases
make worker      # run one or more workers; each pops a ready key, locks it, delivers
```

`go test ./...` runs unit tests plus integration tests against Postgres and
Redis (set `TEST_DATABASE_URL` / `TEST_REDIS_ADDR` to override the compose
addresses; tests skip if either store is unreachable).

The API exposes `POST /webhooks/{route}` for signed provider requests.
`notifier` and `admin` subcommands are stubs until their phase.

## Delivery contract

Each attempt is an HTTP POST carrying the original provider body and headers:
`X-Webhook-Event-Id`, `X-Webhook-Ordering-Key`, `X-Webhook-Fencing-Token`,
`X-Webhook-Attempt`, and `X-Webhook-Signature`
(`t=<unix>,v1=<hex hmac over "<t>.<body>">`, signed with the destination's
gateway secret and a fresh timestamp each attempt). The fencing token is a
positive integer that increases on every lock acquisition for the key.

## Phase 2 lock manager

- Redis keys: `gw:lock:{dest}:{key}` (owner:token value with TTL),
  `gw:fence:{dest}:{key}` (monotonic counter), `gw:ready` (ready-key set).
- Three Lua scripts make acquire/renew/release atomic; renew and release only
  succeed for the current `owner:token` value.
- Fencing monotonicity survives Redis restarts: before acquiring, the worker
  reads the highest token recorded in Postgres (`key_state` and `deliveries`)
  and passes it to the acquire script as a floor.
- Workers reserve the token in `key_state` on acquisition, so a stalled worker
  whose lock expired cannot record a result after another worker takes over
  (`MarkDelivered`/`MarkAttemptFailed` return `ErrStaleFencingToken`).
- Each in-flight event has a lease (`events.lease_expires_at`); the worker
  heartbeat renews both the Redis lock and the lease. The dispatcher reclaims
  expired leases and re-enqueues the key.
- The dispatcher sweeps due pending keys into the ready set every
  `DISPATCH_INTERVAL_MS`; workers pop ready keys and drain a key's events one
  at a time under its lock.

Still placeholders until later phases: fixed 1s retry delay on failed attempts
with no retry cap/parking/DLQ (phase 3), no breaker/concurrency caps/alerts
(phase 4), Stripe only.

## Layout

```
cmd/gateway/        single binary, one subcommand per component process
internal/config/    env config with compose-compatible defaults
internal/store/     Postgres pool, migration runner, queries (pgx)
internal/lock/      Redis lock manager: Lua acquire/renew/release, ready-key set
internal/dispatch/  dispatcher/sweeper: feeds ready keys, reclaims expired leases
internal/signing/   timestamped HMAC-SHA256 sign/verify (provider + gateway)
internal/provider/  adapter interface + Stripe adapter
internal/ingest/    POST /webhooks/{route} handler (verify, store, 200)
internal/deliver/   delivery worker + delivery contract
internal/sink/      mock destination / test oracle
migrations/         embedded SQL migrations
deploy/             docker-compose for Postgres + Redis
scripts/            load generators, fake providers (later)
test/               integration, chaos and benchmark harnesses (later)
```

Component packages planned for later phases (`breaker`, `retry`, `alert`,
`admin`, `metrics`) will live under `internal/`.

## Schema notes

- `events` has `UNIQUE (provider, event_id)` for dedupe; raw bodies are stored
  as `BYTEA` so re-signed deliveries forward the exact received bytes.
- `deliveries` records every attempt including the fencing token used.
- Fencing counters are reseeded from `max(key_state.last_fencing_token,
  max(deliveries.fencing_token))` via the acquire floor after a Redis restart.
- `events.lease_expires_at` (migration 0003) is the in-flight lease deadline
  the dispatcher uses to reclaim abandoned work.
- `key_state` and `alerts_outbox` use `(destination_id, ordering_key)` as key
  scope; events carry their `destination_id`.
- `sources.destination_id` (migration 0002) maps each provider source to the
  destination its events are delivered to.
