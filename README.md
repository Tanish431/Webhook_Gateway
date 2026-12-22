# Webhook Gateway

Accepts webhooks from providers (Stripe, Razorpay, GitHub), stores them
durably in Postgres, and delivers them to a customer backend one at a time per
ordering key, with retries, parking, a dead-letter queue, per-destination
circuit breaking, alerts and a small web dashboard.

## Status

| Phase | Scope | State |
|---|---|---|
| 0 | Scaffold: module, config, compose, migrations, subcommands | done |
| 1 | Stripe ingest, inbox dedupe, single worker, mock sink | done |
| 2 | Redis lock manager (Lua), fencing tokens, heartbeat renewal | done |
| 3 | Retries/backoff, parking, DLQ, admin release & replay, alert outbox | done |
| 4 | Circuit breaker, concurrency caps, notifier | done |
| 5 | Razorpay + GitHub adapters | done |
| 6 | Metrics, chaos tests, benchmarks, dashboard | done |

Not implemented: the SQS FIFO baseline comparison (needs AWS) and the
optional reconciliation job. Email alert delivery is not built; the notifier
supports a generic webhook and a Slack incoming webhook.

## Quickstart

```sh
make up        # Postgres on 5433, Redis on 6379
make migrate   # applies migrations/*.sql (tracked in schema_migrations)

cp .env.example .env
make build     # builds bin/gateway

# Terminal 1: mock destination on :9000 (records at GET /records)
make sink
# Terminal 2: upsert the Stripe source + destination from .env
make seed
# Terminal 3: API + dashboard + admin API on :8080
make api
# Terminal 4: dispatcher (feeds ready keys, moves retries/park/DLQ deadlines)
make dispatcher
# Terminal 5: worker (run one or more; add METRICS_ADDR=:9091 for worker metrics)
make worker
# Terminal 6: notifier (optional alert channels via ALERT_WEBHOOK_URL / SLACK_WEBHOOK_URL)
make notifier
```

Open <http://localhost:8080> for the dashboard: live state counts,
destinations with breaker state and pause/resume, parked keys with release,
events with filters, deliveries per event, replay, alert outbox, and a "Send
demo webhook" form. The same actions are available as JSON under `/api/*`
(no authentication: local development only).

Send a signed Stripe event by hand:

```sh
# easiest: the dashboard button or
curl -X POST localhost:8080/api/demo/events -d '{"key":"cus_demo","count":2}'

# or sign a real webhook request
curl -X POST localhost:8080/webhooks/stripe -H "Stripe-Signature: ..." -d @event.json
```

`go test ./...` runs unit tests plus integration tests against Postgres and
Redis (set `TEST_DATABASE_URL` / `TEST_REDIS_ADDR` to override the compose
addresses; tests skip if either store is unreachable).

## Delivery contract

Each attempt is an HTTP POST carrying the original provider body and headers:
`X-Webhook-Event-Id`, `X-Webhook-Ordering-Key`, `X-Webhook-Fencing-Token`,
`X-Webhook-Attempt`, and `X-Webhook-Signature`
(`t=<unix>,v1=<hex hmac over "<t>.<body>">`, signed with the destination's
gateway secret and a fresh timestamp each attempt). The fencing token is a
positive integer that increases on every lock acquisition for the key.

## Phase 2: lock manager and fencing

- Redis keys: `gw:lock:{dest}:{key}` (owner:token value with TTL),
  `gw:fence:{dest}:{key}` (monotonic counter), `gw:ready` (ready-key set).
- Three Lua scripts make acquire/renew/release atomic; renew and release only
  succeed for the current `owner:token` value.
- Fencing monotonicity survives Redis restarts: before acquiring, the worker
  reads the highest token recorded in Postgres (`key_state` and `deliveries`)
  and passes it to the acquire script as a floor.
- Workers reserve the token in `key_state` on acquisition, so a stalled worker
  whose lock expired cannot record a result after another worker takes over
  (`MarkDelivered`/attempt failure writes return `ErrStaleFencingToken`).
- Each in-flight event has a lease (`events.lease_expires_at`); the worker
  heartbeat renews both the Redis lock and the lease. The dispatcher reclaims
  expired leases and re-enqueues the key.

## Phase 3: retries, parking, DLQ, admin

- Failed attempts with retries left move to `retry_wait` with exponential
  backoff and equal jitter (`internal/retry`): `base_delay_ms * 2^(n-1)`,
  capped at `max_delay_ms`, jitter in [cap/2, cap]. A 429 response respects
  `Retry-After` (seconds or HTTP-date, capped at `max_delay_ms`).
- Head-of-line blocking: only the oldest active event for a key can be
  claimed, and only when it is due. A `retry_wait`, `parked` or `in_flight`
  head event keeps later events for the key waiting behind it.
- When the attempt budget (`max_attempts`) is exhausted, the destination's
  `failure_policy` decides:
  - `park_then_dlq` (default): event becomes `parked`, key is blocked
    (`key_state.blocked`), warning alert `event_parked`. When the park deadline
    passes the dispatcher moves it to `dead_letter`, unblocks the key if no
    other parked event remains, and writes a critical `event_dead_lettered`
    alert.
  - `park_forever`: parked with no deadline; stays until an operator releases.
  - `immediate_dlq`: straight to `dead_letter`, key is not blocked.
- Attempt numbers stay monotonic (`events.attempt_count`, unique per event in
  `deliveries`); `events.retry_base` marks where the current retry budget
  started so release/replay can grant a fresh budget without reusing a
  delivery attempt number.
- Alert rows are inserted in the same transaction as the state change (outbox
  pattern) in `alerts_outbox`, with a JSON payload (`severity`, `message`,
  event/key/destination details).

Admin CLI (`gateway admin <cmd>`, with `DATABASE_URL` set):

```sh
gateway admin list-parked [destination_id]
gateway admin list-dlq [destination_id]
gateway admin release-key <destination_id> <ordering_key>
gateway admin replay-event <event_row_id>
gateway admin pause-destination <destination_id>
gateway admin resume-destination <destination_id>
gateway admin list-alerts [limit]
```

## Phase 4: circuit breaker, concurrency caps, notifier

- Per-destination circuit breaker in `destination_breaker` (kept in Postgres
  so all workers share it and it survives restarts). After
  `BREAKER_FAILURE_THRESHOLD` (default 5) consecutive failed attempts the
  breaker opens for `BREAKER_COOLDOWN_MS` (default 30s) and one
  destination-level `breaker_opened` alert is written with the count of
  affected keys. While open, keys are not attempted.
- When the cooldown elapses the dispatcher moves the breaker to `half_open`
  and releases one parked event (unless `park_forever`) as the probe. Exactly
  one worker may claim the probe slot (`BreakerAllow`); success closes the
  breaker, writes a recovery alert `breaker_closed`, and automatically
  releases parked keys for `park_then_dlq` destinations. A failed probe
  reopens the breaker for another cooldown. A probe slot left behind by a dead
  worker expires after a lease.
- Per-destination concurrency cap (`destinations.concurrency_cap`): workers
  take a slot in a Redis sorted set (`gw:conc:{dest}`, lease-scored, renewed
  by the heartbeat) before processing a key. A dead worker's slot ages out.
- Notifier reads due rows from `alerts_outbox` and sends to `ALERT_WEBHOOK_URL`
  (JSON) and/or `SLACK_WEBHOOK_URL` (`{"text": ...}`). Failed sends increment
  `attempts`, record `last_error` and retry with exponential backoff
  (`next_attempt_at`). With no channel configured it logs the alert and marks
  it sent (development fallback). Delivery is a separate process, so a broken
  alert channel never blocks event delivery.

## Phase 5: providers

Each provider implements the same `provider.Adapter` (verify signature, return
event id/type, ordering key, timestamp, raw body):

| Provider | Signature | Event id | Ordering key |
|---|---|---|---|
| Stripe | `Stripe-Signature: t=..,v1=..` (timestamped HMAC, 5 min tolerance) | body `id` | `data.object.customer` → `data.object.id` → event id |
| Razorpay | `X-Razorpay-Signature` (hex HMAC-SHA256 of body) | `X-Razorpay-Event-Id` → body `id` → `sha256:<hash of body>` | first `customer_id` → `order_id` → entity `id` → event id |
| GitHub | `X-Hub-Signature-256: sha256=<hex>` | `X-GitHub-Delivery` → `sha256:<hash>` | `repository.full_name` → `organization.login` → `sender.login` → `installation.id` → delivery id |

GitHub event type is `X-GitHub-Event`, with `.action` appended when the
payload has an `action` (for example `issues.opened`). Add a provider in
`gateway seed` by setting its signing secret and route env vars.

## Phase 6: metrics, tests, benchmarks

- `GET /metrics` on the API server (and on `METRICS_ADDR` for worker,
  dispatcher and notifier) serves Prometheus text: ingest request counters and
  ack latency histogram, worker delivery latency/attempts/lock-wait/lock-lost
  metrics, dispatcher sweep/reclaim/promote/DLQ/probe counters, notifier send
  counters, plus database-derived gauges (`gw_events{state}`, `gw_parked_keys`,
  `gw_alerts_pending`, `gw_deliveries_total`, `gw_delivery_failures_total`,
  `gw_retries_total`, `gw_delivery_latency_ms{quantile}`, `gw_breaker_state`).
- Integration tests cover: Stripe ingest/dedupe/delivery, multi-worker per-key
  serialization and no overlap, stale fencing results rejected, retry →
  park → DLQ → replay with alerts and notifier, `park_forever` release, 429
  `Retry-After`, breaker open → probe → recover with parked-key auto-release,
  concurrency cap across workers, notifier retry, Razorpay/GitHub ingest and
  delivery, duplicate flood (30 parallel copies → 1 stored), Redis flush and
  fencing-token floor rebuild, and the admin API/dashboard.
- Benchmarks (serial, single client, this dev machine; run your own with
  `go test -run '^$' -bench . -benchmem ./internal/lock` and
  `go test -run '^$' -bench BenchmarkIngestAccepted -benchmem ./test/integration`):
  - `BenchmarkLockAcquireRelease`: ~121 µs/op (one acquire + release round trip)
  - `BenchmarkConcurrencySlot`: ~107 µs/op (slot acquire + release)
  - `BenchmarkIngestAccepted`: ~2.42 ms/op (HTTP request, signature verify,
    Postgres insert, 200; includes test client signing)
- SQS FIFO baseline comparison is not implemented (requires AWS).

## Layout

```
cmd/gateway/        single binary, one subcommand per component process
internal/config/    env config with compose-compatible defaults
internal/store/     Postgres pool, migration runner, queries (pgx)
internal/lock/      Redis lock manager: Lua acquire/renew/release, slots, ready set
internal/dispatch/  dispatcher/sweeper: retries, probes, DLQ, reclaim, ready set
internal/deliver/   delivery worker, heartbeat, retry/breaker integration
internal/retry/     exponential backoff with jitter, Retry-After parsing
internal/notify/    alert outbox sender (webhook + Slack) with retries
internal/provider/  adapters: Stripe, Razorpay, GitHub
internal/ingest/    POST /webhooks/{route} handler (verify, store, 200)
internal/signing/   timestamped HMAC-SHA256 + plain HMAC hex (provider + gateway)
internal/sink/      mock destination / test oracle
internal/adminapi/  JSON admin API for the dashboard
internal/metrics/   small Prometheus-text registry (from scratch)
internal/prommetrics/ renders DB-derived gauges
internal/web/       embedded dashboard (HTML/CSS/JS, no build step)
migrations/         embedded SQL migrations
deploy/             docker-compose for Postgres + Redis
test/               integration, chaos and benchmark harnesses
```

## Schema notes

- `events` has `UNIQUE (provider, event_id)` for dedupe; raw bodies are stored
  as `BYTEA` so re-signed deliveries forward the exact received bytes.
- `deliveries` records every attempt including the fencing token used and is
  unique on `(event_id, attempt_number)`.
- Fencing counters are reseeded from `max(key_state.last_fencing_token,
  max(deliveries.fencing_token))` via the acquire floor after a Redis restart.
- `events.lease_expires_at` (migration 0003) is the in-flight lease deadline
  the dispatcher uses to reclaim abandoned work.
- `events.retry_base` (migration 0005) keeps attempt numbers monotonic while
  allowing release/replay/breaker recovery to grant a fresh retry budget.
- `alerts_outbox.next_attempt_at` and `payload` (migration 0004) support
  notifier retries and alert details; `destination_breaker` holds breaker
  state.
- `key_state` and `alerts_outbox` use `(destination_id, ordering_key)` as key
  scope; events carry their `destination_id`.
- `sources.destination_id` (migration 0002) maps each provider source to the
  destination its events are delivered to.

## Limitations and notes

- The admin API and dashboard have no authentication and are meant for local
  use; do not expose them publicly.
- The dashboard was checked through the API and served HTML/assets; it was not
  visually reviewed in a browser in this environment (no Chrome available).
