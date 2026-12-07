# Details

The long-form documentation, moved out of the README so the front page stays short. [Back to README](../README.md)

## Try it

```
curl -i -X POST localhost:8080/api/v1/notifications \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: order-1042-sms' \
  -d '{"to":"+905551234567","channel":"sms","content":"Your code is 4821","priority":"high"}'

curl localhost:8080/api/v1/notifications/<id>
curl -X POST localhost:8080/api/v1/notifications/<id>/cancel
curl 'localhost:8080/api/v1/notifications?status=sent&channel=sms&from=2026-11-18T00:00:00Z&limit=20'
curl localhost:8080/api/v1/batches/<batchId>
curl localhost:8080/metrics
```

| Endpoint | What it does |
|---|---|
| `POST /api/v1/notifications` | create one (202) |
| `POST /api/v1/notifications/batch` | create up to 1000, all or nothing (202) |
| `GET /api/v1/notifications/{id}` | status of one |
| `GET /api/v1/batches/{id}` | count per status for a batch |
| `POST /api/v1/notifications/{id}/cancel` | cancel while `queued` or `retrying`, otherwise 409 |
| `GET /api/v1/notifications` | list; filters `status`, `channel`, `batchId`, `from`, `to`; `limit` and `cursor` for paging |
| `GET /healthz`, `GET /readyz`, `GET /metrics` | liveness, readiness (pings Postgres), Prometheus |

`scheduledAt` on a create request holds the message back until that time.

## How it works

```
client -> API -> INSERT (status queued) -> Postgres <- worker loop per channel -> provider
                                              ^                  |
                                              +---- result ------+  (sent / retrying / failed)
```

The API only writes a row. Workers (one loop per channel, in the same process) react to rows that are due. A status change is the event; there is no second system to keep in sync with the table.

### Why a Postgres queue and not Kafka or Redis

The state we must serve anyway (cancel, filtered list, batch progress) lives in a table. With a separate broker the queue and the table can disagree. With `SELECT ... FOR UPDATE SKIP LOCKED`, claiming a message and changing its status is one statement. The case's own ceiling is 100 messages per second per channel, which Postgres handles comfortably (numbers are under Measurements). If this ever needs tens of thousands per second, the move is an outbox table feeding Kafka while Postgres stays the source of truth.

### Claiming

Each channel loop claims up to 20 due rows. The claim sets `status = 'sending'`, bumps `attempts`, and writes a 30 second lease (`locked_until` plus a random `lease_token`). Priorities share the claimed slots 60/30/10 (high/normal/low), counted across claims because a worker with one free slot claims one row at a time. Spare slots flow down, so low is slowed but never starved.

### Crashes

If a worker dies, its rows stay `sending` until the lease runs out. A reaper then puts them back to `retrying`, or to `failed` when they are out of attempts. Because `attempts` is counted at claim time, a message that kills its worker every time cannot loop forever. A worker that comes back late cannot overwrite the new owner: results are written with `WHERE lease_token = ...` and dropped if it no longer matches.

### Rate limit

One token bucket per channel, 100 per second, burst of 1, applied right before the provider call. A burst larger than 1 would let one closed second hold more than 100 sends. A 429 from the provider pauses that whole channel for `Retry-After` and does not use up an attempt. A message that has been getting 429s for over an hour is failed, so one message the provider keeps refusing cannot pause its channel forever.

### Retries

`5s * 2^n`, capped at 5 minutes, half of it random ("equal jitter") so retries do not arrive as a herd. 8 attempts, which is roughly 10 minutes of provider outage. 4xx (except 408 and 429) is permanent and fails at once. 5xx, 408, network errors and timeouts are retried. After the last attempt the row is `failed` with `last_error`, and every try is in `notification_attempts`. That table plus `status = 'failed'` is the dead-letter store; I did not add a second one.

### Idempotency

Optional `Idempotency-Key` header. The key is inserted into a table inside the same transaction as the notification; the unique index makes concurrent requests with one key wait for each other, so exactly one creates. Same key and same body returns the original response with `Idempotent-Replayed: true`. Same key with another body is a 422. Replays return the response as it was when created, not the current status.

### Status names

`queued -> sending -> sent`, or `retrying -> sending ...` and `failed`, or `cancelled`. It is `sent`, not `delivered`, because the provider only says "accepted"; we do not know it reached a phone. The legal transitions are one table in `internal/domain`, checked in tests for every pair.

### Cancel vs claim

Cancel is one `UPDATE ... WHERE status IN ('queued','retrying')`. If a worker claimed the row first the update matches nothing and the caller gets a 409. One window remains by design: a message already handed to the provider cannot be pulled back.

### Limits I chose

The PDF gives none. SMS 160 characters and an E.164 number, push 256, email 10 000 and a plain address. Counted in characters, not bytes.

## Observability

Logs are JSON through `log/slog`. Each request gets an `X-Correlation-ID` (yours, or a generated one). It is stored on the notification and sent to the provider, so one id follows a message from the API call to the worker log line to the provider request.

`/metrics` has `notification_queue_depth{channel,status}` (read from Postgres at scrape time), `notifications_processed_total{channel,result}` (sent, retry, failed, dropped), `provider_request_duration_seconds`, and request counters and latency. Success rate is `rate(...{result="sent"}) / rate(...)` in PromQL.

## Measurements

1000 SMS in one batch call took between 0.1 and 0.2 s to accept. With a healthy mock provider all 1000 reached `sent` in 10.5 s, one provider call each, which is the channel limit (100 per second) doing its job. Against a mock that failed 20% of requests with a 503, all 1000 also reached `sent`, in about 40 s, mostly the retry waits, with 1252 provider calls. Both on one machine with a local Postgres, no Docker.

To reproduce the healthy-provider number against a running `docker compose up --build`: `scripts/bench.sh` (needs `curl`, `jq`, `bc`). It prints the accept time and the time until all 1000 are `sent`; the channel limit means it cannot be under 10 s. `scripts/smoke.sh` runs the curl examples above and checks the answers. CI runs both.

## Crash-safety evidence

Workers were killed with SIGKILL mid-send in 10 runs of 2000 messages against a real Postgres: nothing was lost, and recovery added about 5% duplicate provider requests, because delivery is at least once. The notification id travels as `Idempotency-Key`, which removes the duplicates only when the provider honours it (the test shows this with a simulated provider; the case's webhook.site stand-in does not). Client-side retries with an `Idempotency-Key` created 500 rows for 1000 requests, and an 8 s run of `429`s reached the provider only 4 times and spent no attempts. Method, numbers and limits are in [docs/crash-safety.md](crash-safety.md); `make crash-proof` reproduces them. These runs used a local Postgres 16 and no Docker.

## Layout

```
cmd/server         the service (API + workers)
cmd/mockprovider   stand-in for webhook.site
internal/domain    types, validation, state transitions, backoff
internal/store     all SQL: create, claim, finish, reap, list
internal/worker    per-channel loops, rate limiter, result handling
internal/provider  the HTTP client for the provider
internal/api       handlers and openapi.yaml
internal/observ    logging, correlation id, metrics
internal/itest     integration tests against real Postgres
migrations         versioned .sql files, applied at startup
```
