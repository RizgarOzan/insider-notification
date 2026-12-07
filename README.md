# Notification service

[![ci](https://github.com/RizgarOzan/insider-notification/actions/workflows/ci.yml/badge.svg)](https://github.com/RizgarOzan/insider-notification/actions/workflows/ci.yml)
[![e2e](https://github.com/RizgarOzan/insider-notification/actions/workflows/e2e.yml/badge.svg)](https://github.com/RizgarOzan/insider-notification/actions/workflows/e2e.yml)
![Go](https://img.shields.io/badge/Go-service-00ADD8) ![License: MIT](https://img.shields.io/badge/license-MIT-green)


A small Go service that accepts SMS, email and push notifications over HTTP, queues them in Postgres and delivers them through an external provider with retries, per-channel rate limiting and priorities.

I built it as the take-home case for the Insider One Golang role. The brief asks for something that survives a flash sale, so most of the design is about what happens when things go wrong: a worker dies mid-send, the provider has a bad minute, a client retries a request.

## At a glance

- **Delivery:** at least once, with `5s * 2^n` backoff plus jitter, 8 attempts, and 4xx treated as permanent.
- **Throughput control:** one token bucket per channel at 100 per second; a provider 429 pauses that channel for `Retry-After`.
- **Crash safety:** `SELECT ... FOR UPDATE SKIP LOCKED` claims with a 30 second lease; a reaper returns rows from dead workers.
- **Idempotency:** optional `Idempotency-Key`, same key and same body replays the original response.
- **Measured:** 1000 SMS in one batch were all `sent` in 10.5 s against a healthy mock provider, and all 1000 were still `sent` in about 40 s against a mock failing 20% of requests ([Measurements](docs/DETAILS.md#measurements)).
- **Checked on every push:** CI runs the tests, `docker compose up`, the curl smoke script and the benchmark.
- **Known limits are written down:** see [Known limits](#known-limits).

## Run it

```
docker compose up --build
```

That starts Postgres, a mock provider (it answers `202` with a `messageId`, like the webhook.site setup in the case) and the service on `http://localhost:8080`. Migrations run on startup. Swagger UI is at `/docs`, the raw spec at `/openapi.yaml`.

To send through your own webhook.site URL instead:

```
PROVIDER_URL=https://webhook.site/<your-id> docker compose up --build
```

To watch retries happen, make the mock flaky: `MOCK_FAIL_RATE=0.3 docker compose up --build`.

Tests (they need a Postgres; `make test` starts one in docker):

```
make test
# or, with your own database:
TEST_DATABASE_URL=postgres://user:pass@localhost:5432/notif_test go test -race ./...
```

## Known limits

- At least once, not exactly once. If the provider accepts a message but the response is lost, the retry sends it again. The notification id goes out as `Idempotency-Key` so a provider that supports it can drop the duplicate.
- One process. The 100 per second limit is in memory. Two replicas would allow 200. Running more than one needs a shared limiter (Redis or a token table). The claim query itself is safe with many workers; the tests run two competing pools.
- Assumptions where the brief is silent. No authentication or per-customer scoping (the brief has no users); all clients see all notifications. Idempotency is opt-in through the `Idempotency-Key` header, not derived from the body, because two identical bodies can be two legitimate messages. The 100 per second limit is per channel and per process (see above). `go test ./...` without a database skips the integration tests; use `make test`.
- The lease is not renewed. It is 30 seconds and a provider call times out after 10, so a send fits with room. If writing the result stalls past the lease, the reaper hands the row to another worker and the message can go out twice.
- No way to re-send a failed message. `failed` is final. The client has to create a new notification.
- No queue latency metric. Queue depth is exported; the time from "due" to "sent" is not.
- Polling, every 200 ms when idle. `LISTEN/NOTIFY` would cut idle latency; I did not need it.
- Tracing, WebSocket and templates are not built. Polling `GET /notifications/{id}` is the status view.
- The Swagger page loads its JavaScript from a CDN, so `/docs` needs internet; `/openapi.yaml` does not.
- `docker compose` could not be run on the machine this was written on (no Docker there). The CI workflow runs `docker compose up --build`, the curl examples, `make test` and the benchmark on every push, so that flow is checked there.

## More

Architecture, design notes, full measurements and everything else: **[docs/DETAILS.md](docs/DETAILS.md)**.
