# Crash-safe delivery: measured, not claimed

These numbers come from `internal/itest/crash_test.go`. The tests are skipped unless `CRASH_PROOF=1`, so normal `go test ./...` and CI are unchanged. Raw output of the run below is in [`crash-proof-results.jsonl`](crash-proof-results.jsonl), one JSON object per run.

```
make crash-proof            # needs a Postgres (TEST_DB), same as `make test`
# or, with your own database:
CRASH_PROOF=1 REQUIRE_DB=1 TEST_DATABASE_URL=postgres://... go test ./internal/itest -run TestCrashProof -v -timeout 20m
```

## How the kill test works

- Workers run as **separate OS processes** (the test binary re-executes itself). Each uses the real `worker.Pool`, the real `store` and the real HTTP provider client, against a real Postgres. There is no mocked layer below the HTTP boundary.
- 2000 SMS are queued through the real batch API. Two worker processes run with a 2 s lease. Every 0.4 to 0.9 s the test sends **SIGKILL** to a random worker (no shutdown hook runs) and starts a replacement, up to 10 times.
- The provider is an in-process HTTP server. It answers 202 after a 30 to 90 ms delay, so sends are genuinely in flight when a kill lands, and counts every request per `Idempotency-Key` (the notification id the service already sends).
- "Lost" means: a row that never reached a terminal status, or a row marked `sent` that the provider never received. Both are checked against the database and the provider's own counts.

## Results

Environment: Postgres 16.16 (a locally started binary, no Docker), Go 1.27, 8 cores, 16 GB, one machine. Trials are independent runs of 2000 messages. The kill loop stops once nothing is left in flight, so some runs had fewer than 10 kills.

| Run | Kills (per trial) | Sent | Failed | Not terminal | Sent but never received by provider | Duplicate provider requests | Extra deliveries seen by recipient |
|---|---|---|---|---|---|---|---|
| Control, no kills (1 trial) | 0 | 2000 | 0 | 0 | 0 | 0 | 0 |
| SIGKILL, provider does not dedupe (5 trials) | 8, 8, 9, 10, 10 | 2000 in all 5 | 0 | 0 | 0 | 96 to 113 (4.8% to 5.7%) | 96 to 113 |
| SIGKILL, provider honours `Idempotency-Key` (5 trials, **simulated** provider) | 7, 7, 7, 10, 10 | 2000 in all 5 | 0 | 0 | 0 | 78 to 115 | **0** |

What this shows:

- **No message was lost** in 10 killed runs (20,000 messages): every row ended `sent`, and the provider had received every one of them.
- **Duplicates are real.** When a worker dies after the provider accepted a message but before the result was written, the lease expires and the message is sent again. That is the at-least-once behaviour the README already states. Here it cost about 5% extra provider requests with roughly 8 to 10 kills in 5 to 8 seconds, which is a far harsher crash rate than production would see.
- The `Idempotency-Key` header (the notification id) is what turns those duplicates into no-ops, **but only if the provider honours it**. The third row uses a provider I wrote to honour the header, so it demonstrates the mechanism, not any real provider's behaviour. The webhook.site stand-in from the case does not dedupe.
- Time to drain 2000 messages: 5.1 to 7.9 s in the kill runs, against 3.2 s in the control. Recovery waits on the 2 s lease plus the 200 ms reaper tick.
- Rows with more than one attempt (recovered after a lease expired) were 80 to 100 per trial. No message needed more than the 8 attempts allowed.

## Service-level idempotency (client retries)

500 orders, each `POST`ed twice concurrently to simulate a client retrying after a lost response.

| `Idempotency-Key` | Create requests | Rows created | Responses marked `Idempotent-Replayed` |
|---|---|---|---|
| on (`order-<n>`) | 1000 | **500** | 500 |
| off | 1000 | 1000 | 0 |

So the key removes client-retry duplicates completely; without it the service cannot tell a retry from a second legitimate message, by design.

## Lease and recovery

Defaults: 30 s lease, reaper every 5 s, 8 attempts. The test shortens the lease to 2 s and the reap interval to 200 ms so a run takes seconds. A killed worker's rows stay `sending` until the lease runs out; the reaper then moves them to `retrying` (or `failed` if attempts are used up), and a late result from the old worker is dropped because its `lease_token` no longer matches (covered by `TestLeaseRecoveryAndStaleResult`). The lease is not renewed, so a write that stalls longer than the lease can still cause a duplicate (see Known limits in the README).

## 429 backpressure

1000 SMS at the 100/s channel limit. For 8 seconds in the middle of the run the provider answered every request with `429` and `Retry-After: 2`.

| Measure | Result |
|---|---|
| Requests answered 429 during the 8 s window | 4 (1 in the first second) |
| Highest `attempts` on any row | 1 (a 429 does not use up an attempt) |
| Sent / failed / not terminal | 1000 / 0 / 0 |
| Time until all 1000 sent | 18.1 s (10 s of sending at the limit plus the 8 s window) |

The first 429 pauses the whole channel for `Retry-After`; rows that were waiting for their turn are released instead of being sent into the pause. Only 4 requests reached the provider during an 8-second outage, and nothing was lost or failed. One run, one machine.

## Not measured

- Real Docker or compose (not available here), a real provider, or multi-host Postgres failover.
- Crash of Postgres itself. The tests kill workers, not the database.
- Throughput at higher rates than 100 per second per channel.
