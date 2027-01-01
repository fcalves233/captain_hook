# Captain Hook

A multi-tenant outbound webhook delivery platform written in Go and backed by PostgreSQL. [SPEC.md](SPEC.md) is the full specification. This README covers milestones **M1** and **M2**.

## What it does

- **Ingest and fan-out:** `POST /v1/events` validates the event and builds the [Standard Webhooks](https://www.standardwebhooks.com/) envelope. One transaction stores the event (idempotent on `Idempotency-Key`) and one `pending` delivery attempt per subscribed active endpoint.
- **Event view:** `GET /v1/events/{id}` returns the exact wire payload and the status of every attempt.
- **Fair claiming:** the worker picks *endpoints* first, round-robin across tenants, then claims at most each endpoint's free concurrency with `FOR UPDATE SKIP LOCKED`. One slow or backlogged endpoint can't block the others. New events wake the workers through `LISTEN/NOTIFY`, with a 1s poll as a fallback.
- **Delivery worker:** sends claimed attempts signed (`webhook-id`, `webhook-timestamp`, `webhook-signature`). It classifies the response as delivered, retry or dead letter, and schedules retries with full-jitter backoff that honours `Retry-After`. Every result write is fenced by a `lease_seq` token. Redirects are never followed.
- **Limits per endpoint:** `rate_limit_rps` is split across the live workers, `max_concurrency` (1–64) is enforced in SQL and in each process, and a `429` halves the local rate for a while.
- **Recovery:** crashed workers' attempts are re-queued, failing endpoints are isolated by a circuit breaker, and dead letters can be replayed. See [Recovery](#recovery).
- **Security basics:** tenant API keys (`ch_<prefix>_<secret>`, SHA-256 hashed, scoped, revocable). Endpoint signing secrets are encrypted at rest with AES-256-GCM under versioned master keys.
- **`hookctl`:** migrations, bootstrap of tenants, API keys and endpoints, and dead-letter replay. Output is `key=value` lines.
- **Demo receiver:** counts deliveries per `webhook-id`, so duplicates show up.

Later milestones add SSRF protection, secret rotation and `pkg/verify` (M3), metrics and the load harness (M4), and the dashboard (M5). See SPEC §11.

## Prerequisites

- Go 1.26+
- Docker with Compose (integration tests use testcontainers)
- GNU Make
- curl, for the quickstart

## Quickstart

```sh
make up                      # postgres, one-shot migrate, api, 2 workers, receiver
for i in $(seq 1 60); do curl -sf http://localhost:8080/readyz && break; sleep 1; done
make seed | tee seed.txt     # demo tenant, API key, endpoint -> receiver; key=value lines
KEY=$(grep '^api_key=' seed.txt | cut -d= -f2-)

curl -sS -i -X POST http://localhost:8080/v1/events \
  -H "Authorization: Bearer $KEY" -H "Idempotency-Key: demo-1" \
  -d '{"type":"invoice.paid","data":{"amount":42}}'
# HTTP/1.1 202 Accepted
# {"id":"<uuid>","attempts":1}

curl -sS http://localhost:9000/stats
# {"total":1,"unique":1,"duplicates":0}

curl -sS -H "Authorization: Bearer $KEY" http://localhost:8080/v1/events/<uuid>
# ... "attempts":[{"status":"delivered","last_http_status":200, ...}]

make down                    # stops everything and drops the volume
```

Repeat the same POST (same key, same body) and you get `200` with the same id; nothing is delivered twice. Reusing the key with a different body gives `409 idempotency_key_reused`.

Compose publishes Postgres on host port **55432**, the API on **8080** and the receiver on **9000**. The master key in `deploy/docker-compose.yml` is for local development only.

### Ingest request

```json
{"type":"invoice.paid","timestamp":"2026-12-07T10:15:00Z","data":{"amount":42}}
```

`type` (1–128 chars of `[a-zA-Z0-9._-]`) and `data` (a JSON object, kept byte for byte) are required. `timestamp` is optional RFC 3339 and defaults to now. Unknown fields are rejected.

## Recovery

- **Lease sweeper.** A claimed attempt holds a 30s lease. If its worker crashes, any worker's sweep puts the attempt back in the queue, or dead-letters it when its retries are exhausted. Delivery is at-least-once: a request that was on the wire when the worker died is sent again with the same `webhook-id`.
- **Circuit breaker.** After 10 consecutive failures an endpoint is left alone for 30s, then probed with a single request. Each failed probe doubles the pause, up to an hour, and a success closes the breaker. Waiting uses up no retries. A `429` slows the rate down but doesn't count as a failure.
- **Auto-disable.** An endpoint that has failed continuously for 5 days is disabled and its queue is dead-lettered.
- **Graceful shutdown.** On `SIGTERM` a worker finishes the requests on the wire and hands back what it hasn't sent, without counting an attempt. It exits within 26s with the default settings, so give it at least 30s before a hard kill.
- **Replay and enable.** Both are available in `hookctl` and the API, and a replay restarts the attempt with a full set of retries:

  | Route | Body (optional) | Key scope |
  |---|---|---|
  | `POST /v1/attempts/{id}/replay` | | `attempts:replay` |
  | `POST /v1/endpoints/{id}/replay` | `{"since":"<RFC 3339>"}` | `attempts:replay` |
  | `POST /v1/endpoints/{id}/enable` | `{"replay":true}` | `endpoints:manage`, and `attempts:replay` as well with `"replay":true` |

  An auto-disabled endpoint must be enabled first: replaying on it gives `409 endpoint_disabled`.

## hookctl

```text
hookctl migrate up | down | status
hookctl tenant create   --name NAME
hookctl apikey create   --tenant ID --name NAME [--scopes a,b]
hookctl endpoint create --tenant ID --url URL [--types a,b] [--description D] [--rps 25] [--concurrency 8]
hookctl endpoint enable --tenant ID --endpoint ID [--replay]
hookctl endpoint replay --tenant ID --endpoint ID [--since RFC3339]
hookctl attempt replay  --tenant ID --attempt ID
hookctl seed            --receiver-url URL [--name demo]
```

Configuration comes from `CAPTAINHOOK_*` environment variables. `CAPTAINHOOK_DATABASE_URL` is always required. `CAPTAINHOOK_KEYS` / `CAPTAINHOOK_ACTIVE_KEY` are required for `endpoint create` and `seed`, and `CAPTAINHOOK_ALLOW_HTTP=true` permits `http://` endpoint URLs.

## Worker settings

All are environment variables with the `CAPTAINHOOK_` prefix. These control recovery; the defaults suit most setups:

| Variable | Default | Meaning |
|---|---|---|
| `SWEEP_INTERVAL` | `15s` | How often each worker looks for expired leases |
| `HEARTBEAT_INTERVAL` | `10s` | How often a worker reports that it is alive. Must be under 15s |
| `BREAKER_THRESHOLD` | `10` | Consecutive failures that open an endpoint's breaker |
| `AUTO_DISABLE_AFTER` | `120h` | How long an endpoint may fail before it is disabled |

A worker refuses to start unless `2 × RECORD_TIMEOUT + MAX_QUEUE_WAIT + REQUEST_TIMEOUT < LEASE_TTL` (25s < 30s by default). Otherwise a lease could expire while its request is still running.

Each process uses a pool of 4 Postgres connections, or one per CPU if that is more. To change it, add `pool_max_conns` to the connection string, for example `?pool_max_conns=16`. The worker's listener and the API's notifier use one more connection each.

## Tests

```sh
make test          # unit + integration (testcontainers starts postgres:18 per package)
make test-unit     # unit only (CAPTAINHOOK_SKIP_INTEGRATION=1)
make test-docker   # go vet + go test -race inside golang:1.26 (for hosts without cgo)
make lint          # golangci-lint v2
make smoke         # build the image, run the compose stack end to end, tear it down
```

`test/e2e` runs the whole path in one process: API → Postgres → worker → receiver, with signature verification. `test/chaos` kills a real worker process mid-run and checks that every event still arrives. `make smoke` uses its own compose project, so it never deletes the data of a `make up` stack, but it needs the same ports: run `make down` first. CI (GitHub Actions) runs lint, `go vet`, `go test -race` including the integration tests, and the smoke test.
