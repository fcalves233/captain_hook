# Captain Hook

A multi-tenant outbound webhook delivery platform written in Go and backed by PostgreSQL. [SPEC.md](SPEC.md) is the full specification. This README covers milestone **M1**.

## What M1 does

- **Ingest and fan-out:** `POST /v1/events` validates the event and builds the [Standard Webhooks](https://www.standardwebhooks.com/) envelope. One transaction stores the event (idempotent on `Idempotency-Key`) and one `pending` delivery attempt per subscribed active endpoint.
- **Event view:** `GET /v1/events/{id}` returns the exact wire payload and the status of every attempt.
- **Delivery worker:** claims due attempts with `FOR UPDATE SKIP LOCKED` and sends them signed (`webhook-id`, `webhook-timestamp`, `webhook-signature`). It classifies the response as delivered, retry or dead letter, and schedules retries with full-jitter backoff that honours `Retry-After`. Every result write is fenced by a `lease_seq` token. Redirects are never followed.
- **Security basics:** tenant API keys (`ch_<prefix>_<secret>`, SHA-256 hashed, scoped, revocable). Endpoint signing secrets are encrypted at rest with AES-256-GCM under versioned master keys.
- **`hookctl`:** migrations and bootstrap of tenants, API keys and endpoints. Output is `key=value` lines.
- **Demo receiver:** counts deliveries per `webhook-id`, so duplicates show up.

Later milestones add fair claiming, the lease sweeper, the circuit breaker and DLQ replay (M2), then SSRF protection, secret rotation and `pkg/verify` (M3), metrics and the load harness (M4), and the dashboard (M5). See SPEC §11.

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

## hookctl

```text
hookctl migrate up | down | status
hookctl tenant create   --name NAME
hookctl apikey create   --tenant ID --name NAME [--scopes a,b]
hookctl endpoint create --tenant ID --url URL [--types a,b] [--description D] [--rps 25] [--concurrency 8]
hookctl seed            --receiver-url URL [--name demo]
```

Configuration comes from `CAPTAINHOOK_*` environment variables. `CAPTAINHOOK_DATABASE_URL` is always required. `CAPTAINHOOK_KEYS` / `CAPTAINHOOK_ACTIVE_KEY` are required for `endpoint create` and `seed`, and `CAPTAINHOOK_ALLOW_HTTP=true` permits `http://` endpoint URLs.

## Tests

```sh
make test          # unit + integration (testcontainers starts postgres:18 per package)
make test-unit     # unit only (CAPTAINHOOK_SKIP_INTEGRATION=1)
make test-docker   # go vet + go test -race inside golang:1.26 (for hosts without cgo)
make lint          # golangci-lint v2
```

`test/e2e` runs the whole path in one process: API → Postgres → worker → receiver, with signature verification. CI (GitHub Actions) runs lint, `go vet` and `go test -race` including the integration tests.
