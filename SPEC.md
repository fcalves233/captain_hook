# Captain Hook — Specification

> A multi-tenant outbound webhook delivery platform, written in Go, backed by PostgreSQL.

## 1. Overview

SaaS and transactional platforms notify their customers' systems through webhooks. Getting that right is harder than it looks. Endpoints are slow, flaky, misconfigured, or hostile. Retries can pile up into stampedes. A single bad customer can starve everyone else. Every dropped or duplicated event turns into a support ticket.

Captain Hook accepts events from a producer, fans them out to every subscribed customer endpoint, and delivers them with retries, isolation and auditability.

### What the project demonstrates
- **Durable fan-out:** an event and all of its delivery attempts are written in one transaction, so an accepted event is never lost.
- **Fair, isolated delivery:** the claimer picks *endpoints* first, round-robin across tenants, and then claims at most each endpoint's free concurrency **in SQL**. A slow, backlogged or broken endpoint can't block the queue, and a tenant with many endpoints can't starve a tenant with one.
- **Correct under failure:** `FOR UPDATE SKIP LOCKED` claiming, leases with fencing tokens, crash recovery, graceful shutdown that hands back unstarted work, a circuit breaker, and a dead-letter queue (DLQ) with replay.
- **Outbound security:** SSRF protection checked when the request dials (survives DNS rebinding), [Standard Webhooks](https://www.standardwebhooks.com/) signatures with zero-downtime secret rotation, and signing secrets encrypted at rest.
- **Evidence:** a load and failure-injection harness that publishes latency percentiles, retry amplification, duplicate rate, and a noisy-neighbour isolation result.

### Delivery guarantees (state them plainly)
- **At-least-once.** A worker crash between "receiver got the request" and "result written" causes a redelivery. Receivers deduplicate on the `webhook-id` header, which stays the same across retries.
- **No ordering guarantee** between events, even for the same endpoint. Events carry a `timestamp`, and receivers that need ordering should compare it or fetch the latest state.
- **Bounded retry window.** The 15 attempts cover roughly a day of continuous failure (§5.5). Time with the circuit breaker open uses no attempts, so the wall-clock window can stretch, but never past the auto-disable window [5 days]. Auto-disable moves every outstanding attempt for that endpoint to the dead-letter queue, where it can be replayed once the endpoint is re-enabled (§3).

### Non-goals
Exactly-once delivery, per-endpoint FIFO ordering, inbound webhooks, payload transformation, multi-region replication.

---

## 2. Architecture & Repository Layout

```text
captain_hook/       # module github.com/fcalves233/captain_hook
├── cmd/
│   ├── api/        # JSON API + web dashboard (one binary)
│   ├── worker/     # claimer, dispatcher, sweeper, heartbeat, retention + purge job
│   ├── hookctl/    # admin CLI: migrate, create tenant / API key / endpoint, replay
│   ├── receiver/   # demo receiver: verifies signatures, injects failures, counts duplicates
│   └── loadtest/   # load + failure-injection harness
├── internal/
│   ├── config/     # env-based config + invariant validation (§5.4)
│   ├── store/      # pgxpool setup, hand-written SQL, transactions
│   ├── ingest/     # validate → persist event → fan out attempts
│   ├── disp/       # claim loop, per-endpoint limiters, delivery, result recording
│   ├── breaker/    # circuit-breaker policy
│   ├── ssrf/       # URL validation + dial-time IP policy
│   ├── sign/       # Standard Webhooks signing
│   ├── secrets/    # AES-256-GCM envelope encryption with key versions
│   ├── auth/       # API keys, dashboard sessions, CSRF
│   ├── api/        # JSON handlers (net/http ServeMux patterns, no router dependency)
│   ├── web/        # dashboard handlers, html/template, htmx (embedded)
│   └── metrics/    # Prometheus collectors
├── pkg/
│   └── verify/     # public receiver-side signature verification library
├── migrations/     # SQL migrations (embedded; applied only by `hookctl migrate`, never on startup)
└── deploy/         # docker-compose, Prometheus config, Grafana dashboard JSON
```

### Runtime flow
```text
 producer ──POST /v1/events──▶ API ──tx: INSERT event + N attempts──▶ Postgres
                                 └── after COMMIT: coalesced NOTIFY ──────────▶ │
                                                                               │
              ┌──────────── LISTEN wake-up / poll tick ◀──────────────────────┘
              ▼
           Worker: fair claim (endpoints round-robin by tenant, per-endpoint budget,
                   SKIP LOCKED) ─▶ in_flight + lease (lease_seq fencing token)
              │
              ├─ per-endpoint semaphore + token bucket (rate split across live workers;
              │  bounded wait, else release)
              ├─ signed POST through SSRF-guarded transport
              └─ tx: fenced attempt update + delivery_log + breaker update
                         │
                         ├─▶ delivered
                         ├─▶ retrying (jittered next_attempt_at, honours Retry-After)
                         └─▶ dead_letter ──(replay via API / CLI / dashboard)──▶ pending
```

1. **Ingestion:** authenticate the API key, validate, build the Standard Webhooks envelope, insert the event (idempotent on `Idempotency-Key`), and insert one `pending` attempt per matching active endpoint, all in one transaction. After it commits, the API's notifier wakes the workers (§5.1).
2. **Claiming:** woken by `LISTEN` or by a fallback tick, a worker finds the endpoints that have due work and can accept more. It interleaves them round-robin by tenant and claims at most each endpoint's free concurrency, so claimed work can start almost immediately (§5.2).
3. **Dispatch:** each claimed attempt runs in its own goroutine. It waits a bounded time for the endpoint's semaphore and token bucket, then sends the signed request.
4. **Recording:** the attempt update (fenced by `lease_seq`), the log row and the circuit-breaker update are written in one transaction.
5. **Background jobs:** the lease sweeper recovers attempts stranded by crashed workers, the heartbeat keeps the worker registry current (it is used to split rate limits), the retention job deletes old logs and events and purges deleted endpoints, and the queue-depth gauge refreshes metrics.

---

## 3. Domain Model & Delivery State Machine

### Entities
- **Tenant:** the isolation boundary. Every query is scoped by `tenant_id`.
- **API key:** belongs to a tenant. Stored as a public `prefix` plus the SHA-256 of the secret part. Has scopes and can be revoked.
- **Endpoint:** a customer URL owned by a tenant. It has an encrypted signing secret (plus an optional previous secret during rotation), event-type subscriptions (an empty array means all types), `rate_limit_rps`, `max_concurrency`, `is_active`, and circuit-breaker state (`consecutive_failures`, `failing_since`, `disabled_until`, `breaker_trips`, `auto_disabled_at`, `disabled_reason`). Deleting an endpoint is a soft delete (`deleted_at`). A background job purges it later (§5.10).
- **Event:** immutable. Stores `payload_raw`, the exact envelope bytes that go on the wire, **once**. Attempts reference it and never copy it. Keeping the raw bytes means signatures can't break because of JSONB key reordering or whitespace normalisation.
- **Delivery attempt:** one row per `(event, endpoint)` pair (unique), holding the state-machine status, retry bookkeeping and the lease (`locked_by`, `locked_until`, and `lease_seq`, a fencing token that only ever increases).
- **Worker:** one row per live worker process (`id` = hostname + random suffix, new on every start), refreshed by a heartbeat. Used to split per-endpoint rate limits across workers (§5.10).
- **Delivery log:** append-only. One row per HTTP execution: request headers (secrets removed), response status, a 4 KB body snippet, duration and error.

### Wire format (Standard Webhooks)
Body (built at ingest; `data` is the producer's JSON, kept byte-for-byte):
```json
{"type":"invoice.paid","timestamp":"2026-12-07T10:15:00Z","data":{ ... }}
```
Headers:
```text
content-type:       application/json
webhook-id:         <event id>            # same across retries and endpoints → dedupe key
webhook-timestamp:  <unix seconds at send time>
webhook-signature:  v1,<base64 sig> [v1,<base64 sig of previous secret>]
user-agent:         CaptainHook/1.0
```

### State machine
States: `pending`, `in_flight`, `delivered`, `retrying`, `dead_letter`.

| From | To | Trigger |
|---|---|---|
| `pending` / `retrying` | `in_flight` | Claimed: due (`next_attempt_at <= NOW()`), endpoint active, breaker allows it, endpoint has budget left. Sets the lease, `attempt_count += 1`, `lease_seq += 1`. |
| `in_flight` | `delivered` | HTTP 2xx. |
| `in_flight` | `retrying` | Retryable failure and `attempt_count < max_attempts`. Retryable means 408, 425, 429, 5xx, a temporary redirect (302, 303, 307; redirects are never followed), a network/TLS error or a timeout. `next_attempt_at` = full-jitter backoff, at least `Retry-After`. |
| `in_flight` | `dead_letter` | Any status that is neither 2xx nor retryable: non-retryable 4xx (400, 401, 403, 404, 410, 422, …), a permanent redirect (301, 308, recorded as "endpoint URL moved permanently to `<Location>`"), any other 3xx (300, 304, …) **or** retries exhausted. |
| `in_flight` | `pending` / `retrying` | **Released** without sending (queue wait exceeded or shutdown): `attempt_count -= 1`, back to the status it had before the claim. `lease_seq` is **not** decremented. |
| `in_flight` | `retrying` / `dead_letter` | **Swept**: lease expired (worker crashed or hung). Goes to `dead_letter` if retries are exhausted, otherwise `retrying` and due immediately. |
| `pending` / `retrying` | `dead_letter` | **Endpoint auto-disabled** (see below): every outstanding attempt for the endpoint, with `last_error = 'endpoint auto-disabled'`. |
| `dead_letter` | `pending` | **Replay** (single or bulk): `attempt_count = 0`, `next_attempt_at = NOW()`, error and lease fields cleared. |

Every transition out of `in_flight` made by a worker is **fenced**. The `UPDATE` matches only `status = 'in_flight' AND lease_seq = $claimedSeq`. `lease_seq` goes up on every claim and never goes down, so it identifies exactly one claim. A worker whose lease was swept and re-claimed elsewhere (or by itself) therefore can't overwrite the newer state; it logs a `lease_lost` warning instead. `locked_by` is kept for diagnostics only.

### Circuit breaker
Per endpoint, defaults in brackets:
- Every failed execution does `consecutive_failures += 1` and sets `failing_since` if it was empty. A success resets all breaker fields, written **only when there is something to reset**, so a healthy endpoint's row is never updated on the hot path.
- **429 is backpressure, not failure.** It doesn't touch the breaker at all. Instead it halves that endpoint's local token-bucket rate (§5.3) and the attempt is retried no earlier than `Retry-After`. Failures that aren't the endpoint's fault, and results whose lease was lost, don't touch it either (§5.6).
- **Open:** once `consecutive_failures >= threshold` [10] *and the breaker is not already open*, set `disabled_until = NOW() + min(1h, 30s · 2^breaker_trips)` and `breaker_trips += 1`. The backoff grows per **trip**, not per failure. Requests that were already in flight when it tripped (up to `max_concurrency` of them) still count as failures but don't extend the open period. They all finish within the lease timing sum of §5.4 (25s), which is shorter than the first 30s open period. No attempts are claimed while it is open, so **no retry budget is used**.
- **Half-open:** after `disabled_until` passes, the claim budget for that endpoint is **1** (a single probe). If the probe fails, the breaker re-opens with the next trip's longer period. If it succeeds, the breaker closes and `breaker_trips` resets.
- **Auto-disable:** if `failing_since` is older than the auto-disable window [5 days] *and* `consecutive_failures >= threshold` (so a low-traffic endpoint isn't disabled after two failures a week apart), set `is_active = false`, `auto_disabled_at` and `disabled_reason`, and **dead-letter the outstanding (`pending`/`retrying`) attempts** for the endpoint: the first 5,000 in the same transaction, the rest and any stragglers by the sweeper (§5.8). This bounds the retry window and lets retention reclaim the events. The dashboard shows the state. A tenant re-enables the endpoint through the API or dashboard and can choose to bulk-replay the dead letters at the same time.
- **Manual pause** (`PATCH is_active=false`) is different. It's the tenant's explicit choice, so queued attempts stay queued and resume on re-enable. Events with attempts still queued are skipped by retention.

---

## 4. PostgreSQL Schema

PostgreSQL 18+, for its native `uuidv7()`. IDs are UUIDv7, which are time-ordered and so keep B-tree inserts local. Events and endpoints get their IDs from the application, which needs them before the insert: an event's ID goes into the `webhook-id` header, and an endpoint's ID is the AAD of its encrypted signing secret (§6.3). Fan-out rows and all other inserts use the column default.

```sql
CREATE TABLE tenants (
    id          UUID PRIMARY KEY DEFAULT uuidv7(),
    name        TEXT NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE api_keys (
    id            UUID PRIMARY KEY DEFAULT uuidv7(),
    tenant_id     UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    name          TEXT NOT NULL,
    prefix        TEXT NOT NULL UNIQUE,          -- public lookup part, e.g. "ch_7f3a9c1e"
    key_hash      BYTEA NOT NULL,                -- SHA-256 of the secret part
    -- 'dashboard' (UI login) is never a default; it must be granted explicitly
    scopes        TEXT[] NOT NULL DEFAULT '{events:write,endpoints:manage,attempts:read,attempts:replay}',
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_used_at  TIMESTAMPTZ,
    revoked_at    TIMESTAMPTZ
);

CREATE TABLE endpoints (
    id                       UUID PRIMARY KEY DEFAULT uuidv7(),
    tenant_id                UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    url                      TEXT NOT NULL,
    description              TEXT NOT NULL DEFAULT '',
    subscribed_event_types   TEXT[] NOT NULL DEFAULT '{}',   -- empty = all
    -- signing secrets (AES-256-GCM, nonce || ciphertext, AAD = endpoint id)
    secret_enc               BYTEA NOT NULL,
    secret_key_version       INT NOT NULL,
    prev_secret_enc          BYTEA,
    prev_secret_key_version  INT,
    prev_secret_expires_at   TIMESTAMPTZ,
    -- limits
    rate_limit_rps           INT NOT NULL DEFAULT 25 CHECK (rate_limit_rps > 0),
    max_concurrency          INT NOT NULL DEFAULT 8  CHECK (max_concurrency > 0),
    -- lifecycle & circuit breaker
    is_active                BOOLEAN NOT NULL DEFAULT TRUE,
    consecutive_failures     INT NOT NULL DEFAULT 0,
    failing_since            TIMESTAMPTZ,
    disabled_until           TIMESTAMPTZ,
    breaker_trips            INT NOT NULL DEFAULT 0,        -- drives open-period backoff
    auto_disabled_at         TIMESTAMPTZ,                   -- set by auto-disable only (not manual pause)
    disabled_reason          TEXT,
    deleted_at               TIMESTAMPTZ,                   -- soft delete; purged by background job
    created_at               TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at               TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_deleted_inactive CHECK (deleted_at IS NULL OR NOT is_active)
);

CREATE INDEX idx_endpoints_tenant_active ON endpoints (tenant_id, is_active) WHERE deleted_at IS NULL;

CREATE TABLE events (
    id               UUID PRIMARY KEY DEFAULT uuidv7(),
    tenant_id        UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    idempotency_key  TEXT,                         -- optional; NULLs never conflict
    request_hash     BYTEA NOT NULL,               -- SHA-256 of the producer's request body
    event_type       TEXT NOT NULL,
    payload_raw      BYTEA NOT NULL CHECK (octet_length(payload_raw) <= 262144),
    occurred_at      TIMESTAMPTZ NOT NULL,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_events_idempotency UNIQUE (tenant_id, idempotency_key)
);

CREATE INDEX idx_events_tenant_created ON events (tenant_id, created_at DESC);

CREATE TABLE delivery_attempts (
    id                UUID PRIMARY KEY DEFAULT uuidv7(),
    tenant_id         UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    event_id          UUID NOT NULL REFERENCES events(id) ON DELETE CASCADE,
    endpoint_id       UUID NOT NULL REFERENCES endpoints(id) ON DELETE CASCADE,
    status            TEXT NOT NULL DEFAULT 'pending',
    attempt_count     INT NOT NULL DEFAULT 0,
    max_attempts      INT NOT NULL DEFAULT 15,
    next_attempt_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    locked_by         TEXT,                         -- diagnostics only
    locked_until      TIMESTAMPTZ,
    lease_seq         BIGINT NOT NULL DEFAULT 0,    -- fencing token: +1 per claim, never decremented
    last_http_status  INT,
    last_error        TEXT,
    delivered_at      TIMESTAMPTZ,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_attempt_event_endpoint UNIQUE (event_id, endpoint_id),
    CONSTRAINT chk_attempt_status CHECK (
        status IN ('pending', 'in_flight', 'delivered', 'retrying', 'dead_letter'))
);

-- Claim hot path: the skip-scan finds each endpoint's oldest queued row, and the
-- per-endpoint LATERAL claims in order (§5.2).
CREATE INDEX idx_attempts_endpoint_due ON delivery_attempts (endpoint_id, next_attempt_at, id)
    WHERE status IN ('pending', 'retrying');
-- Sweeper.
CREATE INDEX idx_attempts_stale_lease ON delivery_attempts (locked_until)
    WHERE status = 'in_flight';
-- DLQ views, bulk replay.
CREATE INDEX idx_attempts_endpoint_status ON delivery_attempts (endpoint_id, status);
-- Tenant listings in API/dashboard.
CREATE INDEX idx_attempts_tenant_created ON delivery_attempts (tenant_id, created_at DESC);

-- Each delivery updates the row 2–3 times and changes indexed columns, so HOT updates
-- are impossible. Vacuum this table far more aggressively than the default 20%.
ALTER TABLE delivery_attempts SET (
    autovacuum_vacuum_scale_factor  = 0.01,
    autovacuum_analyze_scale_factor = 0.02
);

CREATE TABLE workers (
    id            TEXT PRIMARY KEY,              -- hostname + random suffix, new per process start
    started_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    heartbeat_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE delivery_logs (
    id                  BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id           UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    attempt_id          UUID NOT NULL REFERENCES delivery_attempts(id) ON DELETE CASCADE,
    endpoint_id         UUID NOT NULL REFERENCES endpoints(id) ON DELETE CASCADE,
    attempt_number      INT NOT NULL,
    request_headers     JSONB NOT NULL,            -- signature header removed
    response_status     INT,
    response_body_snip  TEXT,                      -- first 4 KB, valid UTF-8 only
    duration_ms         INT NOT NULL,
    error_message       TEXT,
    lease_lost          BOOLEAN NOT NULL DEFAULT FALSE,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_delivery_logs_attempt ON delivery_logs (attempt_id, attempt_number);
CREATE INDEX idx_delivery_logs_created ON delivery_logs (created_at);   -- retention
```

### Notes
- `UNIQUE (event_id, endpoint_id)` makes fan-out idempotent: `INSERT … ON CONFLICT DO NOTHING`.
- The target URL is **not** copied onto the attempt. Retries go to the endpoint's *current* URL, so a customer who fixes a typo gets the pending retries.
- Attempts for a **manually paused** endpoint stay `pending`/`retrying` and resume when it is re-enabled. An **auto-disabled** endpoint's attempts are dead-lettered (§3).
- **Retention** (worker job, hourly, deletes in batches of 5,000): `delivery_logs` older than 30 days, and events older than 30 days whose attempts are all terminal (`delivered` / `dead_letter`). Attempts cascade with their event. A dead letter older than 30 days can therefore no longer be replayed, and the API docs say so. Idempotency keys become reusable once their event is deleted. Time-partitioning `delivery_logs` is a documented upgrade path, not v1.
- **`delivery_logs` contents:** `request_headers` is a JSON object of the headers sent, with lowercase names and without `webhook-signature`. `response_body_snip` and `error_message` are sanitised to valid UTF-8 with NUL bytes removed, because Postgres `TEXT` rejects `\x00`.
- **Bloat** is the main operational cost of using Postgres as a queue. `pg_stat_user_tables.n_dead_tup` for `delivery_attempts` is exported as a metric (§8), alongside the claim-duration histogram.

---

## 5. Worker Design

### 5.1 Ingestion (API side)
```sql
-- 1. Idempotent insert. If no row is returned, SELECT the existing event:
--    same request_hash → 200 with the existing event; different hash → 409 idempotency_key_reused.
INSERT INTO events (id, tenant_id, idempotency_key, request_hash, event_type, payload_raw, occurred_at)
VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
RETURNING id;

-- 2. Fan out to matching active endpoints (inactive includes soft-deleted).
INSERT INTO delivery_attempts (tenant_id, event_id, endpoint_id)
SELECT e.tenant_id, $1, e.id                          -- id from DEFAULT uuidv7()
FROM endpoints e
WHERE e.tenant_id = $2
  AND e.is_active
  AND (cardinality(e.subscribed_event_types) = 0 OR $3 = ANY (e.subscribed_event_types))
ON CONFLICT (event_id, endpoint_id) DO NOTHING;
```
**Request body** (`POST /v1/events`, optional `Idempotency-Key` header):
```json
{"type":"invoice.paid","timestamp":"2026-12-07T10:15:00Z","data":{ ... }}
```
- Only these three fields are allowed. An unknown field, or anything after the JSON object, is rejected with `400 invalid_request`, so a typo like `"timestmp"` can't be silently dropped.
- `timestamp` is optional, in RFC 3339 format. When it's missing, the server uses the current time. It is truncated to whole seconds and converted to UTC. Past and future values are accepted as given. The value becomes both `events.occurred_at` and the envelope's `timestamp`.
- `data` is copied into the envelope byte for byte.
- `request_hash` is the SHA-256 of the raw request bytes. A producer retrying with an `Idempotency-Key` must resend identical bytes; the same JSON with different whitespace or key order counts as a different body (`409`).

Validation: `type` is 1–128 chars from `[a-zA-Z0-9._-]`, `data` is a JSON object, the envelope is at most 256 KB, `Idempotency-Key` is at most 255 chars.

**Waking workers (outside the transaction).** NOTIFY is deliberately *not* part of the ingest transaction. Postgres takes a database-wide lock while committing any transaction that issued `NOTIFY`, which serialises every ingest commit under load. Instead:
1. After `COMMIT`, the handler does a non-blocking send on the process's notifier channel (capacity 1, so signals coalesce).
2. A notifier goroutine owns one connection and runs `SELECT pg_notify('captainhook_work', '')` at most once every 50 ms while signals keep arriving.
3. Workers only ever see committed work, because the notify happens after the commit. If the API dies between commit and notify, the worker's fallback tick [1s] picks the work up.

### 5.2 Fair claiming
The poller wakes on `LISTEN captainhook_work` (one dedicated connection, coalesced), when one of its own deliveries finishes (a slot became free), or on a fallback tick [1s]. It keeps claiming while full batches come back, so a backlog drains without waiting for ticks. The wake-up on finish matters because an endpoint at its concurrency budget returns a short batch, which ends the round: with ticks alone, an endpoint with `max_concurrency = 8` can't exceed 8 deliveries per second per worker. Rounds start at least 50 ms apart, or the length of the previous round if that is longer, so waking is never a busy loop.

**Why not one global scan?** Taking the N oldest due rows and then filtering by endpoint budget blocks the whole queue behind one endpoint. A single endpoint with a 100k backlog, an open breaker or a manual pause fills the scan window with rows that can never be claimed, and other tenants' newer work never gets looked at. So the claim picks **endpoints first, rows second**:

1. **`queued`** is a loose index scan (a recursive skip-scan) over `idx_attempts_endpoint_due`. It returns one row per endpoint with queued work, along with that endpoint's oldest `next_attempt_at`, which is the first index entry for it. Its cost grows with the number of *endpoints that have queued work*, not with the number of queued rows. A blocked endpoint costs one index seek per round, however big its backlog.
2. **`in_flight`** counts what is in flight, once per claim, by endpoint. **`ready`** keeps endpoints that have due work, are active, aren't open-breaker, and have free budget. The budget is their free concurrency *counted across all workers in the database*, or 1 when half-open. It is further limited by this worker's claim cap for the endpoint, if there is one (§5.3).
3. **`ranked`**, **`wanted`** and **`alloc`** order the ready endpoints **round-robin by tenant**: every tenant's oldest endpoint first, then every tenant's second, and so on. Between tenants of equal rank, the one with the fewest attempts in flight (**`busy`**) goes first. Without that, a saturated worker, which claims one freed slot at a time, would give every slot to the tenant with the oldest backlog. They keep at most one batch worth of endpoints, count how many rows each really has due (up to its budget), and hand out the batch greedily in that order.
4. **`due`** uses a per-endpoint `LATERAL` to claim up to `take` of that endpoint's oldest due rows with `FOR UPDATE SKIP LOCKED`. Under the row lock the `WHERE` is re-checked against the latest row version.

Parameters: `$1` batch size, `$2` worker id, `$3` lease seconds, `$4` breaker threshold, `$5`/`$6` the claim caps (endpoint ids and limits, usually empty).

```sql
WITH RECURSIVE queued AS (
    (SELECT endpoint_id, next_attempt_at FROM delivery_attempts
     WHERE status IN ('pending', 'retrying')
     ORDER BY endpoint_id, next_attempt_at LIMIT 1)
    UNION ALL
    SELECT n.endpoint_id, n.next_attempt_at
    FROM queued q
    CROSS JOIN LATERAL (
        SELECT endpoint_id, next_attempt_at FROM delivery_attempts
        WHERE status IN ('pending', 'retrying') AND endpoint_id > q.endpoint_id
        ORDER BY endpoint_id, next_attempt_at LIMIT 1) n
),
in_flight AS MATERIALIZED (
    SELECT tenant_id, endpoint_id, count(*) AS n FROM delivery_attempts
    WHERE status = 'in_flight' GROUP BY tenant_id, endpoint_id
),
ready AS (
    SELECT e.id AS endpoint_id, e.tenant_id, q.next_attempt_at AS oldest_due,
           LEAST(CASE WHEN e.consecutive_failures >= $4::int THEN 1 ELSE e.max_concurrency END
                 - COALESCE(f.n, 0), c.cap) AS free
    FROM queued q
    JOIN endpoints e ON e.id = q.endpoint_id
    LEFT JOIN in_flight f ON f.endpoint_id = e.id
    LEFT JOIN unnest($5::uuid[], $6::int[]) AS c(endpoint_id, cap) ON c.endpoint_id = e.id
    WHERE q.next_attempt_at <= NOW() AND e.is_active
      AND (e.disabled_until IS NULL OR e.disabled_until <= NOW())
),
busy AS (
    SELECT tenant_id, SUM(n) AS n FROM in_flight GROUP BY tenant_id
),
ranked AS (
    SELECT r.*, COALESCE(b.n, 0) AS tenant_busy,
           ROW_NUMBER() OVER (PARTITION BY r.tenant_id ORDER BY r.oldest_due, r.endpoint_id) AS tenant_rank
    FROM ready r LEFT JOIN busy b ON b.tenant_id = r.tenant_id
    WHERE r.free > 0
    ORDER BY tenant_rank, tenant_busy, oldest_due, endpoint_id
    LIMIT $1::int
),
wanted AS (
    SELECT r.endpoint_id, r.tenant_rank, r.tenant_busy, r.oldest_due, d.n
    FROM ranked r
    CROSS JOIN LATERAL (
        SELECT count(*) AS n FROM (
            SELECT 1 FROM delivery_attempts d
            WHERE d.endpoint_id = r.endpoint_id AND d.status IN ('pending', 'retrying') AND d.next_attempt_at <= NOW()
            ORDER BY d.next_attempt_at, d.id
            LIMIT LEAST(r.free, $1::int)) s) d
),
alloc AS (
    SELECT endpoint_id, LEAST(n, $1::int - (SUM(n) OVER w - n)) AS take
    FROM wanted
    WINDOW w AS (ORDER BY tenant_rank, tenant_busy, oldest_due, endpoint_id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
),
due AS (
    SELECT c.id FROM alloc a
    CROSS JOIN LATERAL (
        SELECT d.id FROM delivery_attempts d
        WHERE d.endpoint_id = a.endpoint_id AND d.status IN ('pending', 'retrying') AND d.next_attempt_at <= NOW()
        ORDER BY d.next_attempt_at, d.id
        LIMIT a.take
        FOR UPDATE SKIP LOCKED) c
    WHERE a.take > 0
)
UPDATE delivery_attempts a
SET status = 'in_flight', locked_by = $2, locked_until = NOW() + make_interval(secs => $3),
    attempt_count = a.attempt_count + 1, lease_seq = a.lease_seq + 1, updated_at = NOW()
WHERE a.id = ANY (ARRAY(SELECT id FROM due))
RETURNING a.id, a.tenant_id, a.event_id, a.endpoint_id, a.attempt_count, a.max_attempts, a.lease_seq;
```
A second query loads the claimed attempts' event bytes and endpoint config (URL, decrypted secrets, limits) with `WHERE a.id = ANY($1)`.

> **Verified 2027-01-01 on PostgreSQL 18.7**, with a 100k-row backlog:
> - `LIMIT a.take` is re-evaluated for each endpoint, and `FOR UPDATE SKIP LOCKED` works inside the `LATERAL`.
> - 8 workers contending for 10k attempts made no duplicate claims.
> - A healthy endpoint's row was claimed in the first round whether the backlogged endpoint was ready, at capacity, half-open, breaker-open or paused.
>
> Four details in the query matter for performance; don't simplify them away:
> - **`in_flight` is counted once.** With a subquery per endpoint, statistics gathered at an idle moment made the planner read every in-flight row again for each endpoint: 75 ms against 14 ms, with 1,000 endpoints and 256 attempts in flight.
> - **`wanted` counts the due rows.** Allocating by free capacity alone hands most of the batch to endpoints with one due row: 500 endpoints with one event each drained at 4 per round instead of 32.
> - **`ORDER BY` inside `wanted`** makes the planner use `idx_attempts_endpoint_due` instead of scanning the table.
> - **`a.id = ANY (ARRAY(…))`** instead of `UPDATE … FROM due`, which was planned as a sequential scan of `delivery_attempts` (39 ms against 0.7 ms).

**Cost and upgrade path.** Every round does one index seek per endpoint with queued work, and reads the in-flight rows once. At 10k such endpoints that took roughly 200 ms on a developer machine, and the claim-duration histogram (§8) shows it. If it becomes the bottleneck, add a denormalised `endpoints.next_due_at` kept up to date on every attempt write, so `queued` becomes an index range scan on `endpoints`. That isn't in v1, because every attempt write path would then have to maintain it correctly.

**`max_concurrency` is at most 64,** checked when an endpoint is created or updated. Without a limit, one slow endpoint could take all of a worker's 256 slots and block every other tenant. At 64 it can use at most a quarter of them.

**Honest caveat:** two workers claiming at the same moment can both see the same free count, so the database budget is a *soft* global cap that can briefly overshoot. The in-process semaphore below is the *hard* per-process cap.

### 5.3 Dispatch
```go
func (w *Worker) claimAndDispatch(ctx, hardStop context.Context) (requested, got int, err error) {
	n := min(w.cfg.BatchSize, w.cfg.MaxInFlight-int(w.inFlight.Load()))
	if n <= 0 {
		return n, 0, nil // saturated; never claim work that can't start
	}
	// One RecordTimeout deadline, not cancelled by shutdown. Secrets are decrypted here; a job
	// whose secret can't be is recorded as failed and never reaches the limiter.
	// claimed counts those too: a full batch must not look short.
	jobs, claimed, err := w.claimAndLoad(ctx, n, w.limiters.Caps())
	for _, j := range jobs {
		w.inFlight.Add(1)
		w.wg.Add(1)
		// Synchronous, so the next claim's caps already count this job.
		el := w.limiters.Enqueue(j.EndpointID, j.RateLimitRPS, j.MaxConcurrency)
		go w.run(ctx, hardStop, j, el) // the poll loop never blocks on a slow endpoint
	}
	return n, claimed, err
}

func (w *Worker) run(ctx, hardStop context.Context, j Job, el *limiterEntry) {
	defer w.wake() // a slot is free: the poller may be able to claim again (§5.2)
	defer w.wg.Done()
	defer w.inFlight.Add(-1)

	// Bounded queue wait: semaphore slot + token. Fails at once, without using
	// a token, if the wait would exceed MaxQueueWait.
	release, err := el.Acquire(ctx)
	if err != nil {
		w.release(j) // never sent → hand back, attempt not counted
		return
	}
	defer release()
	if ctx.Err() != nil { // shutting down: don't start a new request
		w.release(j)
		return
	}

	res := w.deliver(hardStop, j) // own deadline: RequestTimeout (§5.4)
	w.record(j, res)              // single tx: fenced attempt update + log + breaker
}
```
- **Limiter registry:** a `sync.Mutex`-guarded map of `endpointID → {*rate.Limiter, sem chan struct{}, factor, lastUsed}`. When the rate changes, `SetLimit` / `SetBurst` are applied in place. When `max_concurrency` changes, a new semaphore replaces the old one, and holders release the one they acquired. A janitor removes entries idle for more than 10 minutes that have no slot held.
- **Claim caps:** before each claim, the registry reports every endpoint whose token bucket can't start `max_concurrency` more requests within 80% of `MaxQueueWait`, along with how many it can. The claim query takes that as an upper limit (§5.2). Without it, a backlogged endpoint with a low rate limit is claimed and released in a tight loop.
- **Rate split across workers:** `rate_limit_rps` is a *global* limit. Each worker applies `rate.Limit(rps / liveWorkers × factor)` with burst `max(1, rps / liveWorkers)`. `rate.Limit` is a float, so a 1 rps limit across 3 workers really is ⅓ rps each. `liveWorkers` comes from the worker registry (§5.10), and a membership change re-applies the limit to every entry. Like the concurrency budget, this is a soft cap: when a worker dies, the others under-send for up to 30s until it drops out of the registry.
- **Adaptive backoff on 429:** `factor` starts at 1.0. A 429 halves it, down to a floor of 1/16, at most once per second per endpoint, so one burst of concurrent 429s counts once. After every minute without a 429 it recovers by 0.1, up to 1.0. Together with the `Retry-After` floor on the retry delay, this is how a polite client responds to backpressure.
- **HTTP transport** (one shared `http.Client`; never `http.DefaultClient`):
  - `Proxy: nil` (set explicitly; environment proxies are ignored)
  - `DialContext`: `net.Dialer{Timeout: 2s, KeepAlive: 30s, Control: ssrfPolicy.Control}`
  - `TLSHandshakeTimeout: 2s`, `ResponseHeaderTimeout: 5s`, `ForceAttemptHTTP2: true`
  - `MaxIdleConns: 512`, `MaxIdleConnsPerHost: 32`, `IdleConnTimeout: 60s`, `DisableCompression: true`
  - `CheckRedirect`: returns `http.ErrUseLastResponse`, so redirects are **not followed**. A 301/308 dead-letters immediately as "endpoint URL moved permanently to `<Location>`", because retrying a permanent redirect for a day achieves nothing. A 302/303/307 is a retryable failure, since a temporary maintenance redirect can clear up on its own. Following redirects would mean re-sending a signed body to a URL the customer never registered, and it often turns `POST` into `GET`.
- **Response handling:** read up to 4 KB for the snippet, then `io.Copy(io.Discard, io.LimitReader(body, 64<<10))` so the connection can be reused, then close.

### 5.4 Lease timing invariant
The lease must outlive everything a worker might do while holding it, or the sweeper re-queues live work and the endpoint gets a duplicate:

```text
RecordTimeout (5s, claim + load) + MaxQueueWait (5s) + RequestTimeout (10s) + RecordTimeout (5s)  <  LeaseTTL (30s)
```
The first term covers the claim query and loading the jobs, which share one deadline. `internal/config` refuses to start if this doesn't hold. Because every phase is bounded, no lease heartbeat is needed.

### 5.5 Retries & backoff (full jitter)
```go
const (
	base     = 30 * time.Second
	maxDelay = 4 * time.Hour
)

// attempt is the 1-based count of the attempt that just failed.
func nextDelay(attempt int, retryAfter time.Duration) time.Duration {
	ceiling := min(maxDelay, base<<min(attempt-1, 20))
	d := time.Duration(rand.Int64N(int64(ceiling) + 1)) // full jitter in [0, ceiling]
	return min(max(d, retryAfter), maxDelay)              // honour Retry-After on 429/503
}
```
With `max_attempts = 15`, the ceilings add up to about 24 hours, so a typical retry window is around 12 hours, plus any time the breaker is open (which uses no attempts). Auto-disable caps the total at 5 days (§3). The original draft's `base = 5s` with 8 attempts gave up after about 5 minutes on average, which is far too short for real customer outages. Full jitter spreads retries out so that endpoints recovering from an outage aren't hit by a synchronised wave.

### 5.6 Recording results (one transaction)
```sql
-- success (fenced)
UPDATE delivery_attempts
SET status = 'delivered', delivered_at = NOW(), last_http_status = $3, last_error = NULL,
    locked_by = NULL, locked_until = NULL, updated_at = NOW()
WHERE id = $1 AND status = 'in_flight' AND lease_seq = $2;

-- failure (fenced); $3 = 'retrying' | 'dead_letter', $4 = delay in seconds
UPDATE delivery_attempts
SET status = $3,
    next_attempt_at = CASE WHEN $3 = 'retrying'
                           THEN NOW() + make_interval(secs => $4)
                           ELSE next_attempt_at END,
    last_http_status = $5, last_error = $6,
    locked_by = NULL, locked_until = NULL, updated_at = NOW()
WHERE id = $1 AND status = 'in_flight' AND lease_seq = $2;

-- breaker on failure (never for 429); $2 = threshold, $3 = auto-disable window.
-- Opens (or re-opens after a failed half-open probe) only when not already open,
-- so requests that were in flight when it tripped don't extend the open period.
-- All right-hand sides see the row's pre-update values.
UPDATE endpoints
SET consecutive_failures = consecutive_failures + 1,
    failing_since  = COALESCE(failing_since, NOW()),
    disabled_until = CASE WHEN consecutive_failures + 1 >= $2
                           AND (disabled_until IS NULL OR disabled_until <= NOW())
        THEN NOW() + LEAST(interval '1 hour',
                           interval '30 seconds' * power(2, LEAST(breaker_trips, 7)))
        ELSE disabled_until END,
    breaker_trips  = CASE WHEN consecutive_failures + 1 >= $2
                           AND (disabled_until IS NULL OR disabled_until <= NOW())
        THEN breaker_trips + 1 ELSE breaker_trips END,
    updated_at = NOW()
WHERE id = $1
RETURNING new.breaker_trips > old.breaker_trips AS opened,       -- PostgreSQL 18 OLD/NEW
          is_active AND consecutive_failures >= $2
                    AND failing_since < NOW() - $3::interval AS auto_disable;

-- only if auto_disable: disable the endpoint and dead-letter its queue (same tx)
UPDATE endpoints
SET is_active = FALSE, auto_disabled_at = NOW(),
    disabled_reason = 'auto-disabled: failing continuously since ' || failing_since,
    updated_at = NOW()
WHERE id = $1 AND is_active;

-- first 5,000 only: 100k rows take about 3s, too close to RecordTimeout (5s).
-- The endpoint is inactive now, so nothing is claimed; the sweeper drains the rest (§5.8).
UPDATE delivery_attempts
SET status = 'dead_letter', last_error = 'endpoint auto-disabled', updated_at = NOW()
WHERE id = ANY (ARRAY(
    SELECT id FROM delivery_attempts
    WHERE endpoint_id = $1 AND status IN ('pending', 'retrying')
    LIMIT 5000
    FOR UPDATE SKIP LOCKED));

-- breaker on success: only write when there is something to reset
UPDATE endpoints
SET consecutive_failures = 0, failing_since = NULL, disabled_until = NULL,
    breaker_trips = 0, updated_at = NOW()
WHERE id = $1 AND (consecutive_failures <> 0 OR disabled_until IS NOT NULL);
```
Three results run neither breaker statement (§3): a 429, a failure that isn't the endpoint's (the signing secret can't be decrypted, or the worker aborted the request at the end of its shutdown grace), and a result whose lease was lost. The log row is written before the breaker update, so the endpoint row is locked only at the very end of the transaction.
The `delivery_logs` row is inserted whether or not the fenced update matched. It records what really happened on the wire, and `lease_lost = true` marks the zero-row case. The record context is `context.WithTimeout(context.WithoutCancel(ctx), RecordTimeout)`, so a shutdown signal doesn't abort the write, but a stuck database can't hang the worker either. Errors are logged with `slog`; they are never thrown away.

### 5.7 Graceful shutdown
On `SIGTERM` / `SIGINT`:
1. Cancel `ctx`. The poller stops claiming and `UNLISTEN`s.
2. Goroutines still waiting on a semaphore or token get `ctx.Done()` and **release** their claim:
   ```sql
   UPDATE delivery_attempts
   SET status = CASE WHEN attempt_count - 1 = 0 THEN 'pending' ELSE 'retrying' END,
       attempt_count = attempt_count - 1,
       next_attempt_at = NOW(), locked_by = NULL, locked_until = NULL, updated_at = NOW()
   WHERE id = $1 AND status = 'in_flight' AND lease_seq = $2;   -- lease_seq stays as is
   ```
3. Requests already on the wire **are allowed to finish**. Their context comes from a separate `hardStop` context, not `ctx`. Aborting mid-request is the worst choice: the receiver may already have processed the event, the worker records a failure, and a duplicate is guaranteed.
4. `wg.Wait()` runs for up to `ShutdownGrace` [20s, counted from the signal. With the 6s left for recording aborted requests, the worker exits within 26s, under Kubernetes' default 30s termination grace]. When that expires, `hardStop` is cancelled. Requests that are still running abort and record a failure, and anything left over is collected by the sweeper.

### 5.8 Lease sweeper (every 15s, on every worker, idempotent)
```sql
UPDATE delivery_attempts
SET status = CASE WHEN attempt_count >= max_attempts THEN 'dead_letter' ELSE 'retrying' END,
    next_attempt_at = NOW(),
    last_error = 'lease expired (worker crashed or stalled)',
    locked_by = NULL, locked_until = NULL, updated_at = NOW()
WHERE id IN (
    SELECT id FROM delivery_attempts
    WHERE status = 'in_flight' AND locked_until < NOW()
    LIMIT 1000
    FOR UPDATE SKIP LOCKED
);

-- Queue of an auto-disabled endpoint: whatever the auto-disable transaction left behind
-- (§5.6), plus attempts that landed in 'retrying' afterwards. Dead-letter them.
WITH disabled AS (
    SELECT e.id FROM endpoints e
    WHERE e.auto_disabled_at IS NOT NULL
      AND EXISTS (SELECT 1 FROM delivery_attempts q
                  WHERE q.endpoint_id = e.id AND q.status IN ('pending', 'retrying'))
    FOR SHARE OF e SKIP LOCKED
)
UPDATE delivery_attempts
SET status = 'dead_letter', last_error = 'endpoint auto-disabled', updated_at = NOW()
WHERE id = ANY (ARRAY(
    SELECT a.id
    FROM disabled e
    JOIN delivery_attempts a ON a.endpoint_id = e.id
    WHERE a.status IN ('pending', 'retrying')
    LIMIT 5000
    FOR UPDATE OF a SKIP LOCKED));
```
Each statement repeats while it returns a full batch, at most 20 times per sweep. `SKIP LOCKED` keeps sweepers on different workers from deadlocking on the same rows.

The second statement share-locks the endpoints it drains. An `/enable` therefore waits for a sweep that is already running, and the replay that follows sees everything the sweep dead-lettered. Without the lock, the sweep could dead-letter up to 5,000 attempts just after the replay had looked for them, on an endpoint that is active again.

### 5.9 Replay
```sql
-- one batch; $3 = optional lower bound, $4 = when this replay started (DB clock)
UPDATE delivery_attempts
SET status = 'pending', attempt_count = 0, next_attempt_at = NOW(),
    last_error = NULL, last_http_status = NULL, locked_by = NULL, locked_until = NULL,
    updated_at = NOW()
WHERE id = ANY (ARRAY(
    SELECT id FROM delivery_attempts
    WHERE tenant_id = $1 AND endpoint_id = $2 AND status = 'dead_letter'
      AND ($3::timestamptz IS NULL OR created_at >= $3::timestamptz)
      AND updated_at < $4::timestamptz
    LIMIT 5000
    FOR UPDATE SKIP LOCKED));
```
- **Batches.** Bulk replay repeats the statement until a batch comes back short, with one transaction per batch, so a large DLQ never becomes one huge transaction. The `$4` cutoff stops the loop from picking up attempts that were replayed, failed and dead-lettered again meanwhile. An interrupted replay is safe to repeat.
- **Locking.** A replay reads the endpoint but never locks it. Recording a failure needs the endpoint row, and it waits while holding a pool connection. A replay that kept that row locked for a whole batch would let one broken endpoint use up the worker's connections and stall every tenant. Nothing needs that lock: if the endpoint is auto-disabled while a batch runs, the sweeper dead-letters those attempts again (§5.8). Bulk replays of one endpoint do take turns, through `pg_advisory_xact_lock`, which nothing else uses. Otherwise a repeated replay would skip the rows that an unfinished batch holds and report success, and those rows would stay dead letters if that batch rolled back. Single replay runs one plain `UPDATE … WHERE id = $1 AND status = 'dead_letter'`; no row updated means `not_dead_letter`. It must never lock the attempt with `SELECT … FOR UPDATE`: the replay would then wait for a result that is being recorded, instead of answering at once.
- **Refusals.** A soft-deleted endpoint gives `404`. An auto-disabled endpoint gives `409 endpoint_disabled` (checked before `not_dead_letter`), because the sweeper would dead-letter the attempts again (§5.8); use `/enable` with `replay`. A manually paused endpoint is allowed, and its attempts wait for the resume.
- **Pacing.** None is needed: the claim budget and token bucket already throttle delivery to the endpoint. The replay requests themselves aren't limited yet. Each running or waiting bulk replay holds one of the API's database connections, so many at once delay other API requests: 8 concurrent replays over 100k dead letters on a 4-connection pool delayed an unrelated query by up to about a second. Delivery isn't affected, because workers have their own pool. Limiting concurrent bulk replays belongs with the API rate limits (§7, M4).
- **Enable.** `POST /v1/endpoints/{id}/enable` sets `is_active = TRUE` and clears `auto_disabled_at`, `disabled_reason` and the breaker state in one transaction. With `{"replay": true}` it then runs the bulk replay, which also requires the `attempts:replay` scope, checked before anything is written (§7). Both parts are idempotent.
- After any replay or enable, the workers are notified (§5.1).

### 5.10 Worker registry & endpoint purge
- **Heartbeat** (every 10s): `INSERT INTO workers (id) VALUES ($1) ON CONFLICT (id) DO UPDATE SET heartbeat_at = NOW()`. A worker counts as live if `heartbeat_at > NOW() - interval '30 seconds'`. Each heartbeat reads the live count, updates the rate split (§5.3) if it changed, and deletes rows that have been dead for more than 10 minutes. On graceful shutdown the worker deletes its own row.
- **Endpoint purge** (with the hourly retention job): `DELETE /v1/endpoints/{id}` only sets `deleted_at = NOW(), is_active = FALSE`, so nothing is claimed for it any more. Requests already in flight still find their rows and record normally. After an hour, by which point no lease can still be live, the purge deletes the endpoint's attempts in batches of 5,000 (logs cascade) and then the endpoint row. This avoids one huge cascading transaction.

---

## 6. Security

### 6.1 Tenant authentication
- API key format: `ch_<prefix>_<secret>`. The prefix is 8 lowercase hex chars (4 random bytes). The secret is 32 random bytes encoded as base62 (alphabet `0-9a-zA-Z`), left-padded with `0` to a fixed 43 chars. `key_hash` is the SHA-256 of that 43-char secret string. Look the key up by prefix, then compare `sha256(secret)` with `subtle.ConstantTimeCompare`. Update `last_used_at` at most once a minute.
- Scopes are checked per route. Revoked keys are rejected. The API never returns a key's secret again after it is created.
- **Dashboard:** log in with an API key that has the `dashboard` scope. That scope is never granted by default, so an ingest-only key can't open the UI. Logging in sets an HMAC-signed session cookie (`HttpOnly`, `Secure`, `SameSite=Strict`, 12h). Every POST carries a CSRF token (double-submit). Templates escape output through `html/template`.
- Rate limit on ingestion: a per-tenant token bucket at the API (default 500 rps), returning `429` with `Retry-After`. It is enforced per API process, so N replicas allow N× the rate. That's acceptable because it protects against abuse rather than being a contract, and the compose setup runs a single API. M4 should also limit concurrent bulk replays per tenant (§5.9).

### 6.2 SSRF protection
**At registration** (fast feedback, not trusted on its own): the scheme must be `https` (`http` allowed only when `CAPTAINHOOK_ALLOW_HTTP=true`), there must be no userinfo, an IP-literal host must pass the policy, and the hostname must resolve with **every** resolved address passing the policy.

**At dial time** (authoritative; defeats DNS rebinding):
```go
func (p *Policy) Control(network, address string, _ syscall.RawConn) error {
	if network != "tcp4" && network != "tcp6" {
		return ErrBlocked
	}
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return err
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		return ErrBlocked
	}
	ip = ip.Unmap() // ::ffff:127.0.0.1 → 127.0.0.1
	if p.allowed(ip) {
		return nil
	}
	return fmt.Errorf("%w: %s", ErrBlocked, ip)
}
```
The rule is **allow-by-shape, then subtract**. An address must be global unicast (`IsGlobalUnicast() && !IsPrivate()`), and it must then not fall in any prefix below. The list follows the IANA IPv4/IPv6 special-purpose address registries. This blocks loopback, private and ULA ranges, link-local (including the `169.254.169.254` cloud metadata service), unspecified, multicast, broadcast, documentation ranges, and the transition mechanisms that can embed an internal IPv4 address:

| Prefix | Why |
|---|---|
| `0.0.0.0/8`, `::/128` | "this network" / unspecified |
| `10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`, `fc00::/7` | private / ULA |
| `100.64.0.0/10` | carrier-grade NAT (often internal in clouds) |
| `127.0.0.0/8`, `::1/128` | loopback |
| `169.254.0.0/16`, `fe80::/10` | link-local, instance metadata |
| `192.0.0.0/24`, `198.18.0.0/15` | IETF protocol assignments, benchmarking |
| `192.0.2.0/24`, `198.51.100.0/24`, `203.0.113.0/24`, `2001:db8::/32` | documentation (never legitimately routed) |
| `224.0.0.0/4`, `ff00::/8`, `240.0.0.0/4`, `255.255.255.255/32` | multicast, reserved, broadcast |
| `64:ff9b::/96`, `64:ff9b:1::/48` | NAT64 (well-known and local-use): embeds an IPv4 address |
| `2002::/16`, `192.88.99.0/24` | 6to4 and its relay anycast: embeds an IPv4 address |
| `2001::/32` | Teredo: embeds an (obfuscated) IPv4 address |

The `Policy` is **injected**, never global, so tests and local demos can allowlist `127.0.0.1` (`httptest` servers listen there) without weakening production defaults. An optional allowed-ports list is available (default: any port).

### 6.3 Signing (Standard Webhooks)
- Secret: `whsec_` + base64 of 32 random bytes. The key bytes are the decoded base64 part.
- Signed content: `{webhook-id}.{webhook-timestamp}.{raw body}`. Signature: `base64(HMAC-SHA256(key, content))`. Header: `webhook-signature: v1,<sig>`, with several space-separated entries while a rotation is in progress.
- **Rotation:** `POST /v1/endpoints/{id}/rotate-secret` moves the current secret to `prev_*` with a 24-hour expiry and generates a new one. Until the expiry, both signatures are sent, so receivers can switch secrets without downtime.
- **Encryption at rest:** AES-256-GCM, random 12-byte nonce, stored as `nonce || ciphertext`. The plaintext is the full `whsec_…` string, and `AAD` is the endpoint ID's 16 raw bytes, so a ciphertext copied onto another row won't decrypt. Master keys come from `CAPTAINHOOK_KEYS="1:<b64>,2:<b64>"` (standard base64, each exactly 32 bytes) with `CAPTAINHOOK_ACTIVE_KEY=2`. The `key_version` column allows re-encrypting under a new key in the background (`hookctl rekey`).
- **`pkg/verify`** (for receivers): `verify.New(secret).Verify(r.Header, body)` checks the timestamp tolerance (±5 min) and compares against every `v1` signature with `hmac.Equal`. The demo receiver uses it, and fuzz tests cover header parsing.

---

## 7. HTTP API & Dashboard

JSON API, versioned under `/v1`, `Authorization: Bearer <key>`, keyset pagination (`?limit=&cursor=`), errors as `{"error":{"code","message"}}`.

| Method & path | Purpose |
|---|---|
| `POST /v1/events` | Ingest (body and `Idempotency-Key` header: §5.1). `202 {"id","attempts"}` when new, `200` with the same shape on an idempotent repeat with the same body, `409 idempotency_key_reused` if the key was already used with a different body. |
| `GET /v1/events/{id}` | The event and its attempts across endpoints (shape below). A malformed ID returns `400`; an unknown ID or another tenant's event returns `404`. |
| `POST /v1/endpoints` · `GET /v1/endpoints` · `GET/PATCH/DELETE /v1/endpoints/{id}` | Endpoint CRUD. The secret is returned on create only. `max_concurrency` is 1–64 (§5.2). `PATCH is_active` pauses or resumes; resuming an auto-disabled endpoint behaves like `/enable`. `DELETE` is a soft delete that is purged in the background (§5.10). |
| `POST /v1/endpoints/{id}/rotate-secret` | Secret rotation (§6.3). |
| `POST /v1/endpoints/{id}/enable` | Activate the endpoint and clear the auto-disable and breaker state. `{"replay": true}` also bulk-replays the endpoint's dead letters, and then the key needs `attempts:replay` as well. `200 {"id","is_active":true,"replayed":n}`. |
| `POST /v1/endpoints/{id}/test` | Send a `captainhook.ping` event to this endpoint only. |
| `GET /v1/attempts?status=&endpoint_id=` | List or filter attempts (for example the DLQ). |
| `GET /v1/attempts/{id}/logs` | Every execution with headers, status, snippet and timing. |
| `POST /v1/attempts/{id}/replay` | Replay one attempt from the DLQ. `200 {"id","status":"pending"}`. `409 not_dead_letter` if it isn't in the DLQ, `409 endpoint_disabled` if its endpoint is auto-disabled. |
| `POST /v1/endpoints/{id}/replay` | Bulk replay of an endpoint's DLQ (`{"since": "<RFC 3339>"}` optional, compared with the attempt's `created_at`). `200 {"replayed": n}`, or `409 endpoint_disabled`. |
| `GET /healthz` · `GET /readyz` · `GET /metrics` | Liveness, readiness (database ping), Prometheus. |

**Scopes per route:** `events:write` for `POST /v1/events`. `attempts:read` for `GET` on events and attempts. `endpoints:manage` for every endpoint route except the replay routes. `attempts:replay` for both replay routes. `/enable` with `{"replay": true}` needs **both** `endpoints:manage` and `attempts:replay`: a key without replay rights gets `403 forbidden` and nothing changes, so managing endpoints never implies replaying.

**`GET /v1/events/{id}` response.** `payload` is the exact envelope sent on the wire. Attempts are ordered by creation time. Nullable fields are `null` when unset.
```json
{
  "id": "…", "type": "invoice.paid", "idempotency_key": "inv-1",
  "occurred_at": "2026-12-07T10:15:00Z", "created_at": "…",
  "payload": {"type": "invoice.paid", "timestamp": "2026-12-07T10:15:00Z", "data": {}},
  "attempts": [
    {"id": "…", "endpoint_id": "…", "status": "delivered", "attempt_count": 1, "max_attempts": 15,
     "next_attempt_at": "…", "last_http_status": 200, "last_error": null,
     "delivered_at": "…", "created_at": "…", "updated_at": "…"}
  ]
}
```

**Error codes:** `invalid_request` (400), `unauthorized` (401), `forbidden` (403), `not_found` (404), `idempotency_key_reused` (409), `not_dead_letter` (409), `endpoint_disabled` (409), `payload_too_large` (413), `rate_limited` (429), `internal` (500).

**Dashboard** (`internal/web`; `html/template` + htmx; assets embedded with `embed`, no JS build step). It calls the same service layer as the JSON API, not the API over HTTP.
- **Overview:** queue depth by status, delivery success rate, open breakers.
- **Endpoints:** list with health badges (healthy / breaker open / auto-disabled), create and edit, rotate secret, send a test event.
- **Event detail:** a timeline of every attempt per endpoint, expandable to each log row.
- **Dead letters:** filter by endpoint and time, then single or bulk replay with confirmation.

---

## 8. Observability

- **Logging:** `log/slog` JSON with `tenant_id`, `endpoint_id`, `attempt_id`, `event_id` and `worker_id` attached through context.
- **Metrics** (`prometheus/client_golang`; no tenant labels, to keep cardinality down):
  - `captainhook_events_ingested_total`
  - `captainhook_deliveries_total{outcome="delivered|retrying|dead_letter|released|lease_lost"}`
  - `captainhook_delivery_duration_seconds` (HTTP execution, histogram)
  - `captainhook_end_to_end_latency_seconds` (`event.created_at` → delivered, histogram)
  - `captainhook_claim_duration_seconds`, `captainhook_claim_batch_size`
  - `captainhook_queue_depth{status}` (gauge, refreshed every 10s)
  - `captainhook_inflight`, `captainhook_breakers_open`, `captainhook_leases_swept_total`
  - `captainhook_workers_live`, `captainhook_throttled_total` (429s received; drives the adaptive rate)
  - `captainhook_attempts_dead_tuples` (`n_dead_tup` of `delivery_attempts`, refreshed every 10s; an autovacuum health signal)
- A Grafana dashboard JSON ships in `deploy/`. OpenTelemetry tracing is a stretch goal.

---

## 9. Testing & Proof Points

### Test suite
- **Unit:** backoff bounds, status classification, signing against the official Standard Webhooks test vectors, SSRF policy tables (including IPv4-mapped IPv6), config invariant validation.
- **Integration** (testcontainers-go, a real Postgres per package; needs Docker. `CAPTAINHOOK_SKIP_INTEGRATION=1` skips them locally, and CI never sets it):
  - The claim query respects per-endpoint budget, half-open single-probe, and disabled endpoints.
  - **No head-of-line blocking:** one endpoint holds 100k due rows that are older than everything else (separately: at capacity, breaker open, manually paused). A healthy endpoint's single newer row is still claimed in the first round.
  - **Tenant round-robin:** tenant A has 50 endpoints with work and tenant B has 1, with a batch smaller than A's total. B's endpoint is in the first batch. When slots free up one at a time, the tenant with fewer attempts in flight gets the next one.
  - **No duplicate claims:** 8 workers × 10k attempts, and every claim has a unique `(attempt id, lease_seq)`.
  - Fencing: a stale worker's write after the sweep is rejected and logged as `lease_lost`, including when the *same* worker re-claimed the attempt.
  - Sweeper: an expired lease becomes `retrying`, or `dead_letter` once retries are exhausted.
  - Shutdown: unstarted claims are released with `attempt_count` restored (`lease_seq` not), and in-flight requests finish.
  - Breaker opens, goes half-open and closes. Stragglers that land after the trip don't extend the open period. Open periods grow per trip.
  - Auto-disable dead-letters the endpoint's queue, the sweeper catches stragglers, and `/enable` with `replay` restores the queue, even while a sweep is running.
  - A bulk replay blocks neither result recording nor fan-out.
  - Rate split: with 3 registered workers each limiter runs at ⅓ of `rate_limit_rps`, and it re-balances when a worker's heartbeat lapses.
  - Idempotent ingest and fan-out. Reusing a key with a different body returns `409`.
  - Soft delete: in-flight attempts still record, and the purge removes everything in batches.
- **HTTP behaviour** (`httptest`): 429 with `Retry-After` (no breaker change, rate halved), 503 bursts, slow headers (5s timeout), slow body, a 307 that is retried, a 301/308 that dead-letters, a huge response body that is capped, a 410 that dead-letters.
- **Fuzz:** `pkg/verify` header parsing, ingest payload validation.
- Everything runs with `go test -race ./...` in CI.

### Load & failure harness (`cmd/loadtest` + `cmd/receiver`)
The receiver takes failure profiles per endpoint path (`latency`, `fail_rate`, `status`, `retry_after`), verifies every signature with `pkg/verify`, and counts deliveries per `webhook-id`. Scenarios published in the README:
1. **Throughput:** sustained ingest rate against healthy endpoints, with p50/p95/p99 end-to-end latency.
2. **Flaky downstream:** 30% 503s. Reports retry amplification (attempts per event) and eventual delivery rate.
3. **Noisy neighbour:** one endpoint with 3s latency, slow but under the 5s header timeout so it stays healthy and doesn't trip the breaker, plus a backlog of 100k events. A second variant has the same backlog behind an open breaker. In both, healthy tenants' p99 stays flat. This is the headline isolation result.
4. **Chaos:** `kill -9` a worker mid-run. Reports zero lost events and the measured duplicate rate.

---

## 10. Local Development & Delivery

- **Toolchain:** Go 1.26+ (`go 1.26` in `go.mod`, module `github.com/fcalves233/captain_hook`), PostgreSQL 18+, Docker with Compose, GNU make (on Windows, install it or run the targets from Git Bash).
- **Dependencies:** `jackc/pgx/v5`, `golang.org/x/time/rate`, `google/uuid` (app-side UUIDv7 for event ids), `pressly/goose/v3` (embedded migrations), `prometheus/client_golang`, `testcontainers/testcontainers-go` (tests only), htmx (vendored static file). Routing uses only the standard library, and there is no ORM: the SQL in this document *is* the data layer.
- **`docker compose up`** starts Postgres, a one-shot `hookctl migrate up` that the other services wait for, the API with the dashboard, two workers, the receiver, Prometheus and Grafana. `make seed` runs `hookctl seed`, which creates a demo tenant, an API key (with the `dashboard` scope) and an endpoint pointing at the receiver. `hookctl` prints its results as `key=value` lines on stdout, so scripts can parse them. `make loadtest` runs scenario 3.
- **CI** (GitHub Actions): `golangci-lint`, `go vet`, `go test -race` with testcontainers, and `make smoke`, which builds the image and checks the compose stack end to end (migrate, seed, deliver, replay, graceful stop).
- **Config:** environment variables prefixed `CAPTAINHOOK_`, validated at startup (§5.4). Worker defaults: claim batch 32, at most 256 deliveries in flight per worker, poll tick 1s.

---

## 11. Milestones

| # | Scope | Done when |
|---|---|---|
| M1 | Schema and migrations, `hookctl` bootstrap (tenant, API key, endpoint), API keys, ingest and fan-out, `GET /v1/events/{id}`, signing secrets encrypted at rest, Standard Webhooks signing, basic worker (simple claim → deliver → record) with status classification, backoff and `lease_seq` fencing, CI | An event POSTed with curl reaches the demo receiver, signed. Signature test vectors pass. Integration tests pass in CI. |
| M2 | Fair claim (skip-scan + tenant round-robin), limiter registry, sweeper, release on shutdown, DLQ replay and `/enable` (`hookctl` and the three API routes), circuit breaker and auto-disable, worker registry and rate split, coalesced `LISTEN/NOTIFY` | Head-of-line, chaos (a real worker process killed mid-run) and duplicate-claim tests pass under `-race`. |
| M3 | SSRF policy, secret rotation, `pkg/verify` | SSRF tables pass. The receiver verifies every request with `pkg/verify`. |
| M4 | Metrics, Grafana, load harness, README with diagram and benchmark results | All four §9 scenarios are run and their numbers published. |
| M5 | Dashboard, the rest of the API surface, and the hourly retention and endpoint-purge jobs (§4, §5.10) | DLQ bulk replay works end to end from the UI. Retention and purge tests (§9) pass. |

The M1 worker uses a simple claim: the oldest due rows across all endpoints, with `FOR UPDATE SKIP LOCKED`. That is the global scan §5.2 rejects, and it exists only until M2 replaces it with the fair claim. It sits behind the same store interface, so dispatch code doesn't change. Until M2, the worker polls on the 1s tick without `LISTEN/NOTIFY`, and a crashed worker's leases aren't swept.

The benchmarks (M4) come before the dashboard (M5) on purpose. The published numbers are the project's strongest evidence, and the dashboard is the part to trim if time runs short.

---

## 12. Design Decisions & Trade-offs

- **PostgreSQL as the queue, not Kafka / Redis / SQS.** Ingestion and fan-out commit atomically with no outbox and no dual-write problem, and there is a single dependency to run. `SKIP LOCKED` comfortably handles thousands of deliveries per second, which is more than most webhook workloads need. Moving to a dedicated broker would make sense when the claim query's p99 or write amplification on `delivery_attempts` becomes the bottleneck, and the metrics in §8 show when that happens. The two known costs of this choice are handled explicitly. Write amplification gets aggressive autovacuum and a dead-tuple metric. NOTIFY's commit-time global lock is avoided by notifying after commit, coalesced, from one connection per API process.
- **Fairness in SQL, not only in memory.** In-memory semaphores alone can't stop a batch from filling up with one endpoint's work. Enforcing the budget at claim time also makes `max_concurrency` a cross-replica limit.
- **Endpoints first, rows second.** A global "oldest due rows" scan is simpler, but one backlogged or blocked endpoint can starve everyone behind it. The skip-scan costs one index seek per endpoint with queued work and needs no extra state. A denormalised `next_due_at` is the upgrade path if that cost ever shows up in the claim-duration histogram.
- **Round-robin by tenant, not by endpoint.** Fairness per endpoint alone would give a tenant with 500 endpoints 500 times the share. Interleaving by tenant rank keeps "tenant isolation" true without a separate tenant-level limit to configure. Ties go to the tenant with the fewest attempts in flight, so the share also holds when slots free up one at a time.
- **Limits are global and soft.** `max_concurrency` (counted in the database) and `rate_limit_rps` (split across live workers) are both approximate across replicas and exact within a process. Exact global limits would need a lock or a counter write per delivery on the endpoint row, which is the hottest row in the system.
- **Bounded, recoverable retries.** Auto-disable dead-letters the endpoint's queue instead of keeping it indefinitely. Storage and the retry window stay bounded, and nothing is lost, because `/enable` with `replay` restores it.
- **At-least-once with a stable `webhook-id`,** rather than chasing exactly-once, which no HTTP delivery system can promise.
- **Let in-flight requests finish on shutdown,** because aborting them causes exactly the duplicates the system is meant to avoid.
- **Don't follow redirects.** It's safer (no re-signing to an unregistered host) and gives clearer diagnostics. Industry webhook providers behave the same way. Permanent redirects dead-letter at once and temporary ones are retried.
- **429 is backpressure, not an outage.** It slows the sender down (adaptive rate, `Retry-After`) but never trips the breaker, so a receiver that rate-limits correctly isn't treated as broken.
- **Standard Webhooks** instead of a custom header format: receivers can use existing libraries, and the webhook id is covered by the signature.
