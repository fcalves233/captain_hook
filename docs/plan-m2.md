# M2 Implementation Plan

> **Status: implemented** (see the log in §9). This plan is written for an implementing agent or person working without a human in the loop. [SPEC.md](../SPEC.md) is the source of truth for *what* the system is, and it already contains every M2 decision and the final SQL. This file is the build order, plus the details the spec leaves open. Decisions are in §8. [plan-m1.md](plan-m1.md) is history: read its §10 log if M1 code surprises you.

---

## 0. Operating rules

### 0.1 Precedence
1. **SPEC.md wins** over this plan. If they disagree, follow SPEC.md and record the conflict in the log (§9).
2. **M2 scope only** (§2). Don't build later milestones, even partially.
3. Where the spec or this plan gives an exact signature, SQL statement, format or string, use it as written. Where neither does, choose freely within the spec.
4. `CLAUDE.md` rules apply: toolchain, tests and package imports. `CLAUDE.local.md` has the facts about this machine.

### 0.2 When something is unclear
- Pick the option most consistent with SPEC.md, implement it, add one line to the log (§9), and keep going.
- If the choice changes an externally visible contract (API shape, schema, wire format, CLI output, env var), also update SPEC.md in the same commit.

### 0.3 Stop and report (don't work around) if
- Docker is unavailable, so integration tests can't run.
- Something needs a schema change. M2 needs **no migration**: M1 created every column it uses.
- CI fails for reasons outside the repository three times in a row.

### 0.4 Never
- Disable, skip or weaken a test, lint rule or CI job to get a pass. §5 lists the only M1 tests that may change, and how.
- Merge the PR, push to `main`, or force-push. Commit real secrets.

### 0.5 Git workflow
- This plan and its SPEC.md changes are on branch `m2-plan`, in their own docs-only PR. Create branch `m2` from `main` once that PR is merged. If it isn't merged yet, branch from `m2-plan` and say so in the PR body.
- **One commit per step**, message `M2 step <N>: <step title>`. Follow your harness's attribution conventions for trailers.
- Before every commit: `make build`, `make lint` and `make test` pass. Before every push: `make test-docker` passes. Push after every commit.
- After Step 1 is pushed, open a **draft** PR `m2 → main` titled `M2: fair claiming, recovery, breaker, replay`, with a body that links this plan. Run `gh pr ready` after Step 11, once CI is green.

---

## 1. Goal and acceptance

M2 is done when **all** of these hold:
1. The head-of-line, duplicate-claim and chaos tests pass under `-race` (SPEC §11).
2. Every §9 SPEC integration test listed in §7 below exists and passes.
3. The manual compose acceptance (§6) passes, with its output pasted into the PR description (secrets redacted).
4. CI on the PR is green, and the log (§9) is up to date.

---

## 2. Scope

**In scope:** everything in §4.

| Not in M2 | Milestone |
|---|---|
| SSRF policy, secret rotation, `pkg/verify` | M3 |
| Metrics, receiver failure profiles, `cmd/loadtest`, per-tenant ingest rate limit, limit on concurrent bulk replays | M4 |
| Endpoint CRUD, `/test`, `/rotate-secret`, attempt listing and logs routes, dashboard | M5 |
| Retention and endpoint purge jobs | M5 (they were unassigned; SPEC §11 now says so) |

---

## 3. Starting point

### 3.1 State of M1 (audited 2027-01-01)
M1 matches SPEC.md and its plan. `make test` passed on `main` (11 test packages), and CI on `main` is green. What M2 has to pick up:

| Finding | Where | Handled in |
|---|---|---|
| Nothing limits `max_concurrency`, so one slow endpoint at 1000 filled a worker's 256 slots and another tenant was never served (reproduced) | `internal/endpoints` | Step 1 |
| `google/uuid` is marked `// indirect` in `go.mod` but is imported directly, so `go mod tidy` isn't a no-op | `go.mod` | Step 1 |
| `config.Worker.Validate` counts `max(MaxQueueWait, RecordTimeout)` before the request. In M2 those phases run one after the other, so they must be **added** | `internal/config/config.go` | Step 1 |
| If `LoadJobs` fails, or a claimed id is missing from its result, the claimed rows stay leased | `internal/disp/worker.go` | Step 6 |
| `TestNoDuplicateClaims` claims 2,000 rows from one endpoint, which the fair claim's budget forbids | `internal/disp/worker_test.go` | Step 2 |

### 3.2 Verified by prototype (2027-01-01, PG 18.7, pgx v5.13.0, x/time v0.16.0)
Don't spend time re-deriving these:
- **The claim query in SPEC §5.2** works as written. The note under it explains three details that must not be simplified away. Arguments: `$1` int, `$2` string, `$3` float64, `$4` int, `$5` `[]uuid.UUID` or `[]string`, `$6` `[]int`. Empty slices are fine for the last two.
- **The SQL in SPEC §5.6–§5.9** runs as written. A Go `time.Duration` binds directly to `$n::interval`, and `RETURNING new.x > old.x` works.
- **Poll-tick throughput.** With a 1s tick and no wake-up on finish, an endpoint with `max_concurrency = 8` and `rate_limit_rps = 100` drained at 8/s. With the wake-up and the 50 ms gap it reached about 105/s.
- **Claim caps.** With `rate_limit_rps = 1` and a backlog, 15s of running made 52 pointless claim/release pairs with the 1s tick alone, 682 once finished jobs wake the poller, and 4 with caps as well.
- **Bulk updates:** 100k attempts take about 3s in one statement, and 5,000 take about 0.2s. That's why auto-disable and replay work in batches.
- **`FOR NO KEY UPDATE`** on an endpoint doesn't block a concurrent fan-out insert. `FOR UPDATE` does.

### 3.3 New dependency
`golang.org/x/time v0.16.0`. Nothing else.

---

## 4. Steps

"Verify" always means the §0.5 checks plus what the step lists. Conventions from plan-m1 §5 still hold: DB clock for leases, SQL `const`s in `internal/store`, `slog` field names, no `t.Parallel()` in integration tests, poll with a deadline instead of sleeping.

### Step 1 — Config and concurrency limit
- Run `go mod tidy` on the host. It moves `google/uuid` to the direct block. Check that `go.mod` still says `go 1.26.0`.
- New `config.Worker` fields:

  | Env var (`CAPTAINHOOK_` prefix) | Field | Type | Default |
  |---|---|---|---|
  | `SWEEP_INTERVAL` | `SweepInterval` | duration | `15s` |
  | `HEARTBEAT_INTERVAL` | `HeartbeatInterval` | duration | `10s` |
  | `BREAKER_THRESHOLD` | `BreakerThreshold` | int > 0 | `10` |
  | `AUTO_DISABLE_AFTER` | `AutoDisableAfter` | duration | `120h` |

- `Validate`: the lease invariant becomes `RecordTimeout + MaxQueueWait + RequestTimeout + RecordTimeout < LeaseTTL` (SPEC §5.4; defaults 25s < 30s). Update the error text to match. Also reject `HeartbeatInterval >= 15s`, so that one missed beat can't drop a worker from the 30s live window.
- `testConfig` in `internal/disp` and the config literal in `test/e2e` are built by hand, so give them the new fields now. A zero threshold makes every endpoint look half-open, and a zero interval makes `time.NewTicker` panic.
- `internal/endpoints`: export `MaxConcurrency = 64`, and have `Create` reject a higher `Concurrency` with `ErrInvalid` (`hookctl` exits 1). There is no schema change, so tests may still set higher values with SQL.
- `CLAUDE.md`: say that the current build plan is `docs/plan-m2.md` and that `plan-m1.md` is history.

**Tests:** `hookctl endpoint create --concurrency 65` exits 1 and 64 works. New defaults and parsing. The heartbeat limit. The invariant: defaults accepted, 25s rejected (equality), 26s accepted. In `TestInvariant`, the last case (`LeaseTTL = 31s`) is now an equality and must be rejected; use 32s for the accepted case.
**Commit:** `M2 step 1: config and concurrency limit`

### Step 2 — Fair claim
Replace `claimSQL` with SPEC §5.2's query and change the signature:
```go
// package store
type ClaimParams struct {
    WorkerID         string
    Batch            int
    Lease            time.Duration
    BreakerThreshold int
    Caps             map[uuid.UUID]int // claim caps (SPEC §5.3); nil = none
}
func (s *Store) Claim(ctx context.Context, p ClaimParams) ([]Claimed, error)
```
- `JobRow` and `loadJobsSQL` gain `RateLimitRPS` and `MaxConcurrency` (`en.rate_limit_rps, en.max_concurrency`).
- The worker passes `Caps: nil` until Step 6.

**Tests (integration, new file `internal/store/claim_test.go`, in `package store` because test 8 needs the unexported `claimSQL`; the existing `TestMain` covers it).** Insert rows with SQL (`generate_series`), and `ANALYZE` after bulk inserts.
1. **Budget:** `max_concurrency = 3` and 10 due rows → 3 claimed, then 0. After one is delivered → 1.
2. **Half-open:** `consecutive_failures = 10` with `disabled_until` in the past → 1 claimed. With `disabled_until` in the future → 0. Inactive → 0.
3. **No head-of-line blocking:** load one endpoint with 100k rows due an hour ago, once. Then run subtests for ready, at capacity, breaker open and paused, resetting state between them. In each, a healthy endpoint of another tenant with one newer row gets it in the **first** `Claim` of batch 32 (`max_concurrency` 8 on both). One more subtest sets the backlog endpoint to 64, the maximum: the healthy row is claimed by the third `Claim`.
4. **Tenant round-robin:** tenant A has 50 endpoints with 20 rows each, tenant B has 1 endpoint with 5 rows. Batch 32 → the batch is full and contains all 5 of B's rows.
5. **Full batches:** 100 endpoints with one due row each, batch 32 → exactly 32 claimed.
6. **Caps:** a cap of 3 → 3 claimed; a cap of 0 → 0; an endpoint without a cap is unaffected.
7. **No duplicate claims:** 10,000 rows over 10 endpoints with `max_concurrency = 100000`. 8 goroutines claim batches of 32 until all 10,000 are claimed and a claim returns nothing, with a 60s deadline. Every `(id, lease_seq)` is unique.
8. **Plan shape:** with the 100k backlog loaded and analysed, `EXPLAIN` of the claim contains no `Seq Scan on delivery_attempts`.

Test 7 replaces `TestNoDuplicateClaims` in `internal/disp`; delete that one. `TestFencing` and `TestInactiveEndpointNotClaimed` only need the new signature.
**Commit:** `M2 step 2: fair claim`

### Step 3 — Circuit breaker and auto-disable
**`internal/breaker`** (pure; imports nothing from this module, and `store` may import it):
```go
type Policy struct { Threshold int; AutoDisableAfter time.Duration }
func CountsAsFailure(httpStatus int) bool // false only for 429; 0 (transport error) counts
```
**Store:**
```go
type FailureUpdate struct {
    NextStatus string; Delay time.Duration; HTTPStatus *int; LastError string
    Breaker    *breaker.Policy // nil = don't touch the breaker
}
type RecordResult struct { LeaseLost, BreakerOpened, AutoDisabled bool; DeadLettered int64 }
func (s *Store) RecordSuccess(ctx context.Context, c Claimed, httpStatus int, log LogEntry) (RecordResult, error)
func (s *Store) RecordFailure(ctx context.Context, c Claimed, f FailureUpdate, log LogEntry) (RecordResult, error)
```
Order inside the transaction: fenced attempt update → log insert → breaker statements (SPEC §5.6). When the lease was lost, skip the breaker statements, for success as well.

**Worker:** `Breaker` is nil in three cases: a 429; a decrypt failure; and a transport error while `hardStop` is cancelled (the worker aborted it). Log `breaker opened` (warn) and `endpoint auto-disabled` (error, with the dead-lettered count).

**Tests (integration, `internal/store`).** Drive `RecordFailure` and `RecordSuccess` on rows put in `in_flight` with SQL; move time by editing timestamps in SQL.
1. Opens exactly at the threshold: 9 failures → closed; the 10th → `disabled_until` ≈ now + 30s, `breaker_trips = 1`, `BreakerOpened`.
2. Stragglers: 5 more failures while open → `disabled_until` and `breaker_trips` unchanged, `consecutive_failures = 15`.
3. Open periods grow: put `disabled_until` in the past and fail → ≈ 60s, then ≈ 120s. With `breaker_trips = 20` → 1h.
4. A success resets all four breaker fields. On a healthy endpoint a success leaves `updated_at` unchanged.
5. `Breaker: nil` and a lost lease leave the endpoint row unchanged.
6. Auto-disable: `failing_since` 6 days ago and `consecutive_failures = 9`, then one failure → `is_active = false`, `auto_disabled_at` and `disabled_reason` set, pending and retrying rows `dead_letter` with `endpoint auto-disabled`, and another endpoint's rows untouched.
7. Auto-disable guard: `failing_since` 6 days ago with `consecutive_failures = 1`, then one failure → still active.
8. With 5,001 queued rows, exactly 5,000 are dead-lettered in the transaction.

**Worker tests (`internal/disp`):** 10 events to a 503 endpoint (`max_concurrency = 1`) → the breaker is open. A 429 with `Retry-After` leaves the breaker fields at zero.
**Commit:** `M2 step 3: circuit breaker`

### Step 4 — Sweeper, release and worker registry (store)
```go
func (s *Store) Release(ctx context.Context, c Claimed) (leaseLost bool, err error)   // SPEC §5.7
func (s *Store) SweepExpired(ctx context.Context) (int64, error)                      // SPEC §5.8, first statement
func (s *Store) SweepAutoDisabled(ctx context.Context) (int64, error)                 // SPEC §5.8, second statement
func (s *Store) Heartbeat(ctx context.Context, workerID string) (live int, err error) // SPEC §5.10
func (s *Store) Deregister(ctx context.Context, workerID string) error
```
- The sweep functions run **one** batch each and return the row count. The worker loops (Step 6).
- `Heartbeat` runs three separate statements: the upsert, `DELETE FROM workers WHERE heartbeat_at < NOW() - interval '10 minutes'`, and `SELECT count(*) FROM workers WHERE heartbeat_at > NOW() - interval '30 seconds'`.

**Tests (integration, `internal/store`):**
1. Sweep: an expired lease → `retrying`, due now, with the spec's `last_error`. With `attempt_count = max_attempts` → `dead_letter`. A live lease is untouched. `lease_seq` doesn't change.
2. Fencing after a sweep: claim, expire, sweep, re-claim **with the same worker id**, then record with the first `Claimed` → `LeaseLost`, the row unchanged, the log row has `lease_lost = true`.
3. Auto-disabled stragglers: `pending` and `retrying` rows of an auto-disabled endpoint → `dead_letter`. Rows of a manually paused endpoint are untouched.
4. Release: a first attempt goes back to `pending` with `attempt_count = 0`, and a later one to `retrying` with the count restored. `lease_seq` is unchanged, and the row can be claimed at once. A stale release reports `leaseLost` and changes nothing.
5. Registry: two ids → live 2. Age one by 31s → 1. Age it by 11 minutes → its row is gone after the next heartbeat. `Deregister` removes its own row.

**Commit:** `M2 step 4: sweeper, release, worker registry`

### Step 5 — Limiter registry (`internal/disp/limiter.go`)
First `go get golang.org/x/time@v0.16.0`, then `go mod tidy` once the import exists.

```go
var errQueueWait = errors.New("queue wait exceeded")

type limiters struct { /* mu, entries map[uuid.UUID]*limiterEntry, live int, maxWait time.Duration, now func() time.Time */ }
func newLimiters(maxWait time.Duration) *limiters                             // live = 1
func (l *limiters) Enqueue(id uuid.UUID, rps, conc int) *limiterEntry         // get or create, apply changed limits, queued++
func (l *limiters) SetLive(n int)                                            // max(1, n); re-applies every entry's rate
func (l *limiters) Caps() map[uuid.UUID]int
func (l *limiters) Janitor()                                                 // drop entries idle > 10 min with queued == 0 and no slot held
func (e *limiterEntry) Acquire(ctx context.Context) (release func(), err error)
func (e *limiterEntry) On429()
```
- **`Enqueue`** is called **synchronously** by the poll loop, before the goroutine starts; otherwise the next claim in the same round computes caps before the jobs have reserved their tokens. Call it only for jobs that will call `Acquire`. Every `Enqueue` must be followed by exactly one `Acquire`: a leaked `queued` lowers the endpoint's cap for good.
- **`Acquire`:** take a semaphore slot (bounded by `maxWait` and `ctx`), then `r := lim.ReserveN(now, 1)`. If `r.DelayFrom(now)` exceeds what is left of `maxWait`, cancel the reservation, give the slot back and return `errQueueWait` at once. Otherwise sleep for the delay or until `ctx` is done (then cancel the reservation and give the slot back). `queued--` happens exactly once, as soon as the token is reserved or `Acquire` fails.
- **`Caps`:** for each entry, `cap = max(0, floor(lim.TokensAt(now) + lim.Limit() × 0.8 × maxWait.Seconds()) − queued)`. Report it only when it is below `conc`. `TokensAt` goes negative when tokens are reserved ahead, which is what makes this work.
- **Rate:** limit `rps / live × factor`, burst `max(1, rps / live)` (SPEC §5.3).
- **`factor`** is evaluated lazily from timestamps, with no goroutine. `On429` first applies the recovery that is due, then halves, unless it already halved less than 1s ago. Every 429 restarts the one-minute recovery clock.

**Tests (unit, with an injected clock where time matters):**
- Rate split: live 3 and rps 30 → limit 10, burst 10; rps 1 → ⅓, burst 1. `SetLive(2)` re-applies to existing entries.
- 429: 8 calls within one second → 0.5. Halving every 2s stops at 1/16. Recovery is +0.1 per quiet minute, up to 1.0.
- `Acquire` fails without waiting when the delay exceeds `maxWait`, and doesn't consume a token. Cancelling `ctx` mid-wait returns promptly and frees the slot.
- Caps: a fresh rps 1 / conc 8 entry with `maxWait` 5s → 5. With 5 queued → 0. An rps 100 / conc 8 entry isn't reported.
- Changing `conc` while slots are held: the old releases don't block or panic, and new acquires respect the new size.
- Janitor: drops idle entries, keeps ones with a held slot.

**Commit:** `M2 step 5: limiter registry`

### Step 6 — Worker integration
Rework `internal/disp/worker.go` to SPEC §5.2 (poller), §5.3, §5.7 and §5.10. Extend the `disp.Store` interface with the new store functions.

**Poll loop:** a round, then a pause of `max(50ms, duration of that round)` (or until `ctx` is done), then wait for `ctx`, the `POLL_INTERVAL` tick or the `wake` channel (capacity 1, non-blocking send). Every finished job wakes it, and so does a sweep that changed rows.

**Claim and load:** both run on one `context.WithTimeout(context.WithoutCancel(ctx), RecordTimeout)`. A shutdown signal can't strand rows that were just leased: they are dispatched, `Acquire` sees the cancelled `ctx`, and they are released. If `LoadJobs` fails, release every claimed row in a goroutine tracked by `wg`. Do the same, with an error log, for a claimed id missing from its result. If the release fails too, the sweeper recovers them.

**Decrypt** in the poll loop, before `Enqueue`. A round's "full batch" check uses the number of attempts claimed, including those that fail here. A job whose secret can't be decrypted never reaches the limiter: a goroutine (tracked by `wg` and `inFlight`) records the failure as in M1.

**Per job:** `Acquire` → if it fails **or `ctx` is already done**, `Release` under the record context and log at debug → deliver with `hardStop` → classify → `On429` for a 429 → record. The semaphore slot is held until the record is written, so the local count matches the database's.

**Background goroutines,** all stopped by `ctx` and tracked by their own `WaitGroup`; errors are logged and never stop the worker. Every heartbeat and every sweep batch runs under a `RecordTimeout` deadline, so a hung database can't block `Run`:
- **Heartbeat:** once synchronously at the start of `Run` (an error is logged and live stays 1), then every `HeartbeatInterval`. Each one calls `SetLive`, and logs at info when the count changes.
- **Sweeper:** every `SweepInterval`. Repeat each sweep while it returns a full batch (1,000 and 5,000), at most 20 times. Log non-zero counts at warn.
- **Janitor:** every minute.

**Shutdown:** `ctx` done → the poller stops → wait for the background goroutines → `Deregister` (2s timeout) → drain `wg` exactly as M1 does.

**Tests (integration, `internal/disp`; use short intervals). Insert all events **before** starting the worker unless the test says otherwise:**
1. **Release on shutdown:** rps 1, `max_concurrency` 8, 8 events; cancel `ctx` after the first delivery. `Run` returns within 3s. Undelivered attempts are `pending` with `attempt_count = 0` and `lease_seq ≥ 1`; none is `in_flight`. The worker's registry row is gone.
2. **Wake-up on finish:** `POLL_INTERVAL = 10s`, `max_concurrency` 2, rps 1000, 20 events, a fast receiver → all delivered within 5s.
3. **No claim/release churn:** rps 2, `max_concurrency` 8, 200 queued rows, run 5s → `SUM(lease_seq) ≤ delivered + 20`.
4. **Sweeper end to end:** a row left `in_flight` with an expired lease by a made-up worker is delivered.
5. **Rate split:** insert two more live rows in `workers` → the worker's `live` becomes 3. Age them by 31s → back to 1.
6. **Breaker closes:** the receiver returns 503 until the breaker opens, then 200. Move `disabled_until` and the rows' `next_attempt_at` into the past with SQL → exactly one request (the probe) arrives before the rest, and all are delivered.
7. **`LoadJobs` failure:** a store wrapper that fails the first `LoadJobs` → the attempt is released and then delivered.

8. **429 wiring:** one 429 response → the endpoint's limiter `factor` is 0.5 and the breaker fields stay at zero.
9. **Decrypt failures don't block the endpoint:** rps 1, 8 events and a corrupted secret → all recorded as failures. Restore the secret and make the rows due with SQL → delivery resumes within 5s.

**Commit:** `M2 step 6: worker integration`

### Step 7 — LISTEN/NOTIFY
- **Store (`notify.go`):** the channel name const `captainhook_work`, and:
  ```go
  func (s *Store) Connect(ctx context.Context) (*pgx.Conn, error)  // dedicated connection: pgx.ConnectConfig(ctx, s.Pool.Config().ConnConfig.Copy())
  func (s *Store) Notify(ctx context.Context, db DBTX) error       // SELECT pg_notify('captainhook_work', '')
  func (s *Store) Listen(ctx context.Context, onReady, onNotify func()) error // blocks until ctx is done or the connection fails
  ```
- **`internal/notify`:** `New(st, log) *Notifier`, `Signal()` (non-blocking, capacity 1) and `Run(ctx)`. `Run` owns one connection, opened on first use. It sends at once on the first signal and then at most every 50 ms. On an error it reconnects and retries once; if that fails too, it logs at warn and drops the signal (the tick covers it). Each send has a 2s timeout. When `ctx` ends, it sends a pending signal before returning.
- **API:** `ingest.Service` gains `Notify func()` (nil = off), called after the commit when an event was created with at least one attempt. `cmd/api` starts the notifier and stops it **after** `srv.Shutdown` returns.
- **Worker:** a listener goroutine loops over `Store.Listen`. Both `onReady` and `onNotify` wake the poller, because notifications sent while disconnected are lost. Reconnect backoff doubles from 1s to 30s and resets after a successful `LISTEN`.

**Tests (integration):**
- `internal/notify`: send one signal and wait for it (10s deadline), so the connection is open. Then 100 signals in a tight loop → at least 1 more notification (10s deadline), and at most 3 in total by 100 ms after the loop ends. After `pg_terminate_backend` on the notifier's connection, the next signal still arrives.
- `internal/disp`: with `POLL_INTERVAL = 1m`, an event inserted after the worker is idle, followed by `Notify`, is delivered within 2s. The same works after the listener's backend was terminated and it has reconnected.
- `internal/ingest`: the hook fires once for a new event, and not for an idempotent repeat, a validation error, or an event with no attempts.
- `test/e2e`: wire the notifier in, set `POLL_INTERVAL = 1m`, and keep every existing assertion.

**Commit:** `M2 step 7: LISTEN/NOTIFY`

### Step 8 — Replay and enable (store + `hookctl`)
```go
var ErrNotDeadLetter, ErrEndpointDisabled error
func (s *Store) ReplayAttempt(ctx context.Context, tenantID, attemptID uuid.UUID) error
func (s *Store) ReplayEndpoint(ctx context.Context, tenantID, endpointID uuid.UUID, since *time.Time) (int64, error)
func (s *Store) EnableEndpoint(ctx context.Context, tenantID, endpointID uuid.UUID) error
```
- Rules, locking and batching: SPEC §5.9. Unknown, another tenant's and soft-deleted all give `ErrNotFound`.
- `ReplayAttempt`: read the attempt's `endpoint_id`, check the endpoint, both without a lock, then run the conditional `UPDATE` from SPEC §5.9; 0 rows → `ErrNotDeadLetter`. Never lock the attempt with `FOR UPDATE`: the replay would wait for a result that is being recorded.
- Checks run in this order: `ErrNotFound`, `ErrEndpointDisabled`, `ErrNotDeadLetter`.
- `ReplayEndpoint`: read the cutoff with `SELECT NOW()` once, before the first batch. Check the endpoint again in every batch's transaction.

| Command | Flags | stdout |
|---|---|---|
| `attempt replay` | `--tenant`, `--attempt` (required) | `replayed=1` |
| `endpoint replay` | `--tenant`, `--endpoint` (required), `--since` (RFC 3339) | `replayed=<n>` |
| `endpoint enable` | `--tenant`, `--endpoint` (required), `--replay` | `endpoint_id=<uuid>`, `replayed=<n>` |

`endpoint enable` without `--replay` prints `replayed=0`. After a success `hookctl` sends one `Notify`; if that fails, it logs a warning and still exits 0. Malformed ids and times are usage errors (exit 2); everything else is exit 1. None of these commands needs `KEYS`.

**Tests (integration):**
- Store: a replay resets every field SPEC §5.9 lists and leaves `lease_seq` alone. `since` filters. Other tenants, other endpoints and non-dead-letter rows are untouched. 5,001 rows are all replayed. Each refusal. A paused endpoint is allowed. Enable clears every field and works on an endpoint that is already healthy.
- Concurrent single and bulk replays of one endpoint (8 goroutines) finish without a deadlock error.
- `ReplayAttempt` on an attempt whose record transaction is still open (fenced update done, breaker update not yet) returns `ErrNotDeadLetter` within 1s, and the recording then commits.
- While a replay batch is uncommitted, recording a failure of the same endpoint and `store.FanOut` for it both complete within 2s.
- Auto-disable, then enable with replay → every attempt is `pending`, and a worker delivers them.
- `hookctl`: output and exit codes for the three commands.

**Commit:** `M2 step 8: replay and enable`

### Step 9 — API routes
| Pattern | Scope | Success |
|---|---|---|
| `POST /v1/attempts/{id}/replay` | `attempts:replay` | `200 {"id":"…","status":"pending"}` |
| `POST /v1/endpoints/{id}/replay` | `attempts:replay` | `200 {"replayed":n}` |
| `POST /v1/endpoints/{id}/enable` | `endpoints:manage`, plus `attempts:replay` when `replay` is true | `200 {"id":"…","is_active":true,"replayed":n}` |

- Body: at most 4 KiB, otherwise `413 payload_too_large`. Empty means defaults. Otherwise a JSON object with only `since` (bulk replay, RFC 3339) or only `replay` (enable, bool). An unknown field, trailing data, or any body on single replay other than empty or `{}` → `400 invalid_request`.
- `enable` with `{"replay": true}` from a key without `attempts:replay` → `403 forbidden`, before any database write: the endpoint stays disabled. Without `replay`, `endpoints:manage` is enough.
- A malformed id → `400`. `ErrNotFound` → `404`. `ErrNotDeadLetter` → `409 not_dead_letter`. `ErrEndpointDisabled` → `409 endpoint_disabled`.
- Bulk replay and enable extend their write deadline to 60s with `http.NewResponseController(w).SetWriteDeadline` (the server's `WriteTimeout` is 15s).
- `api.Server` gains `Notify func()`, called after each success.

**Tests (integration):** success, each error, scopes (403) and another tenant's ids (404) for every route; body validation; `enable` with and without `replay`; `enable` with `replay` but without `attempts:replay` → 403 and nothing changed; the notify hook fires only on success.
**Commit:** `M2 step 9: replay and enable API`

### Step 10 — Chaos test (`test/chaos`)
A real worker process is killed mid-run.
1. `go build` `cmd/worker` into `t.TempDir()`, with an `.exe` suffix on Windows. Use `exec.CommandContext` for the build and the workers (`noctx` rejects `exec.Command`). Each worker gets `os.Environ()` plus, with the `CAPTAINHOOK_` prefix: `DATABASE_URL` (`pgtest.DSN`), `KEYS` (the test keyring), `LEASE_TTL=10s`, `RECORD_TIMEOUT=1s`, `MAX_QUEUE_WAIT=500ms`, `REQUEST_TIMEOUT=5s` (sum 7.5s), `SWEEP_INTERVAL=500ms`, `HEARTBEAT_INTERVAL=1s`. Log their output when the test fails.
2. An `httptest` receiver counts each request per `(path, webhook-id)` **on arrival**, sleeps 100 ms and answers 200. From its 300th request on, responses wait at a gate until the test opens it. That makes the kill deterministic: held requests can't be recorded.
3. One tenant, 10 endpoints on distinct paths (rps 1000, `max_concurrency` 8) and 200 events → 2,000 attempts.
4. Start worker A alone and read its id from `workers`.
5. Once at least 40 requests are waiting **at the gate** (the receiver counts them; 80 are possible), call `Process.Kill()` on A (SIGKILL on Linux) and wait for it to exit. Count gated requests, not `in_flight` rows: some of those are about to finish. Fail if this takes more than 3s after the gate closed. Then open the gate and start workers B and C.
6. Within 60s every attempt is `delivered`. Assert:
   - **Zero lost:** the receiver saw all 2,000 `(path, webhook-id)` pairs.
   - **The sweeper did it:** at least 40 attempts have `attempt_count ≥ 2`.
   - **Duplicates are bounded:** `total − unique ≤ 80`, the most A could hold. Log the measured number.
7. `t.Cleanup` kills every process the test started, and only those.

**Commit:** `M2 step 10: chaos test`

### Step 11 — README, acceptance, finish
- README: update the milestone text and the `hookctl` section. Add short sections on recovery (sweeper, breaker, auto-disable, replay, enable) and on the worker settings from Step 1.
- Run the acceptance (§6) and paste its output into the PR description, along with a summary of §9.
- Wait for green CI, then `gh pr ready`. Don't merge.

**Commit:** `M2 step 11: README and acceptance`

---

## 5. M1 tests that may change
Only these, and only as described. Every other M1 test passes unmodified, apart from signature updates.

| Test | Change |
|---|---|
| `config.TestLoadWorkerDefaults` | New fields |
| `disp` `testConfig`, `e2e` config literal | New fields (Step 1) |
| `config.TestInvariant` | The sum instead of the maximum (Step 1); stricter |
| `disp.TestNoDuplicateClaims` | Replaced by the larger store test (Step 2, test 7) |
| `e2e.TestEventReachesReceiverSigned` | `POLL_INTERVAL = 1m` plus the notifier (Step 7); stricter |

---

## 6. Manual compose acceptance (Step 11)

```sh
export PATH="/c/Program Files (x86)/GnuWin32/bin:$PATH"   # this machine only
make up
for i in $(seq 1 60); do curl -sf http://localhost:8080/readyz && break; sleep 1; done
make seed > seed.txt; val() { grep "^$1=" seed.txt | cut -d= -f2-; }
KEY=$(val api_key); TENANT=$(val tenant_id); EP=$(val endpoint_id)
post() { curl -sS -o /dev/null -w '%{http_code}\n' -X POST http://localhost:8080/v1/events \
  -H "Authorization: Bearer $KEY" -d '{"type":"invoice.paid","data":{"n":1}}'; }
sql() { docker compose -f deploy/docker-compose.yml exec -T postgres psql -U captainhook -c "$1"; }
ctl() { docker compose -f deploy/docker-compose.yml run -T --rm hookctl "$@"; }

# A. Breaker opens, then recovers
docker compose -f deploy/docker-compose.yml stop receiver
for i in $(seq 1 12); do post; done; sleep 10
sql "SELECT consecutive_failures, breaker_trips, disabled_until > now() AS open FROM endpoints"
# expect: consecutive_failures >= 10, breaker_trips = 1, open = t
docker compose -f deploy/docker-compose.yml start receiver; sleep 75
sql "SELECT status, count(*) FROM delivery_attempts GROUP BY 1"          # expect: delivered 12
sql "SELECT consecutive_failures, breaker_trips FROM endpoints"          # expect: 0, 0

# B. Kill a worker mid-run
for i in $(seq 1 200); do post; done | sort | uniq -c &
sleep 3; docker kill captainhook-worker-1; wait; sleep 60
sql "SELECT status, count(*) FROM delivery_attempts GROUP BY 1"          # expect: delivered 212
curl -sS http://localhost:9000/stats
# expect: unique 212, duplicates at most 8

# C. DLQ and replay (the API answers 404 on this path)
ctl endpoint create --tenant "$TENANT" --url http://api:8080/nope > ep2.txt
EP2=$(grep '^endpoint_id=' ep2.txt | cut -d= -f2-); post; sleep 3
curl -sS -X POST -H "Authorization: Bearer $KEY" http://localhost:8080/v1/endpoints/$EP2/replay   # expect: {"replayed":1}
sleep 3; sql "SELECT count(*) FROM delivery_logs WHERE endpoint_id = '$EP2'"                      # expect: 2
sql "UPDATE endpoints SET is_active = false, auto_disabled_at = now() WHERE id = '$EP2'"
curl -sS -X POST -H "Authorization: Bearer $KEY" http://localhost:8080/v1/endpoints/$EP2/replay   # expect: endpoint_disabled
ctl endpoint enable --tenant "$TENANT" --endpoint "$EP2" --replay                                 # expect: replayed=1

# D. Graceful stop removes the registry rows
docker compose -f deploy/docker-compose.yml stop worker
sql "SELECT count(*) FROM workers WHERE heartbeat_at > now() - interval '30 seconds'"             # expect: 0
make down; rm seed.txt ep2.txt
```
`seed.txt` and `ep2.txt` hold demo secrets: don't commit them. Pass = every expectation holds. On a failure, use `make logs`, fix, and start again from `make up`.

---

## 7. SPEC §9 coverage

| SPEC §9 integration test | Step |
|---|---|
| Claim respects budget, half-open, disabled endpoints | 2 |
| No head-of-line blocking; tenant round-robin; no duplicate claims | 2 |
| Fencing, including a re-claim by the same worker | 4 |
| Sweeper | 4, 6 |
| Shutdown releases unstarted claims | 6 |
| Breaker opens, half-opens, closes; stragglers; growing periods | 3, 6 |
| Auto-disable, stragglers, enable with replay | 3, 4, 8 |
| Rate split and re-balance | 5, 6 |
| 429: no breaker change, rate halved | 3, 5 |
| Chaos (M2's in-repo version; the load-harness scenario is M4) | 10 |
| Soft delete and purge | M5 |

---

## 8. Decisions (agreed 2027-01-01)

D1–D4 and D17 were chosen by the project owner. The others follow from the audit, the prototypes (§3) and an independent review of this plan. All of them are already in SPEC.md where they affect it.

| # | Topic | Decision |
|---|---|---|
| D1 | Replay and enable surface in M2 | `hookctl` plus three API routes; the rest of the API stays in M5 |
| D2 | Retention and purge jobs | Assigned to M5 |
| D3 | Auto-disable | Also needs `consecutive_failures >= threshold`, so two failures a week apart don't disable an endpoint |
| D4 | 429 rate halving | At most once per second per endpoint, so one concurrent burst doesn't hit the floor |
| D5 | Claim query | The spec's three assumptions hold; revised so batches fill up and nothing scans the whole table |
| D6 | Poller | Also wakes when a delivery finishes, with rounds at least 50 ms apart; otherwise one endpoint is stuck at `max_concurrency` per tick |
| D7 | Low rate limits | The worker passes claim caps to the query, which stops claim/release churn |
| D8 | Large queues | Auto-disable, sweeps and bulk replay work in batches; a single statement gets close to `RecordTimeout` at 100k rows |
| D9 | Lease invariant | Claim + load is its own phase: 25s < 30s with the defaults |
| D10 | What touches the breaker | Not a 429, a decrypt failure, a request the worker aborted, or a result whose lease was lost |
| D11 | Replay on an auto-disabled endpoint | `409 endpoint_disabled`; otherwise the sweeper would dead-letter it again |
| D12 | Replay locks | None on the endpoint row, so a replay never blocks delivery or ingest (revised after the independent review, see §9). Bulk replays of one endpoint take turns through an advisory lock |
| D13 | `max_concurrency` changes | Swap the semaphore; holders release the one they acquired |
| D14 | Notifier and listener | One dedicated connection each, outside the pool |
| D15 | Chaos test | Kills a real worker process rather than simulating a crash in-process |
| D16 | Accepted limits | A worker's 256 slots can fill up with many slow endpoints at once (measured in M4). If an endpoint is auto-disabled while a replay runs, the sweeper dead-letters the replayed attempts again. Many bulk replays at once can use up the API's connection pool and delay its other requests; delivery isn't affected (revisit with the API rate limits in M4, SPEC §7) |
| D17 | `max_concurrency` | At most 64, a quarter of a default worker's slots, so one slow endpoint can't block the queue |
| D18 | Single replay | Conditional `UPDATE`, never a row lock on the attempt, which would make a replay wait for a result that is being recorded |
| D19 | Scope for `/enable` with `replay` | Needs `attempts:replay` on top of `endpoints:manage` (chosen by the project owner before the build started); otherwise a key without replay rights could bulk-replay |

---

## 9. Implementation log

*Append one line per decision this plan didn't specify, and per conflict found between this plan and SPEC.md: `Step N: <what> — <why>`.*

- Before Step 1: `/enable` with `{"replay": true}` also requires `attempts:replay` (D19) — project owner's decision; SPEC §5.9 and §7 updated.
- Step 2: the claim lives in its own `store/claim.go`, and result recording later in `store/record.go` — `attempts.go` would have mixed three unrelated jobs.
- Step 2: `TestNoDuplicateClaims` stops a goroutine only when a claim is empty **and** all 10,000 are claimed — an empty batch can also mean that the other workers hold the locks.
- Step 3: the 5,000-row batch sizes are bound as SQL parameters from one Go constant instead of literals — the "full batch" checks in Go must use the same number.
- Step 5: `CancelAt` runs under the same lock as `ReserveN` — x/time doesn't give the whole token back if another reservation was made in between.
- Step 5: the expected cap of 5 for a fresh entry is measured with nothing queued, because `Enqueue` counts its own job.
- Step 6: a release after a failed `LoadJobs` doesn't wake the poller — with the database in trouble that would be a claim/release loop every 50 ms; the tick retries.
- Step 6: claim errors are logged during a shutdown too — the claim no longer runs on the cancelled context, so such an error is a real one.
- Step 7: the worker stops its listener with the other background goroutines, and closing the connection replaces an explicit `UNLISTEN`.
- Step 8: if a bulk replay fails midway, `hookctl` exits 1 and says how many were replayed, and the API answers 500; finished batches stay replayed, and repeating the call is safe.
- Step 9: the scope for `enable` with `replay` is checked after the body is parsed and before any query, so the 403 doesn't reveal whether the endpoint exists.
- Step 9: `{"since": null}` and `{"replay": null}` count as the default; a body of `null` is not an object and gives 400.
- Step 10: the worker is built with `-buildvcs=false` — git refuses a checkout owned by another user, which is what the `make test-docker` bind mount looks like.
- After Step 11: added `make smoke` and a CI job for it, at the project owner's request — it covers what the Go tests can't: the image, the compose wiring, `cmd/api`'s own notifier wiring (the worker's poll tick is 10 minutes there) and a real `SIGTERM`. The full §6 acceptance stays manual.
- After Step 11: the compose Postgres health check now goes over TCP — the smoke test's first run failed because the old check could pass on the temporary server that the image runs on the Unix socket while it initialises a new volume, so `migrate` started too early. With a 100 ms check interval the old check failed 6 of 6 fresh starts and the new one 0 of 6.
- Independent review: replays no longer lock the endpoint row (D12 revised) — failure recorders wait for that row with a pool connection in hand, so with a 4-connection pool, replaying one broken endpoint raised another tenant's p50 from about 50 ms to 2.8 s. Only bulk replays still need to exclude each other, so that a repeated one can't skip an unfinished batch and report success; an advisory lock that nothing else takes does that.
- Independent review: the auto-disabled sweep share-locks the endpoints it drains (SPEC §5.8, D16 revised) — a sweep racing `/enable` with `replay` could strand a full batch of 5,000 dead letters, not just a straggler.
- Independent review: between tenants of equal rank, the claim prefers the one with the fewest attempts in flight (SPEC §5.2) — a saturated worker claims one slot at a time, and by age alone the tenant with the oldest backlog won all 200 of 200 freed slots. In-flight attempts are now counted once per claim instead of once per endpoint, which also removes a slow plan after idle-time statistics (75 ms to 14 ms in the reviewer's test).
- Independent review: the shutdown grace counts from the signal, so a worker exits within 26 s even if the database hangs; before, it could take about 33 s. Compose now waits 30 s before it kills a worker, instead of Docker's default 10 s.
- Independent review: workers are notified whenever work was queued, also when a replay fails midway.
- Independent review: tests added for the replay cutoff, aborted requests at the end of the shutdown grace, repeated sweep batches and the listener's reconnect delay — removing any of these passed the whole suite before.
- Independent review: the pool size stays pgx's default, and the README now says how to change it — with the lock gone, 4 connections are enough for isolation, and a larger default would only use up Postgres' connection limit.
- Independent review: `hookctl migrate` parses the database URL like the services do — they share one URL in compose, and Postgres rejects `pool_max_conns`, so the README's advice would have kept the stack from starting.
- Independent review: concurrent bulk replays aren't limited in M2 (D16) — 8 at once over 100k dead letters delayed an unrelated API query by up to about a second on a 4-connection pool. Delivery isn't affected, so the limit is left to M4's API rate limits.
- After the independent review: repeated the §6 acceptance on the new code, polling instead of the two long sleeps; every expectation holds, and the worker log has no errors. In an earlier pass, compose recreated the Postgres container during `make seed`. The workers reconnected by themselves and every expectation still held. The cause is unknown: it didn't happen again in 7 further runs.
- After the independent review: the worker tests use the longest retry delay instead of a random one — `TestDeliver503` (from M1) failed once because the random delay was about 1 ms, so the retry was already due when the test looked. `TestNextDelay` still covers the random range.
