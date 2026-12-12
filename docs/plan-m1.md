# M1 Implementation Plan

> **Status: agreed, ready to execute.** This plan is written for an implementing agent working without a human in the loop. [SPEC.md](../SPEC.md) is the source of truth for *what* the system is; this file is the M1 build order plus the implementation details the spec leaves open. Decisions are listed in §9.

---

## 0. Operating rules for the implementing agent

Read this section first and follow it throughout.

### 0.1 Precedence
1. **SPEC.md wins** over this plan. If the two disagree, follow SPEC.md and record the conflict in the implementation log (§10).
2. **M1 scope only.** The spec describes later milestones (fair claim, limiter registry, sweeper, release-on-shutdown, breaker, SSRF, metrics, dashboard). Don't build them, even partially, unless this plan names them. §2 lists what's out.
3. Where this plan gives an exact signature, SQL statement, header, format or string, use it as written. Where it doesn't, choose freely within the spec.

### 0.2 When something is unclear
- Pick the option most consistent with SPEC.md, implement it, add one line to the implementation log (§10), and keep going.
- If the choice changes an externally visible contract (API request/response shape, schema, wire format, CLI output format, env var), also update SPEC.md in the same commit.

### 0.3 Stop and report (don't work around) if
- Docker is unavailable, so integration tests can't run. Never skip them to get green.
- A conflict in SPEC.md affects the schema or wire format and can't be resolved from the spec itself.
- CI fails for reasons outside the repository (permissions, runner outage) three times in a row.

### 0.4 Never
- Disable, skip or weaken a test, lint rule or CI job to make it pass. The only allowed skip is the `CAPTAINHOOK_SKIP_INTEGRATION=1` switch defined in Step 4.
- Commit real secrets. The single dev master key in `deploy/docker-compose.yml` is allowed and must be commented as dev-only.
- Merge the PR, push to `main`, or force-push.

### 0.5 Git workflow
- Create branch `m1` from `main` at the start.
- **One commit per step**, message `M1 step <N>: <step title>` (e.g. `M1 step 3: migrations`). Follow your harness's attribution conventions for trailers.
- Before every commit: `make build`, `make lint`, `make test` all pass locally (see §3.2 for what `make test` means on this machine).
- Push after every commit (`git push -u origin m1` the first time).
- After Step 1 is pushed, open a **draft** PR `m1 → main` titled `M1: schema, ingest, basic worker` with `gh pr create --draft`. The body links this plan.
- After Step 14, mark it ready (`gh pr ready`) once CI is green. Don't merge.

---

## 1. Goal and acceptance

SPEC §11, M1:

| Scope | Done when |
|---|---|
| Schema and migrations, `hookctl` bootstrap (tenant, API key, endpoint), API keys, ingest and fan-out, `GET /v1/events/{id}`, signing secrets encrypted at rest, Standard Webhooks signing, basic worker (simple claim → deliver → record) with status classification, backoff and `lease_seq` fencing, CI | An event POSTed with curl reaches the demo receiver, signed. Signature test vectors pass. Integration tests pass in CI. |

M1 is done when **all** of these hold:
1. The automated end-to-end test (Step 12) passes.
2. The manual compose acceptance (Step 13, §7) passes and its output is pasted into the PR description.
3. CI on the PR is green: lint, vet, and `go test -race` including integration tests.
4. The implementation log (§10) is up to date.

---

## 2. Scope

### In scope
Everything in the Step list (§6).

### Out of scope (do not build)
| Deferred | Milestone | M1 behaviour instead |
|---|---|---|
| Fair claim (skip-scan, tenant round-robin, per-endpoint budget) | M2 | Simple claim (Step 10) |
| `LISTEN/NOTIFY`, notifier goroutine | M2 | Worker polls every `POLL_INTERVAL` |
| Sweeper, release-on-shutdown, worker registry/heartbeat, rate split, limiter registry (per-endpoint semaphore + token bucket), `MaxQueueWait` usage | M2 | Claimed jobs are sent immediately, bounded only by `MAX_IN_FLIGHT`; a crashed worker's leases stay `in_flight` |
| Circuit breaker, auto-disable, DLQ replay, `/enable` | M2 | No breaker statements in record |
| SSRF policy (registration and dial-time) | M3 | Basic URL shape check in `hookctl` only; dialer `Control` is nil |
| Secret rotation, `pkg/verify` | M3 | `prev_secret_*` is never written, but LoadJobs and the signer handle it |
| Metrics, per-tenant ingest rate limit | M4 / later | — |
| Endpoint/attempt API routes, dashboard | M5 | Endpoints created via `hookctl` |
| Retention and purge jobs | later | — |

---

## 3. Environment and verified facts

### 3.1 Machine
Step 1 copies these facts into `CLAUDE.md` (facts true on any machine) and `CLAUDE.local.md` (facts about this machine). For M1 this section stays the reference. From M2 on, those two files are.
- Windows 11, Git Bash (POSIX sh). Run every command below from Git Bash at the repo root.
- Go **1.27.3** locally. `go.mod` must say `go 1.26`: `go mod init` writes the local version, so run `go mod edit -go=1.26` right after. `go mod tidy` then keeps `go 1.26.0` (verified with all dependencies below).
- **Docker Desktop is running** (engine 29.10.1, Linux containers). testcontainers works against it (verified).
- **GNU Make 3.81** is installed at `/c/Program Files (x86)/GnuWin32/bin/make.exe` but is **not on PATH**. At the start of every shell session run:
  ```sh
  export PATH="/c/Program Files (x86)/GnuWin32/bin:$PATH"
  ```
  Make 3.81 is old. The Makefile must not use `.ONESHELL`, `$(file …)`, `$(let …)`, grouped targets (`&:`) or `!=`. Recipes run in Git's `sh` (verified), so write POSIX sh, one logical command per line or joined with `&&`. `make -n` (dry run) prints a harmless `process_begin: CreateProcess(NULL, "", ...) failed.` after the commands and still exits 0. That's a quirk of this Make build; real runs don't print it, so ignore it.
- **No C compiler on the host**, so `CGO_ENABLED=0` and `go test -race` can't run there. `make test` drops `-race` automatically when cgo is unavailable. **`make test-docker` runs the race tests locally** in a `golang:1.26` container (see §3.2). CI stays the final gate.
- `golangci-lint` isn't installed. The Makefile runs it with `go run …@v2.16.0`; the first run is slow, which is expected.
- `gh` is authenticated as the repo owner (`origin` = `https://github.com/fcalves233/captain_hook.git`).
- **Host port 5432 is taken** by a local PostgreSQL. Compose publishes its Postgres on **55432**. API on 8080 and receiver on 9000 are free.
- No Python. Use Go or sh for any scripting.

### 3.2 `make test` locally vs CI
- Local, host (`make test`): `go test -count=1 ./...`, with integration tests via testcontainers but without `-race`. Fast; use it while iterating.
- Local, container (`make test-docker`): `go vet ./...` and `go test -race -count=1 ./...` inside `golang:1.26`, which has gcc. This is the same Go minor version as `go.mod` and the same commands as CI. Run it before every push.
- CI (`ubuntu-latest`): `go test -race -count=1 ./...`.

How `make test-docker` works (verified by prototype 2026-12-12: Go 1.26.12 in `golang:1.26`, PG 18.7 via testcontainers v0.45.0, GNU Make 3.81 from Git Bash):
- It mounts Docker Desktop's socket (`/var/run/docker.sock`), so testcontainers starts Postgres and Ryuk as **sibling** containers on the host engine. That's Docker-outside-of-Docker, not Docker-in-Docker.
- testcontainers detects that it's in a container and connects through the bridge gateway (`172.17.0.1:<mapped port>`). No `TESTCONTAINERS_HOST_OVERRIDE` is needed. If a future Docker Desktop breaks this, set `TESTCONTAINERS_HOST_OVERRIDE=host.docker.internal` and record it in §10.
- `MSYS_NO_PATHCONV=1` stops Git Bash from rewriting `/var/run/docker.sock` and `/src` into Windows paths. `$(CURDIR)` (a `C:/…` path in Make 3.81) works as the bind-mount source.
- Named volumes `captainhook-gomod` and `captainhook-gocache` keep the module and build caches between runs, so only the first run downloads and compiles everything. `docker volume rm captainhook-gomod captainhook-gocache` resets them.
- The repo is bind-mounted, but `go vet` and `go test` default to `-mod=readonly`, so they never change `go.mod` or `go.sum`. Run `go get` and `go mod tidy` on the host only. If `git status` shows changes after `make test-docker`, treat that as a bug.

### 3.3 Pinned versions (all checked 2026-12-12)
| What | Version |
|---|---|
| `github.com/jackc/pgx/v5` | v5.13.0 |
| `github.com/pressly/goose/v3` | v3.30.2 |
| `github.com/google/uuid` | v1.6.0 |
| `github.com/testcontainers/testcontainers-go` and `…/modules/postgres` | v0.45.0 |
| golangci-lint | v2.16.0 (**v2 config format**) |
| `golangci/golangci-lint-action` | v9 |
| `actions/checkout` / `actions/setup-go` | v7 / v7 |
| Images | `postgres:18` (PG 18.7), `golang:1.26`, `gcr.io/distroless/static-debian13:nonroot` |

No other third-party dependencies in M1. Use the standard library for everything else: `net/http` ServeMux patterns, `log/slog`, `flag`, `crypto/*`, `math/big`, `math/rand/v2`.

### 3.4 Verified by prototype (2026-12-12, PG 18.7 in testcontainers)
These worked as written, so don't spend time re-deriving them:
```go
ctr, err := postgres.Run(ctx, "postgres:18",
    postgres.WithDatabase("ch"), postgres.WithUsername("ch"), postgres.WithPassword("ch"),
    postgres.BasicWaitStrategies())
defer testcontainers.TerminateContainer(ctr)
dsn, err := ctr.ConnectionString(ctx, "sslmode=disable")

db, _ := sql.Open("pgx", dsn)                         // import _ "github.com/jackc/pgx/v5/stdlib"
p, err := goose.NewProvider(goose.DialectPostgres, db, migrationsFS) // fs.FS with *.sql at its root
_, err = p.Up(ctx)                                    // p.Down(ctx) rolls back one

err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error { ... })    // commit/rollback helper
```
- `uuid.UUID` (google) works directly as a pgx argument and scan target, including `= ANY($1)` with a `[]uuid.UUID`.
- `[]string` ↔ `TEXT[]`, `[]byte` ↔ `BYTEA`, and a `map[string]string` argument is stored into `JSONB`.
- The full §4 DDL migrates up, down and up under goose without `StatementBegin` annotations.
- Ingest SQL (§5.1) works. On an idempotency conflict, `QueryRow(...).Scan` returns `pgx.ErrNoRows`.
- The simple claim SQL (Step 10) with 8 concurrent claimers over 50 rows produced 0 duplicate claims.
- The fenced failure update (§5.6) updates 1 row, and a second write with the same `lease_seq` updates 0. Pass `$4` as `float64` and `$3` as a Go `string`.
- **Postgres `TEXT` rejects NUL bytes** (`SQLSTATE 22021`). Strip `\x00` from anything written to a `TEXT` column that comes from the network (response snippets, error messages).
- Standard Webhooks test vector (HMAC recomputed and matched):
  - secret `whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw`
  - msg id `msg_p5jXN8AQM9LWM0D4loKWxJek`, timestamp `1614265330`
  - body `{"test": 2432232314}` (exact bytes, with the space)
  - signature `v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE=`

---

## 4. Repository layout after M1

```text
.gitattributes             # * text=auto eol=lf
.gitignore
.dockerignore
.golangci.yml
Makefile
README.md                  # M1 quickstart
go.mod / go.sum            # module github.com/fcalves233/captain_hook, go 1.26
CLAUDE.md                  # project guidance for Claude Code (CLAUDE.local.md is gitignored)
.github/workflows/ci.yml
cmd/api/main.go
cmd/worker/main.go
cmd/hookctl/main.go        # + small files per command group if wanted
cmd/receiver/main.go
internal/config/           # config.go, config_test.go
internal/store/            # store.go (Store, DBTX, InTx), tenants.go, apikeys.go,
                           # endpoints.go, events.go, attempts.go, logs.go, *_test.go
internal/store/pgtest/     # pgtest.go: testcontainers harness
internal/httpx/            # JSON + error response helpers shared by auth and api
internal/auth/             # keys.go, middleware.go, scopes.go, *_test.go
internal/endpoints/        # URL check + Create (generate, encrypt, insert); used by hookctl and tests
internal/secrets/          # keyring.go, keyring_test.go
internal/sign/             # sign.go, sign_test.go
internal/ingest/           # validate.go, envelope.go, service.go, *_test.go
internal/api/              # server.go, events.go, health.go, errors.go, middleware.go, *_test.go
internal/disp/             # worker.go, deliver.go, classify.go, backoff.go, record.go, *_test.go
migrations/                # embed.go (FS, Up, Down, Status), 00001_init.sql
test/e2e/                  # e2e_test.go
deploy/Dockerfile
deploy/docker-compose.yml
docs/plan-m1.md            # this file
```
`internal/disp` must not import `internal/api` or `internal/ingest`, and `internal/ingest` must not import `internal/api`.

---

## 5. Cross-cutting conventions

- **IDs:** `uuid.UUID` everywhere in Go. Event and endpoint IDs come from `uuid.NewV7()` in the app. Every other ID comes from the DB default (`RETURNING id`).
- **Time:** the DB clock for leases and `next_attempt_at` (`NOW()` in SQL). The app clock only for the envelope `timestamp`, `webhook-timestamp` and durations. JSON times are RFC 3339 in UTC (`time.Time` marshalled after `.UTC()`).
- **SQL lives in `internal/store`**, as `const` strings next to the function that runs them. Functions that must run inside a caller's transaction take a `store.DBTX`:
  ```go
  type DBTX interface {
      Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
      Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
      QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
  }
  type Store struct{ Pool *pgxpool.Pool }
  func Open(ctx context.Context, dsn string) (*Store, error)   // pgxpool.New + Ping
  func (s *Store) InTx(ctx context.Context, fn func(pgx.Tx) error) error // pgx.BeginFunc
  ```
- **Errors:** wrap with `fmt.Errorf("…: %w", err)`. Domain errors are sentinel values or typed errors in their package. Detect Postgres errors with `errors.As(err, &pgErr)` (`*pgconn.PgError`): `23505` unique violation, `23503` foreign-key violation.
- **Logging:** `slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: lvl}))`, set as the default in every `main`. Field names: `tenant_id`, `endpoint_id`, `attempt_id`, `event_id`, `worker_id`, `request_id`, `err`. Never log secrets, API keys or signatures.
- **Contexts:** every DB and HTTP call takes a `ctx`. No `context.Background()` outside `main`, tests and the documented `hardStop`.
- **Binaries:** `ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)`. Config errors print to stderr and `os.Exit(1)`.
- **Tests:**
  - Unit tests are table-driven and need no Docker.
  - Integration tests use `pgtest` (Step 4), **never call `t.Parallel()`**, and get a freshly truncated DB per test.
  - Use `httptest` servers for HTTP peers.
  - No sleeps longer than needed: poll with a deadline (`waitFor(t, 10*time.Second, cond)` helper in each package that needs it).

---

## 6. Steps

Each step lists its files, contracts, tests and the commit. "Verify" means: `make build && make lint && make test` pass, then `make test-docker` passes before the step's push, plus anything listed for that step.

### Step 1 — Scaffolding, Makefile, CI
**Files:** `go.mod`, `.gitattributes`, `.gitignore`, `.dockerignore`, `.golangci.yml`, `Makefile`, `.github/workflows/ci.yml`, a placeholder `README.md` (one paragraph plus a link to SPEC.md), `CLAUDE.md`, and `CLAUDE.local.md` (gitignored, never committed).

- `go mod init github.com/fcalves233/captain_hook && go mod edit -go=1.26`. Add dependencies as steps need them, at the pinned versions (§3.3).
- `.gitattributes`: `* text=auto eol=lf`.
- `.gitignore`: `/bin/`, `*.exe`, `*.test`, `*.out`, `.env`, `coverage.*`, `CLAUDE.local.md`.
- `.dockerignore`: `.git`, `bin`, `docs`, `*.md`, `.github`.
- `.golangci.yml` (v2 format):
  ```yaml
  version: "2"
  linters:
    default: standard          # errcheck, govet, ineffassign, staticcheck, unused
    enable: [bodyclose, errorlint, misspell, noctx, rowserrcheck, sqlclosecheck, unconvert]
  formatters:
    enable: [gofmt, goimports]
  ```
- `Makefile` (Make 3.81 compatible):
  ```make
  GOLANGCI_LINT ?= go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.16.0
  COMPOSE := docker compose -f deploy/docker-compose.yml
  RACE := $(shell [ "$$(go env CGO_ENABLED)" = "1" ] && echo -race)
  # Race tests in Linux (see §3.2). MSYS_NO_PATHCONV stops Git Bash rewriting the container paths.
  GO_IMAGE ?= golang:1.26
  DOCKER_GO := MSYS_NO_PATHCONV=1 docker run --rm \
  	-v /var/run/docker.sock:/var/run/docker.sock \
  	-v "$(CURDIR)":/src -w /src \
  	-v captainhook-gomod:/go/pkg/mod -v captainhook-gocache:/root/.cache/go-build \
  	$(GO_IMAGE)

  .PHONY: build test test-unit test-docker lint fmt up down logs seed
  build:
  	go build ./...
  test:
  	go test $(RACE) -count=1 ./...
  test-unit:
  	CAPTAINHOOK_SKIP_INTEGRATION=1 go test -count=1 ./...
  test-docker:
  	$(DOCKER_GO) sh -c "go vet ./... && go test -race -count=1 ./..."
  lint:
  	$(GOLANGCI_LINT) run ./...
  fmt:
  	$(GOLANGCI_LINT) fmt ./...
  up:
  	$(COMPOSE) up -d --build
  down:
  	$(COMPOSE) down -v
  logs:
  	$(COMPOSE) logs -f
  seed:
  	$(COMPOSE) run --rm hookctl seed --receiver-url http://receiver:9000/demo
  ```
  `up`, `down`, `logs` and `seed` only work from Step 13. Until then they fail, which is fine.
- `.github/workflows/ci.yml`: triggers on `push` to any branch and on `pull_request` to `main`. Two jobs on `ubuntu-latest`:
  - `lint`: `actions/checkout@v7`, `actions/setup-go@v7` with `go-version-file: go.mod`, `golangci/golangci-lint-action@v9` with `version: v2.16.0`.
  - `test`: checkout, setup-go, `go vet ./...`, `go test -race -count=1 ./...`. Docker is preinstalled on the runner, so testcontainers works.
- Add a trivial `doc.go` in `internal/config` so `./...` matches at least one package.
- `CLAUDE.md` (committed). Write it last, after the Makefile targets above work, so it describes only commands that exist. It's loaded into every future Claude Code session, so keep it under about 60 lines and include only what a session can't easily work out from the code. It holds facts true on any machine:
  - One line on what the project is, with links to `SPEC.md` (the source of truth) and `docs/plan-m1.md`.
  - **Commands:** one line each for `make build`, `test`, `test-unit`, `test-docker`, `lint`, `fmt`, `up`, `down`, `logs`, `seed`. Run `make test-docker` before every push. CI is the final race gate.
  - **Toolchain rules:**
    - `go.mod` stays at `go 1.26`; if a tool bumps it, run `go mod edit -go=1.26`.
    - The Makefile must stay GNU Make 3.81 compatible: no `.ONESHELL`, `$(file …)`, `$(let …)`, `&:` or `!=`.
    - Recipes and scripts are POSIX sh or Go, never Python.
    - Run `go get` and `go mod tidy` on the host, never inside the `test-docker` container.
  - **Tests:**
    - Integration tests use `internal/store/pgtest` and never call `t.Parallel()`.
    - `CAPTAINHOOK_SKIP_INTEGRATION=1` is the only allowed skip.
    - Never disable or weaken a test, a lint rule or a CI job to get a pass.
  - **Package rules:** `internal/disp` must not import `internal/api` or `internal/ingest`; `internal/ingest` must not import `internal/api`. SQL lives in `internal/store`.
  - A closing line: machine-specific setup is in `CLAUDE.local.md`, if present.
- `CLAUDE.local.md` (gitignored). Facts true only on this machine, taken from §3.1:
  - Windows 11 with Git Bash.
  - The `export PATH="/c/Program Files (x86)/GnuWin32/bin:$PATH"` line for Make.
  - There's no C compiler, so use `make test-docker` for `-race`.
  - Docker Desktop must be running.
  - Host port 5432 is taken by a local PostgreSQL, so compose publishes Postgres on 55432.
  - Local Go is 1.27.3 while `go.mod` is 1.26.
  - golangci-lint isn't installed; it runs through `go run`.
  - `MSYS_NO_PATHCONV=1` is needed for Docker paths in Git Bash.
  - `make -n` prints a harmless `CreateProcess` error.

**Verify:** `make build`, `make lint`, `make test` and `make test-docker` pass, and `git status` is clean after `make test-docker`. `git check-ignore CLAUDE.local.md` prints the path, and `git ls-files CLAUDE.md` lists it after the commit. Push, open the draft PR, and confirm both CI jobs are green.
**Commit:** `M1 step 1: scaffolding, Makefile, CI`

### Step 2 — `internal/config`
Every loader takes `getenv func(string) string` (`os.Getenv` in `main`, a map in tests) and returns a validated struct.

| Env var (`CAPTAINHOOK_` prefix) | Type | Default | Used by |
|---|---|---|---|
| `DATABASE_URL` | string | **required** | api, worker, hookctl |
| `LOG_LEVEL` | `debug\|info\|warn\|error` | `info` | all |
| `HTTP_ADDR` | string | `:8080` | api |
| `KEYS` | `v:b64,v:b64` | **required** for worker; optional for hookctl (only `endpoint create` and `seed` need it, and they error clearly when it's missing) | worker, hookctl |
| `ACTIVE_KEY` | int | same as `KEYS` | worker, hookctl |
| `ALLOW_HTTP` | bool | `false` | hookctl (URL check) |
| `BATCH_SIZE` | int > 0 | `32` | worker |
| `MAX_IN_FLIGHT` | int > 0 | `256` | worker |
| `POLL_INTERVAL` | duration | `1s` | worker |
| `LEASE_TTL` | duration | `30s` | worker |
| `MAX_QUEUE_WAIT` | duration | `5s` | worker (only in the invariant in M1) |
| `REQUEST_TIMEOUT` | duration | `10s` | worker |
| `RECORD_TIMEOUT` | duration | `5s` | worker |
| `SHUTDOWN_GRACE` | duration | `20s` | worker |
| `RECEIVER_ADDR` | string | `:9000` | receiver |

```go
type API      struct { DatabaseURL, HTTPAddr string; LogLevel slog.Level }
type Worker   struct { DatabaseURL string; LogLevel slog.Level; Keys string; ActiveKey int
                       BatchSize, MaxInFlight int
                       PollInterval, LeaseTTL, MaxQueueWait, RequestTimeout, RecordTimeout, ShutdownGrace time.Duration }
type Hookctl  struct { DatabaseURL string; LogLevel slog.Level; Keys string; ActiveKey int; AllowHTTP bool }
type Receiver struct { Addr string; LogLevel slog.Level }
func LoadAPI(getenv func(string) string) (API, error)   // likewise LoadWorker, LoadHookctl, LoadReceiver
```
- Durations use `time.ParseDuration`, bools `strconv.ParseBool`, ints `strconv.Atoi`. An error names the variable, e.g. `CAPTAINHOOK_LEASE_TTL: invalid duration "x"`.
- `LoadWorker` enforces `MaxQueueWait + RequestTimeout + RecordTimeout < LeaseTTL` (strict) and rejects any non-positive duration or int.
- Config **doesn't parse** `KEYS`. `secrets.ParseKeyring` (Step 5) does that, and `main` calls it at startup so a bad keyring fails before work starts.

**Tests (unit):** defaults applied; each type parses; invalid values are named in the error; required vars missing; the invariant accepts the defaults (5+10+5 < 30), rejects equality (e.g. `LEASE_TTL=20s`) and rejects violation.
**Commit:** `M1 step 2: config`

### Step 3 — Migrations
- `migrations/00001_init.sql`: `-- +goose Up`, then SPEC §4's DDL **verbatim**, then `-- +goose Down` and `DROP TABLE delivery_logs, workers, delivery_attempts, events, endpoints, api_keys, tenants;`.
- `migrations/embed.go`:
  ```go
  //go:embed *.sql
  var FS embed.FS
  func Up(ctx context.Context, dsn string) error       // opens database/sql "pgx", goose.NewProvider(goose.DialectPostgres, db, FS), Up
  func Down(ctx context.Context, dsn string) error     // one step
  func Status(ctx context.Context, dsn string, w io.Writer) error // one line per migration: version, state
  ```
  The `.sql` files sit at the root of `FS`, so no `fs.Sub` is needed.
- **No tests in this step.** Its integration test needs the `pgtest` harness, so it is written in Step 4. Verify with `make build && make lint` only.
**Commit:** `M1 step 3: migrations`

### Step 4 — `internal/store` foundation and the `pgtest` harness
- `store.go`: `DBTX`, `Store`, `Open`, `InTx` as in §5.
- `pgtest` (imports `migrations`, **not** `store`, to avoid an import cycle):
  ```go
  // In each integration test package:
  //   func TestMain(m *testing.M) { os.Exit(pgtest.Run(m)) }
  func Run(m *testing.M) int                 // starts one postgres:18 container per package, runs migrations.Up, runs m, terminates the container
  func DSN(t *testing.T) string              // skips if integration is disabled
  func Pool(t *testing.T) *pgxpool.Pool      // TRUNCATE tenants, workers RESTART IDENTITY CASCADE, then returns a shared pool
  ```
  - If `CAPTAINHOOK_SKIP_INTEGRATION=1`, `Run` starts no container, and `DSN`/`Pool` call `t.Skip("integration tests disabled")`.
  - Otherwise, a container start failure makes `Run` print the error and return 1. **Never silently skip because Docker is missing.**
  - Truncating `tenants` cascades to every table except `workers`, hence both names.
- **Tests (integration):**
  - `store`: `InTx` commits on nil and rolls back on error (insert a tenant, return an error, then check the count is 0).
  - `migrations` (test in the `migrations_test` package, using `pgtest.DSN`): the harness has already run Up; check that every §4 table exists via `to_regclass`; `Down`, then `to_regclass('public.tenants') IS NULL`; `Up` again succeeds.
**Commit:** `M1 step 4: store foundation and pgtest`

### Step 5 — `internal/secrets` and `internal/sign`
**secrets**
```go
type Keyring struct { /* version → cipher.AEAD, active version */ }
func ParseKeyring(keys string, active int) (*Keyring, error)
func (k *Keyring) Encrypt(plaintext, aad []byte) (ciphertext []byte, version int, err error)
func (k *Keyring) Decrypt(ciphertext []byte, version int, aad []byte) ([]byte, error)
```
- `keys` format: comma-separated `<version>:<base64>`. The version is an int ≥ 1, unique within the list. Base64 is **standard encoding with padding** and must decode to **exactly 32 bytes**. Surrounding whitespace is trimmed. `active` must be one of the versions.
- AES-256-GCM. `ciphertext = nonce(12 random bytes) || gcm.Seal(nil, nonce, plaintext, aad)`. Decrypt rejects input shorter than 12 + 16 bytes.
- **AAD = the endpoint UUID's 16 raw bytes (`id[:]`)**. **Plaintext = the full `whsec_…` string** as bytes.
- Error messages never include key material.

**sign**
```go
func NewSecret() (string, error)                         // "whsec_" + base64.StdEncoding(32 random bytes)
func ParseSecret(s string) ([]byte, error)               // requires "whsec_" prefix; StdEncoding decode; non-empty
func Sign(keys [][]byte, msgID string, ts int64, body []byte) string
```
- `Sign` computes `base64.StdEncoding(HMAC-SHA256(key, msgID + "." + strconv.FormatInt(ts,10) + "." + body))` for each key and joins the `v1,<sig>` entries with single spaces, in the order given (current key first).

**Tests (unit):**
- secrets: round-trip; wrong AAD fails; unknown version fails; tampered byte fails; two encryptions of the same plaintext differ; a keyring with two versions decrypts both; parse errors for bad base64, wrong length, duplicate version, missing active.
- sign: the §3.4 test vector (exact string); two keys give two space-separated entries; `ParseSecret` errors; `NewSecret` output parses to 32 bytes.

**Commit:** `M1 step 5: secrets and signing`

### Step 6 — `internal/auth`
**Key format** (SPEC §6.1): `ch_<prefix>_<secret>`
- prefix = `hex.EncodeToString(4 random bytes)`, so 8 lowercase hex chars.
- secret = `new(big.Int).SetBytes(32 random bytes).Text(62)`, left-padded with `'0'` to exactly **43** characters. (`big.Int.Text(62)` uses `0-9a-zA-Z`; 62^43 > 2^256, so 43 always fits.)
- `key_hash = sha256.Sum256([]byte(secret))`: the hash of the 43-character secret **string**.

```go
func GenerateKey() (full, prefix string, hash []byte, err error)
func ParseKey(full string) (prefix, secret string, err error) // exactly "ch_" + 8 [0-9a-f] + "_" + 43 [0-9A-Za-z]
type Principal struct { TenantID, KeyID uuid.UUID; Scopes []string }
func (p Principal) Has(scope string) bool
var KnownScopes = []string{"events:write", "endpoints:manage", "attempts:read", "attempts:replay", "dashboard"}

// CreateKey generates a key, inserts it (nil scopes = DB default), retries up to 3 times on a
// prefix collision (23505 on api_keys.prefix), and returns the full key once.
func CreateKey(ctx context.Context, st *store.Store, tenantID uuid.UUID, name string, scopes []string) (id uuid.UUID, full string, err error)

type Authenticator struct { Store *store.Store }
func (a *Authenticator) Authenticate(ctx context.Context, header string) (Principal, error) // ErrUnauthorized
func (a *Authenticator) Require(scope string, next http.Handler) http.Handler
func PrincipalFrom(ctx context.Context) (Principal, bool)
```
- Header must be `Bearer <key>` (case-insensitive scheme per RFC 9110, single space). Any problem (missing, malformed, unknown prefix, hash mismatch, revoked) → `ErrUnauthorized` → **401 `unauthorized`, message `invalid API key`**. When the prefix is unknown, still compare against a fixed dummy hash, so a missing prefix takes as long as a wrong secret.
- Hash compare: `subtle.ConstantTimeCompare`.
- Authenticated but missing the scope → **403 `forbidden`**, message `API key lacks scope <scope>`.
- `last_used_at` is updated after successful auth in a goroutine with `context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)`. Errors are logged.
- `Require` writes errors with the API error helper. To avoid an import cycle, define the tiny JSON error writer in a small shared package `internal/httpx` (`httpx.Error(w, status, code, msg)`, `httpx.JSON(w, status, v)`) used by both `auth` and `api`.

**Store functions (`apikeys.go`):**
```sql
-- InsertAPIKey (scopes NULL → column default)
INSERT INTO api_keys (tenant_id, name, prefix, key_hash, scopes)
VALUES ($1, $2, $3, $4, COALESCE($5::text[], '{events:write,endpoints:manage,attempts:read,attempts:replay}'))
RETURNING id;
-- GetAPIKeyByPrefix
SELECT id, tenant_id, key_hash, scopes, revoked_at FROM api_keys WHERE prefix = $1;
-- TouchAPIKey
UPDATE api_keys SET last_used_at = NOW()
WHERE id = $1 AND (last_used_at IS NULL OR last_used_at < NOW() - interval '1 minute');
```
(The `COALESCE` repeats the column default because an explicit NULL would bypass it; keep the two in sync.)

**Tests:**
- Unit: generate → parse round-trip; length/charset of every part; a table of malformed keys rejected; `Has`.
- Integration: valid key → Principal; wrong secret, unknown prefix, revoked → `ErrUnauthorized`; `Require` gives 401 without a header, 403 with a missing scope, and calls `next` with the right scope; `TouchAPIKey` doesn't update twice within a minute.

**Commit:** `M1 step 6: API keys and auth`

### Step 7 — Tenant/endpoint store functions and `hookctl`
**Store:**
```sql
-- InsertTenant
INSERT INTO tenants (name) VALUES ($1) RETURNING id;
-- InsertEndpoint (id app-side, uuid v7)
INSERT INTO endpoints (id, tenant_id, url, subscribed_event_types, secret_enc, secret_key_version,
                       rate_limit_rps, max_concurrency)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8);
```
A foreign-key violation (`23503`) on `tenant_id` → `store.ErrTenantNotFound`.

**`internal/endpoints`** (importable, so `hookctl`, the disp tests and the e2e test all create endpoints the same way):
```go
type Params struct { TenantID uuid.UUID; URL, Description string; EventTypes []string; RPS, Concurrency int }
func ValidateURL(raw string, allowHTTP bool) error
func Create(ctx context.Context, st *store.Store, kr *secrets.Keyring, p Params, allowHTTP bool) (id uuid.UUID, secret string, err error)
```
`Create`: validate the URL and types → `id := uuid.NewV7()` → `secret := sign.NewSecret()` → `ct, ver := kr.Encrypt([]byte(secret), id[:])` → `store.InsertEndpoint` → return the id and secret. `RPS`/`Concurrency` of 0 mean the defaults 25/8.

**URL check (M1 only, SSRF comes in M3):** `url.Parse` succeeds; scheme is `https`, or `http` when `ALLOW_HTTP`; host non-empty; no userinfo; no fragment; at most 2048 chars. Event types given with `--types` must each match the ingest type rule (`^[a-zA-Z0-9._-]{1,128}$`).

**CLI** (stdlib `flag`, one `FlagSet` per subcommand). Usage: `hookctl <group> <action> [flags]`. Results go to stdout as **`key=value` lines**; logs and errors go to stderr. Exit codes: 0 ok, 1 error, 2 usage.

| Command | Flags | stdout |
|---|---|---|
| `migrate up` / `migrate down` / `migrate status` | — | status lines for `status`; nothing otherwise |
| `tenant create` | `--name` (required) | `tenant_id=<uuid>` |
| `apikey create` | `--tenant` (required), `--name` (required), `--scopes a,b` (optional; each must be in `KnownScopes`) | `api_key_id=<uuid>`, `api_key=<full key>` |
| `endpoint create` | `--tenant`, `--url` (required), `--types a,b`, `--description`, `--rps` (25), `--concurrency` (8) | `endpoint_id=<uuid>`, `endpoint_secret=<whsec_…>` |
| `seed` | `--receiver-url` (required), `--name` (`demo`) | all of the above for a new tenant, then `curl=<ready-to-run curl command>` |

- `seed` creates the tenant, an API key with scopes `events:write,endpoints:manage,attempts:read,attempts:replay,dashboard`, and one endpoint subscribed to all types at `--receiver-url`. Running it twice creates a second demo tenant, which is fine.
- The `curl=` line targets `http://localhost:8080/v1/events`.
- `migrate` needs only `DATABASE_URL`, so `migrate` must not require `KEYS`. Load the Hookctl config but parse the keyring only for commands that need it (`endpoint create`, `seed`). Make `LoadHookctl` leave `KEYS`/`ACTIVE_KEY` optional, and have those commands error clearly when they're missing.

**Tests (unit, `internal/endpoints`):** `ValidateURL` table.
**Tests (integration, `cmd/hookctl`):** factor the command logic into `run(ctx, args []string, getenv func(string) string, stdout, stderr io.Writer) int` and test it:
- `tenant create` → `apikey create` → `endpoint create` produces parseable output, and the rows exist.
- The stored `secret_enc` decrypts with AAD = endpoint id back to the printed secret.
- A bad URL (`ftp://`, `http://` without `ALLOW_HTTP`, userinfo) → exit 1.
- An unknown scope → exit 1. A missing tenant → exit 1.
- `seed` output contains all keys.

**Commit:** `M1 step 7: hookctl bootstrap`

### Step 8 — `internal/ingest`
```go
type Service struct { Store *store.Store; Now func() time.Time }  // Now defaults to time.Now
type Result struct { EventID uuid.UUID; Created bool; Attempts int }
type ValidationError struct{ Msg string }        // → 400 invalid_request
var ErrPayloadTooLarge = errors.New(...)         // → 413 payload_too_large
var ErrIdempotencyKeyReused = errors.New(...)    // → 409 idempotency_key_reused
func (s *Service) Ingest(ctx context.Context, tenantID uuid.UUID, idempotencyKey string, body []byte) (Result, error)
```
**Validation and envelope** (SPEC §5.1):
1. Decode `body` with `json.NewDecoder(bytes.NewReader(body))` and `DisallowUnknownFields()` into `struct{ Type *string; Timestamp *string; Data json.RawMessage }` (JSON tags `type`, `timestamp`, `data`). Then require that a second `Decode` returns `io.EOF` (no trailing data). Malformed JSON, unknown field or trailing data → `ValidationError`.
2. `type`: present and matches `^[a-zA-Z0-9._-]{1,128}$`.
3. `data`: present and an object. After `bytes.TrimSpace`, the first byte is `{` (this rejects `null`, arrays and scalars). `json.RawMessage` already holds the exact input bytes, so don't re-encode it.
4. `timestamp`: if present, `time.Parse(time.RFC3339Nano, s)`, otherwise `s.Now()`. Then `.UTC().Truncate(time.Second)`. Past and future values are accepted.
5. `idempotencyKey`: empty means none; more than 255 bytes → `ValidationError`.
6. Envelope bytes: `{"type":` + `json.Marshal(type)` + `,"timestamp":"` + `ts.Format(time.RFC3339)` + `","data":` + data + `}`. More than 262144 bytes → `ErrPayloadTooLarge`.
7. `request_hash = sha256.Sum256(body)`.

**Transaction** (`store.InTx`), using SPEC §5.1's SQL verbatim:
- `id := uuid.NewV7()`. Insert the event with `idempotency_key` as `*string` (nil when empty) and `occurred_at = ts`.
- `pgx.ErrNoRows` (a conflict) → `SELECT id, request_hash FROM events WHERE tenant_id = $1 AND idempotency_key = $2`.
  - Same hash → `Result{EventID: existing, Created: false, Attempts: count}`, where `count = SELECT count(*) FROM delivery_attempts WHERE event_id = $1`.
  - Different hash → `ErrIdempotencyKeyReused`.
- Inserted → run the fan-out insert. `Result{Created: true, Attempts: int(tag.RowsAffected())}`.

**Tests:**
- Unit (table): every validation rule including unknown field, trailing data, `data: null`/`[]`/`1`, a 129-char type, bad charset, a bad timestamp, fractional seconds truncated, an offset timestamp converted to UTC, a 256-char key. The envelope bytes equal the expected string, and `data` keeps whitespace and key order exactly (e.g. `{ "b":1,  "a":2 }`). An oversize envelope gives `ErrPayloadTooLarge`.
- Fuzz: `FuzzValidate` with seeds from the table. It must never panic, and any accepted input's envelope must be valid JSON (`json.Valid`).
- Integration:
  - Fan-out respects subscriptions (empty = all, a match, a non-match) and skips inactive and soft-deleted endpoints (`is_active=false, deleted_at=NOW()`).
  - A tenant with no endpoints gives `Created: true, Attempts: 0`.
  - Repeating the same key with the same body returns the same id and adds no attempts.
  - Same key with a different body → `ErrIdempotencyKeyReused`.
  - The same key used by different tenants gives two events.
  - 16 goroutines posting the same key and body concurrently give exactly 1 event row, all results carry the same id, and exactly one has `Created: true`.

**Commit:** `M1 step 8: ingest and fan-out`

### Step 9 — `internal/api` and `cmd/api`
```go
type Server struct { Store *store.Store; Auth *auth.Authenticator; Ingest *ingest.Service; Log *slog.Logger }
func (s *Server) Handler() http.Handler
```
**Routes** (`http.ServeMux` patterns):
| Pattern | Auth | Behaviour |
|---|---|---|
| `POST /v1/events` | `events:write` | Body read through `http.MaxBytesReader(w, r.Body, 307200)`; a `*http.MaxBytesError` → 413. The key comes from the `Idempotency-Key` header. `202` (created) or `200` (repeat) with `{"id":"<uuid>","attempts":<n>}`. `Content-Type` isn't checked. |
| `GET /v1/events/{id}` | `attempts:read` | See below. A malformed UUID → 400 `invalid_request`. Not found **or another tenant's** → 404 `not_found`. |
| `GET /healthz` | none | `200 {"status":"ok"}`, no DB. |
| `GET /readyz` | none | `Pool.Ping` with a 2s timeout: `200 {"status":"ok"}` or `503 {"status":"unavailable"}`. |
| `/` (catch-all) | none | `404 not_found` JSON. |

**`GET /v1/events/{id}` response** (also written into SPEC §7):
```json
{
  "id": "…", "type": "invoice.paid", "idempotency_key": "inv-1" | null,
  "occurred_at": "2026-12-07T10:15:00Z", "created_at": "…",
  "payload": { …the exact envelope as sent on the wire… },
  "attempts": [
    {"id": "…", "endpoint_id": "…", "status": "delivered", "attempt_count": 1, "max_attempts": 15,
     "next_attempt_at": "…", "last_http_status": 200 | null, "last_error": null | "…",
     "delivered_at": "…" | null, "created_at": "…", "updated_at": "…"}
  ]
}
```
- `payload` is `payload_raw` embedded as `json.RawMessage`.
- Attempts are ordered by `created_at, id`.
- Store queries: `SELECT … FROM events WHERE id = $1 AND tenant_id = $2` and `SELECT … FROM delivery_attempts WHERE event_id = $1 ORDER BY created_at, id`.

**Errors:** `httpx.Error` writes `{"error":{"code":"…","message":"…"}}` with `Content-Type: application/json`.
- `ValidationError` → 400 with its message.
- Unexpected errors → log with `slog` (`err`, `request_id`), and respond 500 `internal` with message `internal error`. Never echo internal error text.

**Middleware** (outermost first): panic recovery (→ 500 `internal`) → request id (use `X-Request-Id` if present and ≤ 128 chars, otherwise 16 random hex; set it on the response) → access log (`method`, `path`, `status`, `duration_ms`, `request_id`; never headers) → mux. Auth wraps individual routes.

**`cmd/api`:**
- `config.LoadAPI`, `store.Open`, build the `Server`.
- `http.Server{Addr, Handler, ReadHeaderTimeout: 5s, ReadTimeout: 15s, WriteTimeout: 15s, IdleTimeout: 60s}`.
- On signal, `srv.Shutdown` with a 10s timeout, then close the pool.

**Tests (integration, `httptest.NewServer(s.Handler())`):**
- POST: 202 with the attempt count; a repeat gives 200 with the same id; a different body with the same key gives 409; invalid → 400 with an error JSON shape; > 300 KiB body → 413; no auth → 401; a key without `events:write` → 403.
- GET event: 200 shape incl. payload bytes; another tenant's event → 404; a bad UUID → 400; missing scope → 403.
- `healthz`/`readyz` 200. An unknown route → 404 JSON.

**Commit:** `M1 step 9: HTTP API`

### Step 10 — `internal/disp` and `cmd/worker`
**Store functions (`attempts.go`, `logs.go`):**
```sql
-- Claim (M1 simple version; replaced by SPEC §5.2's fair claim in M2)
WITH due AS (
    SELECT d.id
    FROM delivery_attempts d
    JOIN endpoints e ON e.id = d.endpoint_id
    WHERE d.status IN ('pending', 'retrying')
      AND d.next_attempt_at <= NOW()
      AND e.is_active
    ORDER BY d.next_attempt_at, d.id
    LIMIT $1
    FOR UPDATE OF d SKIP LOCKED
)
UPDATE delivery_attempts a
SET status = 'in_flight', locked_by = $2,
    locked_until = NOW() + make_interval(secs => $3),
    attempt_count = a.attempt_count + 1, lease_seq = a.lease_seq + 1, updated_at = NOW()
FROM due
WHERE a.id = due.id
RETURNING a.id, a.tenant_id, a.event_id, a.endpoint_id, a.attempt_count, a.max_attempts, a.lease_seq;
-- $1 int batch, $2 worker id, $3 float64 lease seconds

-- LoadJobs
SELECT a.id, ev.payload_raw, ev.created_at, en.url,
       en.secret_enc, en.secret_key_version,
       CASE WHEN en.prev_secret_expires_at > NOW() THEN en.prev_secret_enc END,
       CASE WHEN en.prev_secret_expires_at > NOW() THEN en.prev_secret_key_version END
FROM delivery_attempts a
JOIN events ev ON ev.id = a.event_id
JOIN endpoints en ON en.id = a.endpoint_id
WHERE a.id = ANY($1);

-- InsertDeliveryLog
INSERT INTO delivery_logs (tenant_id, attempt_id, endpoint_id, attempt_number, request_headers,
                           response_status, response_body_snip, duration_ms, error_message, lease_lost)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10);
```
The record success and failure updates are **SPEC §5.6's two fenced `UPDATE delivery_attempts` statements verbatim**. Don't run the breaker statements.

**Types.** Row types live in `store` (so `store` never imports `disp`). The interface lives in `disp`, and `*store.Store` satisfies it:
```go
// package store
type Claimed struct { AttemptID, TenantID, EventID, EndpointID uuid.UUID; AttemptCount, MaxAttempts int; LeaseSeq int64 }
type JobRow struct {
    AttemptID uuid.UUID; Payload []byte; EventCreatedAt time.Time; URL string
    SecretEnc []byte; SecretKeyVersion int
    PrevSecretEnc []byte; PrevSecretKeyVersion *int // nil unless a valid previous secret exists
}
type LogEntry struct {
    AttemptNumber int; RequestHeaders map[string]string; ResponseStatus *int
    BodySnippet *string; DurationMS int; ErrorMessage *string
}

// package disp
type Store interface {
    Claim(ctx context.Context, workerID string, n int, lease time.Duration) ([]store.Claimed, error)
    LoadJobs(ctx context.Context, ids []uuid.UUID) (map[uuid.UUID]store.JobRow, error)
    RecordSuccess(ctx context.Context, c store.Claimed, httpStatus int, log store.LogEntry) (leaseLost bool, err error)
    RecordFailure(ctx context.Context, c store.Claimed, nextStatus string, delay time.Duration,
        httpStatus *int, lastErr string, log store.LogEntry) (leaseLost bool, err error)
}
type Job struct { store.Claimed; Payload []byte; EventCreatedAt time.Time; URL string; Keys [][]byte } // Keys: current, then prev
```
`LogEntry.AttemptNumber` is `Claimed.AttemptCount`. `tenant_id`, `attempt_id` and `endpoint_id` come from `Claimed`. Each `Record*` runs one transaction: the fenced update (`RowsAffected() == 0` → `leaseLost = true`), then the log insert with `lease_lost = leaseLost`.

**Decrypt:** for each job, `keyring.Decrypt(secret_enc, version, endpointID[:])` → `sign.ParseSecret`. Same for prev when it's non-NULL. On failure: log at error level, then `RecordFailure` with status `retrying` (or `dead_letter` if exhausted), the delay from `nextDelay`, `last_error = "internal: cannot decrypt signing secret"`, and a log row with `duration_ms = 0`, no status and empty headers `{}`.

**Delivery** (`deliver.go`):
```go
func NewHTTPClient(control func(network, address string, c syscall.RawConn) error) *http.Client // control nil in M1
```
- Transport exactly as SPEC §5.3: `Proxy: nil`; dialer with `Timeout: 2s`, `KeepAlive: 30s`, `Control`; `TLSHandshakeTimeout: 2s`, `ResponseHeaderTimeout: 5s`, `ForceAttemptHTTP2: true`, `MaxIdleConns: 512`, `MaxIdleConnsPerHost: 32`, `IdleConnTimeout: 60s`, `DisableCompression: true`. `CheckRedirect` returns `http.ErrUseLastResponse`. No `Client.Timeout`; the per-request context covers it.
- Request: `POST` to the URL with `http.NewRequestWithContext(ctx(RequestTimeout from hardStop), …)` and body = payload bytes. Headers:
  - `content-type: application/json`
  - `webhook-id: <event id>`
  - `webhook-timestamp: <time.Now().Unix()>`
  - `webhook-signature: sign.Sign(keys, eventID.String(), ts, payload)`
  - `user-agent: CaptainHook/1.0`
- Response:
  - Snippet: read up to 4096 bytes (`io.ReadAll(io.LimitReader(body, 4096))`), then `io.Copy(io.Discard, io.LimitReader(body, 64<<10))`, then close.
  - Sanitise the snippet: cut a trailing incomplete UTF-8 sequence, `strings.ToValidUTF8(s, "�")`, and remove every `\x00`.
- `Result{Status int /*0 if no response*/; Location, RetryAfterRaw string; Snippet string; Err error; Duration time.Duration}`.
- Log `request_headers`: the sent headers as `map[string]string` with lowercase names, **without `webhook-signature`**.
- Error text written to the DB: `err.Error()`, NULs removed, truncated to 1024 bytes on a UTF-8 boundary. If `errors.Is(err, context.DeadlineExceeded)` or a `net.Error` reports `Timeout()`, prefix it with `timeout: `.

**Classification** (`classify.go`, pure function):
| Condition | Outcome | `last_error` |
|---|---|---|
| 200–299 | delivered | NULL |
| 408, 425, 429, 500–599 | retry | `HTTP <code>` |
| 302, 303, 307 | retry | `HTTP <code>: temporary redirect to <Location>` |
| 301, 308 | dead_letter | `endpoint URL moved permanently to <Location>` |
| any other status | dead_letter | `HTTP <code>` |
| transport error / timeout (`Status == 0`) | retry | error text |

Then, if the outcome is retry and `AttemptCount >= MaxAttempts`, make it `dead_letter` with `last_error = "retries exhausted: " + <reason>`.

**Retry-After** (`ParseRetryAfter(raw string, now time.Time) time.Duration`): a non-negative integer is seconds; otherwise `http.ParseTime`, giving `max(0, t - now)`; anything else gives 0. It's honoured on any retry where the header is present.

**Backoff** (`backoff.go`): SPEC §5.5's `nextDelay` verbatim, with the random source injectable for tests (`func(n int64) int64`, default `rand.Int64N`). The delay is passed to SQL as `delay.Seconds()` (float64).

**Worker** (`worker.go`):
```go
type Worker struct { /* cfg config.Worker, store Store, keyring *secrets.Keyring, client *http.Client, id string, inFlight atomic.Int64, wg sync.WaitGroup */ }
func New(cfg config.Worker, st Store, kr *secrets.Keyring, client *http.Client, log *slog.Logger) *Worker
func (w *Worker) Run(ctx context.Context) error // returns after ctx is cancelled and in-flight work is drained (or the grace period expires)
```
- `id = hostname + "-" + 6 random hex chars`.
- Loop:
  - Run a round immediately, then on every `POLL_INTERVAL` tick.
  - A round calls `claimAndDispatch` repeatedly while it returns a full batch (`n == requested`). It stops on a short batch, when saturated (requested `n <= 0`) or on error (log the error and wait for the next tick).
- `claimAndDispatch` follows the SPEC §5.3 shape: `n = min(BatchSize, MaxInFlight - inFlight)`, `Claim`, `LoadJobs`, and one goroutine per job. A claimed ID missing from `LoadJobs` is logged and skipped; its lease isn't recovered until M2's sweeper.
- Per job: build the `Job` (decrypt), deliver with `hardStop`, classify, and record with `context.WithTimeout(context.WithoutCancel(ctx), RecordTimeout)`. A `leaseLost == true` result is a `lease_lost` warning log. Record errors are logged at error level.
- Shutdown:
  - On `ctx.Done()`, stop claiming.
  - Wait for `wg` for up to `ShutdownGrace`.
  - If time runs out, cancel `hardStop`, wait for `wg` again for up to `RecordTimeout + 1s`, then return.
  - `hardStop` is the one `context.Background()`-derived context, created in `Run`.

**`cmd/worker`:** `config.LoadWorker`, `secrets.ParseKeyring`, `store.Open`, `NewHTTPClient(nil)`, `New(...).Run(ctx)`.

**Tests:**
- Unit:
  - The classification table (every row, plus exhaustion turning retry into dead_letter but never delivered into anything else).
  - `ParseRetryAfter` (seconds, date, past date, garbage).
  - `nextDelay`: with rand returning 0, the result is the max with Retry-After; with rand returning max, the result is the ceiling; never above `4h`; attempt 1 ceiling 30s, attempt 3 ceiling 2m.
  - Snippet sanitising (a multi-byte rune cut at 4096, invalid bytes, NULs).
  - Error truncation.
- Integration (`httptest` receiver + `pgtest`; the worker runs with `POLL_INTERVAL=50ms`; create rows via the store and auth/hookctl helpers):
  1. **200** → `delivered`, `delivered_at` set, `last_http_status=200`. One log row whose `request_headers` has `webhook-id`, `webhook-timestamp`, `content-type`, `user-agent` and no `webhook-signature`. The receiver saw a signature equal to `sign.Sign(key, id, ts, body)`, and the body equals `payload_raw` byte for byte.
  2. **503** → `retrying`, `next_attempt_at > NOW()`, `last_error = 'HTTP 503'`, `attempt_count = 1`.
  3. **429 with `Retry-After: 120`** → `retrying` with `next_attempt_at >= NOW() + 119s`.
  4. **410** → `dead_letter`.
  5. **301 with `Location`** → `dead_letter` with the moved-permanently message. The redirect isn't followed (the target handler sees no request).
  6. **307** → `retrying`.
  7. **Slow headers** (handler sleeps 6s) → `retrying` with `last_error` starting `timeout:`. Give this test a 30s budget.
  8. **Huge body** (10 MiB): the stored snippet is ≤ 4096 bytes and the worker doesn't hang.
  9. **Exhaustion:** `max_attempts = 1` (update the row before the worker starts) with a 503 → `dead_letter`, `retries exhausted: HTTP 503`.
  10. **Fencing:** claim via `Store.Claim` directly, bump `lease_seq` with SQL, then `RecordFailure` with the old `Claimed` → `leaseLost == true`, the row is unchanged, and the log row has `lease_lost = true`.
  11. **No duplicate claims:** insert 2,000 attempts, run 8 goroutines calling `Store.Claim` (batch 16) until empty, and check every `(id, lease_seq)` is unique and the total is 2,000.
  12. **Inactive endpoint:** its attempts are never claimed.
  13. **Graceful shutdown:** with a handler that takes 1s, cancel `ctx` right after the request starts. `Run` returns after the request finishes, and the attempt is `delivered`.

**Commit:** `M1 step 10: basic worker`

### Step 11 — `cmd/receiver`
- `config.LoadReceiver`. Routes:
  - `POST /{path...}`: read the body (limit 1 MiB). A missing `webhook-id` header → 400. Otherwise increment `counts[webhookID]` under a mutex, and log JSON `{"msg":"webhook received","webhook_id","path","type","count","duplicate":count>1}`, where `type` is a best-effort decode of the body's `type` field. Respond `200` with an empty body.
  - `GET /stats`: `{"total":<requests>,"unique":<distinct ids>,"duplicates":<total-unique>}`.
- No signature verification in M1 (`pkg/verify` comes in M3). Failure profiles come in M4.
- Factor out `newHandler() http.Handler`.
- **Tests (unit, `httptest`):** two posts with the same id → stats `{2,1,1}`; a missing header → 400.

**Commit:** `M1 step 11: demo receiver`

### Step 12 — Automated end-to-end test (`test/e2e`)
In one Go test process (integration, `pgtest`):
1. Start the receiver handler (`httptest.NewServer`), recording requests on a channel.
2. Create a tenant (`store.InsertTenant`), an API key (`auth.CreateKey`, default scopes) and an endpoint pointing at the receiver URL (`endpoints.Create`, `allowHTTP = true`). These are the same functions `hookctl` uses.
3. Start the API (`httptest.NewServer(api.Server.Handler())`) and `disp.Worker.Run` in a goroutine with `POLL_INTERVAL=50ms`.
4. `POST /v1/events` with `{"type":"invoice.paid","data":{"amount":42}}` and the key → 202, `attempts: 1`.
5. Within 10s the receiver gets exactly one request. Its `webhook-id` equals the event id, the signature verifies (recompute with `sign.Sign` using the endpoint secret), and its body equals the envelope.
6. Poll `GET /v1/events/{id}` until `attempts[0].status == "delivered"` (≤ 10s).
7. Cancel the worker context; `Run` returns within 5s.

This test **is** the automated M1 "done when".
**Commit:** `M1 step 12: end-to-end test`

### Step 13 — Docker, compose, README
- `deploy/Dockerfile`:
  ```dockerfile
  FROM golang:1.26 AS build
  WORKDIR /src
  COPY go.mod go.sum ./
  RUN go mod download
  COPY . .
  RUN CGO_ENABLED=0 go build -trimpath -o /out/ ./cmd/...
  FROM gcr.io/distroless/static-debian13:nonroot
  COPY --from=build /out/ /app/
  ```
- `deploy/docker-compose.yml` (project name `captainhook`, build context `..`, dockerfile `deploy/Dockerfile`, one image shared by all services):
  - An `x-env` anchor:
    - `CAPTAINHOOK_DATABASE_URL=postgres://captainhook:captainhook@postgres:5432/captainhook?sslmode=disable`
    - `CAPTAINHOOK_KEYS=1:<dev key>`, `CAPTAINHOOK_ACTIVE_KEY=1`
    - `CAPTAINHOOK_ALLOW_HTTP=true`
    Generate the dev key once with `openssl rand -base64 32` (available in Git Bash) and add the comment `# DEV ONLY — never use this key outside local compose`.
  - `postgres`: `postgres:18`, user/password/db `captainhook`, ports `55432:5432`, a named volume, healthcheck `pg_isready -U captainhook -d captainhook` (interval 2s, retries 30).
  - `migrate`: entrypoint `/app/hookctl`, command `migrate up`, `depends_on: postgres: condition: service_healthy`, `restart: "no"`.
  - `api`: entrypoint `/app/api`, ports `8080:8080`, `depends_on: migrate: condition: service_completed_successfully`.
  - `worker`: entrypoint `/app/worker`, `deploy: replicas: 2`, same `depends_on`.
  - `receiver`: entrypoint `/app/receiver`, ports `9000:9000`.
  - `hookctl`: entrypoint `/app/hookctl`, `profiles: ["tools"]`, `depends_on: migrate`. This service is what `make seed` runs.
- `README.md`: what M1 does, prerequisites, the quickstart from §7, how to run the tests, and a link to SPEC.md.
- Run the manual acceptance (§7) and keep its output for the PR description.

**Commit:** `M1 step 13: docker compose and README`

### Step 14 — Finish
- Make sure CI is green on the latest push. Fix and push until it is (§0.3 covers external failures).
- Update the implementation log (§10). Paste the §7 acceptance output into the PR description, plus a short summary of anything logged in §10.
- `gh pr ready`. Don't merge.

**Commit (if anything changed):** `M1 step 14: finish`

---

## 7. Manual compose acceptance (Step 13)

```sh
export PATH="/c/Program Files (x86)/GnuWin32/bin:$PATH"
make up
# wait for the API (up to 60s)
for i in $(seq 1 60); do curl -sf http://localhost:8080/readyz && break; sleep 1; done
make seed | tee /tmp/seed.txt          # key=value lines
KEY=$(grep '^api_key=' /tmp/seed.txt | cut -d= -f2-)
curl -sS -i -X POST http://localhost:8080/v1/events \
  -H "Authorization: Bearer $KEY" -H "Idempotency-Key: demo-1" \
  -d '{"type":"invoice.paid","data":{"amount":42}}'
# expect: HTTP/1.1 202, body {"id":"<uuid>","attempts":1}
ID=<id from the response>
sleep 3
curl -sS http://localhost:9000/stats
# expect: {"total":1,"unique":1,"duplicates":0}
curl -sS -H "Authorization: Bearer $KEY" http://localhost:8080/v1/events/$ID
# expect: attempts[0].status == "delivered", last_http_status 200
# repeat the POST with the same Idempotency-Key and body: expect HTTP 200, same id, stats unchanged
make down
```
Pass = all four expectations hold. If one fails, debug with `make logs`, fix, and re-run from `make up`.

---

## 8. Test inventory (summary)

| Package | Unit | Integration |
|---|---|---|
| config | parsing, defaults, invariant | — |
| migrations | — | up/down/up |
| store | — | `InTx` commit/rollback |
| secrets, sign | everything incl. the official vector | — |
| auth | key gen/parse | lookup, revoke, scopes, touch throttle |
| endpoints | URL validation | (via hookctl tests) |
| cmd/hookctl | — | all commands, URL/scope validation, decrypt round-trip |
| ingest | validation table, envelope bytes, fuzz | fan-out, idempotency, concurrency |
| api | — | every route and status code |
| disp | classify, Retry-After, backoff, snippet, error text | the 13 scenarios in Step 10 |
| cmd/receiver | stats, missing header | — |
| test/e2e | — | curl-equivalent path, end to end |

---

## 9. Decisions (agreed 2026-12-12)

| # | Topic | Decision |
|---|---|---|
| D1 | Secret encryption + signing (`secret_enc` is `NOT NULL`) | `internal/secrets` + basic signing move into M1; rotation + `pkg/verify` stay in M3 |
| D2 | How endpoints get created in M1 | `hookctl endpoint create` (and `hookctl seed`); `POST /v1/endpoints` waits for M5 |
| D3 | Claim query in M1 | Simple global `SKIP LOCKED` claim behind the `disp.Store` interface; fair claim in M2 |
| D4 | Retry behaviour in M1 | Full classification + `nextDelay` (with `Retry-After`) + fenced updates now; sweeper / release / breaker in M2 |
| D5 | Ingest request body | `{"type", "data", "timestamp"?}`; `occurred_at` = envelope `timestamp` = given value or now; `data` bytes kept exactly |
| D6 | Extra read routes in M1 | `GET /v1/events/{id}` (event + attempt statuses, scope `attempts:read`) |
| D7 | API key secret encoding | 32 random bytes → base62, fixed 43 chars; prefix 8 hex chars |
| D8 | Go module path | `github.com/fcalves233/captain_hook` |
| D9 | Task runner | GNU Make (3.81 locally, not on PATH: see §3.1); recipes must stay 3.81-compatible |
| D10 | Migrations | One initial file with the full §4 schema; applied only by `hookctl migrate` (compose runs it as a one-shot) |
| D11 | CI in M1 | GitHub Actions: golangci-lint, `go vet`, `go test -race` with testcontainers (no image build yet) |
| D12 | Agent git workflow | Branch `m1`, one commit per step, push each, draft PR after Step 1, ready after Step 14, never merge |
| D13 | Unknown ingest fields | Rejected with 400 `invalid_request` |
| D14 | Producer timestamp | Truncated to whole seconds in UTC; past and future values accepted |
| D15 | Race detector | Not on the host (no C compiler), so `make test` drops `-race` automatically; `make test-docker` runs `go vet` + `go test -race` in `golang:1.26` with the Docker socket mounted, before every push; CI stays the final gate |

---

## 10. Implementation log

*The implementing agent appends one line per decision taken during the build that this plan didn't specify, and per conflict found between this plan and SPEC.md: `Step N: <what> — <why>`.*

- Step 1: wrote the scaffolding files with the editor rather than shell heredocs — a harness safety check rejected the multi-heredoc shell command; no content change.
- Step 2: `ACTIVE_KEY` defaults to the highest version listed in `KEYS` — "same as `KEYS`" is ambiguous with several keys; the highest is the newest key and equals the only one when there is one.
- Step 2: `LOG_LEVEL` is matched case-insensitively and every value is whitespace-trimmed — harmless leniency, errors still name the variable.
- Step 6: `store.InsertTenant` (and `ErrTenantNotFound`) landed in Step 6 rather than Step 7 — the auth integration tests need tenants.
- Step 6: `CreateKey` rejects scopes outside `KnownScopes` itself, so every caller (hookctl, tests) gets the same check.
- Step 6: `Authenticator` has an optional `Log` field (nil = `slog.Default()`), and a store failure during auth (not a bad key) gives 500 `internal`.
- Step 6: scopes live in `auth/keys.go` rather than a separate `scopes.go` — it is a few lines.
- Step 7: `InsertEndpoint` also writes `description` (the plan's SQL omitted it although `hookctl endpoint create --description` sets it); no schema change.
- Step 7: `hookctl` treats missing required flags, unknown flags, stray arguments and a malformed `--tenant` UUID as usage errors (exit 2); semantic failures (bad URL, unknown scope, unknown tenant, missing `KEYS`) exit 1.
- Step 7: the `seed` `curl=` line posts `{"type":"invoice.paid","data":{"amount":42}}` with `Idempotency-Key: demo-1`, matching the §7 acceptance.
- Step 8: envelope building lives in `validate.go` (`parse`) rather than a separate `envelope.go`; ingest reuses `endpoints.EventTypeRE` so the type rule has one definition.
- Step 8: `-fuzz` needs `CAPTAINHOOK_SKIP_INTEGRATION=1` because fuzz workers re-run `TestMain` (and so `pgtest.Run`); normal `go test` runs the seeds with integration on. Noted in CLAUDE.md.
- Step 8: `GET /v1/events/{id}` store queries (`store.GetEvent`) were written with the other event SQL in this step.
- Step 9: `GET /v1/events/{id}` splices `payload_raw` into the response by hand — `encoding/json` compacts a `json.RawMessage`, which would break the "exact envelope as sent on the wire" contract (whitespace inside `data`).
- Step 9: the catch-all route also answers wrong-method requests on known paths with 404 `not_found` (ServeMux matches `/` first); there is no 405 in M1.
- Step 9: an envelope over 256 KB in a body under 300 KiB is also 413 `payload_too_large` (from `ingest.ErrPayloadTooLarge`).
- Step 10: `LoadJobs` runs on `context.WithoutCancel(ctx)` with `RecordTimeout` — once `Claim` has leased rows, a shutdown signal between the two calls must not strand them (no sweeper until M2).
- Step 10: `ParseRetryAfter` caps huge integer values at `maxDelay` (4h) to avoid `time.Duration` overflow; `nextDelay` caps there anyway.
- Step 10: transport error text written to the DB is also made valid UTF-8 (`strings.ToValidUTF8`), as with snippets — Postgres `TEXT` rejects invalid UTF-8 as well as NULs.
- Step 10: `delivery_logs.error_message` is set for transport errors (and body-read errors after a status); HTTP status failures leave it NULL, since the status column already says it. A decrypt failure logs the fixed `internal: cannot decrypt signing secret` text, also on the dead-letter path (no `retries exhausted:` prefix, as the plan gives the string exactly).
- Step 10: the worker logs each recorded result at info (`attempt recorded`), `lease_lost` at warn, and record errors at error.
- Step 11: the receiver answers a body over 1 MiB with 413 and logs with the `webhook received` message plus the plan's fields; errors use the shared `httpx` JSON shape.
- Step 12: the e2e test records requests with its own small handler instead of `cmd/receiver`'s `newHandler`, which lives in `package main` and cannot be imported; it checks the same headers and body.
- Step 12: `make test` on Windows (`OS=Windows_NT`) pins `DOCKER_HOST=npipe:////./pipe/docker_engine` unless it is set — with 13 test packages, testcontainers' host auto-detection intermittently failed ("rootless Docker is not supported on Windows"); with the pin, 3 of 3 full runs passed. CI and `make test-docker` are unaffected.
- Step 13: compose uses an `x-app` anchor (shared image `captainhook:dev`, build, env) besides `x-env`, and mounts the Postgres volume at `/var/lib/postgresql`, the data path of the PG 18 image.
- Step 13: `docker compose run hookctl` depends on `migrate` with `service_completed_successfully`, like api and worker, so `make seed` never races the schema.
- Step 14: the CI run for the Step 10 push failed in `pgtest.Run` (container create hit its 3-minute startup deadline while ~11 packages pulled and started `postgres:18` at once); the PR run of the same commit and every later run passed. Fixes: CI pulls `postgres:18` before `go test`, and the startup ceiling is now 10 minutes. No test was changed.
- Step 14: `hookctl migrate status` prints one line per migration as `version=<n> state=<state>` — two key=value pairs per line, since several migrations would repeat the keys.
- PR review: redirect `last_error` text (which includes the endpoint's `Location` header) and the `retries exhausted:` text go through the same cleanup as transport errors (valid UTF-8, no NULs, 1024-byte cap). Invalid UTF-8 in `Location` made the record transaction fail and left the attempt `in_flight`.
- PR review: `config.Worker.Validate` counts `max(MAX_QUEUE_WAIT, RECORD_TIMEOUT)` for the phase before the request, because `LoadJobs` runs under `RecordTimeout` after `Claim`. This is stricter than SPEC §5.4 and the defaults still pass (5+10+5 < 30).
- PR review: `POST /v1/events` answers a body read failure other than too-large (client timeout, reset) with 400 `invalid_request` instead of 500; the demo receiver does the same instead of 413.
- PR review: when a handler panics after the response has started, the recoverer aborts the connection (`http.ErrAbortHandler`) instead of appending a 500 body.
- PR review: `go.mod` keeps `go 1.26.0`: goose, testcontainers and golang.org/x/sys declare `go 1.26.0`, so `go 1.26` (which sorts below it) fails the build; CLAUDE.md now says `1.26.0`. Tests are exempt from the "SQL lives in `internal/store`" rule (CLAUDE.md).
- PR review: the `Bearer` scheme is matched case-insensitively (RFC 9110 §11.1), so `bearer <key>` authenticates; this replaces the case-sensitive rule in Step 6. Still exactly one space, and other schemes get 401.
