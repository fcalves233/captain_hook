# Captain Hook

Multi-tenant outbound webhook delivery platform in Go + PostgreSQL. [SPEC.md](SPEC.md) is the source of truth; the current build plan is [docs/plan-m2.md](docs/plan-m2.md). [docs/plan-m1.md](docs/plan-m1.md) is history.

## Commands
- `make build`: `go build ./...`
- `make test`: all tests incl. integration (testcontainers); adds `-race` only when cgo is available
- `make test-unit`: unit tests only (`CAPTAINHOOK_SKIP_INTEGRATION=1`)
- `make test-docker`: `go vet` + `go test -race` inside `golang:1.26` with the Docker socket mounted
- `make lint`: golangci-lint v2.16.0 via `go run`
- `make fmt`: gofmt + goimports via golangci-lint
- `make up` / `make down` / `make logs`: docker compose stack in `deploy/`
- `make seed`: `hookctl seed` against the compose stack (demo tenant, API key, endpoint)
- `make smoke`: builds the image and checks the compose stack end to end in its own project (needs the same ports as `make up`)

Run `make test-docker` before every push. CI is the final race gate.

## Toolchain rules
- `go.mod` stays at `go 1.26.0` (dependencies declare `go 1.26.0`, so plain `go 1.26` breaks the build); if a tool bumps it, run `go mod edit -go=1.26.0`.
- The Makefile must stay GNU Make 3.81 compatible: no `.ONESHELL`, `$(file …)`, `$(let …)`, `&:` or `!=`.
- Recipes and scripts are POSIX sh or Go, never Python.
- Run `go get` and `go mod tidy` on the host, never inside the `test-docker` container.

## Tests
- Integration tests use `internal/store/pgtest` (`TestMain` → `pgtest.Run`) and never call `t.Parallel()`.
- `CAPTAINHOOK_SKIP_INTEGRATION=1` is the only allowed skip. Set it when running `-fuzz` (fuzz workers re-run `TestMain`).
- Never disable or weaken a test, a lint rule or a CI job to get a pass.

## Package rules
- `internal/disp` must not import `internal/api` or `internal/ingest`; `internal/ingest` must not import `internal/api`.
- SQL lives in `internal/store`, as `const` strings next to the function that runs them. Tests are exempt: they may write SQL inline to set up or inspect state.

Machine-specific setup is in `CLAUDE.local.md`, if present.
