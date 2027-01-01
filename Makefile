GOLANGCI_LINT ?= go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.16.0
COMPOSE := docker compose -f deploy/docker-compose.yml
RACE := $(shell [ "$$(go env CGO_ENABLED)" = "1" ] && echo -race)
# Race tests in Linux (see docs/plan-m1.md §3.2). MSYS_NO_PATHCONV stops Git Bash rewriting the container paths.
GO_IMAGE ?= golang:1.26
DOCKER_GO := MSYS_NO_PATHCONV=1 docker run --rm \
	-v /var/run/docker.sock:/var/run/docker.sock \
	-v "$(CURDIR)":/src -w /src \
	-v captainhook-gomod:/go/pkg/mod -v captainhook-gocache:/root/.cache/go-build \
	$(GO_IMAGE)

# On Windows, testcontainers' Docker host auto-detection flakes ("rootless Docker is
# not supported on Windows") when many test packages start containers at once.
# Pin Docker Desktop's pipe unless DOCKER_HOST is already set.
ifeq ($(OS),Windows_NT)
TEST_ENV := DOCKER_HOST="$${DOCKER_HOST:-npipe:////./pipe/docker_engine}"
endif

.PHONY: build test test-unit test-docker lint fmt up down logs seed smoke
build:
	go build ./...
test:
	$(TEST_ENV) go test $(RACE) -count=1 ./...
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
smoke:
	sh deploy/smoke.sh
