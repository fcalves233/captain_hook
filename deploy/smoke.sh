#!/bin/sh
# Smoke test of the real image and compose stack: migrations, seed, delivery,
# dead-letter replay and graceful stop. Run it with `make smoke`.
#
# It uses its own compose project, so tearing it down never touches the data of
# a `make up` stack. Both publish the same ports, so stop that one first.
set -eu
cd "$(dirname "$0")/.."

API=http://localhost:8080
RECEIVER=http://localhost:9000
compose() {
	docker compose -p captainhook-smoke -f deploy/docker-compose.yml -f deploy/docker-compose.smoke.yml "$@"
}

cleanup() {
	code=$?
	trap - EXIT
	if [ "$code" -ne 0 ]; then
		echo "--- smoke test failed, container logs:" >&2
		compose logs --no-color --tail 100 >&2 || true
	fi
	compose down -v --remove-orphans >/dev/null 2>&1 || echo "smoke: teardown failed" >&2
	exit "$code"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

fail() { echo "FAIL: $*" >&2; exit 1; }
sql() { compose exec -T postgres psql -U captainhook -At -c "$1"; }

# wait_for SECONDS WANT COMMAND...: poll until the command prints WANT.
wait_for() {
	deadline=$(($(date +%s) + $1))
	want=$2
	shift 2
	while :; do
		got=$("$@" 2>/dev/null) || got="(error)"
		[ "$got" = "$want" ] && return 0
		[ "$(date +%s)" -lt "$deadline" ] || fail "timed out on: $*: got '$got', want '$want'"
		sleep 1
	done
}

# value KEY: read a key=value line from stdin.
value() { sed -n "s/^$1=//p"; }

post_event() {
	code=$(curl -sS -o /dev/null -w '%{http_code}' -X POST "$API/v1/events" \
		-H "Authorization: Bearer $KEY" -d '{"type":"invoice.paid","data":{"n":1}}')
	[ "$code" = 202 ] || fail "POST /v1/events: got $code, want 202"
}

echo "== start the stack"
compose up -d --build
wait_for 60 '{"status":"ok"}' curl -sf "$API/readyz"
wait_for 30 2 sql "SELECT count(*) FROM workers"

echo "== deliver"
seed=$(compose run -T --rm hookctl seed --receiver-url http://receiver:9000/demo)
KEY=$(echo "$seed" | value api_key)
TENANT=$(echo "$seed" | value tenant_id)
[ -n "$KEY" ] && [ -n "$TENANT" ] || fail "hookctl seed printed no api_key or tenant_id"
for _ in 1 2 3 4 5; do post_event; done
wait_for 30 5 sql "SELECT count(*) FROM delivery_attempts WHERE status = 'delivered'"
wait_for 5 '{"total":5,"unique":5,"duplicates":0}' curl -sf "$RECEIVER/stats"

echo "== replay a dead letter"
# The API answers 404 on this path, which dead-letters at once.
ep=$(compose run -T --rm hookctl endpoint create --tenant "$TENANT" --url http://api:8080/nope | value endpoint_id)
[ -n "$ep" ] || fail "hookctl endpoint create printed no endpoint_id"
post_event
wait_for 30 1 sql "SELECT count(*) FROM delivery_attempts WHERE endpoint_id = '$ep' AND status = 'dead_letter'"
got=$(curl -sS -X POST -H "Authorization: Bearer $KEY" "$API/v1/endpoints/$ep/replay")
[ "$got" = '{"replayed":1}' ] || fail "replay: got $got"
wait_for 30 2 sql "SELECT count(*) FROM delivery_logs WHERE endpoint_id = '$ep'"

echo "== stop the workers gracefully"
compose stop worker
# A worker removes its row only when it handles SIGTERM.
got=$(sql "SELECT count(*) FROM workers")
[ "$got" = 0 ] || fail "$got workers still registered after a graceful stop"

echo "PASS: smoke test"
