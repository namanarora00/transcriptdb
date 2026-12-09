#!/usr/bin/env bash
# Smoke test of the server image: refuses to start without a token, stores and returns a
# request, keeps it across a restart, and reports healthy.
#   scripts/docker-smoke.sh IMAGE [PLATFORM]
set -euo pipefail
IMAGE="$1"
PLATFORM="${2:+--platform $2}"
NAME="tdb-smoke-$$"
VOL="tdb-smoke-$$"
PORT="${PORT:-18378}"
TOKEN="smoke-token"
cleanup() { docker rm -f "$NAME" >/dev/null 2>&1 || true; docker volume rm "$VOL" >/dev/null 2>&1 || true; }
trap cleanup EXIT

# shellcheck disable=SC2086
if docker run --rm $PLATFORM "$IMAGE" >/dev/null 2>&1; then
  echo "FAIL: started without a token"; exit 1
fi
# shellcheck disable=SC2086
docker run -d --name "$NAME" $PLATFORM -e TDB_TOKEN="$TOKEN" -p "$PORT:8378" -v "$VOL:/data" "$IMAGE" >/dev/null

wait_healthy() {
  for _ in $(seq 1 60); do
    [ "$(docker inspect -f '{{.State.Health.Status}}' "$NAME")" = healthy ] && return 0
    sleep 1
  done
  docker logs "$NAME"; echo "FAIL: never healthy"; exit 1
}
api() { curl -fsS -H "Authorization: Bearer $TOKEN" "$@"; }
wait_healthy

body='{"model":"m","messages":[{"role":"user","content":"hello from the smoke test"}]}'
api -X POST "http://127.0.0.1:$PORT/v1/p/smoke/put" -d "[{\"id\":\"r1\",\"session\":\"s1\",\"body\":$body,\"response\":{\"ok\":true}}]" | grep -q '"stored"'
got=$(api "http://127.0.0.1:$PORT/v1/p/smoke/requests/r1?part=body")
[ "$got" = "$body" ] || { echo "FAIL: read back $got"; exit 1; }
curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1:$PORT/v1/projects" | grep -q 401 || { echo "FAIL: no token was accepted"; exit 1; }

docker restart "$NAME" >/dev/null
wait_healthy
got=$(api "http://127.0.0.1:$PORT/v1/p/smoke/requests/r1?part=body")
[ "$got" = "$body" ] || { echo "FAIL: lost across a restart: $got"; exit 1; }
echo "smoke test passed: $IMAGE ${2:-}"
