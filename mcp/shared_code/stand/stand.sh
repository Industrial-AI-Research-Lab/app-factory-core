#!/usr/bin/env bash
# Runs the MCP stand in its own Docker project; nothing is built or pulled here, see docs/mcp/development.md.
#
#   stand.sh                         whole suite
#   stand.sh tests/test_chain.py     a part
#   stand.sh --system --script system_chain.py                         the agent chain: AppFactory API + a real LLM
#
# Exit code: 0 passed, 1 failed, 3 error (images, preparation, runner), 5 cleanup left something behind.
# Results (JUnit, logs of every container): $STAND_REPORTS/<run id>/, default mcp/shared_code/stand/reports.
# Cleanup removes only what carries this run's project label.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RUN_ID="$(date -u +%Y%m%dT%H%M%SZ)-$(printf '%04x%04x' "$RANDOM" "$RANDOM")"
export STAND_RUN_ID="$RUN_ID"
export STAND_PROJECT="AppFactory-mcp-stand-$(printf '%04x%04x' "$RANDOM" "$RANDOM")"
OUT="${STAND_REPORTS:-$HERE/reports}/$RUN_ID"
COMPOSE=(docker compose -p "$STAND_PROJECT" -f "$HERE/compose.yaml" --profile system)
EXTRA=()
if [ "${1:-}" = "--system" ]; then
  shift
  EXTRA=(mongo AppFactory)
  docker image inspect "${STAND_AppFactory_IMAGE:-AppFactory-system/AppFactory-api:test}" >/dev/null 2>&1     && docker image inspect "${STAND_MONGO_IMAGE:-mongo:7}" >/dev/null 2>&1     || { echo "[STAND] image missing: the AppFactory API or mongo:7 (see docs/mcp/development.md)" >&2; exit 3; }
fi
RUNNER_NAME="$STAND_PROJECT-runner"
STATUS=3

for image in "${STAND_RUNNER_IMAGE:-AppFactory-tests/stand:local}" \
             "${STAND_IMAGE_SEMANTIC:-AppFactory-mcp/semantic:stand}" \
             "${STAND_IMAGE_PLANNING:-AppFactory-mcp/planning:stand}" \
             "${STAND_IMAGE_WORKS_CSV:-AppFactory-mcp/works-csv:stand}" \
             "${STAND_S3_IMAGE:-rustfs/rustfs:1.0.4}" "${STAND_PYTHON_IMAGE:-python:3.11-slim}"; do
  if ! docker image inspect "$image" >/dev/null 2>&1; then
    echo "[STAND] image missing: $image (nothing is built or pulled here; see docs/mcp/development.md)" >&2
    exit 3
  fi
done
mkdir -p "$OUT"
echo "[STAND] run=$RUN_ID project=$STAND_PROJECT — started"

cleanup() {
  local code=$? left ids
  trap - EXIT INT TERM
  ids="$(docker ps -aq --filter "label=AppFactory.stand=$STAND_PROJECT")"
  # shellcheck disable=SC2086
  [ -n "$ids" ] && docker rm -f $ids >/dev/null 2>&1
  "${COMPOSE[@]}" down --volumes --remove-orphans --timeout 10 >/dev/null 2>&1
  left="$(docker ps -aq --filter "label=AppFactory.stand=$STAND_PROJECT"; docker network ls -q --filter "label=AppFactory.stand=$STAND_PROJECT"; docker volume ls -q --filter "label=com.docker.compose.project=$STAND_PROJECT")"
  if [ -n "$left" ]; then
    echo "[STAND] cleanup left resources of project $STAND_PROJECT: $(echo $left)" >&2
    exit 5
  fi
  echo "[STAND] project $STAND_PROJECT removed; status=$STATUS"
  exit "$([ "$code" -ne 0 ] && echo "$code" || echo "$STATUS")"
}
trap cleanup EXIT INT TERM

if ! "${COMPOSE[@]}" up -d --no-build --pull never certs s3 jev csv-https ${EXTRA[@]+"${EXTRA[@]}"} >"$OUT/compose-up.log" 2>&1; then
  echo "[STAND] dependencies did not start (compose-up.log)" >&2
  tail -n 20 "$OUT/compose-up.log" >&2
  STATUS=3
  exit 3
fi
"${COMPOSE[@]}" run --no-deps --name "$RUNNER_NAME" runner "$@" 2>&1 | tee "$OUT/runner-console.log"
STATUS=${PIPESTATUS[0]}
if ! docker cp "$RUNNER_NAME:/out/." "$OUT/" >/dev/null 2>&1; then
  echo "[STAND] could not copy the results out of the client container" >&2
  [ "$STATUS" -eq 0 ] && STATUS=3
fi
for service in s3 jev csv-https ${EXTRA[@]+"${EXTRA[@]}"}; do
  docker logs "$STAND_PROJECT-$service-1" >"$OUT/$service.log" 2>&1
done
echo "[STAND] results: $OUT"
exit "$STATUS"
