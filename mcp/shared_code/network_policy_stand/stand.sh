#!/usr/bin/env bash
# Trusted test runner needs the Docker socket; application probes never receive it.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$HERE/../../.." && pwd)"
RUN="mcp-netpol-$(date -u +%Y%m%d%H%M%S)-$(printf '%04x%04x' "$RANDOM" "$RANDOM")"
IMAGE="${NETPOL_RUNNER_IMAGE:-AppFactory-tests/network-policy:local}"
OUT="${NETPOL_REPORTS:-$HERE/reports}/$RUN"
RUNNER="$RUN-runner"
STATUS=3
docker image inspect "$IMAGE" >/dev/null 2>&1 || {
  echo "[NETPOL] runner image missing; first run bash $HERE/build.sh" >&2
  exit 3
}
mkdir -p "$OUT"
cleanup() {
  local code=$? ids failed=0
  trap - EXIT INT TERM
  # Stop gracefully so Python can collect diagnostics and delete its cluster.
  if docker container inspect "$RUNNER" >/dev/null 2>&1; then
    docker stop --time 90 "$RUNNER" >/dev/null 2>&1 || true
    docker cp "$RUNNER:/out/." "$OUT/" >/dev/null 2>&1 || failed=1
  fi
  ids="$(docker ps -aq --filter "label=io.x-k8s.kind.cluster=$RUN")" || failed=1
  if [ -n "$ids" ]; then
    # Only nodes of this unique run; never prune Docker or touch other clusters.
    docker rm -fv $ids >/dev/null 2>&1 || failed=1
  fi
  if docker container inspect "$RUNNER" >/dev/null 2>&1; then
    docker rm -fv "$RUNNER" >/dev/null 2>&1 || failed=1
  fi
  if docker network inspect "$RUN" >/dev/null 2>&1; then
    docker network rm "$RUN" >/dev/null 2>&1 || failed=1
  fi
  echo "[NETPOL] results=$OUT status=$STATUS cleanup_failed=$failed"
  [ "$failed" -eq 0 ] || exit 5
  [ "$code" -eq 0 ] || exit "$code"
  exit "$STATUS"
}
trap cleanup EXIT
trap 'STATUS=130; exit 130' INT
trap 'STATUS=143; exit 143' TERM
docker network create --label "AppFactory.netpol=$RUN" "$RUN" >"$OUT/network.txt" || exit 3
docker create --name "$RUNNER" --network "$RUN" \
  --label "AppFactory.netpol=$RUN" \
  --tmpfs /transfer:rw,size=1g \
  -v /var/run/docker.sock:/var/run/docker.sock \
  -e "NETPOL_RUN_ID=$RUN" -e "KIND_EXPERIMENTAL_DOCKER_NETWORK=$RUN" \
  "$IMAGE" >"$OUT/runner.txt" || exit 3
docker cp "$REPO/infra/k8s/mcp/network-policy.yaml" "$RUNNER:/work/source-policy.yaml" || exit 3
for source in "$HERE"/*.py; do
  docker cp "$source" "$RUNNER:/suite/network_policy_stand/" || exit 3
done
git -C "$REPO" rev-parse HEAD >"$OUT/checkout.txt" 2>/dev/null || true
git -C "$REPO" status --short >>"$OUT/checkout.txt" 2>/dev/null || true
echo "[NETPOL] run=$RUN — isolated kind + Calico; images may be downloaded"
docker start -a "$RUNNER" 2>&1 | tee "$OUT/console.log"
STATUS=${PIPESTATUS[0]}
if [ "$STATUS" -eq 0 ]; then
  STATUS="$(docker inspect --format '{{.State.ExitCode}}' "$RUNNER")" || STATUS=3
fi
exit "$STATUS"
