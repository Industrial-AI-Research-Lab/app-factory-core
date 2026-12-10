#!/usr/bin/env bash
set -euo pipefail

if (( $# == 0 )); then
    echo 'Usage: run-with-test-mongo.sh command [args...]' >&2
    exit 2
fi

mongo_dir=$(mktemp -d "${RUNNER_TEMP:-${TMPDIR:-/tmp}}/AppFactory-mongo.XXXXXX")
pids=()

cleanup() {
    local status=$?
    if (( ${#pids[@]} > 0 )); then
        kill -TERM "${pids[@]}" 2>/dev/null || true
        wait "${pids[@]}" 2>/dev/null || true
    fi
    if (( status != 0 && status != 130 && status != 143 )); then
        for log in "$mongo_dir"/*.log; do
            if [[ -f "$log" ]]; then
                tail -n 30 -- "$log" >&2
            fi
        done
    fi
    rm -rf -- "$mongo_dir"
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

wait_for_mongo() {
    timeout 60s bash -c '
        until mongosh --host 127.0.0.1 --port "$1" --quiet --eval "$2" >/dev/null 2>&1; do
            sleep 1
        done
    ' _ "$1" "$2"
}

mkdir "$mongo_dir/standalone" "$mongo_dir/replica"
mongod --dbpath "$mongo_dir/standalone" --bind_ip 127.0.0.1 --port 27017 >"$mongo_dir/standalone.log" 2>&1 &
pids+=("$!")
mongod --dbpath "$mongo_dir/replica" --bind_ip 127.0.0.1 --port 27018 --replSet rs0 >"$mongo_dir/replica.log" 2>&1 &
pids+=("$!")

ping='if (!db.adminCommand({ping: 1}).ok) quit(1)'
wait_for_mongo 27017 "$ping"
wait_for_mongo 27018 "$ping"
timeout 30s mongosh --host 127.0.0.1 --port 27018 --quiet --eval \
    'if (!rs.initiate({_id: "rs0", members: [{_id: 0, host: "localhost:27018"}]}).ok) quit(1)'
wait_for_mongo 27018 'if (!db.hello().isWritablePrimary) quit(1)'

"$@" &
pids+=("$!")
wait "${pids[-1]}"
