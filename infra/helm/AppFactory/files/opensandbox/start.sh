#!/bin/sh
set -eu

case "${OPENSANDBOX_SERVER_API_KEY:-}" in
  ''|*[[:space:]]*)
    echo 'OPENSANDBOX_SERVER_API_KEY must be nonempty and contain no whitespace' >&2
    exit 1
    ;;
esac

ephemeral_min=$(cut -f1 /proc/sys/net/ipv4/ip_local_port_range)
if [ "$ephemeral_min" -le 29999 ]; then
  echo 'OpenSandbox ports 20000-29999 overlap the ephemeral port range' >&2
  exit 1
fi

# sh is PID 1 until the exec below, and PID 1 ignores SIGTERM without a handler.
trap 'exit 143' TERM INT

# Neither Kubernetes nor a Docker restart policy waits for dind before starting this container,
# and the server exits if Docker doesn't answer at startup. docker.from_env() is how it connects.
attempts=0
until error=$(python -c 'import docker; docker.from_env(timeout=2).ping()' 2>&1); do
  attempts=$((attempts + 1))
  if [ "$attempts" -ge 60 ]; then
    # printf, not echo: dash's echo would expand backslash escapes inside docker-py's error text.
    printf 'Docker at %s did not answer after %s attempts: %s\n' \
      "${DOCKER_HOST:-unix:///var/run/docker.sock}" "$attempts" "$(printf '%s\n' "$error" | tail -n 1)" >&2
    exit 1
  fi
  sleep 1
done

exec opensandbox-server --config /etc/opensandbox/config.toml
