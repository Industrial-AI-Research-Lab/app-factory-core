#!/bin/sh
set -eu

# A deleted pod is replaced at once, even under Recreate, while its dockerd may still write to
# this data root. Through the exec below the lock stays with dockerd and every process it
# starts, so it frees only when nothing of the old container is left running.
exec 9>>/var/lib/docker/.dind.lock

# sh is PID 1 until the exec below, and PID 1 ignores SIGTERM without a handler.
trap 'exit 143' TERM INT

attempts=0
until flock -n 9; do
  attempts=$((attempts + 1))
  if [ "$attempts" -eq 1 ]; then
    echo 'Waiting for the previous dockerd to leave /var/lib/docker' >&2
  fi
  if [ "$attempts" -ge 300 ]; then
    echo 'Another dockerd still holds /var/lib/docker after 300 attempts' >&2
    exit 1
  fi
  sleep 1
done
if [ "$attempts" -gt 0 ]; then
  echo "The previous dockerd left /var/lib/docker after $attempts attempts" >&2
fi

if [ ! -f /sys/fs/cgroup/cgroup.controllers ]; then
  echo '[DIND] cgroup v2 is required to contain sandbox memory' >&2
  exit 1
fi

# The privileged container can see the host hierarchy. Remounting after unshare makes
# Docker's /docker and /init groups children of this container instead of host siblings.
exec unshare --cgroup --mount /bin/sh -c '
  set -eu
  mount --make-rprivate /
  mount -t cgroup2 -o nosuid,nodev,noexec none /sys/fs/cgroup
  limit=$(cat /sys/fs/cgroup/memory.max)
  # Workload OOM must happen below the daemon: kubelet can kill its entire parent group.
  reserve_mib=${DIND_DAEMON_RESERVE_MIB:-256}
  case "$reserve_mib" in
    0*|*[!0-9]*) echo "[DIND] DIND_DAEMON_RESERVE_MIB must be a positive integer" >&2; exit 1 ;;
  esac
  case "$limit" in
    ""|*[!0-9]*) echo "[DIND] finite memory.max required, got $limit" >&2; exit 1 ;;
  esac
  if ! [ "$reserve_mib" -le "$(((limit - 1) / 1048576))" ]; then
    echo "[DIND] memory.max=$limit must exceed daemon reserve=${reserve_mib}Mi" >&2
    exit 1
  fi
  reserve=$((reserve_mib * 1048576))
  workload=$((limit - reserve))
  mcp_mib=${DIND_MCP_MEMORY_MIB:-0}
  case "$mcp_mib" in
    0) ;;
    0*|*[!0-9]*) echo "[DIND] DIND_MCP_MEMORY_MIB must be a nonnegative integer" >&2; exit 1 ;;
  esac
  if ! [ "$mcp_mib" -le "$(((workload - 1) / 1048576))" ]; then
    echo "[DIND] memory.max=$limit must exceed daemon reserve=${reserve_mib}Mi plus MCP budget=${mcp_mib}Mi" >&2
    exit 1
  fi
  mcp_budget=$((mcp_mib * 1048576))
  default_parent=/docker
  if [ "$mcp_budget" -gt 0 ]; then
    default_parent=/docker/workloads
  fi
  check_cgroup_parents() {
    while [ "$#" -gt 0 ]; do
      arg=$1
      shift
      case "$arg" in
        --cgroup-parent) parent=${1:-}; [ "$#" -eq 0 ] || shift ;;
        --cgroup-parent=*) parent=${arg#*=} ;;
        *) continue ;;
      esac
      case "$parent/" in
        "$default_parent"/) continue ;;
        */../*) ;;
        /docker/*) [ "$mcp_budget" -ne 0 ] || continue ;;
      esac
      if [ "$mcp_budget" -gt 0 ]; then
        echo "[DIND] --cgroup-parent must be $default_parent while the MCP budget is enabled" >&2
      else
        echo "[DIND] --cgroup-parent must be /docker or an absolute descendant without .. components" >&2
      fi
      exit 1
    done
  }
  check_cgroup_parents "$@"
  # A leading flag cannot be consumed as another flag value. Docker rejects
  # cgroup-parent in daemon.json when the CLI flag is set.
  case "${1:-}" in
    ""|-*) set -- "--cgroup-parent=$default_parent" "$@" ;;
    *) daemon=$1; shift; set -- "$daemon" "--cgroup-parent=$default_parent" "$@" ;;
  esac
  if ! grep -qw memory /sys/fs/cgroup/cgroup.controllers; then
    echo "[DIND] memory controller is unavailable" >&2
    exit 1
  fi
  mkdir -p /sys/fs/cgroup/init
  while read -r pid; do
    if ! echo "$pid" > /sys/fs/cgroup/init/cgroup.procs; then
      [ ! -d "/proc/$pid" ] || exit 1
    fi
  done < /sys/fs/cgroup/cgroup.procs
  controllers=$(sed -e "s/ / +/g" -e "s/^/+/" /sys/fs/cgroup/cgroup.controllers)
  printf "%s" "$controllers" > /sys/fs/cgroup/cgroup.subtree_control
  mkdir -p /sys/fs/cgroup/docker
  echo "$workload" > /sys/fs/cgroup/docker/memory.max
  echo 0 > /sys/fs/cgroup/docker/memory.oom.group
  sandbox_budget=$((workload - mcp_budget))
  if [ "$mcp_budget" -gt 0 ]; then
    printf "%s" "$controllers" > /sys/fs/cgroup/docker/cgroup.subtree_control
    mkdir -p /sys/fs/cgroup/docker/mcp /sys/fs/cgroup/docker/workloads
    echo "$mcp_budget" > /sys/fs/cgroup/docker/mcp/memory.max
    echo "$sandbox_budget" > /sys/fs/cgroup/docker/workloads/memory.max
  fi
  printf "[DIND] memory_max=%s sandbox_memory_max=%s mcp_memory_max=%s daemon_reserve=%s\n" \
    "$limit" "$sandbox_budget" "$mcp_budget" "$reserve" >&2
  exec dockerd-entrypoint.sh "$@"
' dind "$@"
