import logging
import re
import uuid
from dataclasses import dataclass
from typing import Any, Dict, Mapping, Optional, Tuple

logger = logging.getLogger(__name__)

# The server refuses a sandbox whose labels Kubernetes would not accept, and the
# scope is one label and the head of another, "<scope>-<project uuid>".
_LABEL_VALUE = re.compile(r"[A-Za-z0-9]([-A-Za-z0-9_.]*[A-Za-z0-9])?")
_LABEL_VALUE_MAX_LENGTH = 63
_MAX_SCOPE_LENGTH = _LABEL_VALUE_MAX_LENGTH - len(f"-{uuid.UUID(int=0)}")

# Without these a sandbox reaches the Docker daemon API and the OpenSandbox server
# on the bridge network, and every cluster service on the pod network.
DEFAULT_EGRESS_DENY = (
    "10.0.0.0/8",
    "172.16.0.0/12",
    "192.168.0.0/16",
    "169.254.0.0/16",
    "100.64.0.0/10",
)
# Turning the policy off is only for a server without egress support (host
# networking, or no egress image), which rejects every sandbox that carries one.
# Empty means unset, not off: the deploy scripts write an unset variable as "".
_NO_EGRESS_POLICY = "none"

_DOCKER_UNIX_ADDRESS = re.compile(r"unix://(?P<path>/\S+)")
_DOCKER_TCP_ADDRESS = re.compile(
    r"tcp://(?P<host>\[[0-9A-Fa-f:.]+\]|[A-Za-z0-9.-]+):(?P<port>[0-9]{1,5})"
)


@dataclass(frozen=True)
class OpenSandboxSettings:
    url: str
    # The Docker daemon the server keeps its sandboxes on, which is not always the
    # backend's own DOCKER_HOST: on node20 the sandboxes live in a dedicated dind.
    docker_host: str = ""
    api_key: Optional[str] = None
    image: str = "python:3.11"
    cpu: str = "1"
    memory: str = "2Gi"
    scope: str = "AppFactory"
    egress_deny: Tuple[str, ...] = DEFAULT_EGRESS_DENY
    create_budget_seconds: float = 600.0
    snapshot_budget_seconds: float = 300.0

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> "OpenSandboxSettings":
        url = (env.get("OPENSANDBOX_URL") or "").strip().rstrip("/")
        if not url:
            raise ValueError("OPENSANDBOX_URL is required while the sandbox is enabled (SANDBOX_ENABLED)")
        docker_host = (env.get("OPENSANDBOX_DOCKER_HOST") or "").strip()
        if not docker_host:
            raise ValueError(
                "OPENSANDBOX_DOCKER_HOST is required while the sandbox is enabled (SANDBOX_ENABLED)"
            )
        docker_endpoint(docker_host)
        egress_deny = _targets(env.get("OPENSANDBOX_EGRESS_DENY"), DEFAULT_EGRESS_DENY)
        if not egress_deny:
            logger.warning(
                "[OPENSANDBOX] OPENSANDBOX_EGRESS_DENY=none — sandboxes get no egress policy "
                "and can reach the Docker API in dind, the OpenSandbox server and every "
                "cluster service"
            )
        scope = (env.get("OPENSANDBOX_SCOPE") or "").strip() or cls.scope
        if len(scope) > _MAX_SCOPE_LENGTH or not _LABEL_VALUE.fullmatch(scope):
            raise ValueError(
                f"OPENSANDBOX_SCOPE={scope!r} must be at most {_MAX_SCOPE_LENGTH} letters, digits, "
                "'-', '_' or '.', starting and ending with a letter or digit"
            )
        return cls(
            url=url,
            docker_host=docker_host,
            api_key=(env.get("OPENSANDBOX_API_KEY") or "").strip() or None,
            image=(env.get("OPENSANDBOX_IMAGE") or "").strip() or cls.image,
            cpu=(env.get("OPENSANDBOX_CPU") or "").strip() or cls.cpu,
            memory=(env.get("OPENSANDBOX_MEMORY") or "").strip() or cls.memory,
            scope=scope,
            egress_deny=egress_deny,
        )


MOVED_FROM_LABEL = "AppFactory_moved_from"
_RETIRED_LABEL = "AppFactory_retired_project"
_VIEW_LABEL = "AppFactory_view_of"


def project_labels(settings: OpenSandboxSettings, project_id: str) -> Dict[str, str]:
    return {"AppFactory_scope": settings.scope, "AppFactory_project": project_id}


def view_labels(settings: OpenSandboxSettings, project_id: str) -> Dict[str, str]:
    """A sandbox opened to read a project's saved files carries no ``AppFactory_project``,
    so no open of the project, in this backend or another, takes it for the project's own
    and saves or deletes the wrong one."""
    return {"AppFactory_scope": settings.scope, _VIEW_LABEL: project_id}


def retired_labels(settings: OpenSandboxSettings, project_id: str) -> Dict[str, str]:
    return {"AppFactory_scope": settings.scope, _RETIRED_LABEL: project_id}


def retire_patch(project_id: str) -> Dict[str, Optional[str]]:
    """Takes a moved sandbox out of every search for the project's sandbox, while a
    search for retired ones still finds it to retry its removal."""
    return {"AppFactory_project": None, _RETIRED_LABEL: project_id}


def snapshot_name(settings: OpenSandboxSettings, project_id: str) -> str:
    return f"{settings.scope}-{project_id}"


def docker_endpoint(address: str) -> Tuple[str, Optional[str]]:
    """The HTTP base URL of a ``unix:///<path>`` or ``tcp://<host>:<port>`` Docker
    address and, for a socket, its path. Raises ValueError for anything else."""
    unix = _DOCKER_UNIX_ADDRESS.fullmatch(address)
    if unix:
        return "http://docker", unix["path"]
    tcp = _DOCKER_TCP_ADDRESS.fullmatch(address)
    if tcp and 0 < int(tcp["port"]) < 65536:
        return f"http://{tcp['host']}:{tcp['port']}", None
    raise ValueError(
        f"OPENSANDBOX_DOCKER_HOST={address!r} must be unix:///<socket path> or "
        "tcp://<host>:<port>, the Docker daemon the OpenSandbox server keeps its sandboxes on"
    )


def create_request(
    settings: OpenSandboxSettings,
    project_id: str,
    snapshot_id: Optional[str],
    *,
    moved_from: Optional[str] = None,
    image: Optional[str] = None,
) -> Dict[str, Any]:
    metadata = {**project_labels(settings, project_id), "name": snapshot_name(settings, project_id)}
    if moved_from:
        metadata[MOVED_FROM_LABEL] = moved_from
    return _sandbox_request(settings, metadata, snapshot_id, image)


def view_request(settings: OpenSandboxSettings, project_id: str, snapshot_id: str) -> Dict[str, Any]:
    return _sandbox_request(settings, view_labels(settings, project_id), snapshot_id, None)


def _sandbox_request(
    settings: OpenSandboxSettings,
    metadata: Dict[str, str],
    snapshot_id: Optional[str],
    image: Optional[str],
) -> Dict[str, Any]:
    request: Dict[str, Any] = {
        "resourceLimits": {"cpu": settings.cpu, "memory": settings.memory},
        "metadata": metadata,
    }
    if snapshot_id:
        request["snapshotId"] = snapshot_id
    else:
        request["image"] = {"uri": image or settings.image}
        request["entrypoint"] = ["tail", "-f", "/dev/null"]
    policy = network_policy(settings)
    if policy:
        request["networkPolicy"] = policy
    return request


def network_policy(settings: OpenSandboxSettings) -> Optional[Dict[str, Any]]:
    if not settings.egress_deny:
        return None
    # No allow rules: OpenSandbox's egress sidecar drops a denied address before it
    # checks any allow rule, whatever the order, so reaching one address inside a
    # denied range means narrowing OPENSANDBOX_EGRESS_DENY.
    rules = [{"action": "deny", "target": t} for t in settings.egress_deny]
    return {"defaultAction": "allow", "egress": rules}


def _targets(raw: Optional[str], default: Tuple[str, ...]) -> Tuple[str, ...]:
    targets = tuple(part.strip() for part in (raw or "").split(",") if part.strip())
    if tuple(target.lower() for target in targets) == (_NO_EGRESS_POLICY,):
        return ()
    return targets or default
