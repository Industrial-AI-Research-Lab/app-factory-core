import asyncio
import errno
import json
import logging
import os
import shutil
import tempfile
from contextlib import ExitStack, contextmanager
from pathlib import Path

logger = logging.getLogger(__name__)

_REGISTRY_USERNAME = "DEPLOY_AGENT_REGISTRY_USERNAME"
_REGISTRY_PASSWORD = "DEPLOY_AGENT_REGISTRY_PASSWORD"


def docker_env_without_registry_credentials() -> dict[str, str]:
    return dict.fromkeys((_REGISTRY_USERNAME, _REGISTRY_PASSWORD, "DOCKER_AUTH_CONFIG"), "")


def _config_key_host(key: str) -> str:
    return key.split("://", 1)[-1].split("/", 1)[0].rpartition("@")[2].lower()


@contextmanager
def _docker_config_without(registry: str, env: dict[str, str]):
    """Yield a DOCKER_CONFIG directory like Docker's own, without credentials for ``registry``."""
    configured = env.get("DOCKER_CONFIG", os.getenv("DOCKER_CONFIG"))
    source = Path(configured or os.path.expanduser("~/.docker")).absolute()
    try:
        config = json.loads((source / "config.json").read_bytes())
    except FileNotFoundError:
        config = {}
    except (OSError, ValueError):
        config = None
    if not isinstance(config, dict):
        logger.warning(
            "[DOCKER_CONFIG] source config.json is unreadable — using an empty one"
        )
        config = {}
    for section in ("auths", "credHelpers"):
        entries = config.get(section)
        config[section] = {
            key: value
            for key, value in (entries.items() if isinstance(entries, dict) else ())
            if _config_key_host(key) != registry.lower()
        }
    # A credential store cannot be filtered by registry, so the copy goes without it.
    config.pop("credsStore", None)
    # With no auths entry at all Docker would pick the host's default credential store.
    config["auths"].setdefault("unused.invalid", {})
    target = Path(tempfile.mkdtemp(prefix="AppFactory-docker-"))
    try:
        (target / "config.json").write_text(json.dumps(config), encoding="utf-8")
        try:
            # CLI plugins (buildx), contexts and daemon TLS certificates live next to config.json.
            for entry in source.iterdir() if source.is_dir() else ():
                if entry.name != "config.json":
                    os.symlink(entry, target / entry.name)
        except OSError as exc:
            logger.warning(
                "[DOCKER_CONFIG] error=%s — Docker CLI plugins and contexts were not mirrored",
                type(exc).__name__,
            )
        yield str(target)
    finally:
        shutil.rmtree(target, ignore_errors=True)


def _is_registry(image: str, registry: object) -> bool:
    host, slash, _ = image.partition("/")
    return bool(
        isinstance(registry, str)
        and registry
        and slash
        and (host.lower() == "localhost" or "." in host or ":" in host)
        and host.lower() == registry.lower()
    )


def platform_registry_credentials(image: str) -> dict[str, str] | None:
    registry = os.getenv("DEPLOY_AGENT_REGISTRY_HOST", "").strip()
    username, password = os.getenv(_REGISTRY_USERNAME), os.getenv(_REGISTRY_PASSWORD)
    if username and password and _is_registry(image, registry):
        return {"registry": registry, "username": username, "password": password}
    return None


async def transfer_platform_image(
    operation: str,
    image: str,
    credentials: dict[str, str],
    *,
    timeout: int,
    env: dict[str, str],
) -> dict:
    return await _guarded(operation, image, credentials, None, timeout, env)


async def build_platform_image(image: str, directory: str, credentials: dict[str, str]) -> dict:
    return await _guarded("build", image, credentials, directory, 600, {})


def _failure(command: str, message: str, exit_code: int = 1) -> dict:
    return {"command": command, "stdout": "", "stderr": message, "exit_code": exit_code}


def _os_error_reason(exc: OSError) -> str:
    # str(exc) and exc.strerror can name a local path; the errno text cannot. Only built-in
    # classes are trusted: ssl and socket errors reuse errno for codes of their own.
    name = (
        errno.errorcode.get(exc.errno) if type(exc).__module__ == "builtins" else None
    )
    return f"{name} ({os.strerror(exc.errno)})" if name else type(exc).__name__


async def _guarded(operation, image, credentials, directory, timeout, env) -> dict:
    from utils.docker_registry_http import RegistryError

    command = f"docker {operation} {image}"
    creds = credentials if isinstance(credentials, dict) else {}
    if (
        operation not in ("pull", "push", "build")
        or not _is_registry(image, creds.get("registry"))
        or not (creds.get("username") and creds.get("password"))
    ):
        return _failure(command, "Registry credentials do not match the requested image")
    env = {**env, **docker_env_without_registry_credentials()}
    try:
        with _docker_config_without(creds["registry"], env) as docker_config:
            env["DOCKER_CONFIG"] = docker_config
            result = await asyncio.wait_for(
                _transfer(operation, image, creds, directory, timeout, env), timeout
            )
    except asyncio.TimeoutError:
        return _failure(command, f"Command timed out after {timeout} seconds", 124)
    except RegistryError as exc:
        return _failure(command, str(exc))
    except OSError as exc:
        return _failure(command, f"Local file error: {_os_error_reason(exc)}")
    return {"command": command, **result}


async def _transfer(operation, image, credentials, directory, timeout, env) -> dict:
    from utils.docker_registry_build import build_image, parse_platform
    from utils.docker_registry_http import RegistryError, RegistryHTTPClient
    from utils.docker_registry_images import (
        parse_reference,
        plat,
        pull_image,
        remaining,
        run_docker,
    )
    from utils.docker_registry_push import push_image

    deadline = asyncio.get_running_loop().time() + timeout
    ref = parse_reference(image)
    info, platform = {}, None
    try:
        info = json.loads(await run_docker(["info", "--format", "{{json .}}"], timeout, env))
        platform = plat(info["OSType"], info["Architecture"])
    except (RegistryError, ValueError, LookupError, TypeError, AttributeError):
        info = {}
        if operation != "push":
            raise RegistryError("cannot determine Docker platform") from None
    async with RegistryHTTPClient(
        credentials["registry"], credentials["username"], credentials["password"], docker_info=info
    ) as client:
        if operation == "build":
            return await build_image(
                client, image, directory, timeout=remaining(deadline), env=env, platform=platform
            )
        if operation == "push":
            if ref.digest:
                raise RegistryError("push requires a tag, not a digest")
            digest = await push_image(
                client, image, ref.repo, ref.tag, timeout=remaining(deadline), env=env
            )
            return {"stdout": f"{image}: digest: {digest}", "stderr": "", "exit_code": 0}
        default = os.getenv("DOCKER_DEFAULT_PLATFORM", "").strip()
        if default:
            platform = parse_platform(default, platform)
        local = await pull_image(client, image, platform, timeout=remaining(deadline), env=env)
        return {"stdout": local, "stderr": "", "exit_code": 0}


async def native_docker_build(run_host_cli, image: str, directory: str) -> dict:
    """Run a plain ``docker build`` through the caller's ``run_host_cli``.

    The Docker CLI hands every login in its config to the classic builder and offers them to
    BuildKit, whatever the Dockerfile pulls. With platform registry credentials configured the
    build therefore reads a config copy without that registry's entry. A copy that cannot be
    written fails the build: the original config would hand the platform password over.
    """
    command = ["docker", "build", "-t", image, directory]
    env = docker_env_without_registry_credentials()
    registry = os.getenv("DEPLOY_AGENT_REGISTRY_HOST", "").strip()
    try:
        with ExitStack() as stack:
            if (
                registry
                and os.getenv(_REGISTRY_USERNAME)
                and os.getenv(_REGISTRY_PASSWORD)
            ):
                env["DOCKER_CONFIG"] = stack.enter_context(
                    _docker_config_without(registry, env)
                )
            result = await run_host_cli(command, cwd=None, env=env)
    except OSError as exc:
        return _failure(" ".join(command), f"Local file error: {_os_error_reason(exc)}")
    return {"command": " ".join(command), **result}


async def push_docker_image(image: str) -> dict:
    from sandbox.host_cli import run_host_cli

    env = docker_env_without_registry_credentials()
    credentials = platform_registry_credentials(image)
    if credentials:
        return await transfer_platform_image("push", image, credentials, timeout=600, env=env)
    result = await run_host_cli(["docker", "push", "--", image], env=env)
    return {"command": f"docker push {image}", **result}
