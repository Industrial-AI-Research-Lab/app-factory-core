import asyncio
import json
import logging
import os
import re
import shlex
import shutil
import tempfile
import uuid
from pathlib import Path

from sandbox import host_cli
from utils.docker_registry_dockerfile import _command_refs, _flags, _instructions, _unq
from utils.docker_registry_http import RegistryError
from utils.docker_registry_images import (
    parse_reference,
    plat,
    pull_image,
    remaining,
    run_docker_alias,
)

_OSES = {"linux", "windows", "darwin", "freebsd", "netbsd", "openbsd"}
_VAR = re.compile(r"\$(?:(\w+)|\{(\w+)(?:(:?[-+])([^}]*))?\})")


def parse_platform(value: str, base: dict) -> dict:
    parts = value.strip().lower().split("/")
    if len(parts) > 3 or not all(parts):
        raise RegistryError("invalid platform")
    if len(parts) == 1:
        if parts[0] in _OSES:
            parts = [parts[0], base["architecture"], base["variant"]]
        else:
            parts = [base["os"], parts[0]]
    return plat(*parts)


def _str(p: dict) -> str:
    return "/".join(x for x in (p["os"], p["architecture"], p["variant"]) if x)


def _expand(text: str, args: dict) -> str:
    def sub(m):
        val, op = args.get(m[1] or m[2]), m[3]
        if op is None:
            return val or ""
        ok = val is not None and (val != "" or not op.startswith(":"))
        if op.endswith("-"):
            return val if ok else _expand(m[4], args)
        return _expand(m[4], args) if ok else ""

    return _VAR.sub(sub, text)


def _plan(lines: list[str], authority: str, build: dict, target: dict, legacy: bool) -> list:
    """Return reachable sources on ``authority`` as (ref, platform, start, end, text, edit)."""
    args = {
        "BUILDPLATFORM": _str(build),
        "BUILDOS": build["os"],
        "BUILDARCH": build["architecture"],
        "BUILDVARIANT": build["variant"],
        "TARGETPLATFORM": _str(target),
        "TARGETOS": target["os"],
        "TARGETARCH": target["architecture"],
        "TARGETVARIANT": target["variant"],
    }
    stages, names = [], {}

    def ours(ref: str) -> bool:
        host, slash, _ = ref.partition("/")
        return bool(slash) and host.lower() == authority

    for start, end, kw, rest, text in _instructions(lines):
        if kw == "arg" and not stages:
            try:
                tokens = shlex.split(rest)
            except ValueError:
                raise RegistryError(f"invalid ARG at Dockerfile line {start + 1}") from None
            for key, eq, val in (t.partition("=") for t in tokens):
                if eq:
                    args[key] = _expand(val, args)
        elif kw == "from":
            flags, tail = _flags(rest)
            body = tail.split()
            if len(body) not in (1, 3) or (len(body) == 3 and body[1].lower() != "as"):
                raise RegistryError(f"invalid FROM at Dockerfile line {start + 1}")
            expr = ""
            for flag in flags:
                key, _, val = flag.partition("=")
                if key.lower() != "--platform":
                    raise RegistryError(f"unsupported FROM flag at Dockerfile line {start + 1}")
                expr = _unq(val)
            image = _expand(body[0], args)
            parent = names.get(image.lower())
            if len(body) == 3:
                names[body[2].lower()] = len(stages)
            edit = lambda t, a, f=flags, b=body: " ".join(["FROM", *f, a, *b[1:]])  # noqa: E731
            stages.append((image, parent, expr, (start, end, text), edit, []))
        elif stages and (kw == "copy" or (kw == "run" and not legacy)):
            stages[-1][5].append((start, end, kw, rest, text))

    sources, seen = [], set()
    todo = list(range(len(stages))) if legacy else [len(stages) - 1] * bool(stages)
    while todo:
        if (i := todo.pop()) in seen:
            continue
        seen.add(i)
        image, parent, expr, span, edit, cmds = stages[i]
        if parent is not None:
            todo.append(parent)
        elif ours(image):
            plat_ = parse_platform(_expand(expr, args), build) if expr else target
            sources.append((image, plat_, *span, edit))
        for start, end, kw, rest, text in cmds:
            for ref, edit in _command_refs(kw, rest, start):
                dep = names.get(ref.lower())
                if dep is None and kw == "copy" and ref.isascii() and ref.isdigit():
                    dep = int(ref) if int(ref) < len(stages) else None
                if dep is not None:
                    todo.append(dep)
                elif ours(ref):
                    sources.append((ref, target, start, end, text, edit))
    return sources


async def _cached(ref: str, want: dict, timeout: int, env) -> str | None:
    r = await host_cli.run_host_cli(
        ["docker", "image", "inspect", "--format", "{{json .}}", "--", ref],
        timeout=timeout,
        env=env,
    )
    if r["exit_code"] != 0:
        return None
    try:
        info = json.loads(r["stdout"])
        have = plat(info["Os"], info["Architecture"], info.get("Variant") or "")
        image_id = info["Id"]
    except (ValueError, KeyError, TypeError, AttributeError):
        return None
    same = (have["os"], have["architecture"]) == (want["os"], want["architecture"])
    return image_id if same and want["variant"] in ("", have["variant"]) else None


async def _remove_aliases(aliases: list[str], env) -> None:
    # Aliases are registered before their load starts, so a failed or cancelled load may not have created them.
    present = []
    for alias in aliases:
        r = await host_cli.run_host_cli(
            ["docker", "image", "inspect", "--format", "{{.Id}}", "--", alias], timeout=30, env=env
        )
        if r["exit_code"] == 0:
            present.append(alias)
    if present:
        r = await host_cli.run_host_cli(
            ["docker", "image", "rm", "--", *present], timeout=30, env=env
        )
        if r["exit_code"] != 0:
            logging.getLogger(__name__).warning("Could not remove temporary Docker base image tags")


async def build_image(
    client, image: str, directory, *, timeout: int = 600, env=None, platform=None
) -> dict:
    deadline = asyncio.get_running_loop().time() + timeout
    authority = client.authority.lower()
    if parse_reference(image).authority.lower() != authority:
        raise RegistryError("image does not match registry client")
    root = Path(directory)
    lines = (root / "Dockerfile").read_bytes().decode("latin-1").split("\n")
    merged = {**os.environ, **(env or {})}
    target = (
        parse_platform(merged["DOCKER_DEFAULT_PLATFORM"], platform)
        if merged.get("DOCKER_DEFAULT_PLATFORM")
        else platform
    )
    flag = merged.get("DOCKER_BUILDKIT", "").strip().lower()
    if flag and flag not in {"1", "t", "true", "0", "f", "false"}:
        raise RegistryError("invalid DOCKER_BUILDKIT")
    if flag:
        legacy = flag in {"0", "f", "false"}
    else:
        probe = await host_cli.run_host_cli(
            ["docker", "buildx", "version"], timeout=timeout, env=env
        )
        legacy = platform["os"] == "windows" or probe["exit_code"] != 0
    sources = _plan(lines, authority, platform, target, legacy)
    base = ["docker", "build", "-t", image]
    if not sources:
        return await host_cli.run_host_cli([*base, "--", str(root)], timeout=timeout, env=env)

    work = Path(tempfile.mkdtemp(prefix="AppFactory-build-"))
    aliases, made, texts = [], {}, {}
    try:
        for ref, want, start, end, text, edit in sources:
            key = (ref, _str(want))
            if key not in made:
                r = parse_reference(ref)
                alias = f"localhost/AppFactory-build-base:{uuid.uuid4().hex}"
                aliases.append(alias)
                full = (
                    r.name + (f":{r.tag}" if r.tag else "") + (f"@{r.digest}" if r.digest else "")
                )
                cached = await _cached(full, want, remaining(deadline), env)
                if cached:
                    await run_docker_alias(
                        ["image", "tag", "--", cached, alias], remaining(deadline), env
                    )
                else:
                    try:
                        await pull_image(
                            client, ref, want, local_tag=alias, timeout=remaining(deadline), env=env
                        )
                    except RegistryError as exc:
                        raise RegistryError(
                            f"{exc} (private image at Dockerfile line {start + 1})", exc.status
                        ) from None
                made[key] = alias
            cur = texts.setdefault(start, [end, text])
            cur[1] = edit(cur[1], made[key])
        for start, (end, text) in texts.items():
            lines[start:end] = [text] + [""] * (end - start - 1)
        dockerfile = work / "Dockerfile"
        dockerfile.write_bytes("\n".join(lines).encode("latin-1"))
        try:
            shutil.copyfile(root / "Dockerfile.dockerignore", work / "Dockerfile.dockerignore")
        except FileNotFoundError:
            pass
        return await host_cli.run_host_cli(
            [*base, "--file", str(dockerfile), "--", str(root)], timeout=timeout, env=env
        )
    finally:
        shutil.rmtree(work, ignore_errors=True)
        await _remove_aliases(aliases, env)
