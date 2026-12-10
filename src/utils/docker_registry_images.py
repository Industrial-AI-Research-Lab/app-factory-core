import asyncio
import hashlib
import io
import json
import math
import re
import shutil
import tarfile
import tempfile
from contextlib import nullcontext
from dataclasses import dataclass
from pathlib import Path

from sandbox import host_cli
from utils.docker_registry_http import MAX_BODY, RegistryError, chunks

MAX_LAYER_BYTES = 20 << 30
MAX_TOTAL_BYTES = 40 << 30
MAX_LAYERS = 128
_CLEANUP_GRACE = 5  # seconds a cancelled alias creator may outlive the caller's deadline

MT_DOCKER_MANIFEST = "application/vnd.docker.distribution.manifest.v2+json"
MT_CONFIG = "application/vnd.docker.container.image.v1+json"
MT_LAYER = "application/vnd.docker.image.rootfs.diff.tar.gzip"
_MANIFESTS = {MT_DOCKER_MANIFEST, "application/vnd.oci.image.manifest.v1+json"}
_INDEXES = {
    "application/vnd.docker.distribution.manifest.list.v2+json",
    "application/vnd.oci.image.index.v1+json",
}
_CONFIGS = {MT_CONFIG, "application/vnd.oci.image.config.v1+json"}
_LAYERS = {
    MT_LAYER,
    "application/vnd.oci.image.layer.v1.tar+gzip",
    "application/vnd.oci.image.layer.v1.tar",
    "application/vnd.docker.image.rootfs.diff.tar",
}
_ACCEPT = ", ".join(sorted(_MANIFESTS | _INDEXES))
_NAME = r"[a-z0-9]+(?:(?:\.|_|__|-+)[a-z0-9]+)*"
_REPO = re.compile(rf"{_NAME}(?:/{_NAME})*\Z")
_TAG = re.compile(r"[A-Za-z0-9_][A-Za-z0-9._-]{0,127}\Z")
_LOCAL_TAG = re.compile(r"[a-z0-9][a-z0-9._/-]{0,100}(?::[A-Za-z0-9_][A-Za-z0-9._-]{0,127})?\Z")
_DIGEST = re.compile(r"sha256:[0-9a-f]{64}\Z")
_ARCH = {"x86_64": "amd64", "x86-64": "amd64", "aarch64": "arm64", "armhf": "arm"}


@dataclass(frozen=True)
class Reference:
    authority: str
    repo: str
    tag: str | None
    digest: str | None

    @property
    def name(self) -> str:
        return f"{self.authority}/{self.repo}"


def parse_reference(ref: str) -> Reference:
    if not isinstance(ref, str) or "/" not in ref or any(c.isspace() for c in ref):
        raise RegistryError("invalid image reference")
    name, at, digest = ref.partition("@")
    if at and not _DIGEST.match(digest):
        raise RegistryError("invalid image digest")
    authority, _, path = name.partition("/")
    tag = None
    head, sep, last = path.rpartition(":")
    if sep and "/" not in last:
        path, tag = head, last
    if not authority or not _REPO.match(path) or (tag is not None and not _TAG.match(tag)):
        raise RegistryError("invalid image reference")
    return Reference(authority, path, tag or (None if digest else "latest"), digest or None)


def plat(os_: str, arch: str, variant: str = "") -> dict:
    arch, variant = arch.lower(), variant.lower()
    if arch.startswith("armv"):
        arch, variant = "arm", variant or "v" + arch[4:5]
    arch = _ARCH.get(arch, arch)
    if arch == "arm" and not variant:
        variant = "v7"
    if (arch, variant) in {("arm64", "v8"), ("amd64", "v1")}:
        variant = ""
    return {"os": os_.lower(), "architecture": arch, "variant": variant}


def remaining(deadline: float) -> int:
    """Whole seconds left until a monotonic loop-time deadline (at least 1)."""
    return max(1, math.ceil(deadline - asyncio.get_running_loop().time()))


async def run_docker(args: list[str], timeout: int, env) -> str:
    r = await host_cli.run_host_cli(["docker", *args], timeout=timeout, env=env)
    if r["exit_code"] != 0:
        tail = re.sub(r"[^\x20-\x7e\n]", "?", (r["stderr"] or "").strip())[-500:]
        raise RegistryError(f"docker {args[0]} failed (exit {r['exit_code']}): {tail}")
    return r["stdout"]


async def run_docker_alias(args: list[str], timeout: int, env) -> str:
    """Like run_docker, but a cancelled call is awaited (within timeout) so the alias exists
    before cleanup looks: run_host_cli awaits a thread and cancelling leaves Docker running."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    task = asyncio.ensure_future(run_docker(args, timeout, env))
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        await asyncio.wait({task}, timeout=max(deadline - loop.time(), 0) + _CLEANUP_GRACE)
        if task.done() and not task.cancelled():
            task.exception()  # mark retrieved
        raise


def _fail(resp, what: str) -> RegistryError:
    return RegistryError(f"{what} failed: HTTP {resp.status_code}", resp.status_code)


def _kind(doc, kinds: set) -> bool:
    media = doc.get("mediaType") if isinstance(doc, dict) else None
    return isinstance(media, str) and media in kinds


def _desc(desc, kinds: set, limit: int) -> tuple[str, int]:
    size = desc.get("size") if isinstance(desc, dict) else None
    if (
        not _kind(desc, kinds)
        or not _DIGEST.match(str(desc.get("digest")))
        or not isinstance(size, int)
        or isinstance(size, bool)
        or not 0 <= size <= limit
    ):
        raise RegistryError("invalid blob descriptor")
    return desc["digest"], size


def _select(index: dict, want: dict) -> str:
    for entry in index.get("manifests") or []:
        try:
            have = plat(
                *(entry["platform"].get(k) or "" for k in ("os", "architecture", "variant"))
            )
            if have == want and _kind(entry, _MANIFESTS) and _DIGEST.match(str(entry["digest"])):
                return entry["digest"]
        except (KeyError, TypeError, AttributeError):
            continue
    raise RegistryError("no manifest for requested platform")


async def _fetch(client, url: str, limit: int, dest: Path | None = None, headers=None):
    """Stream a GET; returns (body or b"", sha256 digest, size) and writes to ``dest`` if given."""
    sha, parts, size = hashlib.sha256(), [], 0
    async with client.request("GET", url, headers=headers) as resp:
        if resp.status_code != 200:
            raise _fail(resp, "download")
        with open(dest, "wb") if dest else nullcontext() as fh:
            async for chunk in chunks(resp, limit):
                size += len(chunk)
                sha.update(chunk)
                parts.append(chunk) if fh is None else fh.write(chunk)
    return b"".join(parts), "sha256:" + sha.hexdigest(), size


def _archive(dest: Path, paths: list[Path], config_digest: str, tags: list[str]) -> None:
    names = [config_digest[7:] + ".json"] + [f"{i:04d}.tar" for i in range(len(paths) - 1)]
    manifest = json.dumps([{"Config": names[0], "RepoTags": tags or None, "Layers": names[1:]}])
    info = tarfile.TarInfo("manifest.json")
    info.size, info.mode = len(manifest), 0o644
    with tarfile.open(dest, "w", format=tarfile.PAX_FORMAT) as tar:  # USTAR caps members at 8 GiB
        for name, path in zip(names, paths):
            tar.add(path, arcname=name)
        tar.addfile(info, io.BytesIO(manifest.encode()))


async def pull_image(
    client, ref: str, platform: dict, *, local_tag: str | None = None, timeout: int = 600, env=None
) -> str:
    """Load the verified image into Docker; returns the local tag, or the image ID when untagged."""
    deadline = asyncio.get_running_loop().time() + timeout
    r = parse_reference(ref)
    if client.authority.lower() != r.authority.lower():
        raise RegistryError("reference does not match registry client")
    if local_tag is not None and not _LOCAL_TAG.match(local_tag):
        raise RegistryError("invalid local tag")

    async def manifest(key: str) -> tuple[dict, str]:
        body, digest, _ = await _fetch(
            client, f"/v2/{r.repo}/manifests/{key}", MAX_BODY, headers={"Accept": _ACCEPT}
        )
        if _DIGEST.match(key) and digest != key:
            raise RegistryError("manifest digest mismatch")
        try:
            doc = json.loads(body)
        except ValueError:
            doc = None
        if not isinstance(doc, dict):
            raise RegistryError("manifest is malformed")
        return doc, digest

    work = Path(tempfile.mkdtemp(prefix="AppFactory-pull-"))
    try:
        doc, mdigest = await manifest(r.digest or r.tag)
        if _kind(doc, _INDEXES):
            doc, mdigest = await manifest(_select(doc, platform))
        layers = doc.get("layers")
        if not _kind(doc, _MANIFESTS) or not isinstance(layers, list) or len(layers) > MAX_LAYERS:
            raise RegistryError("unsupported manifest")
        blobs = [_desc(doc.get("config"), _CONFIGS, MAX_BODY)]
        blobs += [
            _desc(layer, _LAYERS, MAX_LAYER_BYTES) for layer in layers
        ]  # "urls" never followed
        if sum(size for _, size in blobs) > MAX_TOTAL_BYTES:
            raise RegistryError("image exceeds size limit")
        paths = []
        for i, (digest, size) in enumerate(blobs):
            paths.append(work / f"blob{i}")
            _, got, count = await _fetch(client, f"/v2/{r.repo}/blobs/{digest}", size, paths[-1])
            if got != digest or count != size:
                raise RegistryError("blob digest mismatch")
        # A build alias is the only tag: it must not move a shared tag, and is
        # what gets inspected so a concurrent load of the same ref cannot race it.
        tags = [local_tag] if local_tag else [f"{r.name}:{r.tag}"] if r.tag and not r.digest else []
        config_digest = blobs[0][0]
        archive = work / "image.tar"
        await asyncio.to_thread(_archive, archive, paths, config_digest, tags)
        await run_docker_alias(["load", "-i", str(archive)], remaining(deadline), env)
        out = await run_docker(
            ["image", "inspect", "--format", "{{.Id}}", tags[0] if tags else config_digest],
            remaining(deadline),
            env,
        )
        image_id = out.strip()
        if image_id not in (config_digest, mdigest):
            raise RegistryError("loaded image ID does not match verified config")
        return tags[0] if tags else image_id
    finally:
        shutil.rmtree(work, ignore_errors=True)
