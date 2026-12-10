import asyncio
import gzip
import hashlib
import json
import shutil
import tarfile
import tempfile
from contextlib import nullcontext
from pathlib import Path

from utils.docker_registry_http import MAX_BODY, RegistryError
from utils.docker_registry_images import (
    MAX_LAYERS,
    MAX_LAYER_BYTES,
    MAX_TOTAL_BYTES,
    MT_CONFIG,
    MT_DOCKER_MANIFEST,
    MT_LAYER,
    _REPO,
    _TAG,
    _fail,
    run_docker,
)

CHUNK = 1 << 20
GZIP_LEVEL = 6  # GzipFile defaults to level 9, which spends more CPU on each layer.


def _digest(data: bytes) -> str:
    return "sha256:" + hashlib.sha256(data).hexdigest()


def _stream(path: Path):
    async def gen():
        with open(path, "rb") as fh:
            while chunk := await asyncio.to_thread(fh.read, CHUNK):
                yield chunk

    return gen


async def _upload(client, repo: str, digest: str, path: Path) -> None:
    async with client.request("HEAD", f"/v2/{repo}/blobs/{digest}") as head:
        if head.status_code == 200:
            return
        if head.status_code != 404:
            raise _fail(head, "blob check")
    async with client.request("POST", f"/v2/{repo}/blobs/uploads/", content=b"") as start:
        if start.status_code != 202:
            raise _fail(start, "upload start")
        url = client.location(start).copy_add_param("digest", digest)
    async with client.request(
        "PUT",
        url,
        headers={"Content-Type": "application/octet-stream"},
        content=_stream(path),
        length=path.stat().st_size,
    ) as done:
        if done.status_code != 201:
            raise _fail(done, "blob upload")


def _prepare_push(archive: Path, work: Path) -> tuple[bytes, list[tuple[str, int, Path]]]:
    """Gzip and digest each saved layer into ``work``; contents are validated by the daemon."""

    def member(tar: tarfile.TarFile, name: str, limit: int | None = None):
        fh = tar.extractfile(name)
        if limit is not None and fh.seek(0, 2) > limit:
            raise RegistryError("saved image metadata too large")
        fh.seek(0)
        return fh

    with tarfile.open(archive, "r:") as tar:
        [saved] = json.load(member(tar, "manifest.json", MAX_BODY))
        names = saved["Layers"]
        if not 0 < len(names) <= MAX_LAYERS:
            raise RegistryError("saved image has invalid layer count")
        config = member(tar, saved["Config"], MAX_BODY).read()
        layers, total = [], 0
        for i, name in enumerate(names):
            path = work / f"blob{i}"
            with tar.extractfile(name) as src, open(path, "wb") as out:
                zipped = src.peek(2)[:2] == b"\x1f\x8b"
                with (
                    nullcontext(out)
                    if zipped
                    else gzip.GzipFile(
                        fileobj=out,
                        mode="wb",
                        filename="",
                        mtime=0,
                        compresslevel=GZIP_LEVEL,
                    )
                ) as sink:
                    while chunk := src.read(CHUNK):
                        sink.write(chunk)
                        if out.tell() > MAX_LAYER_BYTES:
                            raise RegistryError("image layer exceeds size limit")
            size = path.stat().st_size  # after the gzip footer is written
            total += size
            if size > MAX_LAYER_BYTES or total > MAX_TOTAL_BYTES:
                raise RegistryError("image exceeds size limit")
            with open(path, "rb") as fh:
                layers.append(
                    ("sha256:" + hashlib.file_digest(fh, "sha256").hexdigest(), size, path)
                )
    return config, layers


async def push_image(
    client, local_image: str, repo: str, tag: str, *, timeout: int = 600, env=None
) -> str:
    if not _REPO.match(repo) or not _TAG.match(tag) or local_image.startswith("-"):
        raise RegistryError("invalid push target")
    work = Path(tempfile.mkdtemp(prefix="AppFactory-push-"))
    try:
        archive = work / "image.tar"
        await run_docker(["save", "-o", str(archive), local_image], timeout, env)
        try:
            config, layers = await asyncio.to_thread(_prepare_push, archive, work)
        except (KeyError, ValueError, TypeError, AttributeError, EOFError, tarfile.TarError):
            raise RegistryError("saved image archive is malformed") from None
        archive.unlink()
        config_path = work / "config.json"
        config_path.write_bytes(config)
        config_digest = _digest(config)
        blobs = {config_digest: config_path, **{digest: path for digest, _, path in layers}}
        for digest, path in blobs.items():
            await _upload(client, repo, digest, path)
        body = json.dumps(
            {
                "schemaVersion": 2,
                "mediaType": MT_DOCKER_MANIFEST,
                "config": {"mediaType": MT_CONFIG, "size": len(config), "digest": config_digest},
                "layers": [{"mediaType": MT_LAYER, "size": s, "digest": d} for d, s, _ in layers],
            },
            separators=(",", ":"),
        ).encode()
        async with client.request(
            "PUT",
            f"/v2/{repo}/manifests/{tag}",
            headers={"Content-Type": MT_DOCKER_MANIFEST},
            content=body,
        ) as resp:
            if resp.status_code not in (200, 201):
                raise _fail(resp, "manifest upload")
            reported = resp.headers.get("docker-content-digest")
        if reported and reported != _digest(body):
            raise RegistryError("registry reported a different manifest digest")
        return _digest(body)
    finally:
        shutil.rmtree(work, ignore_errors=True)
