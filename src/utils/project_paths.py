"""Project-relative and workspace file paths without eating leading dots.

``str.lstrip("./")`` treats its argument as a *set* of characters, so
``.dockerignore`` becomes ``dockerignore``. These helpers strip only real
prefixes, peel the OpenSandbox workspace root (``/workdir``), then resolve
``.`` / ``..`` segments.
"""

from __future__ import annotations

import posixpath

def strip_workdir_dot_prefixes(path: str) -> str:
    p = (path or "").strip().replace("\\", "/")
    while p.startswith("//"):
        p = "/" + p.lstrip("/")
    while p.startswith("./"):
        rest = p[2:].lstrip("/")
        if rest in ("workdir", "workdir/"):
            return ""
        if rest.startswith("workdir/"):
            return rest[len("workdir/") :].lstrip("/")
        p = rest
    if p in ("/workdir",):
        return ""
    if p.startswith("/workdir/"):
        # /workdir//app.py → leftover / is not a new absolute root; do not
        # peel a following relative workdir/ segment (nested project folder).
        return p[len("/workdir/") :].lstrip("/")
    return p


def strip_project_path_prefixes(path: str) -> str:
    """After the first OpenSandbox peel, ``./workdir/X`` is nested ``workdir/X``."""
    p = (path or "").strip().replace("\\", "/")
    peeled_opensandbox = False
    while True:
        if p in ("/workdir",):
            return ""
        if p.startswith("/workdir/"):
            p = p[len("/workdir/") :].lstrip("/")
            peeled_opensandbox = True
            continue
        if p in ("./workdir", "./workdir/"):
            if peeled_opensandbox:
                return "workdir"
            return ""
        if p.startswith("./workdir/"):
            if peeled_opensandbox:
                p = p[2:]
                continue
            p = p[len("./workdir/") :].lstrip("/")
            peeled_opensandbox = True
            continue
        if p.startswith("./"):
            rest = p[2:].lstrip("/")
            if not peeled_opensandbox and (
                rest == "workdir" or rest == "workdir/"
            ):
                return ""
            if not peeled_opensandbox and rest.startswith("workdir/"):
                p = rest[len("workdir/") :].lstrip("/")
                peeled_opensandbox = True
                continue
            p = rest
            continue
        if p.startswith("/"):
            p = p[1:]
            continue
        break
    return p


def _looks_like_windows_drive(segment: str) -> bool:
    return len(segment) >= 2 and segment[0].isalpha() and segment[1] == ":"


def _reject_escapes_and_drives(norm: str, original: str) -> str:
    if norm in ("", ".", "/"):
        raise ValueError(f"Path {original!r} is empty")
    if norm == ".." or norm.startswith("../"):
        raise ValueError(f"Path {original!r} points outside the project root")
    parts = [part for part in norm.split("/") if part]
    if any(_looks_like_windows_drive(part) for part in parts):
        raise ValueError(f"Path {original!r} points outside the project root")
    return norm


def _iter_path_segments(path: str) -> list[str]:
    return [part for part in path.split("/") if part and part != "."]


def _resolve_workdir_walk(
    segments: list[str],
    original: str,
    *,
    keep_absolute_outside: bool,
    peel_workdir: bool = True,
) -> str:
    """Resolve ``..`` with optional ``workdir`` peel at the root.

    When ``peel_workdir`` is set, entering ``workdir`` at the filesystem/project
    root peels it. Leaving it via ``..`` and ending outside raises — so
    ``/./workdir/../secret`` cannot launder into ``/secret``. Returning to
    workdir (``/workdir/../workdir/a``) yields ``a``. Relative ``workdir/X``
    uses ``peel_workdir=False`` so a real project folder named ``workdir``
    stays distinct from the OpenSandbox root. When ``keep_absolute_outside``
    is set, paths that never touched workdir stay absolute (``/tmp/X``).
    """
    stack: list[str] = []
    in_workdir = False
    touched_workdir = False
    for part in segments:
        if _looks_like_windows_drive(part):
            raise ValueError(
                f"Path {original!r} points outside the project root"
            )
        if part == "..":
            if in_workdir:
                if stack:
                    stack.pop()
                else:
                    in_workdir = False
                continue
            if stack:
                stack.pop()
            elif not keep_absolute_outside:
                raise ValueError(
                    f"Path {original!r} points outside the project root"
                )
            continue
        if (
            peel_workdir
            and not stack
            and not in_workdir
            and part == "workdir"
        ):
            in_workdir = True
            touched_workdir = True
            continue
        stack.append(part)
    if in_workdir:
        rel = "/".join(stack)
        return _reject_escapes_and_drives(rel if rel else ".", original)
    if touched_workdir:
        raise ValueError(
            f"Path {original!r} points outside the project root"
        )
    if keep_absolute_outside:
        if not stack:
            raise ValueError(f"Path {original!r} is empty")
        return _reject_escapes_and_drives("/" + "/".join(stack), original)
    return _reject_escapes_and_drives("/".join(stack), original)


def stored_path_aliases(stored: str) -> tuple[str, ...]:
    """Known Mongo ``path`` spellings of one workspace/store file.

    Every alias must satisfy ``workspace_path(alias) == stored``. Absolute
    non-workdir paths (``/tmp/X``) have no twin. Always propose
    ``./workdir/{stored}``; the filter drops shallow ``./workdir/X`` for nested
    key ``workdir/X`` (that peels to root ``X``) but keeps
    ``./workdir/workdir/X``.
    """
    if not stored or stored in (".", "/"):
        return ()
    if stored.startswith("/") and not stored.startswith("/workdir/"):
        return (stored,)
    candidates = [
        stored,
        f"./{stored}",
        f"/workdir/{stored}",
        f"./workdir/{stored}",
    ]
    seen: set[str] = set()
    out: list[str] = []
    for item in candidates:
        if item in seen:
            continue
        try:
            if workspace_path(item) != stored:
                continue
        except ValueError:
            continue
        seen.add(item)
        out.append(item)
    return tuple(out)


def is_opensandbox_root_path(original: str) -> bool:
    """True for absolute paths and for ``./workdir`` OpenSandbox spellings
    (including ``.//workdir`` after leftover-/ collapse); false for relative
    ``workdir/``.
    """
    o = (original or "").strip().replace("\\", "/")
    had_dot_slash = False
    while o.startswith("./"):
        had_dot_slash = True
        if o.startswith("./workdir/") or o in ("./workdir", "./workdir/"):
            return True
        o = o[2:].lstrip("/")
    if o.startswith("/"):
        return True
    return had_dot_slash and (o == "workdir" or o.startswith("workdir/"))


def split_workspace_parent(path: str) -> tuple[str, str]:
    """Absolute ``/rooted.py`` → ``("/", "rooted.py")`` so the check does not list
    workdir ``.`` looking for a relative twin.
    """
    p = (path or "").replace("\\", "/")
    if p.startswith("/"):
        parent = posixpath.dirname(p)
        name = posixpath.basename(p)
        return (parent if parent else "/"), name
    if "/" in p:
        parent, name = p.rsplit("/", 1)
        return parent or ".", name
    return ".", p


def workspace_path(path: str) -> str:
    """Path for sandbox I/O and ArtifactStore keys.

    ``/workdir/X`` / ``./workdir/X`` / ``./X`` → ``X``. Relative ``workdir/X``
    is a project folder, not the sandbox root. Absolute paths outside the
    workspace (``/tmp/X``) stay absolute. Raises on empty, ``..`` escape from
    workdir (including ``/./workdir/../…``), or Windows drive.
    """
    original = path
    peel = is_opensandbox_root_path(original)
    p = (path or "").strip().replace("\\", "/")
    while p.startswith("./"):
        p = p[2:].lstrip("/")
    while p.startswith("//"):
        p = "/" + p.lstrip("/")
    if not p or p == ".":
        raise ValueError(f"Path {original!r} is empty")
    if p.startswith("/"):
        return _resolve_workdir_walk(
            _iter_path_segments(p),
            original,
            keep_absolute_outside=True,
            peel_workdir=True,
        )
    if peel:
        return _resolve_workdir_walk(
            _iter_path_segments(f"/{p}"),
            original,
            keep_absolute_outside=True,
            peel_workdir=True,
        )
    segments = _iter_path_segments(p)
    if ".." in segments:
        return _resolve_workdir_walk(
            segments,
            original,
            keep_absolute_outside=False,
            peel_workdir=False,
        )
    norm = posixpath.normpath(p)
    if posixpath.isabs(norm):
        raise ValueError(
            f"Path {original!r} points outside the project root"
        )
    return _reject_escapes_and_drives(norm, original)


def workspace_path_for_store(path: str) -> str:
    """Second-hop key after ``workspace_path`` (ContainerManager → ArtifactStore).

    Leave a relative key untouched beyond escape checks so a
    ContainerManager-peeled nested ``workdir/X`` stays the store key; only
    absolute and ``./`` inputs still run the OpenSandbox peel.
    """
    p = (path or "").strip().replace("\\", "/")
    if p.startswith("/") or p.startswith("./"):
        return workspace_path(path)
    if not p or p == ".":
        raise ValueError(f"Path {path!r} is empty")
    norm = posixpath.normpath(p)
    if posixpath.isabs(norm):
        raise ValueError(f"Path {path!r} points outside the project root")
    return _reject_escapes_and_drives(norm, path)


def project_relative_path(path: str) -> str:
    """Canonical path under the project root (deploy / build context).

    Leading ``./`` and ``/`` become project-relative (``/app.py`` → ``app.py``,
    ``/tmp/X`` → ``tmp/X``). OpenSandbox root forms (``/workdir/X``,
    ``./workdir/X``) become ``X``; relative ``workdir/X`` stays a project
    folder. Raises ``ValueError`` when empty, escapes via ``..``, or has a
    Windows drive prefix.
    """
    original = path
    peel = is_opensandbox_root_path(original)
    p = (path or "").strip().replace("\\", "/")
    while p.startswith("./"):
        p = p[2:].lstrip("/")
    while p.startswith("//"):
        p = "/" + p.lstrip("/")
    while p.startswith("/"):
        p = p[1:]
    if not p or p == ".":
        raise ValueError(f"Path {original!r} is empty")
    segments = _iter_path_segments(p)
    if ".." in segments or (peel and "workdir" in segments):
        return _resolve_workdir_walk(
            segments,
            original,
            keep_absolute_outside=False,
            peel_workdir=peel,
        )
    if peel and p.startswith("workdir/"):
        return _resolve_workdir_walk(
            segments,
            original,
            keep_absolute_outside=False,
            peel_workdir=True,
        )
    norm = posixpath.normpath(p)
    if posixpath.isabs(norm) or any(
        _looks_like_windows_drive(part) for part in norm.split("/") if part
    ):
        raise ValueError(
            f"Path {original!r} points outside the project root"
        )
    return _reject_escapes_and_drives(norm, original)
