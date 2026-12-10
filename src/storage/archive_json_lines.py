"""Line copy of a JSON document, for archive_query's line-by-line search.

Every line is one JSON object ``{"<path>": <value>}``: the jq path from the
document root (``.features[12]``) and the compact value found there, written
with json.dumps' separators. A value that does not fit the line budget is
split. An object is cut into lines of consecutive keys under its own path
(``{".items[3]": {"id": 7, "name": "Школа"}}``), so a pattern such as
``"name": "Школа"`` matches however long the object is; only a key whose object
or array value is too long for a line moves into the path
(``.items[3].pzz_summary``). An array holding objects is split into its items,
any other array into consecutive slices (``.coordinates[0][40:80]``). Only a
single string longer than the budget makes a longer line.
"""

from __future__ import annotations

import json
from typing import Any, List, Optional

_dumps = json.JSONEncoder(ensure_ascii=False).encode


def _key_path(path: str, key: str) -> str:
    if key.isascii() and key.isidentifier():
        return f"{path}.{key}"
    return f"{path}[{_dumps(key)}]"


def _shown_path(path: str) -> str:
    if not path:
        return "."
    return "." + path if path[0] == "[" else path


def _line(path: str, piece: str) -> bytes:
    return ("{" + _dumps(_shown_path(path)) + ": " + piece + "}").encode("utf-8", errors="replace")


def _frame_chars(path: str) -> int:
    return len(_dumps(_shown_path(path))) + len("{: }")


def _size_floor(value: Any, cap: int) -> int:
    """A lower bound on the length of value's compact JSON, exact unless it holds
    string escapes or infinities; stops counting once past cap."""
    kind = type(value)
    if kind is dict:
        total = 2 * max(len(value), 1)
        items = value.items()
    elif kind is list:
        total = 2 * max(len(value), 1)
        items = enumerate(value)
    elif kind is str:
        return len(value) + 2
    elif kind is float:
        return len(float.__repr__(value))
    elif kind is int:
        return len(int.__repr__(value))
    else:
        return 5 if value is False else 4
    for key, item in items:
        if total > cap:
            return total
        if kind is dict:
            total += len(key) + 4
        item_kind = type(item)
        if item_kind is str:
            total += len(item) + 2
        elif item_kind is float:
            total += len(float.__repr__(item))
        elif item_kind is int:
            total += len(int.__repr__(item))
        elif item_kind is dict or item_kind is list:
            total += _size_floor(item, cap - total)
        else:
            total += 5 if item is False else 4
    return total


def _render(value: Any, path: str, line_chars: int, out: List[bytes]) -> Optional[str]:
    """The compact JSON of value when it fits one line; otherwise its lines go to out."""
    kind = type(value)
    if not ((kind is dict or kind is list) and value):
        return _dumps(value)
    limit = line_chars - _frame_chars(path)
    if _size_floor(value, limit) <= limit:
        piece = _dumps(value)
        if len(piece) <= limit:
            return piece
    _split(value, path, limit, line_chars, out)
    return None


def _split(value: Any, path: str, limit: int, line_chars: int, out: List[bytes]) -> None:
    if isinstance(value, dict):
        _render_members(value, path, limit, line_chars, out)
    elif any(isinstance(item, dict) for item in value):
        for index, item in enumerate(value):
            _emit(item, f"{path}[{index}]", line_chars, out)
    else:
        _render_slices(value, path, limit - len(f"[{len(value)}:{len(value)}]"), line_chars, out)


def _emit(value: Any, path: str, line_chars: int, out: List[bytes]) -> None:
    piece = _render(value, path, line_chars, out)
    if piece is not None:
        out.append(_line(path, piece))


def _render_members(obj: dict, path: str, limit: int, line_chars: int, out: List[bytes]) -> None:
    run: List[str] = []
    size = 0
    for key, item in obj.items():
        item_floor = _size_floor(item, limit)
        member_floor = len(key) + 4 + item_floor
        member = _dumps(key) + ": " + _dumps(item) if member_floor + 2 <= limit else None
        fits = member is not None and len(member) + 2 <= limit
        if run and (not fits or size + 2 + len(member) > limit):
            out.append(_line(path, "{" + ", ".join(run) + "}"))
            run, size = [], 0
        if fits:
            run.append(member)
            size += len(member) + 2
        elif isinstance(item, (dict, list)) and item:
            item_path = _key_path(path, key)
            item_limit = line_chars - _frame_chars(item_path)
            # item_floor already rules out its own line; _emit would count it again.
            if item_floor > item_limit:
                _split(item, item_path, item_limit, line_chars, out)
            else:
                _emit(item, item_path, line_chars, out)
        else:
            out.append(_line(path, "{" + (member or _dumps(key) + ": " + _dumps(item)) + "}"))
    if run:
        out.append(_line(path, "{" + ", ".join(run) + "}"))


def _render_slices(items: list, path: str, limit: int, line_chars: int, out: List[bytes]) -> None:
    start, size = 0, 0
    for index, item in enumerate(items):
        item_size = _size_floor(item, limit)
        if item_size > limit:
            _emit_slice(items, start, index, path, limit, line_chars, out)
            _emit(item, f"{path}[{index}]", line_chars, out)
            start, size = index + 1, 0
            continue
        if index > start and size + 2 + item_size > limit:
            _emit_slice(items, start, index, path, limit, line_chars, out)
            start, size = index, 0
        size += 2 + item_size
    _emit_slice(items, start, len(items), path, limit, line_chars, out)


def _emit_slice(items: list, start: int, end: int, path: str, limit: int, line_chars: int, out: List[bytes]) -> None:
    if start == end:
        return
    piece = _dumps(items[start:end])
    if len(piece) <= limit:
        out.append(_line(f"{path}[{start}:{end}]", piece))
        return
    # Packed by _size_floor, which does not count string escapes.
    for index in range(start, end):
        _emit(items[index], f"{path}[{index}]", line_chars, out)


def json_lines(value: Any, line_chars: int) -> List[bytes]:
    """UTF-8 lines for a parsed JSON value (dicts with str keys, lists, scalars)."""
    out: List[bytes] = []
    _emit(value, "", line_chars, out)
    return out
