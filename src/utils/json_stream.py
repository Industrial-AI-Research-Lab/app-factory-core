"""The JSON text of a value, in pieces.

``iter_json_chunks(value)`` yields exactly what ``json.dumps(value,
ensure_ascii=False, default=str)`` returns. A string, or a string field of a
top-level object, comes in slices, so measuring 20 MB of tool-result text holds no
second copy; any other value comes whole from json.dumps, whose C encoder walks a
large structure several times faster than Python can.
"""

from __future__ import annotations

import json
from json.encoder import encode_basestring
from typing import Any, Iterator, Tuple

_STRING_SLICE_CHARS = 16 * 1024


def _float_text(value: float) -> str:
    if value != value:
        return "NaN"
    if value == float("inf"):
        return "Infinity"
    if value == float("-inf"):
        return "-Infinity"
    return float.__repr__(value)


def _key_text(key: Any) -> str:
    if isinstance(key, str):
        return key
    if isinstance(key, float):
        return _float_text(key)
    if key is True:
        return "true"
    if key is False:
        return "false"
    if key is None:
        return "null"
    if isinstance(key, int):
        return int.__repr__(key)
    raise TypeError(f"keys must be str, int, float, bool or None, not {key.__class__.__name__}")


def _value_chunks(value: Any) -> Iterator[str]:
    if not isinstance(value, str):
        yield json.dumps(value, ensure_ascii=False, default=str)
    elif len(value) <= _STRING_SLICE_CHARS:
        yield encode_basestring(value)
    else:
        yield '"'
        for start in range(0, len(value), _STRING_SLICE_CHARS):
            yield encode_basestring(value[start:start + _STRING_SLICE_CHARS])[1:-1]
        yield '"'


def iter_json_chunks(value: Any) -> Iterator[str]:
    if not (isinstance(value, dict) and value):
        yield from _value_chunks(value)
        return
    yield "{"
    for index, (key, item) in enumerate(value.items()):
        yield (", " if index else "") + encode_basestring(_key_text(key)) + ": "
        yield from _value_chunks(item)
    yield "}"


def json_size_head_tail(value: Any, head_bytes: int, tail_bytes: int) -> Tuple[int, bytes, bytes]:
    """UTF-8 size of the value's JSON, with its first and last bytes.

    Encoded with errors="replace", like every other copy of a tool result, so a
    lone surrogate counts as the one byte it is stored as.
    """
    size = 0
    head = bytearray()
    tail = bytearray()
    for chunk in iter_json_chunks(value):
        for start in range(0, len(chunk), _STRING_SLICE_CHARS):
            data = chunk[start:start + _STRING_SLICE_CHARS].encode("utf-8", errors="replace")
            size += len(data)
            if len(head) < head_bytes:
                head += data[: head_bytes - len(head)]
            tail += data
            if len(tail) > 2 * tail_bytes:
                del tail[:-tail_bytes]
    return size, bytes(head), bytes(tail[-tail_bytes:])
