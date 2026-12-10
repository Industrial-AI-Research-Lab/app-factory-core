import hashlib
from typing import List, Optional

_CONTEXT_LINES = 3


class FileEditError(ValueError):
    pass


def apply_file_edit(
    contents: str,
    *,
    path: str,
    search: str,
    replace: str,
    which_match: Optional[str],
) -> str:
    if not search:
        raise FileEditError("search text must not be empty")
    matches = _match_positions(contents, search)
    if not matches:
        raise FileEditError(f"search text not found in file {path}")
    if len(matches) == 1:
        target = matches[0]
    elif not which_match:
        described = "\n\n".join(
            f"Match {i + 1} (ID: {_match_id(path, search, replace, i)}):\n"
            f"{_match_context(contents, position)}"
            for i, position in enumerate(matches)
        )
        raise FileEditError(
            f"multiple matches found for search text in {path}. Please specify "
            f"which_match parameter with one of the following IDs:\n\n{described}"
        )
    else:
        ids = [_match_id(path, search, replace, i) for i in range(len(matches))]
        if which_match not in ids:
            raise FileEditError(f"match ID {which_match} not found")
        target = matches[ids.index(which_match)]
    return contents[:target] + replace + contents[target + len(search):]


def _match_positions(contents: str, search: str) -> List[int]:
    positions: List[int] = []
    index = contents.find(search)
    while index != -1:
        positions.append(index)
        index = contents.find(search, index + 1)
    return positions


def _match_id(path: str, search: str, replace: str, index: int) -> str:
    return hashlib.sha256(f"{path}:{search}:{replace}:{index}".encode()).hexdigest()[:8]


def _match_context(contents: str, position: int) -> str:
    lines = contents.split("\n")
    match_line = 0
    offset = 0
    for number, line in enumerate(lines):
        if offset + len(line) >= position:
            match_line = number
            break
        offset += len(line) + 1
    start = max(0, match_line - _CONTEXT_LINES)
    end = min(len(lines), match_line + _CONTEXT_LINES + 1)
    return "\n".join(
        f"{'> ' if number == match_line else '  '}{number + 1:4d} | {lines[number]}"
        for number in range(start, end)
    )
