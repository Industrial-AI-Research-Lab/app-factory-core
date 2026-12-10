import csv
import re
import shlex

from utils.docker_registry_http import RegistryError

_FLAG = re.compile(r"""--(?:[^\s"'\\]|\\.|"(?:[^"\\]|\\.)*"|'[^']*')+""")
_WORD = re.compile(r"""(?:[^\s"'\\]|\\.|"(?:[^"\\]|\\.)*"|'[^']*')+""")
_HEREDOC = re.compile(r"\d*<<(-?)([^<]+)\Z")
_DIRECTIVE = re.compile(r"#\s*(\w+)\s*=\s*(\S+)\s*$")


def _unq(word: str) -> str:
    try:
        return "".join(shlex.split(word))
    except ValueError:
        raise RegistryError("invalid quoting in Dockerfile") from None


def _flags(rest: str) -> tuple[list[str], str]:
    flags = []
    while m := _FLAG.match(rest := rest.lstrip()):
        flags.append(m[0])
        rest = rest[m.end() :]
    return flags, rest


def _instructions(lines: list[str]):
    """Yield (start, end, keyword, args, text) per instruction; heredoc bodies are skipped."""
    esc = "\\"
    for line in lines:
        if not (m := _DIRECTIVE.match(line.strip())):
            break
        if m[1].lower() == "escape":
            esc = m[2]
    i = 0
    while i < len(lines):
        start, text = i, ""
        if not lines[i].strip() or lines[i].lstrip().startswith("#"):
            i += 1
            continue
        while i < len(lines):
            cur = lines[i].rstrip()
            i += 1
            if i - 1 > start and (not cur or cur.lstrip().startswith("#")):
                continue
            if cur.endswith(esc):
                text += cur[:-1]
                continue
            text += cur
            break
        end, text = i, text.strip()
        kw, rest = (text.split(None, 1) + ["", ""])[:2]
        if kw.lower() in ("run", "copy", "add"):
            # Raw words keep quote evidence: only an unquoted word starting with << opens a heredoc.
            found = [_HEREDOC.match(w) for w in _WORD.findall(_flags(rest)[1])]
            for dash, delimiter in [(m[1], _unq(m[2])) for m in found if m]:
                while i < len(lines):
                    done = lines[i].rstrip("\r\n")
                    i += 1
                    if (done.lstrip("\t") if dash else done) == delimiter:
                        break
        yield start, end, kw.lower(), rest, text


def _swap(flag: str, ref: str):
    """Edit that replaces only ``from=ref`` inside ``flag``; other flag text stays as written."""
    pattern = re.compile(rf"""(?i)(?<=[-=,"])from=(["']?){re.escape(ref)}\1""")
    return lambda text, alias: text.replace(
        flag, pattern.sub(lambda _: "from=" + alias, flag, 1), 1
    )


def _command_refs(kw: str, rest: str, line: int) -> list:
    refs = []
    for flag in _flags(rest)[0]:
        name, _, val = flag.partition("=")
        val = _unq(val)
        if kw == "copy" and name.lower() == "--from" and val:
            refs.append((val, _swap(flag, val)))
        elif kw == "run" and name.lower() == "--mount":
            try:
                fields = next(csv.reader([val]), [])
            except csv.Error:
                raise RegistryError(f"invalid --mount flag at Dockerfile line {line + 1}") from None
            for key, eq, ref in (f.partition("=") for f in fields):
                if eq and key.lower() == "from":
                    refs.append((ref, _swap(flag, ref)))
    return refs
