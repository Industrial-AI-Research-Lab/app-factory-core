import io
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[4]
STAND = str(ROOT / "mcp" / "shared_code" / "stand")
if STAND not in sys.path:
    sys.path.insert(0, STAND)

import fake_jev  # noqa: E402


class _Reply:
    def __init__(self, status_code: int, headers: dict[str, str], raw: bytes):
        self.status_code = status_code
        self.headers = headers
        self.raw = raw

    def json(self):
        return json.loads(self.raw.decode("utf-8"))


def _dispatch(method: str, path: str, *, payload: dict | None = None, auth: str | None = f"Bearer {fake_jev.KEY}") -> _Reply:
    body = b"" if payload is None else json.dumps(payload).encode("utf-8")
    lines = [f"{method} {path} HTTP/1.1", "Host: jev.stand", f"Content-Length: {len(body)}"]
    if auth is not None:
        lines.append(f"Authorization: {auth}")
    raw_request = ("\r\n".join(lines) + "\r\n\r\n").encode("utf-8") + body

    rfile = io.BytesIO(raw_request)
    wfile = io.BytesIO()

    class _Socket:
        def makefile(self, mode, *args, **kwargs):
            return rfile if "r" in mode else wfile

        def sendall(self, data):
            wfile.write(data)

    fake_jev.Handler(_Socket(), ("127.0.0.1", 12345), None)
    raw_response = wfile.getvalue()
    head, _, response_body = raw_response.partition(b"\r\n\r\n")
    header_lines = head.decode("iso-8859-1").split("\r\n")
    status_code = int(header_lines[0].split(" ", 2)[1])
    headers = {}
    for line in header_lines[1:]:
        name, sep, value = line.partition(":")
        if sep:
            headers[name.strip().lower()] = value.strip()
    return _Reply(status_code, headers, response_body)


@pytest.fixture(autouse=True)
def _reset_state():
    _dispatch("POST", "/_control", payload={"mode": "ok", "delay": 0.0})
    yield
    _dispatch("POST", "/_control", payload={"mode": "ok", "delay": 0.0})


def _chat_body(query: str, options: dict[str, str]) -> dict:
    offered = "\n".join(f"{key}: {text}" for key, text in options.items())
    return {
        "model": "stand-chat",
        "temperature": 0,
        "max_tokens": 4096,
        "messages": [
            {
                "role": "user",
                "content": f"Pick one\n\n{query}\n\nOptions:\n{offered}\n\nAnswer with the option key and your confidence from 0 to 1.",
            }
        ],
    }


def test_docstring_does_not_name_unpublished_localhost_port():
    assert "18091" not in (fake_jev.__doc__ or "")


def test_stemmer_keeps_words_containing_cyrillic_yo():
    decision = fake_jev.decide(
        "Project work: Приёмка ёмкости (unit: pcs).",
        {
            "c1": "Приёмка ёмкости | unit: pcs",
            "c2": "Монтаж трубопровода | unit: pcs",
            "none": "None of the candidates",
        },
    )
    assert decision["choice"] == "c1" and decision["confidence"] > 0.85


@pytest.mark.parametrize("path", ["/v1/chat/completions", "/chat/completions"])
def test_chat_completions_endpoint_returns_openai_structured_choice(path):
    options = {
        "c1": "Foundation pouring | unit: m3 | category: Concrete",
        "c2": "Trench backfilling | unit: m3 | category: Earthworks",
        "none": "None of the candidates is the same activity",
    }
    reply = _dispatch("POST", path, payload=_chat_body("Project work: Foundation pouring (unit: m3). Context: Field.", options))
    assert reply.status_code == 200
    answer = json.loads(reply.json()["choices"][0]["message"]["content"])
    assert answer["choice"] == "c1" and 0.85 <= answer["confidence"] <= 1.0
    assert _dispatch("POST", path, payload=_chat_body("Project work: Foundation pouring (unit: m3).", options), auth="Bearer wrong").status_code == 401


def test_chat_completions_propagates_fault_injection_modes():
    options = {"c1": "Foundation pouring | unit: m3", "none": "None"}
    body = _chat_body("Project work: Foundation pouring (unit: m3).", options)

    _dispatch("POST", "/_control", payload={"mode": "http500"})
    assert _dispatch("POST", "/v1/chat/completions", payload=body).status_code == 500

    _dispatch("POST", "/_control", payload={"mode": "rate_limit"})
    assert _dispatch("POST", "/v1/chat/completions", payload=body).status_code == 429

    _dispatch("POST", "/_control", payload={"mode": "malformed"})
    malformed = json.loads(_dispatch("POST", "/v1/chat/completions", payload=body).json()["choices"][0]["message"]["content"])
    assert malformed["confidence"] > 1.0

    _dispatch("POST", "/_control", payload={"mode": "truncated"})
    with pytest.raises(ValueError):
        _dispatch("POST", "/v1/chat/completions", payload=body).json()
