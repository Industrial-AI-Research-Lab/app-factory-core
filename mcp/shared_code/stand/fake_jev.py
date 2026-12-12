"""Local stand-in for Jev (`POST /v1/systemone`) and OpenAI chat choice (`POST /v1/chat/completions`).

The reply formats follow `mcp/semantic-mapping/tests/fixtures/jev` (recorded from model jev-1.13.0) and the
OpenAI chat completions schema. Which candidate it picks is a plain word-overlap rule, NOT a language model:
the stand proves the plumbing and the failure behaviour, never the quality of the choice.

Failure injection inside the stand network (no restart needed)::

    curl -X POST http://93.184.218.14:8080/_control -d '{"mode": "http500"}'      # ok | http500 | rate_limit | malformed
    curl -X POST http://93.184.218.14:8080/_control -d '{"mode": "slow", "delay": 20}'      # | truncated | empty | not_json
"""

import json
import os
import re
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

KEY = os.environ.get("FAKE_JEV_KEY", "stand-key")
STATE = {"mode": "ok", "delay": 0.0}
_LOCK = threading.Lock()
NONE_KEY = "none"
_CHAT_PATHS = frozenset({"/chat/completions", "/v1/chat/completions"})


def _stems(text: str) -> set[str]:
    return {word[:4] for word in re.findall(r"[a-zа-яё0-9]+", text.lower()) if len(word) > 2}


def _chat_criteria(prompt: str) -> tuple[str, dict[str, str]]:
    head, sep, tail = prompt.partition("\n\nOptions:\n")
    if not sep:
        return prompt, {}
    options_block, _, _ = tail.partition("\n\nAnswer with")
    criteria: dict[str, str] = {}
    for line in options_block.splitlines():
        key, colon, text = line.partition(": ")
        if colon and key.strip():
            criteria[key.strip()] = text
    return head, criteria


def decide(state: str, criteria: dict[str, str]) -> dict:
    """Pick by word overlap between the work name and each candidate; ties give low confidence."""
    work = re.search(r"Project work: (.*?) \(unit", state)
    wanted = _stems(work.group(1) if work else state)
    scores = {
        key: len(wanted & _stems(text.split("|")[0])) / max(len(wanted), 1)
        for key, text in criteria.items()
        if key != NONE_KEY
    }
    best = max(scores.values(), default=0.0)
    if best < 0.5:
        probabilities = {**{key: 0.0 for key in scores}, NONE_KEY: 1.0}
        return {"type": "choice", "choice": NONE_KEY, "confidence": 1.0, "probabilities": probabilities}
    weights = {key: score**4 for key, score in scores.items()}
    total = sum(weights.values()) + 0.02
    probabilities = {key: round(weight / total, 2) for key, weight in weights.items()}
    probabilities[NONE_KEY] = round(0.02 / total, 2)
    ranked = sorted(probabilities.items(), key=lambda item: -item[1])
    choice = ranked[0][0]
    return {
        "type": "choice",
        "choice": choice,
        "confidence": round(ranked[0][1] - ranked[1][1], 2),
        "probabilities": probabilities,
    }


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):  # request lines would reveal queries; the stand keeps its own quiet log
        pass

    def _send(self, status: int, payload=None, raw: bytes | None = None, headers: dict | None = None):
        body = raw if raw is not None else json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(body)

    def _body(self):
        length = int(self.headers.get("Content-Length") or 0)
        try:
            return json.loads(self.rfile.read(length) or b"{}")
        except ValueError:
            return None

    def do_GET(self):
        self._send(200, STATE if self.path == "/_control" else {"status": "ok"})

    def do_POST(self):
        data = self._body()
        if self.path == "/_control":
            with _LOCK:
                STATE.update({"mode": "ok", "delay": 0.0, **(data or {})})
            return self._send(200, STATE)
        is_chat = self.path in _CHAT_PATHS
        if self.path != "/v1/systemone" and not is_chat:
            return self._send(404, {"detail": "Not Found"})
        if self.headers.get("Authorization") != f"Bearer {KEY}":
            return self._send(
                401,
                {
                    "detail": {
                        "error_type": "authentication_error",
                        "message": ("Cannot authenticate with the server. Please check your API key and try again."),
                    }
                },
            )
        mode = STATE["mode"]
        if mode == "slow":
            time.sleep(float(STATE["delay"]))
        if mode == "http500":
            return self._send(500, {"detail": "internal error"})
        if mode == "rate_limit":
            return self._send(429, {"detail": "rate limited"}, headers={"retry-after": "1"})
        if mode == "not_json":
            return self._send(200, raw=b"<html>gateway</html>")
        if mode == "empty":
            return self._send(200, {})
        if mode == "truncated":
            raw = (
                b'{"choices":[{"message":{"content":"{\\"choice\\":\\"c1"'
                if is_chat
                else b'{"model":"jev-1.13.0","answers":{"match":{"type":"cho'
            )
            return self._send(200, raw=raw)
        if is_chat:
            messages = data.get("messages") if isinstance(data, dict) else None
            last = messages[-1] if isinstance(messages, list) and messages else None
            content = last.get("content") if isinstance(last, dict) else None
            if not isinstance(content, str):
                return self._send(
                    422,
                    {"detail": [{"type": "missing", "loc": ["body", "messages"], "msg": "Field required"}]},
                )
            state_text, criteria = _chat_criteria(content)
            if not criteria:
                return self._send(
                    422,
                    {"detail": [{"type": "missing", "loc": ["body", "options"], "msg": "Options required"}]},
                )
            answer = decide(state_text, criteria)
            if mode == "malformed":
                answer["confidence"] = 7.5
            reply = json.dumps({"choice": answer["choice"], "confidence": answer["confidence"]})
            return self._send(
                200,
                {
                    "id": "chatcmpl-stand",
                    "object": "chat.completion",
                    "model": data.get("model") or "stand-chat",
                    "choices": [{"index": 0, "message": {"role": "assistant", "content": reply}, "finish_reason": "stop"}],
                    "usage": {"prompt_tokens": 400, "completion_tokens": 20, "total_tokens": 420},
                },
            )
        questions = (data or {}).get("questions") or {}
        if not isinstance(data, dict) or "questions" not in data:
            return self._send(
                422,
                {"detail": [{"type": "missing", "loc": ["body", "questions"], "msg": "Field required", "input": data}]},
            )
        answer = decide(data.get("state", ""), questions.get("match", {}).get("criteria", {}))
        if mode == "malformed":
            answer["confidence"] = 7.5
        self._send(
            200,
            {"model": "jev-1.13.0", "answers": {"match": answer}, "usage": {"input_tokens": 400, "output_tokens": 40}},
        )


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", int(os.environ.get("PORT", "8080"))), Handler).serve_forever()
