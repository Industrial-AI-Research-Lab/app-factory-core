# Remote MCP — legacy HTTP (JSON-RPC)

Минимальный MCP-сервер с tool `hello_world` для AppFactory mode **`http`**
(legacy JSON-RPC POST, не Streamable HTTP). AppFactory не запускает его сам: сервер поднимаете вы и даёте URL.

## Запуск

```powershell
cd mcp/templates/remote/http
pip install -r requirements.txt   # starlette/uvicorn; smoke на stdlib
docker compose up --build -d --wait
python scripts/smoke.py
docker compose down
```

Endpoint для **локального smoke** (compose publish): `http://127.0.0.1:18080/mcp` — в контейнере процесс слушает `:8080`.
Health: `GET /healthz`.

## Регистрация в AppFactory

1. MCP Tools → Add & Configure → **Remote MCP**.
2. Connection Type: **HTTP (JSON-RPC)** — не Streamable.
3. Connection URL: `https://<reachable-host>/mcp`, который пропускает [политика адресов](../../README.md#remote-url-и-ssrf); `127.0.0.1` не пройдёт.
4. Discover Tools → Import Selected `hello_world`.

Cursor не поддерживает legacy `"transport": "http"` (только stdio / SSE / streamable-HTTP). Для Cursor используйте лист [streamable-http](../streamable-http/).
