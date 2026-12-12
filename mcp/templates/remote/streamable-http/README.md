# Remote MCP — Streamable HTTP

Минимальный MCP-сервер с tool `hello_world` для AppFactory mode **`streamable-http`**. AppFactory не запускает его сам: сервер поднимаете вы и даёте URL.

## Запуск

```powershell
cd mcp/templates/remote/streamable-http
pip install -r requirements.txt   # host: smoke импортирует mcp
docker compose up --build -d --wait
python scripts/smoke.py
docker compose down
```

Локально без Docker:

```powershell
pip install -r requirements.txt
$env:PYTHONPATH = "src"
$env:PORT = "8080"
python -m hello_world_mcp
```

Endpoint для **локального smoke** (compose publish): `http://127.0.0.1:18080/mcp` — в контейнере процесс слушает `:8080`.

## Регистрация в AppFactory

1. Поднимите сервер так, чтобы API AppFactory доставал endpoint и его хост пропускала [политика адресов](../../README.md#remote-url-и-ssrf).
2. MCP Tools → Add & Configure → **Remote MCP**.
3. Connection Type: **HTTP Streamable**.
4. Connection URL: `https://<reachable-host>/mcp` (или `http://…`, если политика стенда это допускает) — **не** `127.0.0.1`.
5. Discover Tools → Import Selected `hello_world`.

Пример ниже — **только для Cursor**, не вставляйте этот URL в AppFactory.

```json
{
  "mcpServers": {
    "hello-world": {
      "url": "http://127.0.0.1:18080/mcp",
      "transport": "streamable-http"
    }
  }
}
```

## Smoke

`scripts/smoke.py` проверяет list_tools + call (default и `name=AppFactory`). Exit ≠ 0 при ошибке.
