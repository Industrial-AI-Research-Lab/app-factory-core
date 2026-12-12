# Docker MCP — legacy HTTP (JSON-RPC)

Эталон **образа** с tool `hello_world` под AppFactory mode **`http`** (legacy JSON-RPC POST).

## Локальный smoke

```powershell
cd mcp/templates/docker/http
pip install -r requirements.txt   # starlette/uvicorn; smoke на stdlib
docker compose up --build -d --wait
python scripts/smoke.py
docker compose down
```

Endpoint для smoke на машине: `http://127.0.0.1:18080/mcp` — в контейнере процесс слушает `:8080`.
Health: `GET /healthz`.

```powershell
docker build -t mcp-hello-world-http:local .
```

## Регистрация в AppFactory

В UI поле Docker Image есть только у STDIO, а в ZIP mode `http` нет (см. [индекс шаблонов](../../README.md#docker-образ-в-ui)). Рабочие варианты:

1. **Remote MCP** с URL, который видит API AppFactory, Connection Type **HTTP (JSON-RPC)** — как в [remote/http](../../remote/http/).
2. **API** discover: `POST /api/configurations/tools/mcp-servers/discover` с `mode=http`, `image=<tag>`, `container_port=8080`, `endpoint_path=/mcp` (образ должен быть в Docker API-хоста).
3. Если нужен ZIP-путь в UI — [zip/streamable-http](../../zip/streamable-http/) (другой транспорт: streamable-http, не legacy `http`).
