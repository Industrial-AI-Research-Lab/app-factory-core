# Docker MCP — Streamable HTTP

Эталон **образа** с tool `hello_world` под AppFactory mode **`streamable-http`**.
AppFactory поднимает такой контейнер по **image** (+ `container_port` / `endpoint_path`), а не по URL удалённого сервера.

## Локальный smoke

```powershell
cd mcp/templates/docker/streamable-http
pip install -r requirements.txt   # host: smoke импортирует mcp
docker compose up --build -d --wait
python scripts/smoke.py
docker compose down
```

Endpoint для smoke на машине: `http://127.0.0.1:18080/mcp` — в контейнере процесс слушает `:8080`.

Сборка без compose:

```powershell
docker build -t mcp-hello-world-streamable:local .
```

## Регистрация в AppFactory

В UI поле Docker Image есть только у STDIO (см. [индекс шаблонов](../../README.md#docker-образ-в-ui)). Для этого образа:

1. **Рекомендуется:** лист [zip/streamable-http](../../zip/streamable-http/) — тот же контракт Dockerfile: port `8080`, path `/mcp`.
2. **API** (образ уже в Docker API-хоста): `POST /api/configurations/tools/mcp-servers/discover` с `mode=streamable-http`, `image=<tag>`, `container_port=8080`, `endpoint_path=/mcp`.
3. Remote MCP — только если endpoint доступен API и проходит [политику адресов](../../README.md#remote-url-и-ssrf), см. [remote/streamable-http](../../remote/streamable-http/).

## Smoke

`scripts/smoke.py` — list_tools + call. Exit ≠ 0 при ошибке.
