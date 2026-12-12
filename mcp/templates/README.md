# MCP server templates

Копируемые эталоны MCP-серверов под способы подключения, которые есть на странице **MCP Tools** (`/configurations/mcp-tools`, роль `tenant_admin`): удалённый URL, Docker-образ и Import from ZIP.

Связанный how-to: [Добавление MCP инструмента](../../handbook/how-to/create-mcp-tool.md)

## Карта

```text
mcp/templates/
├── README.md                 ← вы здесь
├── remote/                   ← удалённый URL (сервер поднимаете вы)
│   ├── http/                 legacy JSON-RPC POST
│   └── streamable-http/      MCP Streamable HTTP (:8080/mcp)
├── docker/                   ← AppFactory сам запускает образ
│   ├── http/                 образ + mode http
│   ├── streamable-http/      образ + mode streamable-http
│   └── stdio/                образ + mode stdio
└── zip/                      ← Import from ZIP
    ├── streamable-http/
    ├── repo2mcp/             wrap: /ping, signed files, optional MODEL
    └── stdio/
```

## Матрица

| Папка | AppFactory `mode` | Как регистрировать в AppFactory |
|-------|----------------|------------------------------|
| [remote/streamable-http](./remote/streamable-http/) | `streamable-http` | Add & Configure → Remote MCP, URL `…/mcp`, который пропускает [политика адресов](#remote-url-и-ssrf) |
| [remote/http](./remote/http/) | `http` | То же, Connection Type **HTTP (JSON-RPC)** |
| [docker/streamable-http](./docker/streamable-http/) | `streamable-http` | Предпочтительно [zip/streamable-http](./zip/streamable-http/); иначе API discover с `image` |
| [docker/http](./docker/http/) | `http` | Remote MCP с доступным URL или API discover с `image`; в ZIP mode `http` нет |
| [docker/stdio](./docker/stdio/) | `stdio` | Add & Configure → Docker → STDIO → поле Docker Image |
| [zip/streamable-http](./zip/streamable-http/) | ZIP `streamable-http` | Import from ZIP → Build and test → Continue to Add and Configure → Import Selected |
| [zip/repo2mcp](./zip/repo2mcp/) | ZIP `streamable-http` | Wrap sheet (signed files, `/ping`, optional MODEL); Import from ZIP как выше |
| [zip/stdio](./zip/stdio/) | ZIP `stdio` | То же |

Везде: Python 3.11+, tool `hello_world(name="world")` → `Hello, {name}!`. Листы `stdio` и `streamable-http` ставят `mcp[cli]==1.16.0`. Два листа legacy `http` (`remote/http`, `docker/http`) написаны на `starlette` + `uvicorn` без пакета `mcp`; кроме `/mcp` они отвечают `GET /healthz`.

Каждый лист самодостаточен: скопировал папку → smoke локально → зарегистрировал по README листа.

## Remote URL и SSRF

Discover ходит **с API-хоста**, не из браузера, и перед подключением backend проверяет хост URL.
Какие адреса пропускаются и какой переменной это меняется — [SSRF-политика адресов MCP](../../handbook/operations/external-mcp-servers.md#ssrf-политика-адресов-mcp).
Для шаблонов важно одно: URL должен быть доступен с API-хоста и проходить эту политику.

Локальный smoke на `127.0.0.1:18080` — только на вашей машине, не копируйте этот URL в AppFactory.

## Docker-образ в UI

На вкладке **Add & Configure** переключатель **Remote MCP / Docker**. В режиме Docker поле **Docker Image** показывается только для Connection Type **STDIO**; для `http` и `streamable-http` поле URL заблокировано, а образа задать нельзя (`src/ui/src/components/mcp/McpDiscoveryPanel.jsx`). Поэтому HTTP-образ подключают через ZIP (`zip/streamable-http`) или через API:

`POST /api/configurations/tools/mcp-servers/discover` с `server_id`, `mode` (`http` или `streamable-http`), `image`, `container_port` (по умолчанию `8080`) и `endpoint_path` (по умолчанию `/mcp`). С `image` backend сам запускает контейнер и ждёт, пока `GET /ping` или `GET` на сам endpoint ответит кодом ниже 500 (`ExternalMCPServerManager` в `src/sandbox/external_mcp_manager.py`); `/ping` поэтому не обязателен.

## Import from ZIP

Вкладка **Import from ZIP**: загрузка архива → поиск Dockerfile и preflight → выбор mode → **Build and test** → **Continue to Add and Configure** (запускает discover по собранному образу) → **Import Selected**.

- Mode выбирается вручную: **HTTP Streamable** или **STDIO (docker image)**. Preflight только подсказывает его (`ref. mode …` в списке Dockerfile, `suggest_mode_from_dockerfile` в `src/tools/mcp_dockerfile_preflight.py`).
- Legacy `http` в ZIP нет: API переводит `http` в `streamable-http` (`normalize_zip_build_mode` в `src/tools/mcp_zip_build_policy.py`). Поэтому папки `zip/http` нет.
- Для `streamable-http` нужны `container_port` и `endpoint_path` (в листах — `8080` и `/mcp`); для `stdio` порт не задаётся.
- Preflight отклоняет Dockerfile, который ссылается на `/var/run/docker.sock` или в `RUN` использует `--privileged`, `--cap-add`, `SYS_ADMIN`, `nsenter`, `chroot` (`scan_dockerfile_security`).

## Проверка листа

Локальный compose публикует host-порт **18080**→8080 (чтобы не конфликтовать с занятым 8080 на хосте). В контейнере и в AppFactory `container_port` остаётся **8080**.

```powershell
cd mcp/templates/<leaf>
pip install -r requirements.txt   # на хосте: smoke-клиент streamable/stdio импортирует пакет mcp
docker compose up --build -d --wait   # для stdio: docker compose build (--wait ждёт healthcheck)
python scripts/smoke.py
docker compose down                   # если поднимали -d
```

Smoke листов `streamable-http` и `stdio` нужен пакет `mcp` на хосте (`mcp[cli]==1.16.0` из `requirements.txt`). Smoke legacy `http` — только stdlib. Оба HTTP-smoke (legacy и streamable) до 20 раз повторяют подключение, если compose подняли без `--wait`; stdio-smoke сам делает `docker run --rm -i <образ>`.

Ожидание smoke: tool `hello_world`; без args — `Hello`; `name=AppFactory` — содержит `AppFactory`. Код выхода не 0 — ошибка.
