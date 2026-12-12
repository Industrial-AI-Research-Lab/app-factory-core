# ZIP MCP — repo2mcp wrap sheet

Лист обвязки под **Import from ZIP** (AppFactory mode **`streamable-http`**) и шаг wrap в repo2mcp.

От минимального [streamable-http](../streamable-http/): `/ping`, slim signed download/upload, optional `MODEL_URL` bootstrap, демо-tool `copy_by_url`, README-правила для агента. Эталон hello ZIP **не** заменяет.

## Editable vs frozen

| Path | Role |
|------|------|
| `src/repo2mcp_wrap/tools.py` | **EDITABLE** — сюда агент добавляет `@mcp.tool` |
| `src/repo2mcp_wrap/server.py` | frozen — bootstrap, `/ping`, `mcp.run` |
| `src/repo2mcp_wrap/signed_io.py` | frozen — signed GET/PUT |
| `src/repo2mcp_wrap/settings.py` | frozen — env |
| `src/repo2mcp_wrap/model_bootstrap.py` | frozen — optional weights |
| `Dockerfile`, `compose.yaml`, `scripts/smoke.py` | frozen |
| `vendor/` | upstream sources (read-only for agent logic); COPY в образ |

## Files by URL

- Вход файлового tool — URL (+ optional `sha256`), не bytes в chat.
- Результат — presigned/object **PUT**; в ответ tool только JSON metadata (`sha256`, `size_bytes`, `content_type`).
- Демо: `copy_by_url` (byte-echo).

## Env

| Env | Default | Notes |
|-----|---------|-------|
| `PORT` | `8080` | listen |
| `OBJECT_STORAGE_ALLOWED_ORIGINS` | empty = deny | comma origins; path empty or `/` |
| `ALLOW_INSECURE_OBJECT_STORAGE` | `false` | required for non-loopback HTTP origins in the allowlist |
| `ALLOW_INSECURE_LOOPBACK` | `false` | HTTP only for loopback hosts |
| `REQUEST_TIMEOUT_SECONDS` | `120` | |
| `MAX_DOWNLOAD_BYTES` | `52428800` | fail **call** |
| `MODEL_URL` | unset = skip | durable URL; fail **start** on error or empty object (0 bytes); skip if `/app/models/model.bin` already present and non-empty |
| `MAX_MODEL_BYTES` | `524288000` | fail **start** |

Секреты tool-специфичны — только через `os.environ` в editable `tools.py`, не хардкод.

## vendor/

Положи нужные исходники upstream в `vendor/`. Dockerfile уже делает `COPY vendor/ ./vendor/`. Не копируй секреты и лишние гигабайты.

## Unavailable functions

| Function / capability | Reason category | Why not wrapped |
|----------------------|-----------------|-----------------|
| *(fill when wrapping a real repo)* | `needs_secret` / `needs_gpu` / `gui` / `untoolable` / `other` | … |

## Локальная проверка

```powershell
cd mcp/templates/zip/repo2mcp
pip install -r requirements.txt
docker compose up --build -d --wait
python scripts/smoke.py
# optional MODEL oversize fail-start (needs Docker):
python scripts/smoke.py --check-model-oversize
docker compose down
```

Smoke endpoint: `http://127.0.0.1:18080/mcp`, ping: `/ping`.  
Object store for smoke: host port **18765** → `http://host.docker.internal:18765` inside the container (compose env). Payloads are runtime-only — no fixture blobs in git.

Host-run (без Docker): `PYTHONPATH=src`, `PORT=18080`, `OBJECT_STORAGE_ALLOWED_ORIGINS=http://127.0.0.1:18765`, `ALLOW_INSECURE_LOOPBACK=true`, затем `python -m repo2mcp_wrap` и `SMOKE_OBJECT_ORIGIN=http://127.0.0.1:18765 python scripts/smoke.py`.

## Регистрация в AppFactory (ZIP)

1. MCP Tools → Import from ZIP.
2. Заархивировать **содержимое** этой папки (корень с Dockerfile).
3. Preflight → mode **streamable-http**, port `8080`, path `/mcp`.
4. Build and test → **Continue to Add and Configure**.
5. Env пишется только в metadata инструментов при создании. UI Import для ZIP
   не показывает поле env — `POST …/mcp-servers/discover` тоже ничего не
   сохраняет. Без `docker_env_vars` в metadata `copy_by_url` отвечает
   `Signed object URL origin is not allowed`. Создай tools через batch: возьми
   `description` и `schema` из ответа Discover (или используй готовые ниже) —
   иначе у агента будут пустые `parameters`.

   ```http
   POST /api/configurations/mcp-tools/batch
   {
     "mcp_server": "<id>-zip",
     "metadata": {
       "external_mcp": {
         "source": "zip",
         "image": "AppFactory-mcp/<tenant>/<id>-zip:<tag>",
         "mode": "streamable-http",
         "container_port": 8080,
         "path": "/mcp",
         "runtime_scope": "tenant",
         "timeout_seconds": 120,
         "docker_env_vars": {
           "OBJECT_STORAGE_ALLOWED_ORIGINS": "https://nbg1.your-objectstorage.com"
         }
       }
     },
     "tools": [
       {
         "id": "<id>-zip.hello_world",
         "name": "hello_world",
         "description": "Say hello.",
         "schema": {
           "type": "object",
           "properties": {
             "name": {"type": "string", "default": "world"}
           }
         }
       },
       {
         "id": "<id>-zip.copy_by_url",
         "name": "copy_by_url",
         "description": "Metadata only (sha256, size_bytes, content_type); never payload bytes.",
         "schema": {
           "type": "object",
           "properties": {
             "input_url": {"type": "string"},
             "output_url": {"type": "string"},
             "expected_sha256": {"type": "string"},
             "content_type": {
               "type": "string",
               "default": "application/octet-stream"
             }
           },
           "required": ["input_url", "output_url"]
         }
       }
     ]
   }
   ```

   Для HTTP (не loopback) добавь в `docker_env_vars`
   `ALLOW_INSECURE_OBJECT_STORAGE=true`. Без флага процесс не стартует и пишет
   отклонённый origin в лог.

6. Вызови `copy_by_url` с allowlisted GET/PUT URL — ожидается metadata JSON, не
   `Signed object URL origin is not allowed`.

### MODEL_URL и холодный старт

Bootstrap качает веса **до** bind `/ping` во временный
`/app/models/model.bin.part` и только после успеха делает `os.replace` в
`model.bin`. `MODEL_URL` должен быть долгоживущим (не short-lived presign):
Restart, recover и старт после простоя снова запускают процесс; истёкшая
ссылка валит контейнер до `/ping`. HTTP 200 с телом 0 байт — тоже отказ до
`os.replace` (`reason=empty_model`), `model.bin` не появляется. Если `model.bin`
уже есть и непустой, загрузка пропускается; оборванный `.part` при ошибке
удаляется и не считается готовым. Warmup AppFactory ждёт readiness ровно `timeout_seconds` секунд (пол 30,
потолок 300). Если задаёшь `MODEL_URL`, выставь `timeout_seconds` в metadata
сервера ≥ ожидаемой первой загрузки (например `120`). Restart не меняет env
уже созданного durable-контейнера: чтобы применить новый `MODEL_URL` или
allowlist, удали сервер и импортируй ZIP заново. Перед удалением зафиксируй
`allowed_tools` / `allowed_mcp_tools` у агентов и нужные данные контейнера;
после batch-импорта восстанови привязки и проверь вызов от имени агента —
импорт каталог наполняет, списки агентов сам не чинит.