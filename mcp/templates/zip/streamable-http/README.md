# ZIP MCP — Streamable HTTP

Самодостаточный пакет под **Import from ZIP**, mode **`streamable-http`**.

Dockerfile проходит ZIP preflight: slim base, без `docker.sock` и `--privileged`; в `CMD` явный `--transport streamable-http`, по нему preflight подсказывает mode.

## Локальная проверка

```powershell
cd mcp/templates/zip/streamable-http
pip install -r requirements.txt   # host: smoke импортирует mcp
docker compose up --build -d --wait
python scripts/smoke.py
docker compose down
```

Endpoint для smoke на машине: `http://127.0.0.1:18080/mcp` — в контейнере процесс слушает `:8080`. В AppFactory этот лист идёт через ZIP build, не через удалённый URL.

## Регистрация в AppFactory (ZIP)

1. Заархивировать содержимое этой папки (или корень с Dockerfile).
2. MCP Tools → Import from ZIP → загрузить архив.
3. Mode: **HTTP Streamable**; port `8080`, path `/mcp`.
4. Build and test → Continue to Add and Configure → Import Selected `hello_world`.

Это предпочтительный путь для HTTP-образа в текущем UI. Общие правила ZIP-импорта — в [индексе шаблонов](../../README.md#import-from-zip).

## Smoke

`scripts/smoke.py` — list_tools + call. Exit ≠ 0 при ошибке.
