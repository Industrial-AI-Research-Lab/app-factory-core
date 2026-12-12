# ZIP MCP — STDIO

Самодостаточный пакет под **Import from ZIP**, mode **`stdio`**.

Dockerfile без `EXPOSE`; в `CMD` явный `--transport stdio`, по нему preflight подсказывает mode.

## Локальная проверка

```powershell
cd mcp/templates/zip/stdio
pip install -r requirements.txt   # host: smoke импортирует mcp
docker compose build
python scripts/smoke.py
```

Smoke: `docker run --rm -i mcp-hello-world-zip-stdio:local` + list_tools/call.

## Регистрация в AppFactory (ZIP)

1. Заархивировать содержимое этой папки.
2. MCP Tools → Import from ZIP → загрузить архив.
3. Mode: **STDIO (docker image)** (порт не задаётся).
4. Build and test → Continue to Add and Configure → Import Selected `hello_world`.

Общие правила ZIP-импорта — в [индексе шаблонов](../../README.md#import-from-zip).
