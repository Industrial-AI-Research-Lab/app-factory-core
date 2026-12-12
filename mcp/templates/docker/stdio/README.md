# Docker MCP — STDIO

Образ с tool `hello_world` для AppFactory mode **`stdio`**: `docker run --rm -i <image>` (порт не публикуется).

## Запуск / smoke

```powershell
cd mcp/templates/docker/stdio
pip install -r requirements.txt   # host: smoke импортирует mcp
docker compose build
python scripts/smoke.py
```

Smoke сам делает `docker run --rm -i mcp-hello-world-stdio:local` и проверяет list_tools + call.

Локально без Docker (для отладки):

```powershell
pip install -r requirements.txt
$env:PYTHONPATH = "src"
python -m hello_world_mcp --transport stdio
```

## Регистрация в AppFactory

1. MCP Tools → Add & Configure → **Docker**.
2. Connection Type: **STDIO**.
3. Docker Image: собранный тег (например `mcp-hello-world-stdio:local` или тег из registry), доступный Docker API-хоста.
4. Discover Tools → Import Selected `hello_world`.

Cursor / mcp.json (локальная команда, не image):

```json
{
  "mcpServers": {
    "hello-world-stdio": {
      "command": "python",
      "args": ["-m", "hello_world_mcp", "--transport", "stdio"],
      "env": { "PYTHONPATH": "src" }
    }
  }
}
```
