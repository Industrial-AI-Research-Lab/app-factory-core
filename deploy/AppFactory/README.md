# AppFactory container stack

This Compose project runs one AppFactory instance: gateway, frontend, backend,
MongoDB, MinIO, Loki, Promtail, Prometheus, and Grafana. Run every command from the
repository root.

## Minimal environment

Copy the tracked example and choose one LLM connection:

```powershell
Copy-Item deploy/AppFactory/.env.example deploy/AppFactory/.env
```

For direct OpenAI access, set `OPENAI_API_KEY` and set `USE_BIFROST=false`.
For Bifrost, keep `USE_BIFROST=true` and set `BIFROST_URL` and `BIFROST_VK`.
Paid web search is optional: set `TAVILY_API_KEY` in the same `.env`; the
backend reads it through `env_file` (see `deploy/backend/README.md` for the
full `WEB_SEARCH_*` / `TAVILY_*` group). Without it the `tavily_search` tool
answers `SEARCH_PROVIDER_UNCONFIGURED`.
Set `AppFactory_ROOT_EMAIL` and `AppFactory_ROOT_PASSWORD`: the stack starts with an
empty database, and the first start creates that account as the only login.
Set `JWT_SECRET_KEY` to a random value (for example `openssl rand -hex 32`):
it signs every session token, and the backend otherwise falls back to a key
committed in this repository.
The remaining values have defaults suitable for a single workstation. Replace
`MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`, `GRAFANA_ADMIN_USER`, and
`GRAFANA_ADMIN_PASSWORD` before exposing their ports outside loopback. MongoDB
runs without authentication, so keep `MONGODB_BIND` on loopback unless you
enable authentication in the `mongo` service and put the credentials into its
`MONGODB_URI`.

## Full environment reference

Backend runtime settings are documented in
[`../backend/.env.template`](../backend/.env.template). The Compose file also
interpolates these container and host settings:

| Variable | Default | Purpose |
| --- | --- | --- |
| `API_PORT` | `8000` | Backend port published on the host. |
| `FRONTEND_PORT` | `5173` | Gateway port and browser origin. |
| `MONGODB_BIND` | `127.0.0.1` | Host address for the MongoDB port; the database has no authentication. |
| `MONGODB_PORT` | `27017` | MongoDB port published on the host. |
| `MONGODB_DATABASE` | `synaps` | Database created and used by the backend. |
| `SANDBOX_ENABLED` | `false` | Runs agent code in OpenSandbox sandboxes. Needs `OPENSANDBOX_URL`, `OPENSANDBOX_DOCKER_HOST` and `OPENSANDBOX_API_KEY` for a server from `deploy/opensandbox`; without them leave it `false`. |
| `MINIO_ROOT_USER` | `minioadmin` | MinIO administrator name; treat as a secret outside an isolated workstation. |
| `MINIO_ROOT_PASSWORD` | `minioadmin` | MinIO administrator password; secret. |
| `MINIO_BIND` | `127.0.0.1` | Host address for MinIO ports. |
| `MINIO_PORT` | `9000` | MinIO API port. |
| `MINIO_CONSOLE_PORT` | `9001` | MinIO console port. |
| `MINIO_VERSION` | pinned release | MinIO image tag. |
| `MINIO_MC_VERSION` | pinned release | MinIO client image tag used to create buckets. |
| `ARCHIVE_S3_REGION` | `us-east-1` | Region supplied to the backend S3 client. |
| `ARCHIVE_S3_BUCKET` | `AppFactory-archives` | Tool-result archive bucket created at startup. |
| `FILE_S3_BUCKET` | `AppFactory-files` | Attachment bucket created at startup. |
| `LOKI_BIND` | `127.0.0.1` | Host address for Loki. |
| `LOKI_PORT` | `3100` | Loki port. |
| `LOKI_VERSION` | `2.9.8` | Loki and Promtail-compatible image line. |
| `PROMTAIL_VERSION` | `2.9.8` | Promtail image tag. |
| `GRAFANA_ADMIN_USER` | `admin` | Grafana administrator name. |
| `GRAFANA_ADMIN_PASSWORD` | `admin` | Grafana administrator password; secret. |
| `GRAFANA_BIND` | `127.0.0.1` | Host address for Grafana. |
| `GRAFANA_PORT` | `3000` | Grafana port and default root URL. |
| `GRAFANA_VERSION` | `11.2.0` | Grafana image tag. |
| `PROMETHEUS_BIND` | `127.0.0.1` | Host address for Prometheus. |
| `PROMETHEUS_PORT` | `9090` | Prometheus port. |
| `PROMETHEUS_VERSION` | `v2.55.1` | Prometheus image tag. |
| `PROMETHEUS_RETENTION` | `15d` | How long Prometheus keeps the gateway counters. |
| `LLM_GATEWAY_METRICS_TARGET` | `host.docker.internal:8080` | `host:port` of the LLM gateway (Bifrost) as seen from the Prometheus container. Use the service name when the gateway runs in the same Docker network. |
| `LLM_GATEWAY_METRICS_PATH` | `/metrics` | Metrics path of the gateway. |
| `LLM_GATEWAY_SCRAPE_INTERVAL` | `15s` | How often Prometheus reads the gateway counters. |
| `NGINX_VERSION` | `1.27-alpine` | Gateway image tag. |

The backend also receives `API_HOST=0.0.0.0`, `API_PORT=8000`,
`CORS_ALLOW_ORIGINS`, and `DOCKER_HOST` directly from Compose because those
values describe container wiring.

### Backend keys owned by Compose

The Compose file sets these `../backend/.env.template` keys under
`environment:`, which wins over `env_file`. A value in `deploy/AppFactory/.env`
applies only where the Compose value interpolates it; the others need a Compose
override file. `../backend/check-compose-overrides.sh` guards the lab stand's
compose, not this stack.

| Variable | Compose value | Why Compose owns it |
| --- | --- | --- |
| `MONGODB_URI` | `mongodb://mongo:27017` | The stack's own MongoDB service. |
| `MONGODB_DATABASE` | `.env` value, default `synaps` | Interpolated; pinned only to supply the default. |
| `MONGODB_ENABLE_TRANSACTIONS` | `false` | The single `mongo:7` container has no replica set, which transactions require. |
| `SEED_ENABLED` | `true` | The stack owns an empty database; without seeding the backend finds no agents and exits. |
| `SANDBOX_ENABLED` | `.env` value, default `false` | Interpolated; pinned only to supply the default, as this stack runs no OpenSandbox server. |
| `REPOSITORIES_ROOT` | `/work/repositories` | Mount point of the `container-repositories` volume; nothing uses it. |
| `ARCHIVE_S3_ENDPOINT` | `http://minio:9000` | The stack's own MinIO service. |
| `ARCHIVE_S3_REGION` | `.env` value, default `us-east-1` | Interpolated; pinned only to supply the default. |
| `ARCHIVE_S3_BUCKET` | `.env` value, default `AppFactory-archives` | Interpolated; `minio-init` creates the same bucket. |
| `ARCHIVE_S3_ACCESS_KEY` | `MINIO_ROOT_USER` | The MinIO root credentials are the backend's S3 credentials. |
| `ARCHIVE_S3_SECRET_KEY` | `MINIO_ROOT_PASSWORD` | Same. |
| `ARCHIVE_S3_ADDRESSING_STYLE` | `path` | MinIO serves buckets by path, not by virtual host. |
| `FILE_S3_BUCKET` | `.env` value, default `AppFactory-files` | Interpolated; `minio-init` creates the same bucket. |

### Known limitations

The backend signs presigned S3 links for `http://minio:9000`, the only endpoint
it has, and the signature covers that host, so the link cannot be rewritten
afterwards. Only containers on this Compose network resolve `minio`: the
browser's Download buttons for archives, attachments, and tenant artifacts fail,
and so does `archive_fetch`, which runs in a sandbox the host Docker socket
starts outside this network. Downloads the API streams itself (`?raw=1`) work.

## Validate the configuration

The stack needs Docker Compose 2.23.1 or later: the gateway's nginx config is
inlined with `configs.gateway-nginx.content`, and older versions reject the
file with `Additional property content is not allowed`.

```powershell
docker compose --env-file deploy/AppFactory/.env -f deploy/AppFactory/docker-compose.yml config --quiet
```

Validation renders paths and variables without starting or pulling containers.

## Start

```powershell
docker compose --env-file deploy/AppFactory/.env -f deploy/AppFactory/docker-compose.yml up -d --build
```

Default endpoints are the application at `http://localhost:5173`, API at
`http://localhost:8000`, MinIO at `http://localhost:9000`, its console at
`http://localhost:9001`, Grafana at `http://localhost:3000`, and Prometheus at
`http://localhost:9090`.

## LLM model monitoring

Prometheus reads the counters the LLM gateway (Bifrost) publishes at
`LLM_GATEWAY_METRICS_TARGET` and Grafana shows them on the provisioned
dashboard **AppFactory — Модели LLM** (`/d/AppFactory-llm-models`). For every model
and provider the table gives four figures over the selected time range:

| Column | Definition |
| --- | --- |
| Обращения | Requests the gateway forwarded to the model. |
| Среднее время ответа, с | Total upstream time of those requests divided by their number. |
| Занятость, % | Total upstream time divided by the length of the range. 100 % means one request in service on average; parallel requests give more than 100 %. |
| Доля успешных, % | Requests without a gateway or provider error divided by all requests. |

The table subtracts the counter values at the start of the range from the
values at its end, so it matches the gateway request log exactly. Choose a
range after the last gateway restart: the counters start from zero again.
The `Ключ организации` variable limits the dashboard to the virtual keys of
one tenant. Model-list requests are not counted. The dashboard and the
Prometheus datasource live in [grafana/](grafana/).

## Status and logs

```powershell
docker compose --env-file deploy/AppFactory/.env -f deploy/AppFactory/docker-compose.yml ps
docker compose --env-file deploy/AppFactory/.env -f deploy/AppFactory/docker-compose.yml logs -f backend
```

The backend image includes the Docker CLI. The host Docker socket is mounted so
the deploy helpers build and run images on the host rather than in the backend
container itself. This stack has no OpenSandbox server: start one from
`deploy/opensandbox` and set `SANDBOX_ENABLED=true` to run agent code.
A `.env` carried over from an older checkout that still sets the previous
switch is not read: the sandbox stays off until it sets `SANDBOX_ENABLED`.

## Stop

```powershell
docker compose --env-file deploy/AppFactory/.env -f deploy/AppFactory/docker-compose.yml down
```

Named volumes are retained. Add `--volumes` only when the MongoDB, MinIO,
Grafana, Loki, Prometheus, repository, and backend state are intentionally disposable.
