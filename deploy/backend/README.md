# Backend runtime environment

`deploy/backend/.env.template` is the authoritative list of backend runtime
variables that the deploy workflows render from GitHub configuration. It is not
every variable the backend reads: the complete list with defaults is
[handbook/reference/environment-variables.md](../../handbook/reference/environment-variables.md).
The template contains no real values. The rendering script copies values from
like-named process variables into a private env file and writes unset values as
empty strings.

An empty value is not the same as an unset one. Code that reads
`os.getenv(KEY, default)` gets the empty string, not the default: an empty
`MONGODB_DATABASE` gives the backend an empty database name instead of its
default. Set such keys explicitly; the core Compose stack uses `synaps`
(`deploy/AppFactory/docker-compose.yml`).

Container wiring stays outside this schema. `API_HOST`, `API_PORT`,
`CORS_ALLOW_ORIGINS`, `DOCKER_HOST`, build metadata, and mounted paths belong
to the Compose or Kubernetes definition that knows those values.

Operating the lab stands with this contract (GitHub Environments per stand,
the stand's own automation, what to redo after a restore) is covered in
[LAB.md](LAB.md).

## Minimal environment

A usable shared backend needs these non-empty secrets:

| Variable | Purpose |
| --- | --- |
| `MONGODB_URI` | MongoDB connection string including required credentials and transport options. |
| `JWT_SECRET_KEY` | Signs access and refresh tokens. |
| `OPENAI_API_KEY` | Direct OpenAI credential or fallback when the selected LLM path needs it. |

When `USE_BIFROST=true`, also provide `BIFROST_URL` and the secret `BIFROST_VK`.
Root-user bootstrap needs `AppFactory_ROOT_EMAIL` and the secret
`AppFactory_ROOT_PASSWORD`. SMTP, deployment-agent registry, and object-storage
values are required only when those features are enabled.

The deployment workflow also refuses to render an empty `OPENSANDBOX_API_KEY`,
`OPENSANDBOX_IMAGE` or `SANDBOX_ENABLED`. An empty `SANDBOX_ENABLED` would switch
the sandbox off, so it must say `true` or `false`.

## Template keys

The template groups its keys by responsibility:

| Group | Variables |
| --- | --- |
| MongoDB and migrations | `MONGODB_URI`, `MONGODB_DATABASE`, `MONGODB_ENABLE_TRANSACTIONS`, `RUN_MIGRATIONS_ON_START`, `MIGRATIONS_LOCK_WAIT_SECONDS` |
| LLM gateway | `USE_BIFROST`, `BIFROST_URL`, `BIFROST_VK`, `BIFROST_FALLBACK_MODELS`, `TENANT_LLM_ALLOWED_PRIVATE_NETWORKS`, `OPENAI_API_KEY`, `MAX_PRICE_PER_MILLION` |
| Web search | `WEB_SEARCH_PROVIDER`, `TAVILY_API_KEY`, `TAVILY_BASE_URL`, `TAVILY_USD_PER_CREDIT`, `WEB_SEARCH_QUERY_TIMEOUT_SECONDS`, `WEB_SEARCH_BATCH_BUDGET_SECONDS`, `WEB_EXTRACT_BATCH_BUDGET_SECONDS`, `WEB_SEARCH_REQUEST_TIMEOUT_SECONDS` |
| Agent image generation | `IMAGE_GEN_MODEL`, `IMAGE_GEN_PROVIDER`, `IMAGE_GEN_PRICE_USD` |
| Authentication | `JWT_SECRET_KEY`, `AppFactory_ROOT_EMAIL`, `AppFactory_ROOT_PASSWORD`, `DEPLOY_ADMIN_KEY`, `ACCOUNT_PREFERENCES_WRITE_ENABLED` |
| Email | `AppFactory_SMTP_HOST`, `AppFactory_SMTP_PORT`, `AppFactory_SMTP_TLS`, `AppFactory_SMTP_USER`, `AppFactory_SMTP_PASS` |
| Deployment agent | `DEPLOY_AGENT_LOCAL_ENABLED`, `DEPLOY_AGENT_PROD_ENABLED`, `DEPLOY_AGENT_APPS_DOMAIN`, `DEPLOY_AGENT_REGISTRY_HOST`, `DEPLOY_AGENT_REGISTRY_USERNAME`, `DEPLOY_AGENT_REGISTRY_PASSWORD` |
| Object storage | `ARCHIVE_S3_ENDPOINT`, `ARCHIVE_S3_PUBLIC_ENDPOINT`, `ARCHIVE_S3_REGION`, `ARCHIVE_S3_BUCKET`, `ARCHIVE_S3_ACCESS_KEY`, `ARCHIVE_S3_SECRET_KEY`, `ARCHIVE_S3_ADDRESSING_STYLE`, `FILE_S3_BUCKET` |
| Upload and attachment limits | `FILE_UPLOAD_MAX_FILES`, `FILE_UPLOAD_MAX_BYTES`, `FILE_DOWNLOAD_URL_TTL_SECONDS`, `ATTACHMENT_INLINE_TEXT_MAX_BYTES`, `ATTACHMENT_INLINE_TEXT_TOTAL_MAX_BYTES` |
| Archive limits | `ARCHIVE_SPILL_THRESHOLD_BYTES`, `ARCHIVE_QUERY_TIMEOUT_SECONDS`, `ARCHIVE_QUERY_MAX_SCAN_BYTES`, `ARCHIVE_FETCH_TIMEOUT_SECONDS`, `ARCHIVE_DOWNLOAD_URL_TTL_SECONDS` |
| Sandbox switch | `SANDBOX_ENABLED` |
| Unused | `REPOSITORIES_ROOT`, kept in the stands' env files; nothing uses it |
| Workflow generation | `WORKFLOW_GENERATOR_DEFAULT` |
| Sandbox provider | `SANDBOX_PROVIDER`, `OPENSANDBOX_URL`, `OPENSANDBOX_DOCKER_HOST`, `OPENSANDBOX_API_KEY`, `OPENSANDBOX_IMAGE`, `OPENSANDBOX_SCOPE`, `OPENSANDBOX_CPU`, `OPENSANDBOX_MEMORY` |
| External MCP | `MCP_OUTPUT_SCHEMA_CHECK_TIMEOUT_SECONDS`, `MCP_OUTPUT_SCHEMA_CHECK_MAX_BYTES` |
| Telemetry | `OTEL_ENABLED`, `OTEL_ENDPOINT`, `OTEL_SERVICE_NAME`, `OTEL_TOOL_RESULT_PREVIEW_LIMIT`, `JAEGER_UI_URL` |
| General | `DEBUG`, `SEED_ENABLED`, `WEB_HOST` |

`[S]` in the template marks secrets. `[V]` marks non-secret configuration.

The builtin `generate_image` tool document comes from seeding (`SEED_ENABLED=true`)
or from migration 10 at backend startup (`RUN_MIGRATIONS_ON_START=true`). Where both
are off, as on the Lab stands, run `python -m config.migrate upgrade` once in a
backend that uses the stand's database before granting the tool. Adding its name to
an agent's `allowed_tools` alone does not create the schema.

Set `WEB_HOST` to the full public frontend URL for password-reset mail. Set `CORS_ALLOW_ORIGINS`
or `WEB_URL` explicitly so CORS uses a complete origin. See [password reset](../../handbook/concepts/password-reset.md#база-ссылки-в-письме).

Account preference writes require `ACCOUNT_PREFERENCES_WRITE_ENABLED=true`.
Unset, empty, whitespace-only, and `false` values disable writes.

Lab and Hetzner share MongoDB for each of the staging and production pairs.
Before opting in for a pair, verify that every running backend and rollback
image that can write to its `users` collection preserves preferences during
login, account administration, password resets, and tenant deletion recovery.
An older backend can overwrite saved preferences even after preference writes
are disabled. After these checks, set the flag to `true` in the corresponding
GitHub Environments and apply each backend's environment configuration.

The account menu offers Warm when `GET /api/auth/me` advertises
`preferences_warm_theme_supported: true`. Reload a tab that loaded its profile
before the backend gained Warm support. Device-only appearance choices can use Warm.
Clients that understand Warm send `supports_warm_theme=true` on profile preference
PATCH requests. A language-only PATCH without that opt-in returns `system` for a
saved `warm` theme so older tabs can confirm the language change. The saved theme
is still Warm and a direct Warm write returns `warm`. After a backend rollback to
a version without Warm support, that backend displays a saved Warm as System until
support is restored.

Empty archive credentials disable object storage. With an empty `TAVILY_API_KEY`
the `tavily_search` tool answers `SEARCH_PROVIDER_UNCONFIGURED` instead of calling the provider. Empty numeric limits use the
defaults recorded next to each key.

`AppFactory_SMTP_FROM`, the sender address of password-reset mail when the tenant
has no SMTP settings of its own, is read by the backend (`EmailService` in
`src/api/auth/email_service.py`; unset falls back to `AppFactory_SMTP_USER`) but
is not in the template, so the workflows never render it.

Set `DEPLOY_AGENT_REGISTRY_HOST` to the exact Docker registry hostname and port
when supplying platform registry credentials. Authenticated MCP stdio pulls,
private `FROM` images in deployment Dockerfiles, and deployment pushes use the
backend's Python registry client (`src/utils/docker_registry*.py`), which sends
credentials only to that exact registry origin (one scheme, host and port for the
whole transfer) and keeps redirects on it. Verified HTTPS is always tried first.
After downloading the private sources, the backend gives Docker local image tags
for the build. The same Python client moves image layers for pulls and pushes.
See [Platform registry credentials and the Docker config](#platform-registry-credentials-and-the-docker-config)
for the Docker subprocess configuration.

No extra binary is needed in the backend image or on a native backend's `PATH`.

For an HTTPS registry that uses a private CA, make the public PEM `.crt` files
from Docker's registry trust configuration available under
`/etc/docker/certs.d/<DEPLOY_AGENT_REGISTRY_HOST>/` inside the backend. The helper
uses these certificates alongside the system roots for that registry. If the
backend and daemon have separate filesystems, mount just the public CA files
read-only. For example, with `DEPLOY_AGENT_REGISTRY_HOST=registry.example.test:5443`,
mount the CA at `/etc/docker/certs.d/registry.example.test:5443/ca.crt` in the backend.

Plaintext HTTP is used only for registries the Docker daemon itself treats as insecure,
read from one `docker info` call per transfer: an exact `IndexConfigs` entry for the
configured host (`Secure` must be `false`; an entry always overrides CIDRs) or a matching
`InsecureRegistryCIDRs` range. The backend then falls back only when the unauthenticated,
unredirected HTTPS `GET /v2/` fails with an HTTP-versus-TLS mismatch (or, for a loopback
host without a port, connection refused) and an unauthenticated, unredirected plaintext
`GET /v2/` answers 200 or 401. Certificate errors, timeouts, other transport errors and
redirects never cause a downgrade, and a later HTTPS failure does not switch schemes.
`localhost` and hostnames without a port must resolve to loopback; a hostname that matched
by CIDR is connected by a resolved qualifying IP for every plaintext request, including
the probe, redirects and token exchange, while `Host` stays the configured `host:port`.
Without a port, plaintext uses port 80. Probes and name lookups are bounded to 5 seconds.

`ARCHIVE_S3_PUBLIC_ENDPOINT` is used by tools that return presigned URLs. It must
be reachable by clients using those URLs, including external MCP servers. Leave
it empty to sign for `ARCHIVE_S3_ENDPOINT`. Sandbox fetch tools, workspace
hydration and `attachment_upload_from_sandbox` transfer files through the backend
and the OpenSandbox file API. Browser download links and deploy-build hydration
use `ARCHIVE_S3_ENDPOINT`.

### Platform registry credentials and the Docker config

Docker reads its own config file from `DOCKER_CONFIG`, which defaults to
`~/.docker`. When `backend.dind.registrySecretName` is set, the Helm init container
copies the registry secret into `/root/.docker/config.json`. The classic builder
receives the Docker CLI's registry credentials with each build request. BuildKit
can request credentials from the CLI during the build.

For Python-managed registry operations and native deployment builds with a
configured platform hostname, username and password, the backend uses a
temporary Docker config. The copy omits the platform registry's `auths` and
`credHelpers` entries by exact host and port. It keeps other registry entries,
registry-specific helpers, Docker contexts and plugins such as buildx. The
source `config.json` stays intact. The build or transfer fails if the copy cannot
be written.

The copy omits the global `credsStore` because that helper can return the platform
login. Other logins used by these operations must be in `auths` or a per-registry
`credHelpers` entry. Deployment builds without the platform credentials and other
Docker operations continue to use Docker's own config.

Registry transfers need free space in the backend's temporary directory
(`TMPDIR`, normally `/tmp`). Pull keeps downloaded blobs alongside the archive
passed to `docker load`. Push keeps the `docker save` archive alongside the layers
it compresses at gzip level 6, then removes the archive before uploading. The
peak footprint depends on the image and layer sizes.

## OpenSandbox

| Key | Source | Value |
| --- | --- | --- |
| `SANDBOX_ENABLED` | Variable | `true` runs sandboxes; empty or anything else turns them off. Set it explicitly: an unset variable renders empty |
| `SANDBOX_PROVIDER` | Variable | `opensandbox`, the only provider; any other value stops the backend at start |
| `OPENSANDBOX_URL` | Variable | Defaults to `http://AppFactory-opensandbox:8090` |
| `OPENSANDBOX_DOCKER_HOST` | Variable | Defaults to `unix:///var/run/opensandbox/docker.sock`, the server's dind [mounted into the backend](#the-opensandbox-dind-socket-on-the-lab-stand-side-volume) |
| `OPENSANDBOX_API_KEY` | Secret | Same nonempty value as the shared lab server |
| `OPENSANDBOX_IMAGE` | Variable | Sandbox image built by CI, tagged `sha-<full commit SHA>` |
| `OPENSANDBOX_SCOPE` | Workflow | `lab-dev`, `lab-staging`, or `lab-prod`, derived from the target |
| `OPENSANDBOX_CPU` | Variable | Defaults to `1` |
| `OPENSANDBOX_MEMORY` | Variable | Defaults to `2Gi` |

Set the shared key and immutable image before running the secrets workflow.
Deploy the [shared server](../opensandbox/README.md) once for all three stands;
each stand mounts the
[server's dind socket](#the-opensandbox-dind-socket-on-the-lab-stand-side-volume).
`DOCKER_HOST` remains lab-local compose wiring for deployment and external MCP containers.

## Render an env file

```bash
export MONGODB_URI='mongodb://user:password@mongo:27017/synaps'
export JWT_SECRET_KEY='replace-with-a-random-secret'
export OPENAI_API_KEY='replace-with-a-provider-key'
bash deploy/backend/render-backend-env.sh \
  deploy/backend/.env.template \
  /tmp/backend.env
```

The result has mode `600`. Remove it after use if it contains secrets.

## Check Compose ownership

Compose `environment:` values override `env_file`, which would create two
owners for one setting. Before applying a rendered file, pipe the resolved
Compose JSON to the guard:

```bash
docker compose -f /path/to/docker-compose.yml \
  config --no-env-resolution --format json |
bash deploy/backend/check-compose-overrides.sh \
  deploy/backend/.env.template backend
```

The command exits non-zero and names any template key also present in the
service's inline environment. Wiring-only keys are allowed because they do not
appear in the template.

## Load values into GitHub configuration

Preview classification without sending values:

```bash
bash deploy/backend/load-secrets-to-github.sh --source /path/to/env-files --dry-run
```

Run the same command without `--dry-run` only from a protected machine with an
authenticated `gh` session. Secret values travel over standard input and are
not printed. The deployment workflow renders the template, checks the critical
keys, runs the Compose ownership guard, installs the file, and optionally
recreates the backend.

## Backend PID 1

`deploy/AppFactory/backend.Dockerfile` runs `tini` as PID 1 to reap the grandchildren
the backend's processes orphan. A stand that builds its own backend image without an
`ENTRYPOINT` needs `init: true` in Compose, or they stay zombies until the next
recreate.

## The OpenSandbox dind socket on the lab (stand-side volume)

The backend asks the Docker daemon that holds the sandboxes
what the server does not report: before every sandbox call, whether the sandbox's egress sidecar
still runs, and when a sandbox has stopped or lost its sidecar, its content, to move it into a new
sandbox (one that still runs is stopped first). On node20 that daemon is the dedicated dind of
[`deploy/opensandbox`](../opensandbox/README.md), reachable only through its Unix socket in the
volume `AppFactory-opensandbox_docker-socket`. The backend's `DOCKER_HOST` is the host's Docker, a
different daemon.

Each `backend-<env>` in `lab-local/docker/compose.yaml` mounts that volume where
`OPENSANDBOX_DOCKER_HOST` points:

```yaml
services:
  backend-staging:
    volumes:
      - opensandbox-docker-socket:/var/run/opensandbox:ro
volumes:
  opensandbox-docker-socket:
    external: true
    name: AppFactory-opensandbox_docker-socket
```

It is container wiring, so it lives in the stand's compose, not in the template. The mount adds
no access the backend lacks, since it already drives the host's Docker, and read-only still lets
it connect to the socket. Add it, then run this workflow for the stand, before the stand runs a
backend with this code on OpenSandbox: without the key that backend does not start, and without
the mount every sandbox call of the stand is refused. To confirm:
`docker exec AppFactory-lab-backend-<env>-1 ls -l /var/run/opensandbox/docker.sock`.

## Regression checks

```bash
bash tests/deploy/test_backend_secrets.sh
```
