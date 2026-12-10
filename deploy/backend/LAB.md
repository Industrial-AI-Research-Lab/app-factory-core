# Lab stand runbook: backend secrets on node20

Changing a backend secret on a lab stand is a GitOps action: edit a GitHub Secret, run
**Actions → Deploy backend secrets → Run workflow** for the target stand. The workflow
(`.github/workflows/deploy-backend-secrets.yml`) renders `backend.<env>.env` from the `lab-<env>`
Environment's Secrets/Variables, backs up and installs it on ESS, and recreates `backend-<env>`.
No more hand-editing `lab-local/secrets/backend.<env>.env` over SSH, and deleting that ESS folder
is survivable: the source of truth is GitHub.

The code-deploy pipeline (`lab-cluster.yml` + the stand's cluster-build agent) is untouched; this
only owns the backend's environment. The environment contract itself, the OpenSandbox keys, and
the stand-side dind socket mount are described in [README.md](README.md).

## Set up each Environment once (lab-dev, lab-staging, lab-prod)

Seed every key from the current on-stand `backend.<env>.env` **before** the first run (the
critical-key guard blocks writing an empty `MONGODB_URI`, `JWT_SECRET_KEY`, `OPENAI_API_KEY`,
`OPENSANDBOX_API_KEY`, or `OPENSANDBOX_IMAGE`).
`deploy/backend/.env.template` is the authoritative key list; `[S]` → Environment **Secret**,
`[V]` → Environment **Variable**. Repository-level Secrets/Variables are inherited by every
Environment, so a value shared by all stands can live once at repo level.

Secrets: `MONGODB_URI`, `BIFROST_VK`, `OPENAI_API_KEY`, `JWT_SECRET_KEY`, `AppFactory_ROOT_PASSWORD`,
`DEPLOY_ADMIN_KEY`, `DEPLOY_AGENT_REGISTRY_PASSWORD`, `AppFactory_SMTP_USER`, `AppFactory_SMTP_PASS`,
`ARCHIVE_S3_ACCESS_KEY`, `ARCHIVE_S3_SECRET_KEY`, `OPENSANDBOX_API_KEY`. The SMTP pair and the S3
key pair already exist as repo-level Secrets (shared with the Hetzner deploy) and are inherited.

Variables: every other key in the template (the groups in the README's
[template keys](README.md#template-keys)). The two migration keys may stay unset: empty renders as the code default
(migrations run at startup; a starting backend waits 300 s for another runner's lock).

`JAEGER_UI_URL` is the public Jaeger UI base URL reachable from users' browsers,
optionally including a path prefix. Leave it empty to hide Run trace links.
Configure it as an Environment Variable alongside enabled `OTEL_ENABLED`;
do not put credentials, query parameters, or the OTLP collector URL in it.
For a local check, use `http://localhost:16686` only when Jaeger UI is exposed
there. The backend never probes Jaeger from a Run read request, so a saved
link does not guarantee spans have arrived or survived Jaeger's retention.

`BIFROST_FALLBACK_MODELS` must name models the **lab** Bifrost (`llm2.AppFactory.example.com`) serves —
it exposes OpenRouter ids (`openrouter/openai/gpt-5.2-chat,openrouter/openai/gpt-5.2-codex`). The
Hetzner value uses bare `openai/...` ids that llm2 does not serve; copying it would make every
fallback fail. Leaving it empty disables fallback: the renderer writes every template key, and
`src/llm/client.py` reads a set-but-empty value as "no fallback", not as unset. To keep a fallback,
set OpenRouter ids that llm2 serves.

Archive/attachment S3 is one shared bucket for every stand (`AppFactory` on Hetzner Object
Storage — Hetzner dev/staging/prod and the three lab stands): `ARCHIVE_S3_BUCKET/ENDPOINT/REGION`
are Variables in each `lab-<env>` Environment, the access/secret key pair is inherited from the
repo-level Secrets. Objects cannot collide across stands: every key is
`<tenant>/<project uuid4>/<run uuid4>/arch_<uuid4>` (`storage/archive_store.py`),
`<tenant>/attachments/<project uuid4>/<uuid4>` or `<tenant>/tenant-artifacts/<uuid4>`
(`storage/file_blob_store.py`). The one operation that crosses stands is tenant deletion, which
removes the whole `<tenant>/` prefix (`api/auth/tenant_routes.py`, root only): it reaches another
stand's blobs only when that stand has a tenant with the same id in a *different* database
(lab-staging/lab-prod share the Hetzner staging/prod databases, so for them it is the same tenant).
`__root__`/`__system__` cannot be deleted. Empty values render as "archive disabled"; the
critical-key guard does not require them.

Repo (or org) Variable, optional: `LAB_DIR` — the lab-local dir on node20. Empty →
`/mnt/ess_storage/DN_1/storage/AppFactory/local_AppFactory/lab-local`.

### Bulk-seed the Environments with `load-secrets-to-github.sh`

Entering ~40 keys per Environment by hand is error-prone, so `load-secrets-to-github.sh` pushes
the values from local `backend.<env>.env` files into the matching `lab-<env>` Environment,
classifying each key `[S]`/`[V]` from `.env.template`. Run it locally where `gh` is authenticated:

```bash
# 1. Copy the source files off the stand's ESS to a scratch dir (they live only there):
scp node20:…/lab-local/secrets/backend.{dev,staging,prod}.env  /tmp/bk/
# 2. Preview — classifies and counts, makes no gh calls:
bash deploy/backend/load-secrets-to-github.sh --source /tmp/bk --dry-run
# 3. Load (all three envs, or name a subset):
bash deploy/backend/load-secrets-to-github.sh --source /tmp/bk
# 4. Shred the local copies (plain delete where shred is absent, e.g. macOS):
shred -u /tmp/bk/backend.*.env 2>/dev/null || rm -f /tmp/bk/backend.*.env
```

Secret values are piped to `gh` over stdin (never in argv, so not visible via `ps`) and are never
printed; the dry run shows only key, class and character count. Absent keys (e.g. `ARCHIVE_S3_*`
outside dev) and empty values are skipped — an empty key renders empty either way. Re-running
overwrites, so it is safe to repeat.

## To change a secret

1. Update the value in the `lab-<env>` Environment (Secret or Variable).
2. Run the workflow for that `target`. Keep `recreate: true` to apply immediately (a brief
   `backend-<env>` restart) or set it false to only write the file and apply on the next deploy.

## One source of truth: env_file, not compose.yaml

`backend-<env>` in the stand's `lab-local/docker/compose.yaml` reads the rendered file through
`env_file`, but compose lets `environment:` win over `env_file`. Any template key hardcoded there
silently shadows the GitHub value on **every** recreate — ours and the agent's — and the stand ends
up with two sources of truth (`OTEL_ENABLED: "false"` did exactly that: GitHub said `true`, the
container ran with `false`).

The rule: **every key in `.env.template` is GitHub-owned and must not appear under
`environment:` for `backend-*`.** The workflow enforces it before touching ESS
(`check-compose-overrides.sh` on `docker compose config --no-env-resolution`) and refuses to run
while an override exists, naming the keys. Wiring that only compose can know stays inline and is
not in the template: `CORS_ALLOW_ORIGINS`, `ENVIRONMENT`, `BUILD_SHA`/`BUILD_VERSION`,
`DOCKER_HOST`, `GIT_USER_*`, `MONGODB_SKIP_CREATE_INDEXES`, `AGENT_MODEL_AUDIT_SKIP`,
`CONFIG_IDENTITY_GUARD_SKIP` (the same split the Helm chart uses:
`envFrom` the `backend-secrets` Secret plus a few inline build/wiring values).

Keys that had to leave the stand's compose (each backend block): `SEED_ENABLED`,
`DEPLOY_AGENT_PROD_ENABLED`, `OTEL_ENABLED`. Their Environment
Variables carry the same values, so removing them changes nothing except that `OTEL_ENABLED`
finally follows GitHub.

## The stand's own tooling and these workflows

The stand (`AppFactory-lab` compose project on node20, owned by lab-local) keeps its own automation.
What it may and may not touch, verified from its scripts:

- **cluster-build agent** (`AppFactory-cluster-build`, `lab-local/cluster-build-api` →
  `local-ci/run.sh` → `lib/deploy.sh`): rebuilds and recreates **only** `backend-<t>`,
  `frontend-<t>`, `proxy-<t>` (plus `mongo-staging`/`mongo-express-staging`/`frontend-staging-new`
  for staging) via `compose.sh up -d --build <named services>` — never a bare `up`, never
  `--remove-orphans`/`down`. It re-reads `env_file` on every recreate, so it applies whatever this
  workflow rendered last. Triggers: every new commit on `main` (staging + prod), every commit on
  `feature/frontend-dev` (staging-new), GitHub Deployments carrying a `workflow_run_id`
  (`lab-cluster.yml`), and its UI at `:8090`. Kill switches (env of the `cluster-build` service,
  `lab-local/secrets/cluster-build.env`, then recreate it): `GITHUB_AUTO_STAGING_MAIN=0`,
  `GITHUB_AUTO_PROD_MAIN=0`, `GITHUB_AUTO_STAGING_NEW=0`, `GITHUB_DEPLOY_POLL=0`.
- **Build recipes live on the stand.** `backend-<t>` builds from `lab-local/docker/Dockerfile.backend`
  and every `frontend-*` from `lab-local/docker/Dockerfile.frontend`, a copy of
  `deploy/AppFactory/frontend.Dockerfile`, all with `context: ${REPO_DIR}`: the recipes copy
  `src/...` relative to the repository root. `src/ui` holds no Dockerfile, so a `frontend-*`
  block with `context: ${REPO_DIR}/src/ui` fails the agent's single build command, and the backend
  of that target is not recreated either.
- **Prod is deployed by hand only**, and it takes both switches: the stand runs with
  `GITHUB_AUTO_PROD_MAIN=0` (otherwise the agent redeploys prod on every `main` commit), and
  `lab-cluster.yml` requests prod only from `workflow_dispatch` (otherwise every `src/**` merge
  does). A redeploy restarts `backend-prod`, which fails runs caught mid tool call. To deploy:
  Actions → Lab cluster → Run workflow → target `prod`, or
  `gh workflow run lab-cluster.yml --ref main -f target=prod`, or the `:8090` UI.
- Because this workflow's job declares `environment: lab-<target>`, GitHub creates an implicit
  Deployment for it; the agent sees it, finds no `workflow_run_id` and marks it `inactive`
  ("Skipped: deployment has no Actions run payload"). No build is triggered; the status is cosmetic.
- **auto-backup** (`AppFactory-lab-auto-backup`): rsync snapshots of the whole `local_AppFactory` tree
  every 2 h to `/nfshome/avkhauhia/AppFactory/local_AppFactory_backup`, read-only mount, no docker
  socket — it cannot touch containers. The rendered `backend.<env>.env` files are part of those
  snapshots. Its log reports `Permission denied` while pruning parts of the 2026-09-01 snapshot and
  writing `.last-backup-utc`; new snapshots are still made (checked on the stand on 2026-10-29).
- **restore** (`lab-local/scripts/restore-local-AppFactory.sh`, manual, interactive): rsyncs a
  snapshot back with `--delete`, i.e. rewinds `lab-local/secrets/*.env` and `compose.yaml` to the
  snapshot; containers are not recreated. After any restore: re-run this workflow for the three
  targets (idempotent). Then check that the stand-side compose edits are still there: the retired
  blocks below still commented out, the A2A WAL volumes and the backend `init: true`
  further down, and the OpenSandbox socket mount in
  [README.md](README.md#the-opensandbox-dind-socket-on-the-lab-stand-side-volume). A snapshot
  older than an edit drops it.
- **Retired from the stand's compose** (deployed from git by `deploy/observability` and
  `deploy/blocksnet`): services `loki`, `promtail`, `grafana`, `blocksnet` and the volume
  declarations `grafana-data`/`loki-data` are commented out in `lab-local/docker/compose.yaml`
  with the mark `[retired 2026-09-01]`. The running containers belong to the `observability` and
  `blocksnet` projects (checked on the stand on 2026-10-29). Keep the blocks commented out: back
  in, a manual full `lab-local/scripts/up.sh` (or `restart.sh`, `deploy.sh`) would recreate
  duplicates — port clash on `10.0.15.21:3000/3100`, a second promtail pushing into our Loki, a
  container-name clash on `AppFactory-lab-blocksnet-mcp`. Even now `AppFactory-lab_grafana-data`, the
  volume our Grafana runs on, carries the labels of the `AppFactory-lab` project, so treat
  `down.sh -v` as able to remove it. `scripts/blocksnet.sh` and the `compose up grafana` at the end
  of `scripts/sync-grafana-dashboards.sh` point at the workflows instead.

## How it reaches ESS from a runner that can't see ESS

The node20 runner has the host Docker socket but not `/mnt/ess_storage`, and its own paths differ
from the host. So the rendered file is streamed via **stdin** into an `alpine` helper that binds
only the host-resolvable `…/secrets` dir; the override guard and the recreate run in a `docker:cli`
helper that binds the lab-local dir at its real path (plus the socket for the recreate) and drive
the existing lab-local compose. No secret value is ever echoed; each write backs up the previous
file as `backend.<env>.env.bak-<ts>`.

## A2A cancellation WAL on the lab: durable since 2026-09-02 (stand-side volume)

`deploy/AppFactory/backend.Dockerfile` sets `A2A_CANCELLATION_WAL_PATH=/var/lib/AppFactory/…` and
`VOLUME ["/var/lib/AppFactory"]`; the Helm chart mounts nothing at that path, so on k8s the WAL lives
in the container's writable layer and does not survive a pod restart. The lab builds its backend from
`lab-local/docker/Dockerfile.backend`, which sets neither, so out of the box the SQLite write-ahead
log fell back to `<cwd>/.AppFactory-data/a2a-cancellation.sqlite3` inside the container filesystem
(`orchestration/orchestrator.py`) and was lost on every recreate, this workflow's
`--force-recreate` and every cluster-build rebuild alike (no crash, only non-durable A2A
cancellation recovery).

Fixed on the stand on 2026-09-02 directly in `lab-local/docker/compose.yaml` (backup
`compose.yaml.bak-20260901T233459Z` next to it): named volumes `backend-wal-{prod,dev,staging}`
mounted at `/var/lib/AppFactory` on each `backend-<env>`, plus `A2A_CANCELLATION_WAL_PATH` in its
`environment:` block. That is container wiring (the value is the mount point), so it lives in the
stand's compose and not in the template; the override guard does not manage the key. It takes
effect at the next recreate of each backend. To confirm:
`docker inspect AppFactory-lab-backend-<env>-1 --format '{{range .Mounts}}{{.Destination}} {{end}}'`
lists `/var/lib/AppFactory`.

## Backend PID 1 on the lab: an init process since 2026-10-05 (stand-side `init: true`)

`deploy/AppFactory/backend.Dockerfile` runs `tini` as PID 1. The lab builds its backend from
`lab-local/docker/Dockerfile.backend`, which has no `ENTRYPOINT` and starts uvicorn directly
(`CMD ["python", "-m", "uvicorn", …]`). So Python is PID 1 there and never reaps orphaned
grandchildren, and they would stay zombies until the next recreate.

Fixed on the stand on 2026-10-05 directly in `lab-local/docker/compose.yaml` (backup
`compose.yaml.bak-20261005T093729Z` next to it): `init: true` on each `backend-<env>`. Docker
then runs its bundled tini (`docker-init`) as PID 1 in front of the unchanged image. It takes
effect at the next recreate of each backend; lab-staging was recreated with it the same day. To
confirm: `docker top AppFactory-lab-backend-<env>-1 -o pid,ppid,comm` lists `docker-init` first,
with `python` as its child.

## First-run validation

The helper steps assume `docker:cli` bundles the compose plugin (it does on current tags) and
that the compose `--env-file`/paths match the stand. Do the **first** run against `dev` with
`recreate: true` and confirm the health step passes before using `prod`. If the override guard
fails, fix `compose.yaml` first — the run stops before writing anything.
