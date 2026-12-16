# Full-stack Compose deployment

This directory contains the single-node, production-shaped Compose stack. It is
the supported variation of the community quick start at the repository root and
starts every server-side service plus its dependencies.

## Topology

| Service | Image | Role / mode | Internal address | Purpose |
| --- | --- | --- | --- | --- |
| `postgres` | `postgres:15-alpine` | - | `postgres:5432` | Backend and orchestration databases |
| `redis` | `redis:8-alpine` | - | `redis:6379` | Cache, Channels layer, Celery broker, event buffer |
| `consul` | `hashicorp/consul:1.22` | - | `consul:8500` | Service discovery for digital workers |
| `backend` | application image | `ROLE=web` | `backend:8000` | Django API, WebSocket, SSE |
| `backend-celery` | application image | `ROLE=celery` | - | Celery worker and beat scheduler |
| `orchestration-service` | application image | `ROLE=orchestration`, `RUN_MODE=full` | `orchestration-service:8000` | Full orchestration service |
| `orchestration-service-read-only` | application image | `ROLE=orchestration`, `RUN_MODE=session-read-only` | `orchestration-service-read-only:8000` | Session read API |
| `token-usage-daily` | application image | `ROLE=orchestration` | - | Refreshes the previous day's token usage at 00:05 Asia/Shanghai |
| `nginx` | application image | `ROLE=nginx` | `nginx:80`, `nginx:8000` | Static frontend, reverse proxy, orchestration gateway |

Only nginx publishes a host port (`80` by default). PostgreSQL, Redis, Consul,
and every application service stay on private Compose networks. Orchestration
ports are never published.

The three Docker Hub images are prefixed with `DOCKERHUB_MIRROR`
(default `docker.io`), so they can be pulled through a Docker Hub mirror; see
[Docker Hub mirror](#docker-hub-mirror).

## Application image

The stack runs one unified image,
`${QA_AGENT_IMAGE:-qa-agent}:${QA_AGENT_VERSION:-latest}`. It contains:

- the Django backend (`/app/backend`);
- the orchestration service (`/app/orchestration_service/src`);
- the compiled Angular SPA (`/usr/share/nginx/html`);
- one shared Python virtualenv (`/opt/venv`);
- nginx and the baked-in gateway configuration (`/etc/nginx/nginx.conf`).

`ROLE` selects which component starts in a container. The image is built from
[`Dockerfile`](Dockerfile) with the repository root as the build context, so the
frontend is compiled inside the build and only its `dist/` output reaches the
runtime image. Node.js, npm, and the frontend sources are not part of the final
image. Backend and orchestration share `/opt/venv`. The orchestration `uv.lock`
supplies the tested transitive versions, and
[`python-overrides.txt`](python-overrides.txt) resolves every direct version
difference in favor of the newer version. That includes the three conflicting
pins (`openai`, `redis`, `python-dotenv`) and six packages where the lockfile is
newer than the backend pin (`kubernetes`, `opensandbox`, `requests`, `uvicorn`,
`cryptography`, `urllib3`).

### Build the image

POSIX shell:

```sh
sh deploy/docker/build.sh
```

PowerShell:

```powershell
.\deploy\docker\build.ps1
```

The equivalent raw command, from the repository root:

```sh
docker build --file deploy/docker/Dockerfile --tag qa-agent:local .
```

Both build wrappers refuse to build on the `internal` branch and exit before
invoking Docker. They also fail if the Git branch cannot be determined.

Tag the image with the version the stack will use. Compose reads
`QA_AGENT_IMAGE` (default `qa-agent`) and `QA_AGENT_VERSION` (default `latest`),
so a release build should use the same values for the build and the stack:

```sh
QA_AGENT_VERSION=0.1.0 sh deploy/docker/build.sh
QA_AGENT_VERSION=0.1.0 docker compose -f deploy/docker/compose.yaml up -d
```

`REGISTRY` selects the registry the image is tagged for: the wrappers tag
`<REGISTRY>/<IMAGE>:<QA_AGENT_VERSION>`, and `REGISTRY` defaults to `docker.io`. The
default build therefore produces `docker.io/qa-agent:latest`, the fully qualified
form of `qa-agent:latest`. For a registry-hosted image, set `REGISTRY` on the build
and `QA_AGENT_IMAGE` on the stack:

```sh
QA_AGENT_VERSION=0.1.0 REGISTRY=registry.example.com sh deploy/docker/build.sh
QA_AGENT_VERSION=0.1.0 QA_AGENT_IMAGE=registry.example.com/qa-agent \
    docker compose -f deploy/docker/compose.yaml up -d
```

Build requirements:

- Docker Engine with BuildKit. The Dockerfile uses cache mounts
  (`RUN --mount=type=cache`); the classic builder cannot run it.
- Network access from the builder to the npm registry configured in
  `frontend/.npmrc` and to PyPI for the backend and orchestration dependencies.
- Enough memory for the Angular production build (`NODE_MAX_OLD_SPACE_SIZE`
  defaults to 16384 MiB). Lower it on memory-constrained builders.

Build variables, shared by `build.sh` and `build.ps1`:

| Variable | Docker build arg | Default | Purpose |
| --- | --- | --- | --- |
| `REGISTRY` | - | `docker.io` | Registry the image is tagged for; a registry host, optionally with a namespace path, without a scheme or a trailing slash |
| `IMAGE` | - | `qa-agent` | Build-time image repository, relative to `REGISTRY` unless it already names one; set `QA_AGENT_IMAGE` to the same value for Compose |
| `QA_AGENT_VERSION` | `VERSION` | `latest` | Image tag and recorded version |
| `PLATFORM` | - | builder default | Target platform, for example `linux/amd64` |
| `NO_CACHE` | - | unset | `1` adds `--no-cache` |
| `FRONTEND_BUILD_CONFIGURATION` | same name | `production` | Angular configuration (`production` or `test`) |
| `NODE_MAX_OLD_SPACE_SIZE` | same name | `16384` | Node heap in MiB for the Angular build |

The Dockerfile copies the dependency manifests before the sources, so dependency
layers stay cached when only application code changes. Frontend `node_modules`,
the Angular cache, and host `dist/` output are excluded from the build context by
the repository-root [`.dockerignore`](../../.dockerignore).

### Build in CI

The scripts are plain `docker build` wrappers, so a pipeline only needs a Docker
daemon with BuildKit and network access to the dependency sources. Tag the image
with the release version and push it from the pipeline:

```sh
QA_AGENT_VERSION=0.1.0 REGISTRY=registry.example.com sh deploy/docker/build.sh
docker push registry.example.com/qa-agent:0.1.0
```

`registry.example.com` is a placeholder. `REGISTRY` accepts any registry host,
optionally followed by a namespace path such as `registry.example.com/team`. `IMAGE`
may also be given as a full registry-qualified repository
(`IMAGE=registry.example.com/qa-agent`), which takes precedence over `REGISTRY`. The
build only tags the image locally; it pulls the public base images but never pushes,
so the pipeline pushes the tag separately.

## Docker Hub mirror

PostgreSQL, Redis, and Consul are pinned to Docker Hub. Their repository prefix is
configurable, so the stack can pull them through a Docker Hub mirror or a
pull-through registry: `DOCKERHUB_MIRROR` defaults to `docker.io` and is
prepended to every third-party reference.

| Service | Default reference | With `DOCKERHUB_MIRROR=mirror.example.com` |
| --- | --- | --- |
| `postgres` | `docker.io/library/postgres:15-alpine` | `mirror.example.com/library/postgres:15-alpine` |
| `redis` | `docker.io/library/redis:8-alpine` | `mirror.example.com/library/redis:8-alpine` |
| `consul` | `docker.io/hashicorp/consul:1.22` | `mirror.example.com/hashicorp/consul:1.22` |

The value is a repository prefix, not only a registry host, because the template
appends the upstream path: `/library/<image>` for Docker Hub official images and
`/<owner>/<image>` for the rest. Give it without a scheme or a trailing slash.
Choose the form that matches how the mirror serves Docker Hub repositories.

| Mirror endpoint | Value |
| --- | --- |
| Pull-through mirror serving `/library/postgres` paths | `mirror.example.com` |
| Mirror keeping the upstream host in the path (`/docker.io/library/postgres`) | `mirror.example.com/docker.io` |
| Registry with a Docker Hub proxy repository (`/docker-hub/library/postgres`) | `registry.example.com/docker-hub` |

`mirror.example.com` and `registry.example.com` are placeholders. Pull the images
before starting the stack, so a wrong prefix, an unreachable mirror, or a missing
login fails early:

```sh
DOCKERHUB_MIRROR=mirror.example.com docker compose pull
DOCKERHUB_MIRROR=mirror.example.com docker compose up -d
```

The variable is read by every Compose command, so one shell export or an entry in
`deploy/docker/.env` (the project directory Compose loads) applies to the whole
stack. In PowerShell, use `$env:DOCKERHUB_MIRROR = 'mirror.example.com'`. If the
mirror requires authentication, run `docker login mirror.example.com` once; Compose
uses the credentials stored by the daemon. Check the resolved references with
`docker compose config --images`.

Docker daemon `registry-mirrors` are a different mechanism: they only intercept
pulls from `docker.io`, which is why the default references keep working with
cloud-provider accelerator endpoints, and they cannot be expressed as an image
prefix. Set `DOCKERHUB_MIRROR` when the mirror has to appear in the image
reference itself, for example for a proxy that is not configured in the daemon.

The unified application image is not affected: the build takes its registry from
`REGISTRY` (default `docker.io`), and the stack selects the repository with
`QA_AGENT_IMAGE`, which already accepts a registry-qualified repository. Base images
used to build it are not affected either; configure the builder's daemon for those.

## Networks

| Network | Members | Purpose |
| --- | --- | --- |
| `edge` | `nginx`, `backend`, `backend-celery` | Public ingress; backend roles call `nginx:8000` here |
| `orchestration` | `nginx`, both orchestration roles, `token-usage-daily` | Gateway upstreams and platform API access |
| `backend-data` | `backend`, `backend-celery`, `postgres`, `redis` | Backend state |
| `consul-data` | `backend`, `backend-celery`, `consul` | Backend service discovery |
| `orchestration-data` | both orchestration roles, `token-usage-daily`, `postgres`, `redis` | Orchestration state |

PostgreSQL and Redis are attached to both data networks, so the backend roles
(`ROLE=web` and `ROLE=celery`) and the orchestration roles can each reach them.
Consul is attached only to `consul-data`, together with the backend roles:
orchestration, PostgreSQL, and Redis cannot reach it. No data-service port is
published.

None of the networks is marked `internal`. Consul can therefore initiate outbound
connections to external endpoints, while every inbound service port remains
private to the selected networks.

The only application gateway clients are the backend roles. The orchestration
roles do not share a network with the backend: their platform API calls go out
through `nginx:80`, which proxies `/agent/*` and `/api/*` to the backend. No data
service is attached to `edge` or `orchestration`; PostgreSQL and Redis join only
`backend-data`/`orchestration-data`, so none can reach the gateway.

The gateway listener on `nginx:8000` is also reachable from the `orchestration`
network because nginx proxies to the upstreams there. `token-usage-daily` joins
this network to reach the platform pricing API through `nginx:80`.

Startup order is data services → backend → nginx → full orchestration → read-only
orchestration; Celery starts after the gateway is healthy. nginx starts before
its orchestration upstreams because gateway targets are resolved per request,
which avoids a startup cycle with orchestration's platform calls.

### Consul ACLs

The shipped stack runs Consul with ACLs disabled: `CONSUL_TOKEN` stays empty,
there is no API token to generate, and no initialization step is required beyond
the server bootstrapping its own Raft state on first start. Only the backend roles
can reach port 8500.

If you enable Consul ACLs, you must bootstrap the ACL system, create the agent and
backend policies/tokens, put the backend token in `CONSUL_TOKEN`, and restart the
backend roles. This is not automated because the bootstrap token is a deployment
secret. The backend token needs node/service access sufficient to register,
deregister, and discover the `ai_agent` service.

## Prerequisites

- Docker Engine with Compose v2.
- Network access to Docker Hub, or to the mirror set in `DOCKERHUB_MIRROR`, for the
  PostgreSQL, Redis, and Consul images.
- The unified application image,
  `${QA_AGENT_IMAGE:-qa-agent}:${QA_AGENT_VERSION:-latest}`. Build it as described
  in [Build the image](#build-the-image).

Docker Compose reads the repository from `QA_AGENT_IMAGE` and the tag from
`QA_AGENT_VERSION`; both default to the local build (`qa-agent:latest`). Keep the
build values (`REGISTRY`, `IMAGE`, `QA_AGENT_VERSION`) and the Compose variables
equal. Without `REGISTRY`, the build tags `docker.io/qa-agent:latest`, which is the
same reference as `qa-agent:latest`.

## Quick start

### 1. Build the image

```sh
sh deploy/docker/build.sh
```

### 2. Create the environment files

```sh
cd deploy/docker
for f in envs/*.env.example; do cp "$f" "${f%.example}"; done
```

PowerShell equivalent:

```powershell
Set-Location deploy/docker
Get-ChildItem envs\*.env.example | ForEach-Object {
    Copy-Item $_.FullName ($_.FullName -replace '\.example$', '')
}
```

Files named `*.env` are ignored by git; only `*.env.example` is committed.

### 3. Fill in the required values

At minimum:

| File | Required values |
| --- | --- |
| `envs/databases.env` | `POSTGRES_PASSWORD`, matching `PGDB_URL` |
| `envs/platform-auth.env` | `AGENT_TOKEN` (1-40 characters, no whitespace) |
| `envs/backend.env` | `SECRET_KEY`, `ALLOWED_HOSTS`, `CSRF_TRUSTED_ORIGINS`, external S3 settings |
| `envs/orchestration-full.env` | `OPENAI_API_KEY`, `OPENAI_BASE_URL` |

Generate the platform API token once:

```sh
python -c "import secrets; print(secrets.token_hex(20))"
```

Put the result in `AGENT_TOKEN` in `envs/platform-auth.env`. Keep
`WEB_PLATFORM_TOKEN=${AGENT_TOKEN}` in that file: Compose expands it to the same
value for the orchestration roles. This file is loaded last by every backend and
orchestration role, so it overrides any older token entries in component env
files. Do not set these tokens as image build arguments; they are injected only
when containers start.

`PGDB_URL` must use the same credentials as `POSTGRES_PASSWORD` and point at
`ORCHESTRATOR_DB_NAME`. The orchestration service needs the psycopg 3 driver, so
keep the `postgresql+psycopg://` scheme. URL-encode special characters in
passwords.

`ALLOWED_HOSTS` must include `backend` and `nginx` (the internal Compose names
used by direct backend calls and by orchestration's platform calls through the
edge) plus every host used to reach nginx. Add the public origin to
`CSRF_TRUSTED_ORIGINS`, for example `https://qa.example.com`.

### 4. Start the stack

```sh
docker compose up -d
```

Open the host configured in `ALLOWED_HOSTS`, for example `http://localhost`.

To pull the third-party images through a Docker Hub mirror, set `DOCKERHUB_MIRROR`
as described in [Docker Hub mirror](#docker-hub-mirror) before starting the stack.

To use a different image tag:

```sh
QA_AGENT_VERSION=0.1.0 docker compose up -d
```

In PowerShell, set the same variables with `$env:NAME = "value"` before running
`docker compose up -d`.

## Environment file layout

| File | Loaded by | Purpose |
| --- | --- | --- |
| `envs/common.env` | all application roles | Time zone, runtime environment, Python buffering |
| `envs/databases.env` | postgres and all application roles | PostgreSQL and Redis endpoints |
| `envs/platform-auth.env` | web, Celery, full and read-only orchestration roles, daily refresh | Shared platform API token; `WEB_PLATFORM_TOKEN` expands from `AGENT_TOKEN` |
| `envs/backend.env` | web and Celery roles | Django, trust settings, Consul, S3, orchestration gateway |
| `envs/orchestration.env` | full and read-only roles, daily refresh | Platform URL, optional YAML config, JSON codec |
| `envs/orchestration-full.env` | full role only | Model credentials, tracing, optional sandbox settings |

The read-only role intentionally does not load `orchestration-full.env`, so
model credentials never reach it.

### Public orchestration configuration

The unified image excludes `orchestration_service/src/internal` and local YAML
configuration from its build context. It packages the tracked
`src/config/app.example.yaml` as `src/config/app.yaml`, with empty
`extension_installers`, `webhook_sources`, and `extra_config`. The build fails if
internal modules are present or these integrations are enabled in the packaged
defaults. `RUN_MODE=full` enables the public orchestration capabilities; optional
integrations still require explicit configuration and separately supplied code.

An empty `APP_CONFIG_FILE` loads the image's `src/config/app.yaml`. To override
it, mount a configuration file and set `APP_CONFIG_FILE` to its absolute path.
The build never packages a developer's local `app.yaml` or extension configuration.

If an older image starts with unexpected extensions or webhook sources, rebuild
the image with a new version and recreate both orchestration containers with that
version. Restarting an existing container keeps its packaged code and configuration.

### Platform token initialization

On each backend web-container start, the image entrypoint runs
`python manage.py migrate --noinput`. The backend's `post_migrate` handler creates
the reserved robot accounts and synchronizes `bugagent_robot`'s DRF token from
`AGENT_TOKEN`, including when no schema migration is pending. The orchestration
roles use the same value as `WEB_PLATFORM_TOKEN` for authenticated platform API
calls. Compose waits for the backend to become healthy before starting full
orchestration, then starts the read-only role and daily refresh after full
orchestration is healthy.

The entrypoint rejects missing, overlength, whitespace-containing, or mismatched
tokens before starting a Python service. The nginx role does not load the token.
`RUN_MIGRATIONS=0` also skips robot/token synchronization; deployments using it must
run `manage.py migrate` with `AGENT_TOKEN` set before starting orchestration.

When upgrading an existing deployment, copy `envs/platform-auth.env.example` to
`envs/platform-auth.env` and set `AGENT_TOKEN` to the existing platform token.
Remove older `AGENT_TOKEN` / `WEB_PLATFORM_TOKEN` entries from other env files.

To rotate the token, edit only `AGENT_TOKEN` in `envs/platform-auth.env`, then
recreate the affected containers so Compose reloads the environment files:

```sh
docker compose stop token-usage-daily orchestration-service-read-only orchestration-service backend-celery
docker compose up -d --force-recreate backend
docker compose up -d --force-recreate backend-celery orchestration-service orchestration-service-read-only token-usage-daily
```

`docker compose restart` does not reload changed environment files. No image
rebuild or PostgreSQL volume reset is needed for token rotation.

## Image contract

Any image substituted for the one built here must follow this contract.

### Paths

| Path | Content |
| --- | --- |
| `/app/backend` | Django project (`manage.py`, `aiplatform/`) |
| `/app/orchestration_service/src` | Orchestration project (`agentos_main.py`) |
| `/opt/venv` | Shared dependencies for both Python services |
| `/usr/share/nginx/html` | Compiled SPA |
| `/etc/nginx/nginx.conf` | Gateway configuration used by `ROLE=nginx` |
| `/app/.tiktoken-cache` | Preloaded tiktoken vocabulary for offline startup |

The `PATH` must expose `python`, `uvicorn`, `celery`, `curl`, and `nginx`. The
image puts `/opt/venv/bin` on `PATH` and `ROLE=nginx` execs `/usr/sbin/nginx`
directly.

### Roles and entrypoint behavior

`ROLE` is required. It selects the component and its working directory; the
master entrypoint then execs the Compose command.

| `ROLE` | Component | Compose command | Behavior before exec |
| --- | --- | --- | --- |
| `web` | Django API | `uvicorn aiplatform.asgi:application` | Runs `python manage.py migrate --noinput` (skip with `RUN_MIGRATIONS=0`), then execs |
| `celery` | Celery worker + beat | `celery -A aiplatform worker --beat` | Execs |
| `orchestration` | Orchestration service | `uvicorn src.agentos_main:app` | Execs; `RUN_MODE` selects `full` or `session-read-only` |
| `nginx` | nginx | - | Validates the configuration, then runs `nginx -g 'daemon off;'` |

The shared virtualenv is on the image `PATH`, so health checks and
`docker compose run --entrypoint ...` commands can call `python`, `uvicorn`, and
`celery` directly. The entrypoint only selects the working directory and
`PYTHONPATH` for the role.

The full orchestration role owns DDL for the orchestration database. The
read-only role performs no DDL and must start after the full role is healthy.
Django's database router deliberately does not migrate the orchestration
database.

## nginx routing

Port `80` is the public entry point. Set `NGINX_HTTP_PORT` to publish a different
host port; update `CSRF_TRUSTED_ORIGINS` if the browser origin changes. The same
server is also the outbound path for orchestration platform calls: orchestration
resolves `nginx:80`, and nginx proxies `/agent/*` and `/api/*` back to the
backend.

- `/` and client-side routes: Angular `index.html` from the image.
- `/api`, `/agent`, `/social`, `/bots`, `/im-chat`, `/im-worker`, `/v1`,
  `/knowledge`, `/evaluate`: Django backend.
- `/ws/`: dedicated WebSocket proxy to the backend, with priority over regular
  expression locations. It preserves the request path, query string, original
  `Host` (including the port), and session cookies, uses HTTP/1.1 with `Upgrade`
  and `Connection` headers, and allows up to five hours between reads or writes.
- WebSocket connections and SSE streams are passed through without buffering.
- `/healthz`: local health endpoint.

Port `8000` is a private orchestration gateway used by the backend through
`AGNO_BASE_URL=http://nginx:8000`:

- `GET /sessions`, `GET /sessions/{session_id}`,
  `GET /sessions/{session_id}/runs`, and
  `GET /sessions/{session_id}/runs/{run_id}`: read-only role.
- Every other method and path: full role.

This method + exact path split is required by the
[orchestration run modes](../../orchestration_service/docs/run-modes.md). Do not
change it to a plain prefix match: the read-only process still registers the
framework's write routes, and prefix forwarding could write to the database.

The configuration is baked into the image from
[`nginx/nginx.conf`](nginx/nginx.conf). Edit that file and rebuild the image to
change routing, or mount a replacement at `/etc/nginx/nginx.conf`.

After updating the image, recreate the nginx container with
`docker compose up -d --no-deps --force-recreate nginx`. For a mounted configuration,
run `docker compose exec nginx nginx -t` before
`docker compose exec nginx nginx -s reload`.

To verify WebSocket connectivity, sign in through the frontend and open a project
group. In the browser's Network panel, the `/ws/agent/<group_name>/chat/` and
`/ws/agent/<group_name>/stats/` requests should return `101 Switching Protocols`.
Use the same host and port as the frontend (`ws://` for HTTP, `wss://` for HTTPS),
and include that host in the backend's `ALLOWED_HOSTS` so Channels accepts the
browser's origin.

## Digital workers running on the host

The registered digital worker `agent_url` must be reachable from the backend,
Celery, Consul, and orchestration containers. The backend fetches worker details,
Consul checks worker health, and orchestration calls the worker directly. A URL
that works in a host browser or passes a ping check may still fail for these
container HTTP requests.

When running this stack with **wslc**, use its built-in host loopback DNS name:

```text
http://host.wslc.internal:8003/agents/example_agent
```

Replace the port and agent ID with those of the host process, then save this URL
in the digital worker configuration. Saving queues Consul re-registration; allow
one health-check interval for the online status to update. Application containers
do not need to restart.

The default wslc Consomme networking mode provides `host.wslc.internal` to all
containers and maintains its address when the session VM is recreated. This
avoids hard-coded host IPs, Compose subnets, and per-port DNAT rules. The hostname
is controlled by `session.hostLoopback` in the wslc user settings; its default is
`host.wslc.internal`. It must not be disabled or renamed without updating worker
URLs. See the upstream [wslc settings implementation](https://github.com/microsoft/WSL/blob/master/src/windows/common/wslc/settings/WSLCUserSettings.h).

For Docker Desktop, use `host.docker.internal` instead. These names refer to the
container host, so use them only for workers running on that host. Workers on a
different machine need a DNS name or IP reachable from every caller.

Check both the worker detail endpoint and its `/health` endpoint from each
caller, for example from `backend`, `backend-celery`, `orchestration-service`,
`orchestration-service-read-only`, and `consul`. With wslc, use `wslc exec` in
place of `docker exec`. Confirm Consul reports `passing` and the platform detail
refresh succeeds. Use the orchestration client's metadata request to verify its
direct worker connection without starting a model run.

## Operations

```sh
docker compose ps
docker compose logs -f backend orchestration-service nginx
docker compose restart backend
docker compose pull          # fetch the images without starting the stack
docker compose down          # keeps named volumes
docker compose down -v       # deletes PostgreSQL, Redis, and Consul data
```

Rebuild and roll out a new image:

```sh
QA_AGENT_VERSION=0.1.1 sh deploy/docker/build.sh
QA_AGENT_VERSION=0.1.1 docker compose -f deploy/docker/compose.yaml up -d
```

Run a Django management command without triggering the image entrypoint again:

```sh
docker compose run --rm --entrypoint python backend manage.py migrate
```

The `postgres` volume only runs the database init script on first initialization.
That script creates both `POSTGRES_DB` (backend) and `ORCHESTRATOR_DB_NAME`
(orchestration). If you change either name later, create the database manually or
reinitialize the volume.

### Daily token usage refresh

`docker compose up -d` starts `token-usage-daily` after the full orchestration
service is healthy. At 00:05 Asia/Shanghai each day, it uses
`billing.cli.daily_refresh --from-logs --write-daily` to rebuild the previous
calendar day's `token_usage_daily` rows from `token_usage_log`. The schedule
uses the billing timezone even if `TZ` in `envs/common.env` changes.

Check the job with `docker compose logs token-usage-daily`. Missed or failed
runs can be replayed manually. Set `DAY` to the billing date and pass it as both
bounds.

```sh
DAY=2026-08-21
docker compose exec token-usage-daily python -m billing.cli.daily_refresh \
  --from-logs --write-daily --start "$DAY" --end "$DAY"
```

## Troubleshooting

| Symptom | Check |
| --- | --- |
| `pull access denied` for the application image | Build the image locally with the same `REGISTRY`/`IMAGE` and `QA_AGENT_VERSION` (`QA_AGENT_IMAGE` for Compose), or set `QA_AGENT_IMAGE`/`QA_AGENT_VERSION` to a published repository and tag |
| Pulling PostgreSQL, Redis, or Consul fails with `manifest unknown`, `pull access denied`, or `unauthorized` | Check `DOCKERHUB_MIRROR`; it is a repository prefix and the template appends `/library/<image>` or `/hashicorp/consul`. Confirm the mirror serves that path and run `docker login` when it requires authentication |
| The image build is killed or Node exits with an out-of-memory error | Give Docker more memory or raise `NODE_MAX_OLD_SPACE_SIZE`; lower it on memory-constrained builders |
| `npm ci` fails with 401/403 | The build host must be able to reach the registry configured in `frontend/.npmrc` |
| The image build fails while resolving Python packages | A new direct pin may conflict between the two dependency sets; add the intended newer version to `deploy/docker/python-overrides.txt` |
| Backend exits during startup with `ImportError: cannot import name 'MissingBackend' from 'social_core.exceptions'` | Keep `social-auth-core` on the 4.x line in [`backend/requirements.txt`](../../backend/requirements.txt). `social-auth-app-django==5.2.0` imports `MissingBackend`, which `social-auth-core` 5.x removed; without the pin the resolver installs the latest core and the web role crash-loops. The image build now runs `manage.py check`, so this fails the build instead of the container |
| nginx returns 502 | `docker compose ps` and the backend/orchestration logs; nginx waits for the backend at startup and resolves orchestration targets per request, so upstreams may still be starting |
| A host-based digital worker stays offline or its detail refresh returns 502 while the host can access it | Check HTTP connectivity from the backend, Consul, and orchestration containers. With wslc, register the worker using `host.wslc.internal`; see [host-based workers](#digital-workers-running-on-the-host). Ping alone does not verify the worker's TCP port |
| nginx exits at startup with a configuration error | The image entrypoint runs `nginx -t`; fix `nginx/nginx.conf` and rebuild the image |
| Django returns `DisallowedHost` | Add the public host to `ALLOWED_HOSTS` |
| Login or POST returns a CSRF error | Add the public origin to `CSRF_TRUSTED_ORIGINS` |
| Orchestration cannot connect to PostgreSQL | `PGDB_URL` password must match `POSTGRES_PASSWORD`; keep the `postgresql+psycopg://` scheme |
| Orchestration platform calls fail with 502/400 | Confirm nginx is attached to both `edge` and `orchestration`, and `ALLOWED_HOSTS` includes `nginx` |
| A Python container exits with a token configuration error, or platform calls return 401 | Set `AGENT_TOKEN` in `envs/platform-auth.env` to 1-40 characters without whitespace, keep `WEB_PLATFORM_TOKEN=${AGENT_TOKEN}`, and recreate the backend and orchestration containers; backend migrations must run to synchronize the database token |
| Read-only role is unhealthy | The full role must be healthy first and `PGDB_URL` must be set |
| Celery role is unhealthy | Check worker logs; the database migration must have completed |
| Model calls return 401/404 | Set a valid `OPENAI_API_KEY`, `OPENAI_BASE_URL`, and model names |

## Security notes

- Only nginx is published. Orchestration ports are never published, and the
  gateway is used only by the backend roles. Do not publish PostgreSQL, Redis,
  Consul, or the application roles on a shared host.
- This stack does not terminate TLS. Put it behind a TLS-terminating load
  balancer or reverse proxy for anything beyond local evaluation.
- Redis and Consul run without authentication, and PostgreSQL uses the password
  from `databases.env`. None of them are published, but use a dedicated host in
  production.
- The Compose networks are not marked `internal`, because Consul must be able to
  initiate outbound connections to external endpoints. Inbound remains private;
  no data-service port is published. Apply host firewall or egress policy if you
  need to restrict outbound traffic further.
- The application containers run as root so nginx can bind port 80 and the
  services can write their log files. Treat the image as trusted code only, and
  rebuild it from a pinned tag when Debian, nginx, or Python security updates
  ship.
- Replace every placeholder password and key. Never commit `envs/*.env`.

## Limitations

- Single-node only. In-memory state and embedded beat are not safe for multiple
  replicas.
- Celery beat is embedded in the worker container. Split it into its own process
  before scaling the worker role.
- Object storage is external; this stack does not start MinIO.
- The read-only split is enforced at nginx. A different ingress must reproduce
  the same method + exact path rules.
- Network isolation is Docker-network level. PostgreSQL and Redis share the
  orchestration data network because orchestration needs them; use application
  tokens or mTLS if data-plane callers must be authenticated cryptographically.
- One image contains both Python dependency sets, so it is larger than the
  previous per-component images. Build and release it as a unit; the backend,
  orchestration service, and SPA always share a version.
- nginx comes from the Debian base image, not from the upstream nginx image. The
  baked configuration uses Docker Compose DNS (`127.0.0.11`); a Kubernetes
  deployment must provide its own resolver or ingress.
