# syntax=docker/dockerfile:1

# Unified QA Agent image.
#
# One image contains every runtime component and serves every deployment role
# through the ROLE environment variable (see entrypoint.sh):
#
#   ROLE=web            Django API, WebSocket, SSE
#   ROLE=celery         Celery worker with embedded beat
#   ROLE=orchestration  orchestration service (RUN_MODE selects full/read-only)
#   ROLE=nginx          SPA static files, edge reverse proxy, orchestration gateway
#
# The Angular application is compiled in the frontend stage, so the runtime
# image contains only the build output: no Node.js, npm, or frontend sources.
# The backend and orchestration service share one virtualenv. The orchestration
# lock supplies the tested transitive versions; every direct version difference
# is resolved in favor of the newer version by the overrides file.
#
# Build from the repository root. `sh deploy/docker/build.sh` wraps these flags:
#
#   docker build --file deploy/docker/Dockerfile --tag qa-agent:local .

ARG PYTHON_VERSION=3.12
ARG NODE_VERSION=20
ARG UV_VERSION=latest

# ---------------------------------------------------------------------------
# Frontend: compile the Angular SPA into static assets
# ---------------------------------------------------------------------------
FROM node:${NODE_VERSION}-alpine AS frontend

WORKDIR /src

# The Angular production build exceeds Node's default heap. Lower this value on
# memory-constrained builders; raise it if the build still runs out of memory.
ARG NODE_MAX_OLD_SPACE_SIZE=16384
ENV NODE_OPTIONS=--max-old-space-size=${NODE_MAX_OLD_SPACE_SIZE}

# Copy manifests first so dependency installation stays cached when sources
# change. .npmrc carries the registry scope configuration and legacy-peer-deps.
# The wildcard keeps the build working in trees without a lock file.
COPY frontend/package*.json frontend/.npmrc ./
RUN --mount=type=cache,target=/root/.npm \
    if [ -f package-lock.json ]; then \
        npm ci --no-audit --no-fund; \
    else \
        npm install --no-audit --no-fund; \
    fi

COPY frontend/ ./

# angular.json emits to dist/angular-test. production is the deployment profile;
# use FRONTEND_BUILD_CONFIGURATION=test for the test environment files.
ARG FRONTEND_BUILD_CONFIGURATION=production
RUN npm run build -- --configuration "${FRONTEND_BUILD_CONFIGURATION}"

# ---------------------------------------------------------------------------
# uv: named stage so COPY --from does not need variable expansion
# ---------------------------------------------------------------------------
FROM ghcr.io/astral-sh/uv:${UV_VERSION} AS uv

# ---------------------------------------------------------------------------
# Python dependencies: one shared virtualenv for both components
# ---------------------------------------------------------------------------
FROM python:${PYTHON_VERSION}-slim AS python-deps

ARG PYTHON_VERSION

# Pin UV_VERSION for a reproducible build when the lock format requires it.
COPY --from=uv /uv /usr/local/bin/uv

# psycopg2 can build from source on slim images. Keep the toolchain in this
# stage only; the runtime stage installs the shared library instead.
RUN DEBIAN_FRONTEND=noninteractive apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        build-essential \
        libpq-dev \
    && rm -rf /var/lib/apt/lists/*

ENV UV_LINK_MODE=copy \
    UV_COMPILE_BYTECODE=1

# Install both dependency sets in one resolution so every shared package gets
# exactly one version. The orchestration lock supplies the tested transitive
# versions; the override file replaces every direct pin that the two dependency
# definitions disagree on with the newer version (see python-overrides.txt).
COPY backend/requirements.txt /tmp/backend-requirements.txt
COPY orchestration_service/pyproject.toml orchestration_service/uv.lock /tmp/orchestration/
COPY deploy/docker/python-overrides.txt /tmp/python-overrides.txt

RUN --mount=type=cache,target=/root/.cache/uv \
    uv export --frozen --no-dev --no-hashes --no-emit-project \
        --directory /tmp/orchestration \
        --format requirements-txt \
        --output-file /tmp/orchestration-requirements.txt \
    && uv venv /opt/venv --python "python${PYTHON_VERSION}" \
    && uv pip install --python /opt/venv/bin/python \
        --overrides /tmp/python-overrides.txt \
        --requirements /tmp/orchestration-requirements.txt \
        --requirements /tmp/backend-requirements.txt

# ---------------------------------------------------------------------------
# Runtime: both services, the SPA, and nginx in one image
# ---------------------------------------------------------------------------
FROM python:${PYTHON_VERSION}-slim AS runtime

ARG VERSION=dev
ARG VCS_REF=unknown

LABEL org.opencontainers.image.title="QA Agent" \
      org.opencontainers.image.description="Unified QA Agent image for the backend, orchestration, and web roles" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${VCS_REF}" \
      org.opencontainers.image.licenses="Apache-2.0"

# Runtime libraries and tools:
# - libpq5: shared library for psycopg2
# - nginx: serves the SPA and acts as the edge/orchestration gateway
# - ripgrep: orchestration platform knowledge search
# - curl: health checks and the Kubernetes preStop hook
# - tzdata: named time zones for TZ
# The remaining packages are the troubleshooting tools shipped by the previous
# orchestration image: ping, top/ps, ip/ss, netstat, lsof, and tcpdump.
RUN DEBIAN_FRONTEND=noninteractive apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        ca-certificates \
        curl \
        iproute2 \
        iputils-ping \
        libpq5 \
        lsof \
        net-tools \
        nginx \
        procps \
        ripgrep \
        tcpdump \
        tzdata \
    && rm -rf /var/lib/apt/lists/* /var/www/html /usr/share/nginx/html \
    && mkdir -p /var/log/nginx \
    && ln -sf /dev/stdout /var/log/nginx/access.log \
    && ln -sf /dev/stderr /var/log/nginx/error.log

# TZ is overridden by common.env in Compose; the image default matches the
# previous component images.
# PATH: the shared virtualenv is available so health checks and ad-hoc exec
# commands can call celery, uvicorn, and python directly.
ENV TZ=Asia/Shanghai \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONFAULTHANDLER=1 \
    TIKTOKEN_CACHE_DIR=/app/.tiktoken-cache \
    PATH="/opt/venv/bin:${PATH}"

WORKDIR /app

# Preload the tiktoken vocabulary so the orchestration service never downloads
# it at runtime. Verify the content hash at build time: tiktoken deletes a
# mismatched cache file and downloads it again, which fails in restricted
# networks. The file name and hash must match
# orchestration_service/assets/tiktoken_cache/README.md.
COPY orchestration_service/assets/tiktoken_cache/ /app/.tiktoken-cache/
RUN python -c "import hashlib, pathlib; p = pathlib.Path('/app/.tiktoken-cache/fb374d419588a4632f3f557e76b4b70aebbca790'); assert p.is_file(), p; assert hashlib.sha256(p.read_bytes()).hexdigest() == '446a9538cb6c348e3516120d7c08b09f57c36495e2acfffe59a5bf8b0cfb1a2d'; print('tiktoken o200k_base vocab ok:', p.name, p.stat().st_size, 'bytes')"

# Dependencies are copied before application code so source-only changes reuse
# the cached dependency layer. The interpreter comes from the same
# python:${PYTHON_VERSION}-slim base, so the copied environment stays valid.
COPY --from=python-deps /opt/venv /opt/venv

# Application code. Compose sets PYTHONPATH per role:
#   /app/backend for web and celery
#   /app/orchestration_service/src for orchestration
COPY backend/ /app/backend/
COPY orchestration_service/src/ /app/orchestration_service/src/

# Fail the build when the Django project cannot be imported. The dependency sets
# are installed from two manifests, so an incompatible pair (for example a
# social-auth-core release that dropped a symbol social_django imports) installs
# cleanly and then crash-loops the container at startup. `manage.py check` loads
# the settings, every installed app, and the URLconf, which is the same import
# graph the web role walks before it serves a request. No database or network
# access is required.
RUN cd /app/backend \
    && PYTHONPATH=/app/backend \
       DJANGO_SETTINGS_MODULE=aiplatform.settings \
       AI_PLATFORM_NO_DOTENV=1 \
       SECRET_KEY=image-build-check \
       python manage.py check

# SPA build output and the nginx configuration used by ROLE=nginx. nginx.conf
# is baked in, so changing it requires rebuilding the image (or mounting an
# override at /etc/nginx/nginx.conf).
COPY --from=frontend /src/dist/angular-test/ /usr/share/nginx/html/
COPY deploy/docker/nginx/nginx.conf /etc/nginx/nginx.conf
COPY --chmod=0755 deploy/docker/entrypoint.sh /usr/local/bin/entrypoint.sh
RUN sh -n /usr/local/bin/entrypoint.sh

EXPOSE 80 8000

ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
