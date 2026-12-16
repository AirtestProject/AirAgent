# Deployment

This directory composes the components for deployment. It contains deployment-level
configuration and manifests, not application code.

## Layout

```text
deploy/
├── docker/
│   ├── Dockerfile        # unified application image (backend, orchestration, SPA, nginx)
│   ├── entrypoint.sh     # ROLE dispatch for the unified image
│   ├── build.sh          # POSIX build wrapper
│   ├── build.ps1         # PowerShell build wrapper
│   ├── compose.yaml      # full-stack single-node Compose stack
│   ├── token-usage-daily.py # daily billing scheduler for the Compose stack
│   ├── envs/             # environment templates split by component
│   ├── nginx/            # nginx static site + reverse proxy + orchestration gateway
│   ├── postgres/         # first-boot database initialization
│   └── README.md
└── k8s/
    └── base/             # Kubernetes base manifests and example configuration
```

## Compose paths

- The root [`compose.yaml`](../compose.yaml) is the community quick start: SQLite,
  local storage, no external infrastructure, and only loopback ports.
- [`docker/compose.yaml`](docker/compose.yaml) is the production-shaped single-node
  stack. It starts PostgreSQL 15, Redis 8, Consul 1.22, and one unified application
  image as the nginx, Django web, Celery, full orchestration, and session-read-only
  orchestration roles, plus a daily token usage refresh. Only nginx publishes a host
  port, and orchestration ports stay on isolated internal networks. Build the image
  with `sh deploy/docker/build.sh`, or run
  `docker build --file deploy/docker/Dockerfile --tag qa-agent:local .` from the
  repository root. Set `REGISTRY` on the build to tag it for a registry other than
  Docker Hub. Third-party images can be pulled through a Docker Hub mirror with
  `DOCKERHUB_MIRROR`. See [`docker/README.md`](docker/README.md).

## Rules

- Only public values appear here. Secrets are injected at deployment time; committed
  files contain placeholders only.
- The default Compose path uses SQLite and no Redis; optional infrastructure is
  enabled through explicit overrides or profiles.
- Directory names use the component names `frontend`, `backend`, and
  `orchestration_service`. Compose service and Kubernetes resource names use
  hyphenated forms, for example `orchestration-service-read-only`.
- The full-stack Compose templates are maintained by hand alongside the deployment
  files. Generated configuration must not be edited in place.
- Deployment files must not reference private registries, internal hosts, or internal
  package sources.
