# Deployment

The full-stack Compose setup runs QA Agent on a single host for evaluation and
self-hosting. [Getting started](getting-started.md) walks through the first browser
run. The [Chinese Compose guide](../deploy/docker/README.zh-cn.md) covers the
deployment settings and common startup issues.

## Full-stack Compose

[`deploy/docker/compose.yaml`](../deploy/docker/compose.yaml) is the single-node,
production-shaped Compose stack. It starts:

- PostgreSQL 15, Redis 8, and Consul 1.22;
- one unified application image in five roles: nginx (serves the built frontend and
  proxies the Django API), the Django web process, a Celery worker with embedded
  beat, and the orchestration service as `RUN_MODE=full` and
  `RUN_MODE=session-read-only`.

Only nginx publishes a host port. The backend reaches the orchestration gateway
through nginx, which sends the four exact `GET` session-read routes to the
read-only role and every other request to the full role. The
orchestration roles do not share a network with the backend; their platform API
calls return through the nginx edge. PostgreSQL and Redis are attached to both
data planes, while Consul is reachable only from the backend and may initiate
outbound connections for external checks. Consul ACLs are disabled in the
template, so there is no token to generate; enabling ACLs requires a separate
bootstrap and token-provisioning step. Object storage is external and configured
through the environment.

The unified image is built from
[`deploy/docker/Dockerfile`](../deploy/docker/Dockerfile) with the repository root
as the build context. The Angular application is compiled inside the build, so
the runtime image contains only its build output; Node.js and npm are not part of
the image. The backend and orchestration service share one virtualenv; the
orchestration lock supplies the tested transitive versions, and the newer version
wins wherever the two dependency sets pin a direct package differently. Build the
image with:

```sh
sh deploy/docker/build.sh
```

The build tags the image
`${REGISTRY:-docker.io}/${IMAGE:-qa-agent}:${QA_AGENT_VERSION:-latest}`. `REGISTRY`
defaults to Docker Hub, so a plain build is `docker.io/qa-agent:latest`, the fully
qualified form of `qa-agent:latest`. Compose selects the repository and tag with
`QA_AGENT_IMAGE` and `QA_AGENT_VERSION`, which default to the same `qa-agent:latest`.
The required paths, `ROLE` values, and entrypoint behavior are documented in
[`deploy/docker/README.md`](../deploy/docker/README.md).

The stack pulls PostgreSQL, Redis, and Consul from Docker Hub. Set
`DOCKERHUB_MIRROR` to a Docker Hub mirror or pull-through registry prefix to fetch
them from there; it defaults to `docker.io` and is prepended to every third-party
reference. A mirror that keeps the upstream host in its path takes the host as part
of the value. Docker daemon `registry-mirrors` still apply to the default
references. The unified application image is not affected; `QA_AGENT_IMAGE` selects
it separately.

## Evolving to production

1. Configure authentication, TLS, database accounts, model credentials, backups, and
   resource limits.
2. Configure shared object storage when the deployment uses file uploads.
3. For multiple instances, provide shared state and coordination before increasing
   replicas. In-memory event buffers and locks are single-instance behavior.

## Ports and data

The Compose stack publishes nginx on host port `80` by default. The PostgreSQL,
Redis, and Consul volumes persist across restarts. File uploads use an external
S3-compatible service. For a public deployment, configure TLS at the public entry
point and keep the other service ports on the Compose networks.

## Release verification

Each release is expected to verify the full-stack Compose path in a clean environment
without private network access or credentials: initialization, a direct run, an
orchestrated run, SSE delivery, HITL continuation, and cancellation. Production
combinations are verified separately.
