# Architecture

AirAgent is organized as three self-contained components in one repository. They
communicate through APIs and do not share code.

```text
Browser
   |  HTTP / SSE
   v
frontend (Angular)
   |  REST / SSE
   v
backend (Django)  --->  orchestration service (FastAPI)
   |                         |
   |                         +--> model providers (OpenAI-compatible)
   |                         +--> tools and remote workers
   |
   +--> database (SQLite by default)
```

## Components

### Frontend

Angular single-page application. Owns the session UI, workflow views, streaming
rendering, and settings. It reads public build-time defaults and never contains
model credentials.

### Backend

Django application and API. Owns users and access control, sessions and run records,
HITL interactions, and the SSE channel to the browser. Long-running work can run in
Celery workers; the default community deployment uses in-process execution where
possible.

### Orchestration service

Python service that plans tasks, runs agentic loops, calls tools and remote workers,
and emits run events. It exposes run and continue endpoints; clients use
`stream=True` and `background=True`, and events are delivered over SSE. Remote worker
calls carry the caller's `auth_token` where required.

## Boundaries

- Components own their dependencies and build. A change to one component does not
  require importing another component's code.
- The repository root has no shared runtime library. Shared behavior is expressed as
  an API contract.
- `deploy/` composes the components; it is not a fourth service.
- Optional integrations are disabled by default and fail fast when enabled without
  configuration. The default path must work without any private system.

## Deployment roles

One component directory can produce several runtime roles. The backend can run as a
web process, a Celery worker, and a Celery beat process; the orchestration service can
run as an execution role and a read-only role. Roles use
the same component image and are scaled independently.

The production-shaped Compose deployment goes one step further and builds a single
unified image from
[`deploy/docker/Dockerfile`](../deploy/docker/Dockerfile). It contains the backend,
the orchestration service, the compiled frontend, and nginx; the `ROLE` environment
variable selects which component starts in a container. The frontend is built in a
separate build stage, so only its build output enters the runtime image.

## Data

The default experience uses SQLite, with a separate database file for the backend
and the orchestration service, and local volumes for files. PostgreSQL, Redis, and
shared object storage are optional production dependencies. Redis is not required for
single-instance SSE delivery, cancellation, or HITL continuation; multi-instance
deployments require shared coordination.
