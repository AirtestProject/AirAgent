# Configuration

[简体中文配置参考](configuration.zh-cn.md)

Configuration is layered so that the public repository can run without any private
system, while deployments can supply their own values.

## Layers

1. **Code defaults** — safe public defaults. No credentials and no real network
   addresses.
2. **Deployment scalars** — non-secret values injected as environment variables.
3. **Deployment secrets** — credentials injected as environment variables or secret
   files; never committed.
4. **Mounted structured configuration** — worker registries, model routing, pricing,
   and similar nested data, validated against a schema. Lists and nested objects are
   not packed into environment variables.

Configuration is read when an application is constructed, not at module import time.

## Environment variables

The full-stack Compose setup reads model settings from `envs/orchestration-full.env`
and image settings from `deploy/docker/.env`.

| Variable | Required | Purpose |
| --- | --- | --- |
| `OPENAI_API_KEY` | for model calls | Credential for the model provider |
| `OPENAI_BASE_URL` | when using a custom endpoint | OpenAI-compatible endpoint. The template points to `https://api.openai.com/v1`. |
| `LLM_MODEL_NAME`, `FALLBACK_LLM_MODEL_NAME`, `TITLE_LLM_MODEL_NAME` | when the provider uses different model IDs | Primary, fallback, and session-title model IDs. |
| `QA_AGENT_VERSION` | no | Image tag; defaults to `latest` for local use |

The production-shaped Compose stack splits deployment values across
`deploy/docker/envs/`: common values, database and coordination endpoints, backend
settings, shared platform authentication, shared orchestration settings, and
full-orchestration-only credentials. Set `AGENT_TOKEN` (1-40 characters without
whitespace) in `envs/platform-auth.env`; its `WEB_PLATFORM_TOKEN=${AGENT_TOKEN}`
entry gives orchestration the same credential. Backend startup migrations create
the robot accounts and synchronize this token before orchestration starts.
It selects the unified application image with `QA_AGENT_IMAGE` (repository, default
`qa-agent`) and `QA_AGENT_VERSION` (tag, default `latest`). The read-only
orchestration role does not load model credentials. Orchestration
reaches the backend through the nginx edge (`WEB_PLATFORM_BASE_URL=http://nginx`),
because the orchestration and backend roles do not share a network. PostgreSQL
and Redis are reachable from both data planes; Consul is reachable only from the
backend and may use outbound network access for external checks. The PostgreSQL,
Redis, and Consul images are pulled from `DOCKERHUB_MIRROR`, a repository prefix
that defaults to `docker.io`, so a deployment can pull them through a Docker Hub
mirror. See [`deploy/docker/README.md`](../deploy/docker/README.md) for the
file-by-file mapping and the
[mirror configuration](../deploy/docker/README.md#docker-hub-mirror). The
[Chinese Compose guide](../deploy/docker/README.zh-cn.md) covers database
credentials, GitHub sign-in, and optional S3 storage.

Component-level templates (`orchestration_service/.env.example`) and Kubernetes
templates (`deploy/k8s/base/`) are generated from the configuration fields when the
config generator lands. See the [configuration reference](config-reference.md)
for the current settings and their source files.

## Secrets

- Do not commit `.env` files, tokens, certificates, or connection strings.
- Use secret files or the orchestrator's secret mechanism in production; environment
  variables are acceptable for local development.
- Secret values must be wrapped in secret-aware types so they are not printed in logs
  or configuration dumps.
- Startup logs report whether an optional integration is enabled or disabled, never
  its address or credential.

## Optional integrations

Integrations with organization-specific systems are optional:

- Each integration has an explicit switch and is disabled by default.
- Disabled integrations construct no client, read no address, open no connection,
  and start no background task.
- Enabling an integration without complete configuration fails fast with a clear
  error. There is no silent fallback to a default address.
- The default configuration and public CI exercise only the disabled path.

## Changing configuration

Restart the affected service after changing deployment configuration. Mounted
ConfigMaps and Secrets are not reloaded by a running process; trigger a rollout when
their values change.
