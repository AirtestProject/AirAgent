# Getting Started

[简体中文](getting-started.zh-cn.md)

The full-stack Compose setup in `deploy/docker` runs QA Agent on a single host.
It starts the application, PostgreSQL, Redis, and Consul. nginx serves the web
interface and forwards API requests.

## First Run

1. Install Docker with Compose v2 and make port `80` available. Create a GitHub
   OAuth App with `http://localhost` as its homepage and
   `http://localhost/social/complete/github/` as its callback. Have an API key,
   endpoint, and model ID ready for an OpenAI-compatible provider.
2. From the public source tree, build the application image with
   `QA_AGENT_VERSION=local sh deploy/docker/build.sh`. In PowerShell, set
   `$env:QA_AGENT_VERSION = 'local'` and run `.\deploy\docker\build.ps1`.
3. In `deploy/docker`, copy the six `envs/*.env.example` files to `envs/*.env`
   and set `QA_AGENT_VERSION=local` in `deploy/docker/.env`. Set the PostgreSQL
   password, matching `PGDB_URL`, shared platform token, Django secret key,
   GitHub OAuth credentials, and model settings. The model names come from
   `LLM_MODEL_NAME` and `FALLBACK_LLM_MODEL_NAME`. See the
   [Compose configuration guide](../deploy/docker/README.md#quick-start) for
   the file layout, and the [deployment guide in Chinese](../deploy/docker/README.zh-cn.md)
   for a field-by-field walkthrough. S3 credentials enable file features.
4. Run `docker compose config --quiet` and `docker compose up -d --wait` from
   `deploy/docker`. Open [http://localhost](http://localhost), sign in with
   GitHub, and send a text request to verify that the model responds.

Run `docker compose ps` to see service status. For configuration by component,
see [Configuration](configuration.md).
