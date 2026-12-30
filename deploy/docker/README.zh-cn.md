# Docker Compose 部署

[English](README.md) · [快速开始](../../docs/getting-started.zh-cn.md) · [配置参考](../../docs/configuration.zh-cn.md)

这套配置用于单机部署。一个应用镜像提供网页、后端、后台任务和编排服务。Compose 同时启动 PostgreSQL、Redis 和 Consul，浏览器统一通过 nginx 访问。

## 应用镜像

使用公开版源码时，可以在项目根目录构建镜像。示例使用 `local` 标签，方便与 `deploy/docker/.env` 中的配置对应。

```sh
QA_AGENT_VERSION=local sh deploy/docker/build.sh
```

```powershell
$env:QA_AGENT_VERSION = 'local'
.\deploy\docker\build.ps1
```

使用已有的发布镜像时，填入它的仓库名和标签即可。应用服务使用同一镜像和版本。

## Compose 配置

后续命令在 `deploy/docker` 目录执行。这个目录下的 `.env` 提供镜像名、标签和端口。容器里的应用则读取 `envs/` 下各自的 `.env` 文件。首次部署从同名的 `.env.example` 复制。实际配置文件里会有凭据，请保存在部署环境中。[复制命令](../../docs/getting-started.zh-cn.md#2-从模板创建配置)

本机示例的 `deploy/docker/.env` 如下。

```dotenv
QA_AGENT_IMAGE=qa-agent
QA_AGENT_VERSION=local
NGINX_HTTP_PORT=80
```

| 变量 | 用途 |
| --- | --- |
| `QA_AGENT_IMAGE` | 应用镜像的仓库名，默认 `qa-agent`。使用仓库镜像时可以填完整路径。 |
| `QA_AGENT_VERSION` | 应用镜像的标签，默认 `latest`。本地构建时填入构建所用的标签。 |
| `NGINX_HTTP_PORT` | 浏览器访问 nginx 时使用的宿主机端口，默认 `80`。 |
| `DOCKERHUB_MIRROR` | PostgreSQL、Redis 和 Consul 的镜像仓库前缀，默认 `docker.io`。采用镜像服务时，按其要求填写前缀，省略 `https://` 和末尾的斜线。 |

## 容器环境变量

| 文件 | 需要关注的配置 |
| --- | --- |
| `envs/databases.env` | 设置 `POSTGRES_PASSWORD` 并同步 `PGDB_URL`。模板提供数据库名、用户名和服务地址。使用自带的 PostgreSQL 和 Redis 时，其余值可以保留。 |
| `envs/platform-auth.env` | 填入 `AGENT_TOKEN`，长度为 1 到 40 个字符，且无空白字符。保留 `WEB_PLATFORM_TOKEN=${AGENT_TOKEN}`，两边会收到同一个服务间令牌。 |
| `envs/backend.env` | 设置 `SECRET_KEY`。按实际访问地址填写 `ALLOWED_HOSTS`、`CSRF_TRUSTED_ORIGINS` 和 `LOCAL_HOST`。网页登录需要 GitHub OAuth 配置，文件功能需要 S3 配置。 |
| `envs/orchestration-full.env` | 设置 `OPENAI_API_KEY`、`OPENAI_BASE_URL`、`LLM_MODEL_NAME`、`FALLBACK_LLM_MODEL_NAME` 和可选的 `TITLE_LLM_MODEL_NAME`。端点和模型 ID 以模型服务提供的值为准。追踪默认关闭，使用 Langfuse 时再启用 `ENABLE_TRACING` 并填写 `LANGFUSE_*`。 |
| `envs/orchestration.env` | `WEB_PLATFORM_BASE_URL=http://nginx` 供编排服务在容器内调用后端。`APP_CONFIG_FILE` 留空会使用镜像里的默认配置。自定义配置文件需要挂载到相关容器，并填写容器内的绝对路径。 |
| `envs/common.env` | 可按需要修改 `TZ`。部署时可以保留 `ENV=prod` 和 `PYTHONUNBUFFERED=1`。 |

### 生成随机密码和密钥

每行任选一条命令，把终端输出填入对应的环境文件。Python 示例使用 Python 3，系统上的命令名也可能是 `python3`。

| 变量 | OpenSSL | Python 3 |
| --- | --- | --- |
| `POSTGRES_PASSWORD` | `openssl rand -hex 24` | `python -c "import secrets; print(secrets.token_hex(24))"` |
| `AGENT_TOKEN` | `openssl rand -hex 20` | `python -c "import secrets; print(secrets.token_hex(20))"` |
| `SECRET_KEY` | `openssl rand -hex 32` | `python -c "import secrets; print(secrets.token_hex(32))"` |
| `TOKEN_SIGNING_MASTER_KEY` 和 `DIGITAL_WORKER_FERNET_KEY`（启用数字员工签名认证时） | `openssl rand -hex 32` | `python -c "import secrets; print(secrets.token_hex(32))"` |

`POSTGRES_PASSWORD` 的示例生成 48 个十六进制字符，可以直接填入 `PGDB_URL`。`AGENT_TOKEN` 的示例生成 40 个字符，符合平台令牌的长度要求。`envs/platform-auth.env` 中的 `WEB_PLATFORM_TOKEN=${AGENT_TOKEN}` 会自动使用这个值。

数字员工签名认证使用一份独立的共享密钥。运行一次命令，把同一输出填到 `envs/backend.env` 的 `TOKEN_SIGNING_MASTER_KEY` 和 `envs/orchestration-full.env` 的 `DIGITAL_WORKER_FERNET_KEY`。模型、GitHub OAuth 和 S3 凭据由各自的服务提供。

### PostgreSQL 连接串

模板里的连接串使用 `postgresql+psycopg://qa_agent:<数据库密码>@postgres:5432/orchestrator`。`PGDB_URL` 的用户名和密码与 `POSTGRES_USER`、`POSTGRES_PASSWORD` 对应，末尾的数据库名与 `ORCHESTRATOR_DB_NAME` 对应。使用包含特殊字符的密码时，连接串中的密码需要做 URL 编码。

PostgreSQL 在首次初始化数据卷时创建用户和数据库。已有数据的部署需要在 PostgreSQL 中更新凭据，并同步调整应用配置。

### 访问地址与 GitHub 登录

使用默认端口并通过 `http://localhost` 访问时，`envs/backend.env` 可保留下列地址配置。`backend` 和 `nginx` 是容器间使用的主机名。对外访问的域名也需要列在 `ALLOWED_HOSTS` 中。

```dotenv
ALLOWED_HOSTS=localhost,127.0.0.1,backend,nginx
CSRF_TRUSTED_ORIGINS=http://localhost
LOCAL_HOST=http://localhost
SOCIAL_AUTH_GITHUB_KEY=your-github-client-id
SOCIAL_AUTH_GITHUB_SECRET=your-github-client-secret
SOCIAL_AUTH_GITHUB_SCOPE=read:user,user:email
```

GitHub OAuth App 的回调路径为 `/social/complete/github/`。本机默认端口的回调地址是 `http://localhost/social/complete/github/`。`LOCAL_HOST` 和 `CSRF_TRUSTED_ORIGINS` 使用浏览器看到的协议、域名和端口。`ALLOWED_HOSTS` 只填主机名。

自定义端口和 HTTPS 入口需要让 Django 收到浏览器访问的主机、端口和协议，并让 GitHub 回调使用同一个公开地址。当前 nginx 的 `/social/` 代理用 `$host` 转发 `Host`，该值只有主机名。使用非默认端口时，可在代理中改用 `$http_host` 保留端口，修改后重新构建应用镜像。通过外部代理终止 TLS 时，由可信代理传递原始协议，并在 Django 中启用对该协议头的识别。[nginx 配置](nginx/nginx.conf)

`AGNO_BASE_URL` 和 `AGNO_SERVICE_URL` 使用 `http://nginx:8000`，`WEB_PLATFORM_BASE_URL` 使用 `http://nginx`。这几个地址供容器间通信使用。Consul 的内部地址为 `consul:8500`，`CONSUL_TOKEN` 在默认配置下可以留空。启用 Consul ACL 后填写访问令牌。

### 文件上传与下载

使用文件功能时，在 `envs/backend.env` 中保留 `STORAGE_TYPE=s3`，并设置 `S3_ENDPOINT`、`S3_ACCESS_KEY`、`S3_SECRET_KEY`、`S3_BUCKET_NAME` 和存储服务对应的 `S3_REGION`。存储桶可以提前创建。`S3_BASE_PATH` 和 `S3_PREFIX` 可按存储布局填写。

`S3_ENDPOINT` 使用完整的 HTTP 或 HTTPS 地址。后端容器需要能访问该地址。网页直传文件时，浏览器也需要能访问该地址，存储桶的 CORS 设置需要允许 AirAgent 的网页来源。只体验文字对话时，S3 参数可以留空。

## 启动与日常操作

```sh
docker compose config --quiet
docker compose up -d --wait
docker compose ps
```

浏览器通过配置好的 nginx 地址访问 AirAgent。对外提供服务时，可以在前置代理配置 HTTPS，并通过防火墙限制 nginx 入口的访问范围。数据库、Redis 和 Consul 由 Compose 网络提供给应用。

修改环境变量或更换镜像后，再运行 `docker compose up -d --wait`，让 Compose 应用新配置。日常停机可以使用 `docker compose down`，数据继续保存在命名卷里。升级前可备份 PostgreSQL 和独立部署的对象存储。`docker compose down -v` 会删除 Compose 的数据卷。

## 常见问题

```sh
docker compose ps
docker compose logs --tail=100 nginx backend orchestration-service
```

| 现象 | 检查位置 |
| --- | --- |
| Compose 找不到环境文件或镜像 | 确认六份 `envs/*.env` 都已准备，镜像仓库名和标签与构建结果或发布版本一致。 |
| 网页出现 `502` | 查看后端和编排服务的容器状态与启动日志。 |
| GitHub 登录后跳回错误地址 | 对照 GitHub 回调地址和实际访问的协议、域名、端口，再检查 `/social/` 的代理设置。 |
| 登录或提交时出现 `DisallowedHost` 或 CSRF 错误 | 核对 `ALLOWED_HOSTS` 和 `CSRF_TRUSTED_ORIGINS`。 |
| 模型请求返回 `401` 或 `404` | 核对 API 密钥、端点和模型 ID。 |
| 编排服务无法连接数据库或后端 | 核对 `PGDB_URL`、数据库凭据和 `platform-auth.env` 中的令牌。 |
