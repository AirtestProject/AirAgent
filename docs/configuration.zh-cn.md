# 配置参考

[English](configuration.md) · [快速开始](getting-started.zh-cn.md) · [Docker Compose 部署](../deploy/docker/README.zh-cn.md)

这份文档面向使用公开版 AirAgent 的部署者。环境变量表以公开 Compose 模板为准，前端配置和应用 YAML 以公开源码为准。使用登录、文件上传或链路追踪等功能时，可以直接查对应的配置项。

## 配置文件放在哪里

| 配置位置 | 读取方 | 修改后如何生效 |
| --- | --- | --- |
| `deploy/docker/.env` | Compose，用来填入镜像、标签和宿主机端口 | 在 `deploy/docker` 运行 `docker compose up -d --wait`。 |
| `deploy/docker/envs/*.env` | 对应容器，从同名的 `.env.example` 创建 | 运行 `docker compose up -d --wait`，让 Compose 应用新的容器环境。 |
| `frontend/src/app/config/app.config.ts`、`frontend/src/environments/` | Angular，在构建时读取 | 重新构建并部署应用镜像。 |
| `orchestration_service/src/config/app.example.yaml` | 编排服务的 YAML 模板，镜像将它放到 `src/config/app.yaml` | 使用自定义配置时挂载 YAML，并通过 `APP_CONFIG_FILE` 指定容器内路径。修改挂载文件后重启读取该文件的编排容器。 |

Compose 的 `environment` 会覆盖同名的 `env_file` 变量。同一个服务读取多份 `env_file` 时，排在后面的文件覆盖排在前面的文件。`platform-auth.env` 在后端和编排容器中最后读取。后端直接从源码启动时也支持 `backend/.env`，已设置的进程环境变量优先。设置 `AI_PLATFORM_NO_DOTENV=1` 可以关闭对 `backend/.env` 的读取。

## Compose 与共享环境

### 镜像和端口

以下变量放在 `deploy/docker/.env`。执行 Compose 命令的终端里如果已经设置了同名变量，终端的值优先。

| 变量 | 默认值 | 用途 |
| --- | --- | --- |
| `QA_AGENT_IMAGE` | `qa-agent` | 应用镜像仓库名，可填写带仓库和命名空间的完整路径。 |
| `QA_AGENT_VERSION` | `latest` | 应用镜像标签。使用本地构建的镜像时，填写构建所用的标签。 |
| `NGINX_HTTP_PORT` | `80` | 浏览器访问 nginx 的宿主机端口。变更时同步检查登录回调地址。 |
| `DOCKERHUB_MIRROR` | `docker.io` | PostgreSQL、Redis 和 Consul 的镜像仓库前缀。填写前缀时省略协议和末尾斜线。 |

从源码构建时，构建脚本还读取 `REGISTRY` 和 `IMAGE` 来生成镜像名。`FRONTEND_BUILD_CONFIGURATION` 选择 Angular 构建配置，默认 `production`。`NODE_MAX_OLD_SPACE_SIZE` 控制前端构建时 Node.js 堆上限，默认 `16384` MiB。[构建命令](../deploy/docker/README.zh-cn.md#应用镜像)

### 运行环境与服务间认证

| 文件 | 变量 | 模板值与用途 |
| --- | --- | --- |
| `common.env` | `TZ` | `Asia/Shanghai`，容器时区。 |
| `common.env` | `ENV` | `prod`，编排服务选择运行环境时使用。 |
| `common.env` | `PYTHONUNBUFFERED` | `1`，便于及时看到 Python 的标准输出和错误日志。 |
| `platform-auth.env` | `AGENT_TOKEN` | 部署时填写。后端通过它初始化平台服务账号的令牌，长度为 1 到 40 个字符且无空白。 |
| `platform-auth.env` | `WEB_PLATFORM_TOKEN` | 保留 `${AGENT_TOKEN}`。编排服务用同一个令牌请求后端的平台接口。 |

密码、令牌和服务密钥保存在部署环境的 `.env` 文件中。[随机值生成命令](../deploy/docker/README.zh-cn.md#生成随机密码和密钥)

### PostgreSQL 和 Redis

以下变量放在 `envs/databases.env`。

| 变量 | 模板值 | 用途 |
| --- | --- | --- |
| `POSTGRES_DB` | `aiplatform` | 后端业务数据库名。 |
| `ORCHESTRATOR_DB_NAME` | `orchestrator` | 编排数据库名。PostgreSQL 初始化脚本会创建该库，编排服务负责初始化表结构。 |
| `POSTGRES_USER` | `qa_agent` | PostgreSQL 用户名。 |
| `POSTGRES_PASSWORD` | 部署时填写 | PostgreSQL 密码。已有数据卷时，密码更新需要在数据库中同步执行。 |
| `POSTGRES_HOST`、`POSTGRES_PORT` | `postgres`、`5432` | 后端连接 PostgreSQL 时使用的地址和端口。 |
| `PGDB_URL` | 部署时填写连接串中的密码 | 编排服务使用的连接串，以 `postgresql+psycopg://` 开头。用户名和密码与 `POSTGRES_USER`、`POSTGRES_PASSWORD` 对应，库名与 `ORCHESTRATOR_DB_NAME` 对应。密码含特殊字符时，连接串中的密码使用 URL 编码。 |
| `REDIS_HOST` | `redis://redis:6379/0` | Django 缓存和 Channels 消息层使用的 Redis 地址。 |
| `CELERY_BROKER_URL` | `redis://redis:6379/0` | Celery 发送和获取后台任务的地址。 |
| `EVENT_BUFFER_REDIS_URL` | `redis://redis:6379/0` | 编排服务使用 Redis 保存运行事件并协调进程间操作。 |

## 前端

Compose 中，nginx 提供编译后的 Angular 页面和后端代理。前端设置会进入浏览器可下载的静态文件，密钥和服务令牌由后端或编排服务读取。

| 文件或配置项 | 用途 |
| --- | --- |
| `src/app/config/app.config.ts` 的 `serverHost` | 后端请求的基地址。公开模板为空，浏览器使用当前站点的地址，Compose 由 nginx 转发请求。 |
| `auth.mode`、`auth.providers` | 控制网页登录入口。公开版使用 `auth` 模式，并显示 GitHub 登录。各提供方通过 `enabled` 显示入口，通过 `loginPath` 指定登录路径。GitHub 客户端凭据在后端配置。 |
| `features` | 控制对话、任务看板、测试报告、资源中心等页面入口。 |
| `dataDashboard`、`testReport`、`resourcePages`、`projectConfigPages` | 控制各模块下的页面或子功能。相关服务和用户权限仍由后端配置。 |
| `adminEmailDomains` | 前端管理员配置界面使用的邮件域名列表，按部署需要设置。 |
| `urls`、`contacts`、`placeholders` | 分别提供页面跳转地址、页面上的联系信息和输入示例。公开版可以保留空值。 |
| `src/environments/environment.prod.ts` | Angular `production` 构建使用的环境文件。它从 `APP_CONFIG` 读取后端地址和认证配置。用于网页跳转的 `webHost` 留空时使用当前站点地址。 |

前端路径以 `frontend/` 为起点。[公开前端配置](../frontend/src/app/config/app.config.ts) · [Angular 构建配置](../frontend/angular.json)

## 后端与 Celery

以下变量放在 `envs/backend.env`。后端 Web 服务和 Celery 共用这份文件，数据库和服务间令牌来自上面的共享文件。

### 站点、登录与进程

| 变量 | 模板值与用途 |
| --- | --- |
| `SECRET_KEY` | 部署时生成长随机值。Django 用它为会话和应用数据签名。 |
| `DEBUG` | `false`。开发时可开启调试，部署时保持关闭。 |
| `ALLOWED_HOSTS` | `localhost,127.0.0.1,backend,nginx`。填入允许访问的主机名，用逗号分隔，保留 `backend` 和 `nginx` 供容器间调用。 |
| `CSRF_TRUSTED_ORIGINS` | `http://localhost,http://127.0.0.1`。来源包含协议和主机，使用非默认端口时包含端口。多个来源用逗号分隔。 |
| `LOCAL_HOST` | `http://localhost`。后端生成会话链接等绝对地址时使用这个公开地址。 |
| `SESSION_COOKIE_AGE` | `604500` 秒。控制登录会话 Cookie 的有效期。 |
| `DATA_UPLOAD_MAX_NUMBER_FILES` | `1000`。限制 Django 在单次表单请求中接收的文件数量。 |
| `SOCIAL_AUTH_GITHUB_KEY`、`SOCIAL_AUTH_GITHUB_SECRET` | 网页使用 GitHub 登录时填写，分别取自 OAuth App 的 Client ID 和 Client Secret。 |
| `SOCIAL_AUTH_GITHUB_SCOPE` | `read:user,user:email`，GitHub OAuth 申请的权限范围。 |
| `ADMIN_USER` | 默认留空。需要指定管理员账号供相关流程识别时填写其邮箱。 |
| `WEB_CONCURRENCY`、`CELERY_CONCURRENCY` | 均为 `4`。分别控制 Web 进程数和 Celery 的并发数。 |

### 服务地址与可选功能

| 变量 | 模板值与用途 |
| --- | --- |
| `AGNO_BASE_URL`、`AGNO_SERVICE_URL` | `http://nginx:8000`。后端连接编排服务的容器内地址。 |
| `AGNO_MODE` | `workflows`，后端采用的编排调用模式。 |
| `AGNO_WORKFLOW_USE_SSE`、`AGNO_SSE_TIMEOUT` | `True` 和 `18000` 秒。工作流通过 SSE 回传进度，超时以秒为单位。 |
| `CONSUL_HOST`、`CONSUL_TIMEOUT` | `consul:8500` 和 `3` 秒。数字员工服务发现使用的 Consul 地址和请求超时。 |
| `CONSUL_TOKEN` | 默认留空。启用 Consul ACL 时填写访问令牌。 |
| `STORAGE_TYPE` | `s3`。使用文件功能时配置 S3 服务，文本体验可以保留空的 S3 凭据。 |
| `S3_ENDPOINT`、`S3_BUCKET_NAME`、`S3_REGION` | S3 服务的完整 HTTP 或 HTTPS 地址、存储桶名和区域，模板区域为 `us-east-1`。网页直传时，浏览器也需要能访问该地址。 |
| `S3_ACCESS_KEY`、`S3_SECRET_KEY` | 使用 S3 时填写访问凭据。 |
| `S3_BASE_PATH`、`S3_PREFIX` | 对象键的基础路径和前缀。按存储布局配置，有些接口使用基础路径，有些使用前缀。 |
| `TOKEN_SIGNING_MASTER_KEY` | 数字员工签名认证使用的主密钥。配置时与编排服务的 `DIGITAL_WORKER_FERNET_KEY` 取相同的值。 |
| `TOKEN_ISSUER`、`TOKEN_TTL_SECONDS` | `qa-agent` 和 `3600` 秒。后端签发的数字员工令牌的签发方和有效期。 |
| `INTERNAL_IP_WHITELIST` | 默认留空。按集成需要明确允许访问签名私钥接口的 IP 或 CIDR，多个值用逗号分隔。 |
| `SKILLS_PROVIDER` | `none`，关闭技能平台。接入时选择部署所用的提供方，例如 `http` 或 `skillhub-oss`。 |
| `SKILLS_PLATFORM_URL`、`SKILLS_PLATFORM_TOKEN`、`SKILLS_PLATFORM_DEFAULT_NAMESPACE` | 技能平台地址、访问令牌和默认命名空间。命名空间模板值为 `global`，地址和令牌按服务要求填写。 |
| `EVAL_SCORING_BASE_URL`、`EVAL_SCORING_TOKEN` | 接入外部评分服务时填写服务地址和认证令牌。 |
| `RESPONSE_CACHE_TTL` | `300` 秒，统计接口的响应缓存时长。 |
| `BREADTH_MAX_ACTIVE`、`BREADTH_BONUS_CAP` | `20` 和 `12`，统计评分中使用的活跃维度数量及广度加分上限。 |

[后端环境模板](../deploy/docker/envs/backend.env.example) · [后端设置](../backend/aiplatform/settings.py) · [登录与存储配置](../deploy/docker/README.zh-cn.md#访问地址与-github-登录)

## 编排服务

Compose 用同一镜像运行 `full` 和 `session-read-only` 两个编排容器。前者执行任务，后者为 nginx 分流的会话查询提供服务。`RUN_MODE` 由 `compose.yaml` 分别设置。两个容器都读取 `envs/orchestration.env`，只有 `full` 读取 `envs/orchestration-full.env`。

### 运行环境与模型

| 文件 | 变量 | 模板值与用途 |
| --- | --- | --- |
| `orchestration.env` | `WEB_PLATFORM_BASE_URL` | `http://nginx`，编排服务通过它访问后端。 |
| `orchestration.env` | `APP_CONFIG_FILE` | 默认留空，加载镜像自带的应用 YAML。使用自定义文件时填写容器内的绝对路径，并把文件挂载到读取它的容器。 |
| `orchestration.env` | `JSON_CODEC` | `orjson`。选择会话读取等路径的 JSON 编码器，可设为 `stdlib` 使用 Python 标准库。 |
| `orchestration.env` | `GRACEFUL_SHUTDOWN_ENABLED` | `false`。单机 Compose 由 Uvicorn 处理退出等待。需要启用应用层停机等待时，还需检查容器的停止宽限时间。 |
| `orchestration-full.env` | `OPENAI_API_KEY`、`OPENAI_BASE_URL` | 模型服务的密钥和兼容 OpenAI API 的地址。模板地址为 `https://api.openai.com/v1`。 |
| `orchestration-full.env` | `LLM_MODEL_NAME`、`FALLBACK_LLM_MODEL_NAME`、`TITLE_LLM_MODEL_NAME` | 覆盖 YAML 中的主模型、备用模型和会话标题模型 ID。填写所选服务支持的模型 ID。其他模型角色由 YAML 配置。 |
| `orchestration-full.env` | `ENABLE_TRACING` | `false`，控制链路追踪。启用时同时填写 `LANGFUSE_*`。 |
| `orchestration-full.env` | `LANGFUSE_BASE_URL`、`LANGFUSE_PUBLIC_KEY`、`LANGFUSE_SECRET_KEY` | Langfuse 的地址和项目密钥，用于接收编排服务的运行追踪。 |
| `orchestration-full.env` | `DIGITAL_WORKER_FERNET_KEY` | 默认留空。使用数字员工签名认证时，与后端的 `TOKEN_SIGNING_MASTER_KEY` 使用同一个值。 |

### 应用 YAML

配置按代码默认值、应用 YAML、受支持的环境变量依次合并。单机模板中的 `ENABLE_TRACING=false` 和 `GRACEFUL_SHUTDOWN_ENABLED=false` 会覆盖 YAML 中的同名功能设置。YAML 适合维护模型列表和按功能分组的设置，服务密钥通过对应的环境变量提供。

| YAML 配置项 | 用途与常用环境变量 |
| --- | --- |
| `models.catalog`、`models.roles` | `catalog` 定义可选模型、服务端 ID、输出 token 上限及别名。`roles` 为 `main`、`fallback`、`flash`、`title` 和 `vision` 分配模型，也可调整重试。`LLM_MODEL_NAME`、`FALLBACK_LLM_MODEL_NAME` 和 `TITLE_LLM_MODEL_NAME` 分别覆盖主模型、备用模型和会话标题模型的 `upstream_id`。 |
| `hitl` | 人工确认的等待时长、清理间隔和清理锁时长。`HITL_MAX_WAIT_SECONDS`、`HITL_REAPER_INTERVAL_SECONDS`、`HITL_REAPER_LOCK_TTL_SECONDS` 对应这三项。 |
| `agent_mailbox` | 会话邮箱的内容大小、消息配额、每批处理上限、领取超时和会话有效期。字段有 `AGENT_MAILBOX_` 环境变量，例如 `max_content_bytes` 对应 `AGENT_MAILBOX_MAX_CONTENT_BYTES`。 |
| `http.platform`、`http.digital_worker` | 平台请求的连接和请求超时、重试次数与退避时间，远程数字员工的读取超时。使用 `HTTP_CONNECT_TIMEOUT`、`HTTP_TIMEOUT`、`HTTP_RETRY_MAX_ATTEMPTS`、`HTTP_RETRY_BACKOFF` 和 `DIGITAL_WORKER_HTTPX_READ_TIMEOUT` 覆盖。 |
| `event_storage` | 事件大小限制和运行记录存储行为。`EVENT_BUFFER_MAX_EVENT_BYTES` 控制单条缓冲事件上限。`RUN_STORAGE_STRIP_EVENT_EXECUTOR_RUNS`、`RUN_STORAGE_DEDUPE_EXECUTOR_RUNS`、`AGENT_RUN_PERSIST_OFFLOAD`、`AGENT_CHECKPOINT_SKIP_SESSION_ROW` 调整运行记录与检查点的写入方式。 |
| `live_content_coalesce` | 合并相邻的实时内容事件。`LIVE_CONTENT_COALESCE_ENABLED`、`LIVE_CONTENT_COALESCE_MAX_EVENTS`、`LIVE_CONTENT_COALESCE_WINDOW_MS` 分别控制开关、批大小和等待毫秒数。 |
| `graceful_shutdown` | 停机等待、停机期间拒绝新请求、超时和过期记录清理。使用 `GRACEFUL_SHUTDOWN_ENABLED`、`GRACEFUL_SHUTDOWN_REJECT_REQUESTS`、`GRACEFUL_SHUTDOWN_TIMEOUT_SECONDS`、`GRACEFUL_SHUTDOWN_STALE_ENTRY_SECONDS` 覆盖。 |
| `checkpoint` | 运行恢复用的检查点清理和续跑锁。使用 `CHECKPOINT_ORPHAN_GRACE_SECONDS`、`CHECKPOINT_ORPHAN_SWEEP_INTERVAL_SECONDS` 和 `CONTINUE_LOCK_TTL_SECONDS` 覆盖。 |
| `multimodal` | 图片大小上限和远程图片下载超时。使用 `MULTIMODAL_MAX_IMAGE_BYTES` 和 `MULTIMODAL_IMAGE_FETCH_TIMEOUT` 覆盖。 |
| `diagnostics.event_loop_watchdog` | 检测事件循环卡顿，控制探测频率、采样和诊断日志轮转。相关环境变量使用 `EVENT_LOOP_WATCHDOG_` 前缀。 |
| `registry`、`redis` | 分别控制数字员工注册表同步和 Redis 健康检查的间隔。对应 `AGENT_SYNC_INTERVAL_SECONDS` 和 `REDIS_HEALTH_CHECK_INTERVAL`。 |
| `enable_tracing`、`digital_worker_enable_background` | 控制链路追踪和远程数字员工后台执行，对应 `ENABLE_TRACING` 与 `DIGITAL_WORKER_ENABLE_BACKGROUND`。 |
| `holiday_calendar_file` | 人工确认超时计算使用的节假日日历。YAML 内的相对路径以配置文件所在目录为基准，环境变量 `HOLIDAY_CALENDAR_CONFIG_PATH` 的相对路径以进程工作目录为基准。 |
| `extension_installers`、`webhook_sources`、`extra_config` | 分别声明要加载的扩展、Webhook 来源和模块配置文件。公开模板中均为空，使用对应集成时再配置。 |

例如，可以从模板复制一份 YAML，加长人工确认的等待时长，并为平台请求设置连接超时。

```yaml
hitl:
  max_wait_seconds: 172800
http:
  platform:
    connect_timeout: 5
```

### 可选沙箱

在 `sandbox.default_profile` 选择默认配置，在 `sandbox.profiles` 下定义各套沙箱。使用默认 `default` 配置时，可以在 `envs/orchestration-full.env` 中填写下表的环境变量。使用命名配置时，变量名按 `SANDBOX_<配置名大写>_` 匹配，例如 `release` 的 `SANDBOX_DEFAULT_IMAGE` 写成 `SANDBOX_RELEASE_DEFAULT_IMAGE`。

| 变量 | 用途 |
| --- | --- |
| `SANDBOX_NAMESPACE`、`SANDBOX_DEFAULT_IMAGE` | 沙箱使用的 Kubernetes 命名空间和默认执行镜像。 |
| `SANDBOX_SERVER`、`SANDBOX_SERVER_API_KEY` | 沙箱服务地址和认证密钥。 |
| `K8S_HOST`、`K8S_TOKEN` | Kubernetes API 地址和访问令牌。 |
| `S3_ENDPOINT`、`S3_BUCKET`、`S3_PREFIX`、`S3_REGION` | 沙箱工作区使用的对象存储地址、存储桶、前缀和区域，模板区域为 `us-east-1`。 |
| `S3_ACCESS_KEY`、`S3_SECRET_KEY` | 沙箱工作区的对象存储凭据。放在编排服务的环境文件中。 |

配置是否完整以所选沙箱的功能为准。各段的完整字段与默认值可在应用 YAML 模板中查看。[应用 YAML 模板](../orchestration_service/src/config/app.example.yaml) · [字段定义](../orchestration_service/src/settings/schema.py) · [编排环境模板](../deploy/docker/envs/orchestration-full.env.example)
