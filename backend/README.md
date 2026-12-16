# multi-agent

多智能体（AI 数字员工）平台后端。提供项目组、数字员工、会话编排、HITL 人工介入、自动化任务、评测与统计看板等能力。

本仓库是**纯后端**：前端构建产物（`templates/index.html` + `static/`）不随仓库提供，接口通过 `/api/`、`/agent/`、`/evaluate/` 暴露。

## 功能概览

| App | 职责 |
|---|---|
| `api` | 用户 / 项目组 / 部门 / 模型与价格 / 用户设置 / 技能平台 / 对象存储 / Webhook / JWT 令牌 |
| `agent` | 聊天会话、数字员工、多智能体编排接入（Agno）、HITL 人工审批、自动化定时任务、结果通知、统计看板、WebSocket |
| `evaluate` | 数字员工评测配置、周期评测分发、优化报告； |
| `incident_cases` | 历史案例库（bug / 非 bug 案例、草稿、归档） |

## 技术栈

- Python 3.10、Django 4.2、Django REST Framework、drf-yasg
- Channels 4 + Daphne/Uvicorn（ASGI，WebSocket：`/ws/agent/<group_name>/chat/`、`/stats/`）
- PostgreSQL（`default` + `orchestrator` 两个库）
- Redis（缓存、Channels layer、Celery broker）
- Celery 5 + django-celery-beat（DatabaseScheduler）
- Agno 编排服务（对话执行的实际后端）
- S3 兼容存储、GitHub OAuth（可选）、Consul（可选）
- Skills 平台（可选）：[iflytek/skillhub](https://github.com/iflytek/skillhub) 开源版，通过其 REST API v1 对接

## 目录结构

```
aiplatform/     Django 配置、ASGI 路由、Celery 入口、DB router
api/            基础数据与平台集成
agent/          核心业务：会话、数字员工、自动化任务、HITL、统计
evaluate/       评测与 L3 质量判定
incident_cases/ 历史案例库
agent/tasks/    Celery 任务（按业务拆分）
agent/management/commands/  运维命令（含周期任务注册）
nginx/          nginx 配置（静态托管 + 反向代理）
PERIODIC_TASKS.md           定时任务说明
requirements.txt
manage.py
```

## 快速开始

### 1. 依赖服务

启动前需要准备好：

- PostgreSQL（`default` 库；`orchestrator` 库由编排服务侧维护，Django 不会对它执行 migrate）
- Redis
- Agno 编排服务（不启动也能起 Web 服务，但对话无法执行）
- S3（文件与技能上传需要）
- SkillHub（可选，`SKILLS_PROVIDER=skillhub-oss` 时需要）：[iflytek/skillhub](https://github.com/iflytek/skillhub)

### 2. 安装依赖

```bash
python -m venv env
# Windows: env\Scripts\activate    Linux/macOS: source env/bin/activate
pip install -r requirements.txt
```

### 3. 配置环境变量

```bash
cp .env.example .env
```

按需填写 `POSTGRES_*`、`REDIS_HOST`、`AGNO_BASE_URL`、`S3_*` 等。

注意：`.env` 中**留空的键会被注入成空串并覆盖代码默认值**。用不到的整行删掉，不要写成 `KEY=`。

### 4. 初始化数据库

```bash
python manage.py migrate
```

### 5. 启动服务

HTTP + WebSocket（推荐 ASGI 服务器）：

```bash
daphne -b 0.0.0.0 -p 8080 aiplatform.asgi:application
# 或
uvicorn aiplatform.asgi:application --host 0.0.0.0 --port 8080
```

> nginx 的 `upstream` 默认是 `127.0.0.1:8080`，后端端口不一致时改 `nginx/default`。

Celery worker：

```bash
celery -A aiplatform worker -l info
```

> Windows 本地开发需加 `--pool=solo`（默认 prefork 池在 Windows 上不可用）。

Celery beat（周期任务）：

```bash
celery -A aiplatform beat -l info
```

> beat 启动时会自动注册开源必需的核心周期任务，详见 [PERIODIC_TASKS.md](PERIODIC_TASKS.md)。
> 也可手动执行 `python manage.py setup_core_periodic_tasks`。

### 7. 前端

仓库不包含前端产物。默认路由最后是 SPA catch-all，会渲染 `templates/index.html`：

- 方案 A：把前端构建产物放到 `templates/index.html`，静态资源放 `static/`（`STATIC_ROOT`）；
- 方案 B：前端独立部署，由 Nginx/网关把非 `/api/`、`/agent/`、`/evaluate/`、`/social/`、`/ws/` 的请求转发到前端。

未提供前端时，除 API 外的页面会返回 404。

仓库自带 [nginx/](nginx/) 配置（`nginx/default` + `nginx/nginx.conf`），在后端仓库根目录启动：

```bash
nginx -p nginx -c nginx.conf
nginx -p nginx -c nginx.conf -s reload
nginx -p nginx -c nginx.conf -s stop
```

nginx 监听 80，后端 uvicorn 监听 8080；访问 <http://localhost>。

仓库**未启用 CORS**，前后端跨域部署需在网关处理，推荐同域反向代理。

## 关键配置

| 变量 | 说明 | 默认 |
|---|---|---|
| `SECRET_KEY` | Django 密钥，生产必须显式设置 | 开发默认值 |
| `DEBUG` | `true` 开启调试 | `false` |
| `ALLOWED_HOSTS` | 逗号分隔域名 | 空 |
| `CSRF_TRUSTED_ORIGINS` | 逗号分隔，需带 scheme | 空 |
| `LOCAL_HOST` | 平台对外访问地址（含 scheme），用于生成会话/报告链接、Webhook 回调；留空时相关链接为空 | 空 |
| `POSTGRES_*` | 主库连接 | `aiplatform` / `postgres` / `localhost` |
| `ORCHESTRATOR_DB_NAME` | 编排库名 | `orchestrator` |
| `REDIS_HOST` | Redis 地址 | `redis://localhost:6379` |
| `CELERY_BROKER_URL` | Celery broker，留空回退 Redis | 空 |
| `CELERY_RESULT_BACKEND` | Celery result backend；核心任务均为 `ignore_result`，可留空 | 空 |
| `AGNO_BASE_URL` | Agno 编排服务 | `http://localhost:8001` |
| `AGNO_SERVICE_URL` | Agno API 地址，留空回退 `AGNO_BASE_URL` | 空 |
| `STORAGE_TYPE` | `s3` 或 `none` | `s3` |
| `S3_*` | 对象存储配置 | 空 |
| `TOKEN_SIGNING_MASTER_KEY` | 数字员工任务下发 JWT 的签名主密钥；留空回退 `SECRET_KEY` 派生 | 空 |
| `TOKEN_ISSUER` / `TOKEN_TTL_SECONDS` | 下发令牌的签发方 / 有效期（秒） | `qa-agent` / `3600` |
| `INTERNAL_IP_WHITELIST` | 私钥接口内网白名单（IP / CIDR，逗号分隔）；未配置时默认 `127.0.0.1` | `127.0.0.1` |
| `AGENT_TOKEN` | `bugagent_robot` 的 DRF Token（≤40 字符，主 Agent 使用）；migrate 时创建全部保留机器人账号并同步该 Token | 空 |
| `SKILLS_PROVIDER` | `none` / `http` / `skillhub-oss`（开源版 [iflytek/skillhub](https://github.com/iflytek/skillhub)） | `none` |
| `SKILLS_PLATFORM_URL` | 技能平台地址；`http` / `skillhub-oss` 必填 | 空 |
| `SKILLS_PLATFORM_TOKEN` | 平台令牌：`http` 走 `X-Access-Token`，`skillhub-oss` 走 `Authorization: Bearer` | 空 |
| `SKILLS_PLATFORM_DEFAULT_NAMESPACE` | 无命名空间的 SkillHub 技能默认 namespace | `global` |
| `SOCIAL_AUTH_GITHUB_*` | GitHub OAuth 登录（可选） | 空 |
| `EVAL_SCORING_BASE_URL` / `EVAL_SCORING_TOKEN` | 评测平台地址与令牌 | 空 |
| `CONSUL_HOST` / `CONSUL_TOKEN` | 服务发现（可选） | 空 |
| `AI_PLATFORM_NO_DOTENV` | 置 `1` 时完全不加载 `.env`（容器/CI 已注入环境变量） | 空 |

完整列表见 [.env.example](.env.example)。

## 接口与认证

- API 前缀：`/api/`、`/agent/`、`/evaluate/`
- WebSocket：`/ws/agent/<group_name>/chat/`
- 认证：Django Session、DRF Token、JWT；可选 GitHub OAuth（`/social/`）
- 前端默认 `auth` 模式（session cookie，不走 token）；开源构建默认只启用 GitHub 登录 `/social/login/github/`，OIDC / Google 默认关闭
- GitHub OAuth App 的回调地址需包含 `<LOCAL_HOST>/social/complete/github/`（本地为 `http://127.0.0.1/social/complete/github/`）
- 代码支持 OIDC 登录（`SOCIAL_AUTH_OIDC_*`），但未列入 `.env.example`，需要时自行补充
- 无内置健康检查端点；探活可请求任意受保护接口或由网关自行检查
- Django Admin 未挂载；Swagger/ReDoc 路由在 `aiplatform/urls.py` 中默认注释

## 测试

```bash
python manage.py test
```

测试进程不会加载 `.env`（避免本机配置污染测试库）。`requirements.txt` 里的 `tblib` 供并行测试使用。

## 部署清单

1. `DEBUG=false`，显式配置 `SECRET_KEY`、`ALLOWED_HOSTS`、`CSRF_TRUSTED_ORIGINS`
2. 执行 `python manage.py migrate`
3. 启动 ASGI 服务（Daphne/Uvicorn）
4. 启动 `celery worker` 与 `celery beat`
5. 确认 Redis、PostgreSQL、Agno、对象存储可达
6. 执行 `python manage.py collectstatic --noinput`，静态资源由 Nginx 或对象存储托管
7. Nginx/网关为 `/ws/` 配置 `Upgrade` / `Connection` 头，并处理跨域（仓库未启用 CORS）
8. 首次部署可执行 `python manage.py setup_core_periodic_tasks` 确认周期任务齐全
9. 日志默认写入运行目录的 `info.log` / `error.log`，按需接入采集或轮转

## 相关文档

- [PERIODIC_TASKS.md](PERIODIC_TASKS.md) — 核心定时任务与注册方式
- [.env.example](.env.example) — 环境变量模板
