# 快速开始

这份指南使用 `deploy/docker/compose.yaml` 在本机启动 AirAgent，并在网页里完成一次文字任务。全栈配置会同时启动 PostgreSQL、Redis 和 Consul。

## 准备工作

- Docker Engine 或 Docker Desktop，且 `docker compose version` 能显示 Compose v2。
- 本机的 `80` 端口可用。使用其他端口时，网页登录的回调地址也会变化。[端口与登录](../deploy/docker/README.zh-cn.md#访问地址与-github-登录)
- 一个兼容 OpenAI API 的模型服务。准备 API 地址、密钥和服务实际支持的模型 ID。
- 一个 GitHub OAuth App。首页地址填 `http://localhost`，回调地址填 `http://localhost/social/complete/github/`。创建后可以取得 Client ID 和 Client Secret。[GitHub OAuth App 创建说明](https://docs.github.com/en/apps/oauth-apps/building-oauth-apps/creating-an-oauth-app)

## 1. 构建应用镜像

在公开版源码的根目录运行。镜像会包含网页、后端和编排服务。

```sh
QA_AGENT_VERSION=local sh deploy/docker/build.sh
```

PowerShell 使用同一个标签。

```powershell
$env:QA_AGENT_VERSION = 'local'
.\deploy\docker\build.ps1
```

## 2. 从模板创建配置

进入 `deploy/docker`，为缺少配置文件的项目复制对应模板。

```sh
cd deploy/docker
for template in envs/*.env.example; do
  target=${template%.example}
  if [ ! -f "$target" ]; then cp "$template" "$target"; fi
done
```

PowerShell 也可以完成同样的操作。

```powershell
Set-Location deploy/docker
Get-ChildItem envs/*.env.example | ForEach-Object {
    $target = $_.FullName -replace '\.example$', ''
    if (-not (Test-Path -LiteralPath $target)) {
        Copy-Item -LiteralPath $_.FullName -Destination $target
    }
}
```

在 `deploy/docker/.env` 中设置 `QA_AGENT_VERSION=local`，使 Compose 选中刚构建的镜像。`QA_AGENT_IMAGE` 使用默认的 `qa-agent`。

| 文件 | 首次启动需要填写的值 |
| --- | --- |
| `envs/databases.env` | 为 `POSTGRES_PASSWORD` 生成随机密码，在 `PGDB_URL` 中使用同一密码。保留 `postgresql+psycopg://` 开头和模板里的编排数据库名。 |
| `envs/platform-auth.env` | 为 `AGENT_TOKEN` 生成一个不超过 40 字符的随机值，保留 `WEB_PLATFORM_TOKEN=${AGENT_TOKEN}`。 |
| `envs/backend.env` | 为 `SECRET_KEY` 生成一个长随机值。将 GitHub Client ID、Client Secret 分别填入 `SOCIAL_AUTH_GITHUB_KEY`、`SOCIAL_AUTH_GITHUB_SECRET`。 |
| `envs/orchestration-full.env` | 填写 `OPENAI_API_KEY`、`OPENAI_BASE_URL`，取消 `LLM_MODEL_NAME` 和 `FALLBACK_LLM_MODEL_NAME` 的注释，填入服务支持的模型 ID。两项可以使用同一个模型 ID。 |

数据库密码、平台令牌和 Django 密钥都可以在本地生成。[OpenSSL 和 Python 命令](../deploy/docker/README.zh-cn.md#生成随机密码和密钥)

其余值可以保留模板默认值。使用文件上传时，再配置 S3。[部署配置表](../deploy/docker/README.zh-cn.md#容器环境变量)

## 3. 启动并运行一个任务

在 `deploy/docker` 目录运行。

```sh
docker compose config --quiet
docker compose up -d --wait
docker compose ps
```

服务就绪后，在浏览器打开 [http://localhost](http://localhost)，使用 GitHub 登录。在对话页发起一条文字任务，例如「为网页登录功能列出三条测试用例」。页面出现执行进度和模型回答后，就完成了第一次运行。

如果登录或任务运行失败，可以从后端、编排服务和 nginx 的日志开始检查。[常见问题](../deploy/docker/README.zh-cn.md#常见问题)
