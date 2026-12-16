# 多阶段构建：先用完整镜像安装依赖，再拷贝到精简镜像，减小最终镜像体积
FROM python:3.12-slim AS builder

# 安装 uv（官方推荐方式，避免通过 pip 安装带来的版本不稳定问题）
COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

WORKDIR /app

# 优先复制依赖描述文件，利用 Docker 层缓存：依赖未变更时跳过耗时的安装步骤
COPY pyproject.toml uv.lock ./

# 将依赖安装到项目虚拟环境，运行阶段由 uv run 直接复用
# --link-mode copy：避免跨层硬链接失效问题（slim 镜像中 /tmp 与 /app 可能不同分区）
RUN uv sync --frozen --no-dev --no-install-project \
    --python python3.12 \
    --link-mode copy


# ---- 运行阶段 ----
FROM python:3.12-slim AS runtime

# 安装运行时系统依赖：
# - curl：供 K8s preStop hook 调用 /health/drain 端点
# - ripgrep：主 Agent 平台知识检索（QAPlatformKnowledgeTools.search_platform_knowledge）
#   硬依赖 rg，缺失时该工具报错而非静默失败，AgentOS 部署环境必须安装
#
# 常用排障命令（kubectl exec 进容器排查问题用）：
# - iputils-ping：ping，连通性探测
# - procps：top/ps/free，进程与内存状态
# - iproute2：ip/ss，替代 ifconfig/netstat 的网络工具
# - net-tools：netstat/route 等传统网络命令
# - lsof：端口与文件占用排查
# - tcpdump：抓包定位网络问题
#
# 调试工具（pip 依赖，由 builder 阶段 uv sync 装入 .venv，无需 apt）：
# - py-spy：进程级栈 dump/top。Linux 上通过 ptrace 附加目标进程，**必须**在
#   容器运行时授予 CAP_SYS_PTRACE 才能附加本进程（如 py-spy dump --pid 1）。
#   capability 是运行时属性，由容器运行时/kubelet 分配，**无法在 Dockerfile
#   中设置**。K8s 部署需在 pod/container spec 配置：
#       securityContext:
#         capabilities:
#           add: ["SYS_PTRACE"]
#   或本地 docker run --cap-add SYS_PTRACE。未配置时 py-spy 报权限错误而非崩溃。
RUN apt-get update && apt-get install -y --no-install-recommends \
        curl \
        ripgrep \
        iputils-ping \
        procps \
        iproute2 \
        net-tools \
        lsof \
        tcpdump && \
    rm -rf /var/lib/apt/lists/*

# 设置时区，避免日志时间戳混乱
ENV TZ=Asia/Shanghai \
    # 禁用 Python 字节码缓存，减少镜像层写入
    PYTHONDONTWRITEBYTECODE=1 \
    # 关闭输出缓冲，确保日志实时输出到 stdout（对容器日志采集友好）
    PYTHONUNBUFFERED=1 \
    # 将虚拟环境的 bin 目录置于 PATH 首位，使 fastapi 等命令直接可用
    PATH="/app/.venv/bin:$PATH" \
    # 工作目录添加到 PYTHONPATH，使 src/ 下的模块可直接 import
    PYTHONPATH="/app/src" \
    # tiktoken 词表缓存目录指向镜像内预置目录。agno 的上下文压缩在模型 id 不在
    # tiktoken 映射表时兜底 o200k_base，会去 openaipublic.blob.core.windows.net
    # 下载 3.6MB 词表：该请求无 timeout（出网受限时卡在 TLS 握手），且发生在
    # acount_tokens 内部会同步阻塞事件循环。默认缓存目录 /tmp/data-gym-cache 每次
    # 容器重建都为空，因此必须显式指向随镜像分发的预置目录。
    # 详见 assets/tiktoken_cache/README.md
    TIKTOKEN_CACHE_DIR="/app/.tiktoken-cache"

WORKDIR /app

# 从 builder 阶段复制已安装的虚拟环境
COPY --from=builder /app/.venv /app/.venv

# 预置 tiktoken 词表缓存（离线，避免运行期联网下载）：tiktoken 按 sha1(词表 URL) 查找
# 缓存文件并用 sha256 校验内容，因此本目录内容与 assets/tiktoken_cache/ 必须逐字一致。
# 放在业务源码之前复制：词表几乎不变，可复用构建层缓存。
COPY assets/tiktoken_cache/ /app/.tiktoken-cache/

# 构建期校验词表完整性（fail fast）：内容哈希与 openai_public.py 的 expected_hash 不符时，
# tiktoken 会删掉缓存文件并尝试联网下载，出网受限的集群里首个请求会直接失败；在构建期
# 拦住比带病上线好。哈希值与文件名同 tiktoken_ext/openai_public.py::o200k_base、
# assets/tiktoken_cache/README.md、tests/test_tiktoken_offline_cache.py，四处必须同步修改。
# 刻意写成单行：Dockerfile 续行拼接会保留续行的前导空格，多行 python -c 有缩进语法风险。
RUN python -c "import hashlib, pathlib; p = pathlib.Path('/app/.tiktoken-cache/fb374d419588a4632f3f557e76b4b70aebbca790'); assert p.is_file(), p; assert hashlib.sha256(p.read_bytes()).hexdigest() == '446a9538cb6c348e3516120d7c08b09f57c36495e2acfffe59a5bf8b0cfb1a2d'; print('tiktoken o200k_base vocab ok:', p.name, p.stat().st_size, 'bytes')"

# 平台知识本地降级知识库：沙箱不可用时 QAPlatformKnowledgeTools 读取该目录，
# 目录允许为空（也可由部署侧挂载覆盖），格式为 index.yaml + *.md
COPY docs/guides/ ./docs/guides/

# 复制应用源码（排除 .env，敏感配置应通过环境变量或挂载注入）
COPY src/ ./src/

# AgentOS 主服务端口
EXPOSE 8000

# 改用 uvicorn CLI 直接启动，以便配置 --timeout-graceful-shutdown。
# fastapi run 不支持该参数（其内部 _run 写死参数列表，不透传给 uvicorn.run）。
# 由于运行时的event会缓存在内存中，因此websocket重连时需要重连到对应的进程才行，
# 但fastapi/uvicorn没有这个机制，只能设置worker数量为1。
# --proxy-headers: uvicorn 默认 False，fastapi run 默认 True，显式开启以保持原行为，
#   确保经反向代理时 X-Forwarded-* 正确填充客户端真实信息。
# --timeout-keep-alive 75: 必须**大于** ingress-nginx 的 upstream-keepalive-timeout
#   （默认 60s）。否则 uvicorn 先关闭空闲连接、nginx 仍把它留在 upstream 连接池里，
#   复用该连接发送请求时会收到 RST（ingress 日志：recv() failed (104: Connection
#   reset by peer) while reading response header from upstream）。GET 会被 nginx 重试
#   掩盖，POST /workflows/.../runs 不可重试，客户端直接看到 502。线上已观测到该现象：
#   同一客户端到同一 pod 的上一次请求间隔 8s（> uvicorn 默认 5s），随后 POST 返回 502。
#   若 ingress 侧把 upstream-keepalive-timeout 调大，必须同步调大本值，保持本值更大。
# --timeout-graceful-shutdown 25: shutdown 时最多等 25s 让活跃连接/task 自然结束，超时则
#   强制 cancel 残留 task（主要是空闲 SSE 长连接）并干净退出。必须小于 K8s
#   terminationGracePeriodSeconds（默认 30s），避免进程被 SIGKILL 硬杀。PYTHONPATH 已在
#   ENV 中设为 /app/src，import string 用 src.agentos_main:app。
CMD ["uvicorn", "src.agentos_main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1", "--proxy-headers", "--timeout-keep-alive", "75", "--timeout-graceful-shutdown", "25"]
