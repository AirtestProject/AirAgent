# coding=utf-8
"""full 运行模式（默认）的应用装配。

与 :mod:`session_readonly_app` 对称：两种运行模式各有独立装配模块，入口
:mod:`agentos_main` 只按 ``RUN_MODE`` 选择模块并导出 ``app``。

full 模式承担全部业务能力：编排 workflow、``/runs``、``/continue``、HITL、mailbox、
可选 webhook、session fork、skill 预置、Redis 事件流、tracing/Langfuse、优雅关闭、
HITL 过期清理、checkpoint 清理、agent 同步调度器、token_usage / mailbox /
记忆提供与记忆反馈内部表建表、执行观察者配置加载等。

业务模块的导入放在本模块顶层：本模块只在 full 模式下被导入，只读进程不会加载
这棵编排依赖树。
"""

from __future__ import annotations

import base64
import os
from collections.abc import Sequence
from typing import TYPE_CHECKING

import httpx
from agno.os import AgentOS
from agno.utils.http import set_default_async_client, set_default_sync_client
from agno.utils.log import log_exception, log_warning
from fastapi import FastAPI
from openinference.instrumentation.agno import AgnoInstrumentor
from opentelemetry import trace as trace_api
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

from agent_mailbox.api import get_agent_mailbox_router
from agent_mailbox.store import configure_engine as _configure_mailbox_engine
from api.continue_background_router import get_continue_background_router
from api.hitl_resume import get_hitl_resume_router
from api.session_fork_router import get_session_fork_router
from api.session_runs_threaded import apply_session_runs_threaded
from api.session_status_router import register_session_status_routes
from api.cloud_digital_worker_router import get_cloud_digital_worker_router
from billing.db.engine import configure_engine as _configure_token_usage_engine
from billing.db.engine import configure_sessions_table
from configuration import Configuration, get_active_config
from db.agent_run_checkpoint import configure_repository
from diagnostics.event_loop_watchdog import install_event_loop_watchdog
from lifespan import create_agent_sync_lifespan, install_agent_sync_lifespan
from extensions.lifecycle import configure_extensions
from redis_event_stream import build_redis_event_stream
from registry.store import InMemoryAgentStore
from registry.sync import AgentSyncScheduler
from sandbox import preload_sandbox_configs
from utils.cancel_user_context import register_cancel_user_context_middleware
from utils.workflow_cancellation import configure_workflow_cancellation
from utils.graceful_shutdown import (
    get_graceful_shutdown_manager,
    register_health_probe_routes,
)
from utils.json_codec import configure_json_codec
from digital_worker.http_client import install_digital_worker_http_clients
from digital_worker.jwt_token_issuer import init_jwt_issuer
from workflow.orchestration_workflow import OrchestrationWorkflow
from webhook_dispatch import build_webhook_bindings, load_webhook_sources

if TYPE_CHECKING:
    from agno.agent import Agent
    from agno.team import Team
    from agno.workflow import Workflow


def _setup_tracing() -> TracerProvider | None:
    """初始化 OTLP/Langfuse tracing 并安装 agno instrumentor。

    tracing 依赖 Langfuse 的端点与密钥环境变量。任一未配置时降级为**不启用**
    tracing：只打一条 warning 日志并返回 ``None``，既不创建 provider/exporter，
    也不安装 instrumentor，避免把 span 上报到 ``None/api/public/otel`` 这种空地址、
    或带着 ``None:None`` 的空鉴权头持续失败刷屏。

    Returns:
        已安装的 tracer provider；tracing 环境变量未配置完整时返回 ``None``。
    """
    missing = [
        name
        for name in (
            "LANGFUSE_BASE_URL",
            "LANGFUSE_PUBLIC_KEY",
            "LANGFUSE_SECRET_KEY",
        )
        if not (os.getenv(name) or "").strip()
    ]
    if missing:
        log_warning(
            "tracing 未启用：缺少环境变量 %s，跳过 OTLP/Langfuse 初始化",
            ", ".join(missing),
        )
        return None

    langfuse_auth = base64.b64encode(
        f"{os.getenv('LANGFUSE_PUBLIC_KEY')}:{os.getenv('LANGFUSE_SECRET_KEY')}".encode()
    ).decode()
    os.environ["OTEL_EXPORTER_OTLP_ENDPOINT"] = (
        f"{os.getenv('LANGFUSE_BASE_URL')}/api/public/otel"
    )
    os.environ["OTEL_EXPORTER_OTLP_HEADERS"] = f"Authorization=Basic {langfuse_auth}"

    tracer_provider = TracerProvider()
    tracer_provider.add_span_processor(
        BatchSpanProcessor(
            OTLPSpanExporter(),
            max_queue_size=2048 * 3,      # 内存中最多缓存的 span 数量，超过后会丢弃旧的
            max_export_batch_size=512,    # 每次导出的最大 span 数量
            schedule_delay_millis=5000,   # 定时导出的间隔时间，单位毫秒
            export_timeout_millis=30000,  # 导出超时时间，单位毫秒
        )
    )
    trace_api.set_tracer_provider(tracer_provider)

    # 续跑 trace 补丁必须在 instrumentor 之前安装：首轮写 trace ctx 依赖本补丁
    # 的包装位于 instrumentor 内层——instrumentor 每次 ``anext`` 后先 detach 再
    # yield，装在外层时 ``async for`` 拿到事件已取不到 span，首轮 traceparent
    # 写不进 metadata，HITL 续跑会另起一条 trace。
    from agno_continue_trace_patch import patch as patch_continue_trace

    patch_continue_trace()

    AgnoInstrumentor().instrument(tracer_provider=tracer_provider)
    return tracer_provider


def configure_memory_stores(config: Configuration) -> None:
    """配置记忆提供与记忆反馈两条链的内部状态存储。

    只在 full 模式装配时调用。两项都复用 ``config.db`` 已有的**同步**引擎在 agno 的
    ``"ai"`` schema 下建表，不新建连接池；未配置数据库（纯单测、无库部署）时显式
    ``configure_engine(None)`` 关闭存储，两条链 fail-closed，普通任务照常运行。

    这两个存储只放**本仓**的记账（提供上下文/发行 dispatch/观测 outbox 与反馈
    collection/发送证据/最终结果/outbox），不写平台业务表。

    只读会话模式不会导入本模块，因此不会触达这里的建表语句——这是"只读进程不执行
    记忆 DDL"的结构性保证，而不是运行期开关。

    Args:
        config: 当前生效配置。
    """
    configure_extensions(config)


def build_full_app(
    config: Configuration,
    *,
    enable_tracing: bool | None = None,
    name: str = "MultiAgentOrchestrator",
    extra_agents: Sequence[Agent] | None = None,
    extra_teams: Sequence[Team] | None = None,
    extra_workflows: Sequence[Workflow] | None = None,
) -> tuple[AgentOS, FastAPI]:
    """构造 full 运行模式的 AgentOS 实例与 FastAPI 应用。

    Args:
        config: 当前生效配置。
        enable_tracing: 是否初始化并上报 OTLP/Langfuse tracing；关闭时不修改
            OTLP 环境变量，生命周期也不执行 tracing 收尾。开启但 Langfuse 相关
            环境变量未配置完整时，同样降级为不启用 tracing 并打一条 warning。
        name: AgentOS 应用名称。
        extra_agents: 额外注册的智能体，不修改传入序列。
        extra_teams: 额外注册的团队，不修改传入序列。
        extra_workflows: 追加到内置工作流之后的工作流，不替换内置工作流，
            也不修改传入序列。

    Returns:
        ``(agent_os, app)``：前者供 ``serve`` 使用，后者即 ASGI 应用。
    """
    # 扩展必须在工作流构造前安装：扩展贡献的收尾步骤在构造期确定。
    from extensions.bootstrap import install_configured_extensions

    install_configured_extensions()
    webhook_sources = load_webhook_sources(config.webhook_sources)
    if enable_tracing is None:
        enable_tracing = config.enable_tracing

    set_default_async_client(
        httpx.AsyncClient(
            limits=httpx.Limits(
                max_connections=100,
                max_keepalive_connections=20,
            ),
            timeout=httpx.Timeout(
                timeout=60.0,
                connect=10.0,
            ),
            http2=False,
            follow_redirects=True,
        )
    )

    set_default_sync_client(
        httpx.Client(
            limits=httpx.Limits(
                max_connections=100,
                max_keepalive_connections=20,
            ),
            timeout=httpx.Timeout(
                timeout=60.0,
                connect=10.0,
            ),
            http2=False,
            follow_redirects=True,
        )
    )
    install_digital_worker_http_clients()

    # 启动期初始化数字员工 JWT 签发器：仅保存 claim 配置。私钥不在启动期加载——
    # 运行时由 acquire_signing_key 主动 Fernet 解密 agent_info.signing_key
    # （随"获取数字员工信息"接口返回的 private_key_encrypted）取得，请求级
    # ContextVar 缓存（见 digital_worker/jwt_token_issuer.py）。Fernet key 来自环境变量
    # DIGITAL_WORKER_FERNET_KEY。
    _jwt_cfg = get_active_config()
    init_jwt_issuer(
        issuer=_jwt_cfg.jwt_issuer,
        audience=_jwt_cfg.jwt_audience,
        ttl_seconds=_jwt_cfg.jwt_ttl_seconds,
    )

    # tracing 是可选能力：未配置 Langfuse 环境变量时 _setup_tracing 返回 None，
    # 后续生命周期按"未启用 tracing"处理（不执行 provider 收尾）。
    tracer_provider = _setup_tracing() if enable_tracing else None

    # 独立记录各套沙箱的降级状态；可选配置缺失不影响核心服务启动。
    preload_sandbox_configs()

    shutdown_manager = get_graceful_shutdown_manager()
    shutdown_manager.enabled = config.graceful_shutdown_enabled
    shutdown_manager.reject_requests_on_draining = config.graceful_shutdown_reject_requests
    # 陈旧条目闲置阈值（低于"最长合法静默期"下限时管理器会向上收敛并告警）。
    shutdown_manager.stale_entry_threshold_seconds = (
        config.graceful_shutdown_stale_entry_seconds
    )

    agent_store = InMemoryAgentStore()

    orchestration_workflow = OrchestrationWorkflow(
        agent_store=agent_store,
        db=config.db.get_db(),
    )

    # 仅构造并注入 checkpoint repository；DDL/反射必须在 FastAPI lifespan 内异步执行。
    _checkpoint_repository = None
    if config.db is not None:
        _checkpoint_db = config.db.get_db()
        _checkpoint_engine = getattr(_checkpoint_db, "db_engine", None)
        if _checkpoint_engine is not None:
            _checkpoint_repository = configure_repository(_checkpoint_engine)

    # ── Agent 同步调度器 ──
    # 定时从 MultiAgent 站点 API 同步在线 Agent 到 agent_store。
    _agent_sync_scheduler = AgentSyncScheduler(agent_store)

    # ── 应用生命周期 ──
    _agent_sync_lifespan = create_agent_sync_lifespan(
        shutdown_manager=shutdown_manager,
        agent_sync_scheduler=_agent_sync_scheduler,
        cancel_workflow_fn=orchestration_workflow.acancel_run,
        tracer_provider=tracer_provider,
        graceful_shutdown_timeout_seconds=config.graceful_shutdown_timeout_seconds,
        checkpoint_repository=_checkpoint_repository,
        checkpoint_workflow=orchestration_workflow,
    )

    webhook_bindings = build_webhook_bindings(
        webhook_sources, agent_store=agent_store, db=config.db.get_db(),
    )

    # ── 事件流安装点 ──
    # 配置了 Redis（EVENT_BUFFER_REDIS_URL）且客户端可构造时安装 RedisBufferEventStream
    # （异步适配器），否则返回 None、框架沿用内存事件流。必须经 AgentOS 的 event_stream
    # 形参安装（AgentOS.__init__ 会在 agents/workflows 初始化与 queue 接线之前调用
    # set_event_stream 并标记为显式配置），不再由 agno_monkey_patch 的启动补丁代劳。
    _event_stream = build_redis_event_stream()
    configure_workflow_cancellation()

    agent_os = AgentOS(
        name=name,
        agents=list(extra_agents) if extra_agents else None,
        teams=list(extra_teams) if extra_teams else None,
        workflows=[
            orchestration_workflow,
            *(binding.workflow for binding in webhook_bindings),
            *(extra_workflows or ()),
        ],
        db = config.db.get_db(),
        event_stream=_event_stream,
    )

    app = agent_os.get_app()
    install_agent_sync_lifespan(app, _agent_sync_lifespan)

    # ── 事件循环停顿诊断（最外层 lifespan）──
    # 必须在既有业务/框架生命周期安装之后再安装：诊断生命周期包在最外层，
    # 退出时先让内层完成排空与框架清理，再停止诊断。local-dev 复用本装配，
    # 因此无需在 local_dev_app 重复安装；session-read-only 不接入该能力。
    # 诊断资源只在 lifespan 进入后创建，构建 app 本身不产生线程、任务或文件。
    install_event_loop_watchdog(
        app,
        config.event_loop_watchdog,
        run_mode=config.run_mode.value,
    )

    register_health_probe_routes(app, shutdown_manager)

    # ── Token 开销统计 ──
    # 用项目同一份 PostgresDb 引擎建表并启用 token_usage_log / token_usage_daily 写入。
    # 之所以在启动入口统一 configure_engine：
    #   - 仅当 config.db 已配置时才启用，未配置 db 的环境（如纯单测）静默跳过；
    #   - 引擎共享 PostgresDb 已有的连接池，无需额外管理。
    if config.db is not None:
        try:
            _db_instance = config.db.get_db()
            if hasattr(_db_instance, "db_engine") and _db_instance.db_engine is not None:
                _configure_token_usage_engine(_db_instance.db_engine)
                # agno PostgresDb 默认使用 "ai" schema，sessions 表位于 ai 下，
                # 而 token_usage 表在 public 下，需要显式指定 schema 以便跨 schema JOIN。
                configure_sessions_table("agno_sessions", schema="ai")
        except Exception:  # noqa: BLE001
            log_exception(
                "configure_token_usage_engine failed; token usage tracking disabled"
            )

    # ── 主 Agent mailbox（收件箱）──
    # 与 token_usage 的 configure_engine 同级：用项目同一份 PostgresDb 的**同步**引擎
    # 在 agno 的 "ai" schema 下建表（复用既有连接池，不新建）。未配置 db 的环境（纯单测）
    # 标记存储不可用：入站 5xx、drain 跳过 + 告警。
    if config.db is not None:
        try:
            _mailbox_db_instance = config.db.get_db()
            _mailbox_engine = getattr(_mailbox_db_instance, "db_engine", None)
            if _mailbox_engine is not None:
                _configure_mailbox_engine(_mailbox_engine)
            else:
                _configure_mailbox_engine(None)
        except Exception:  # noqa: BLE001
            log_exception("configure_mailbox_engine failed; agent mailbox disabled")
            _configure_mailbox_engine(None)
    else:
        _configure_mailbox_engine(None)

    # ── 记忆提供 / 记忆反馈的内部状态存储 ──
    # 与 mailbox 同级、在应用启动前配置：lifespan 启动时会拉起补报、清理、反馈三个
    # 执行体，执行体发现存储不可用会直接不启动，之后再配置不会补起。
    configure_memory_stores(config)

    # 入站投递端点：POST /api/mailbox/envelopes（mailbox 的唯一入站入口；路径按仓库约定
    # 使用 /api 前缀，与 /api/hitl/resume 一致）。该路径与 agno 原生路由无冲突，
    # 普通 include_router 即可。
    #
    # orchestrator 同时是**空闲会话唤醒的宿主**：message 信封声明 trigger_new_run（缺省真）时，
    # 入队后由 agent_mailbox.wakeup 判定"会话当前轮次是否已结束"，是则以该邮件渲染文本为输入
    # 脱离请求起一轮 run（判定与启动都在后台，不影响 202）。
    app.include_router(get_agent_mailbox_router(orchestrator=orchestration_workflow))

    # 拦截上游 cancel 请求中携带的用户信息（user_id / user_display_name / session_id），
    # 在 agno 处理 cancel 之前向事件流注入一条 RunCancelled 自定义事件。
    # 上游调用示例：
    #   POST /workflows/{wid}/runs/{rid}/cancel?user_id=u001&user_display_name=张三&session_id=s001
    register_cancel_user_context_middleware(
        app, deferred_workflow_id=str(orchestration_workflow.id),
    )

    # ── 远程子智能体 HITL 响应接收端点 ──
    # 端点逻辑位于 api/hitl_resume.py，采用工厂函数模式：
    # 通过 get_hitl_resume_router(orchestrator) 构造 APIRouter 并通过 app.include_router() 挂载。
    app.include_router(get_hitl_resume_router(orchestration_workflow))

    for binding in webhook_bindings:
        app.include_router(binding.router)
    app.state.additional_jwt_excluded_route_paths = tuple(
        route.path
        for binding in webhook_bindings
        if not binding.requires_user_jwt
        for route in binding.router.routes
    )

    # ── /continue background 能力路由 ──
    # 覆盖 agno 原生 continue_workflow_run，为 OrchestrationWorkflow 的 /continue 新增
    # background 参数（detached task 后台续跑 + /resume 重连）。端点逻辑位于
    # api/continue_background_router.py，由 ContinueBackgroundMixin 提供 acontinue_run
    # 的 background SSE 执行器。
    #
    # 关键：FastAPI 同路径路由首匹配优先。agno 原生 workflow router 已在 get_app() 内
    # 注册（先注册），普通 include_router 会输给原生。故此处把自定义路由的 routes
    # **prepend** 到 app.router.routes 头部，确保 /continue 命中本路由，而 agno 原生
    # /runs、/resume、/cancel 等其他路由不受影响（不同路径）。
    _continue_bg_router = get_continue_background_router(
        orchestration_workflow, settings=agent_os.settings
    )
    for _route in reversed(_continue_bg_router.routes):
        app.router.routes.insert(0, _route)

    # ── /sessions/{session_id}/fork session 级独立分叉路由 ──
    # 把整条对话复制成独立 WorkflowSession，分支从最后状态继续，与源互不影响。
    # 与 /continue?fork=true（run 级，同 session 内新建 run）正交。agno 原生 workflow
    # router 没有 session fork 端点，新路径无冲突，普通 include_router 即可。
    _session_fork_router = get_session_fork_router(
        orchestration_workflow, settings=agent_os.settings
    )
    app.include_router(_session_fork_router)

    # ── 云端数字员工预置端点 ──
    # 工厂函数构造 APIRouter 并挂载；/api/skill_digital_worker 为全新路径，无原生
    # 同路径冲突，直接 include_router 即可。端点接收数字员工 id + skill 列表，
    # 后台异步依次执行沙箱预置（创建沙箱 → 下载 skills → 后台启动
    # claude code agent），端点立即返回 202。
    app.include_router(get_cloud_digital_worker_router())
    register_session_status_routes(app, agent_os)

    # ── JSON 编解码引擎选择（orjson / 标准库 json）──
    # 由环境变量 JSON_CODEC 控制（orjson 为默认值，stdlib 用于一键回退）。
    # 落地两处：psycopg 的 jsonb 解码器、FastAPI 的默认 JSON 响应类。
    # 必须放在**所有路由注册之后**：响应类替换要遍历已注册的路由。
    # 详见 utils/json_codec.py 的模块说明。
    configure_json_codec(app)

    # ── 会话 runs 列表端点线程化 ──
    # agno 原生端点是 async 处理器，但本项目用同步 PostgresDb，读库 + jsonb 解码 +
    # from_dict + model_dump + JSON 编码全跑在事件循环上，高 QPS 时拖慢 SSE 推流。
    # 这里把整条链路移入 asyncio.to_thread 并直接返回预编码 Response，替换的是路由对象
    # 本身（不改 site-packages）。必须与 configure_json_codec 同级放在所有路由注册之后。
    # dbs 从 AgentOS 实例取（与构造 session router 用的是同一份字典）。
    apply_session_runs_threaded(app, agent_os.dbs)

    return agent_os, app


__all__ = ["build_full_app", "configure_memory_stores"]
