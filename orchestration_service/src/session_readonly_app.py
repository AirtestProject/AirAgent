# coding=utf-8
"""只读会话结果模式的应用装配。

部署背景（详见 ``docs/run-modes.md``）：读取会话结果的接口调用量很大，与
orchestration workflow 同进程运行会争抢事件循环与 DB 连接池。因此拆成两套
deployment，由 ingress 分流：

- ``full``：完整服务，接收全部请求（默认）；
- ``session-read-only``：只接收 ``/sessions`` 下的读接口。

本模块只装配「读」所需的能力：

- ``AgentOS``（框架原生 session 路由，从 DB 读取会话与 run）；
- ``utils.json_codec``（psycopg jsonb 解码器 + FastAPI JSON 响应类）；
- ``api.session_runs_threaded``（会话 runs 列表的线程化读取）。

刻意**不装配**（这些由 full 模式负责）：

- 优雅关闭（draining / 排空等待 / ``/health/drain``）与 run、远程任务注册表；
- kubernetes 探针 ``/health/live``、``/health/ready``：只读 deployment 不配置探针，
  框架自带的 ``/health`` 仍由 ``AgentOS`` 注册；
- HITL 过期清理（``digital_worker.hitl.reaper``）；
- checkpoint 仓储初始化与孤儿清理、token_usage / mailbox 建表；
- agent 同步调度器等外部接口调用；
- Redis 事件流、tracing / Langfuse 上报、AgentOS 启动遥测；
- 项目自定义写路由（mailbox / HITL resume / continue background / session fork /
  skill 预置）。

请求路径准入由 ingress 负责（本服务不做路径校验），因此框架原生的写路由仍然存在；
按约定只有 ``/sessions`` 的读请求会被转发到这里。
"""

from __future__ import annotations

from agno.os import AgentOS
from agno.utils.log import log_info
from fastapi import FastAPI

from api.session_runs_threaded import apply_session_runs_threaded
from api.session_status_router import register_session_status_routes
from configuration import Configuration
from extensions.bootstrap import freeze_extensions, install_configured_extensions
from utils.json_codec import configure_json_codec


def build_session_readonly_app(config: Configuration) -> tuple[AgentOS, FastAPI]:
    """构造只读会话结果模式的 AgentOS 实例与 FastAPI 应用。

    Args:
        config: 当前生效配置，必须带 ``db``——它是会话数据的唯一来源。

    Returns:
        ``(agent_os, app)``：前者供 ``serve`` 使用，后者即 ASGI 应用。

    Raises:
        RuntimeError: 未配置数据库，只读服务没有可读的数据源。
    """
    if config.db is None:
        raise RuntimeError(
            "只读会话结果模式（RUN_MODE=session-read-only）必须配置数据库（PGDB_URL）"
        )

    install_configured_extensions(read_only=True)
    freeze_extensions()
    agent_os = AgentOS(
        name="MultiAgentOrchestratorSessionReadOnly",
        db=config.db.get_db(),
        # 只读 pod 不执行 DDL：建表由 full 模式的 deployment 负责。
        auto_provision_dbs=False,
        # 关闭启动遥测上报：纯读服务不产生外部副作用。
        telemetry=False,
    )
    app = agent_os.get_app()
    register_session_status_routes(app, agent_os)

    # 与 full 模式相同的读路径优化，必须在所有路由注册完成之后应用。
    configure_json_codec(app)
    apply_session_runs_threaded(app, agent_os.dbs)

    log_info(
        f"AgentOS 以只读会话结果模式启动，run_mode={config.run_mode.value}，"
        "仅提供会话读取能力"
    )
    return agent_os, app


__all__ = ["build_session_readonly_app"]
