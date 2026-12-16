# coding=utf-8
"""FastAPI 应用生命周期管理模块。

提供工厂函数 create_agent_sync_lifespan，返回 FastAPI lifespan 异步上下文管理器。
通过参数注入的方式解耦与 ``full_app`` 模块级变量的隐式依赖。
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from settings import get_settings
from contextlib import asynccontextmanager

from fastapi import FastAPI
from agno.utils.log import log_exception

from digital_worker.http_client import close_digital_worker_http_clients


def install_agent_sync_lifespan(app: FastAPI, lifespan) -> None:
    """将业务生命周期放在框架生命周期内层，排空后才允许框架关闭数据库。

    Args:
        app: 已由 AgentOS 完成装配的应用。
        lifespan: 由 create_agent_sync_lifespan 返回的业务生命周期。
    """
    framework_lifespan = app.router.lifespan_context

    @asynccontextmanager
    async def _lifespan(app: FastAPI):
        async with framework_lifespan(app) as state:
            async with lifespan(app):
                yield state

    app.router.lifespan_context = _lifespan


def _resolve_session_sync(owner, session_id: str):
    """在线程池中同步读取 agno session，避免阻塞事件循环。

    agno 的 ``aget_session`` 在同步 db（本项目 ``postgresql+psycopg://``，见
    ``configuration.py``）下走 ``_storage.aread_session`` 的 else 分支，直接
    同步调用 ``db.get_session``（含 JSONB 解码），是“假异步”——``await`` 只等
    同步返回值，DB 读取 + ``json.loads`` 仍独占调用线程的 GIL。若该调用发生在
    事件循环线程（如后台 sweeper task），会冻结整个循环，导致 /health/ready
    探针超时、积压的 httpx ConnectTimeout 集中抛出、窗口期内无请求日志（py-spy
    抓到栈顶 ``json.raw_decode ← psycopg json_dump load ← sqlalchemy fetchone
    ← agno get_session ← aget_session ← sweep_checkpoint_orphans_once``）。

    故将 session 读取放进 ``asyncio.to_thread`` 线程池：同步 db 用同步
    ``get_session``；async db（``postgresql+psycopg_async``）下同步
    ``get_session`` 返回 coroutine 会被 agno 过滤成 None 进而误判孤儿，故
    检测到 async db 时回退到线程内 ``asyncio.run(aget_session)``（线程池线程
    无运行中的事件循环，``asyncio.run`` 安全）。

    Args:
        owner: ``Workflow`` 或 ``Agent`` 对象，提供 ``get_session`` /
            ``aget_session`` / ``_has_async_db``（Workflow）或经
            ``agno.agent._init.has_async_db`` 判定（Agent）。
        session_id: 待读取的 session 标识。

    Returns:
        agno session 对象或 None（读取失败/不存在）。
    """
    # Workflow 提供 _has_async_db；Agent 走 agno.agent._init.has_async_db。
    if hasattr(owner, "_has_async_db"):
        is_async_db = owner._has_async_db()
    else:
        from agno.agent._init import has_async_db

        is_async_db = has_async_db(owner)

    if not is_async_db:
        # 同步 db：直接同步读，整个调用已在 to_thread 线程内，不阻塞事件循环。
        return owner.get_session(session_id=session_id)

    # async db：线程池线程无运行循环，asyncio.run 安全；不能调同步 get_session
    # （会返回 coroutine 被误判）。在线程内起临时循环跑 aget_session。
    return asyncio.run(owner.aget_session(session_id=session_id))


def _judge_orphan_sync(coordinate, workflow, main_agent) -> bool:
    """在线程池中同步判定单个 checkpoint 坐标是否为应清理的孤儿。

    session 读取（含 DB + JSONB 解码）经 ``_resolve_session_sync`` 已在线程池
    线程执行；``get_run`` / ``messages`` / ``status`` 均为已加载 session 的纯
    内存属性访问，无需再触 DB。整段逻辑无 ``await``，可安全在 to_thread 中运行。

    Args:
        coordinate: 待判定的 checkpoint 坐标。
        workflow: OrchestrationWorkflow，用于读取 workflow session。
        main_agent: LoopOrchestrationAgent，用于读取 agent session；为 None
            表示无法判定 agent run 存活，直接判孤儿。

    Returns:
        bool: True 表示该坐标为孤儿，应删除。
    """
    from agno.run.base import RunStatus

    workflow_session = _resolve_session_sync(
        workflow, coordinate.workflow_session_id
    )
    workflow_run = (
        workflow_session.get_run(coordinate.workflow_run_id)
        if workflow_session is not None
        else None
    )
    if workflow_run is None or main_agent is None:
        return True

    agent_session = _resolve_session_sync(main_agent, coordinate.session_id)
    agent_run = (
        agent_session.get_run(coordinate.run_id)
        if agent_session is not None
        else None
    )
    if agent_run is None:
        return True

    messages = agent_run.messages or []
    has_marker = (
        0 < coordinate.message_index <= len(messages)
        and getattr(
            messages[coordinate.message_index - 1],
            "checkpoint_status",
            None,
        )
        is not None
    )
    if not has_marker and agent_run.status not in {
        RunStatus.pending,
        RunStatus.running,
        RunStatus.paused,
    }:
        return True
    return False


async def sweep_checkpoint_orphans_once(
    repository,
    workflow,
    *,
    cutoff: datetime,
    page_size: int = 200,
) -> int:
    """清理一页已超过 grace period 的 checkpoint 孤儿记录。

    孤儿判定（agno session 读取 + JSONB 解码）经 ``_judge_orphan_sync`` 包入
    ``asyncio.to_thread`` 在线程池执行，避免冻结事件循环；``repository`` 的
    ``list_sweep_candidates`` / ``delete_exact`` 自身已用 to_thread 包裹同步
    DB 操作，保持 await 调用不变。
    """
    deleted = 0
    main_agent = getattr(workflow, "_loop_orchestration_agent", None)
    cursor = None
    while True:
        coordinates = await repository.list_sweep_candidates(
            cutoff,
            limit=page_size,
            after=cursor,
        )
        if not coordinates:
            break
        for coordinate in coordinates:
            # 判定逻辑（含 agno session 同步读取）在线程池执行，不阻塞事件循环。
            remove = await asyncio.to_thread(
                _judge_orphan_sync, coordinate, workflow, main_agent
            )
            if remove:
                deleted += await repository.delete_exact(
                    coordinate.session_id,
                    coordinate.run_id,
                    coordinate.message_index,
                )
        cursor = coordinates[-1]
        if len(coordinates) < page_size:
            break
    return deleted


def create_agent_sync_lifespan(
    *,
    shutdown_manager,
    agent_sync_scheduler,
    cancel_workflow_fn,
    tracer_provider,
    graceful_shutdown_timeout_seconds: float,
    checkpoint_repository=None,
    checkpoint_workflow=None,
):
    """创建 FastAPI 应用生命周期管理异步上下文管理器。

    通过工厂函数模式将依赖（shutdown_manager、sync scheduler、workflow cancel
    回调、graceful shutdown 超时）显式注入，消除对 ``full_app`` 模块级变量的
    隐式依赖。

    启动时：
      - 开始接收请求（shutdown_manager.begin_running）
      - 启动 Agent 同步调度器（从 MultiAgent API 定时同步在线 Agent）
      - 启动数字员工 HITL reaper（统一处理 Redis pending 超时）
      - 启动记忆提供补报执行体（把 outbox 里未交付的观测事实投递给平台）
      - 启动记忆提供清理执行体（推进提供上下文的终态、失联与保留窗口）
      - 启动记忆反馈投递执行体（把反馈 outbox 中的事件投递给平台）
      - 设置 OpenTelemetry 追踪器（trace_provider）

    关闭时：
      - 进入 draining 状态（拒绝新请求，等待正在执行的请求完成）
      - 停止 Agent 同步调度器
      - 停止 HITL reaper
      - 停止记忆提供补报、清理与记忆反馈投递三个执行体（cancel 后 await）
      - 等待 run 注册表与远程任务注册表均清空（graceful_shutdown_timeout_seconds），
        超时后记录两表清单并正常退出
      - 关闭数字员工专用连接池，异步关闭 tracer（仅一次，且早于框架关闭数据库）

    Args:
        shutdown_manager: GracefulShutdownManager 实例，提供 begin_running /
            begin_draining / wait_for_no_running_runs 等生命周期方法。
        agent_sync_scheduler: AgentSyncScheduler 实例，提供 start / stop 方法。
        cancel_workflow_fn: 可等待的取消回调（通常是
            orchestration_workflow.acancel_run），用于 HITL reaper 取消超时
            paused 工作流。
        graceful_shutdown_timeout_seconds: 优雅关闭时等待运行中任务完成的
            最大秒数。

    Returns:
        FastAPI 兼容的 lifespan 异步上下文管理器。
    """

    @asynccontextmanager
    async def _agent_sync_lifespan(app: FastAPI):
        """应用生命周期：启动时开始同步 + 启动 HITL 注册表清理任务；关闭时停止同步。"""
        checkpoint_sweeper_task = None
        if checkpoint_repository is not None:
            try:
                await checkpoint_repository.initialize()
                if checkpoint_workflow is not None:
                    grace_seconds = get_settings().checkpoint.orphan_grace_seconds
                    interval_seconds = get_settings().checkpoint.orphan_sweep_interval_seconds

                    async def _checkpoint_sweeper() -> None:
                        while True:
                            await asyncio.sleep(interval_seconds)
                            try:
                                cutoff = datetime.now(timezone.utc) - timedelta(
                                    seconds=grace_seconds
                                )
                                await sweep_checkpoint_orphans_once(
                                    checkpoint_repository,
                                    checkpoint_workflow,
                                    cutoff=cutoff,
                                )
                            except asyncio.CancelledError:
                                raise
                            except Exception:  # noqa: BLE001
                                log_exception("workflow checkpoint orphan sweep failed")

                    checkpoint_sweeper_task = asyncio.create_task(
                        _checkpoint_sweeper(),
                        name="workflow-checkpoint-orphan-sweeper",
                    )
            except Exception:  # noqa: BLE001
                # Agent 原生 marker 仍可工作；查询与恢复会通过 readiness 返回 503。
                log_exception("workflow checkpoint repository initialization failed")
        shutdown_manager.begin_running()
        agent_sync_scheduler.start()
        # 启动数字员工 HITL reaper：统一巡检 Redis pending 的 deadline 并推进
        # 超时 workflow 终态。各 pod 都启动任务，Redis 租约锁保证同一时刻只有
        # 一个 reaper 执行扫描。
        from digital_worker.hitl.reaper import start_hitl_reaper

        hitl_reaper_task = start_hitl_reaper(
            cancel_workflow_fn=cancel_workflow_fn,
        )

        from extensions.lifecycle import notify_startup, notify_shutdown
        from extensions.bootstrap import freeze_extensions

        freeze_extensions()
        await notify_startup()

        yield
        shutdown_manager.begin_draining()
        try:
            await agent_sync_scheduler.stop()
            if checkpoint_sweeper_task is not None and not checkpoint_sweeper_task.done():
                checkpoint_sweeper_task.cancel()
                try:
                    await checkpoint_sweeper_task
                except (asyncio.CancelledError, Exception):  # noqa: BLE001
                    pass
            if hitl_reaper_task is not None and not hitl_reaper_task.done():
                hitl_reaper_task.cancel()
                try:
                    await hitl_reaper_task
                except (asyncio.CancelledError, Exception):  # noqa: BLE001
                    pass
            await notify_shutdown()
        finally:
            # 排空等待以"run 注册表与远程任务注册表均清空"为完成条件（design D1/D4）：
            # 超时返回 False 时同样正常退出（超时详情由管理器的 log_error 输出）。
            try:
                await shutdown_manager.wait_for_no_running_runs(
                    graceful_shutdown_timeout_seconds,
                )
            finally:
                await shutdown_manager.stop_draining_log()
                try:
                    await close_digital_worker_http_clients()
                finally:
                    # tracer 只在收尾阶段异步关闭一次：业务 lifespan 包在框架 lifespan
                    # 内层，因此这里仍早于框架关闭数据库，span 导出不会撞上已关闭的 DB。
                    if tracer_provider:
                        await asyncio.to_thread(tracer_provider.shutdown)

    return _agent_sync_lifespan


__all__ = [
    "create_agent_sync_lifespan",
    "install_agent_sync_lifespan",
    "sweep_checkpoint_orphans_once",
]
