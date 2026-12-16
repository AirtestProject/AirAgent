"""框架取消与项目运行链路的衔接，统一首跑和续跑的流适配。

取消事实、安全点和原生成员级联属于框架，本模块只装配其 Redis 管理器，
把共享事实同步到项目动态子运行及来源元数据，并兼容 HITL 共享标记。
同步器不写数据库终态，也不强制中断协程；静默工具和人工等待期间仍需同步，
否则项目子运行无法及时退出。HITL 标记还保护框架清理后的旧续跑，不能仅因
启用原生 Redis 管理器就删除。

框架用 WorkflowCompleted 兼容事件标记取消流结束，项目 SSE 已有独立结束哨兵，
故在同一个流适配入口过滤成功尾事件，而不是再叠加一个生成器包装层。
"""

from __future__ import annotations

import asyncio
from typing import Any, AsyncIterator

from agno.run.cancel import (
    acancel_run, ais_cancelled,
    araise_if_cancelled, cancellation_manager_explicitly_set, set_cancellation_manager,
)
from agno.run.cancellation_management import RedisRunCancellationManager
from agno.utils.log import log_warning

from digital_worker.hitl.registry import get_hitl_registry
from utils.cancel_registry import get_cancel_registry
from utils.cancel_user_context import bind_cancel_reason


def configure_workflow_cancellation() -> None:
    """启动期复用共享连接安装框架管理器；未配置 Redis 或已有显式管理器时不替换。"""
    from utils.redis_client import get_async_redis_client, get_sync_redis_client

    if cancellation_manager_explicitly_set():
        return
    async_client = get_async_redis_client()
    sync_client = get_sync_redis_client()
    if async_client is not None and sync_client is not None:
        set_cancellation_manager(RedisRunCancellationManager(
            redis_client=sync_client,
            async_redis_client=async_client,
        ))


async def cancel_local_workflow(
    workflow_run_id: str | None,
    *,
    parent_run_id: str | None = None,
    reason: str = "workflow cancelled (cross-process)",
    source: str | None = None,
) -> None:
    """标记本进程的工作流、调用父级及全部派生运行，保留已有取消元数据。"""
    root = workflow_run_id or parent_run_id
    if not root:
        return
    registry = get_cancel_registry()
    if not await registry.get_cancel_source(root):
        if source is None:
            source = await get_hitl_registry().workflow_cancel_end_reason(root)
        with bind_cancel_reason(reason, source=source):
            await registry.mark_cancelled(root, reason)
    roots = {root}
    if parent_run_id:
        roots.add(parent_run_id)
    await asyncio.gather(*(acancel_run(run_id) for run_id in roots))
    await asyncio.gather(*(registry.cascade_cancel(run_id) for run_id in roots))


async def _sync_cancelled_workflow(run_id: str) -> bool:
    """读取共享取消事实；瞬时故障交给下一轮重试，不中断原执行体。"""
    try:
        registry = get_hitl_registry()
        if await ais_cancelled(run_id) or await registry.is_workflow_cancelled(run_id):
            source = await registry.workflow_cancel_end_reason(run_id)
            await cancel_local_workflow(run_id, source=source)
            return True
    except Exception as exc:
        log_warning(f"workflow cancel sync failed run_id={run_id}: {exc}")
    return False


async def araise_if_workflow_cancelled(run_id: str) -> None:
    """双写前检查框架状态及保留的旧取消标记，防止框架清理后旧续跑再次写入。"""
    await _sync_cancelled_workflow(run_id)
    await araise_if_cancelled(run_id)


async def _watch_workflow_cancellation(run_id: str, stopped: asyncio.Event) -> None:
    """无远程事件或人工等待期间仍按固定间隔同步取消。"""
    while not stopped.is_set():
        try:
            async with asyncio.timeout(0.5):
                await stopped.wait()
                return
        except TimeoutError:
            pass
        if await _sync_cancelled_workflow(run_id):
            return


async def _stop_watcher(task: asyncio.Task | None, stopped: asyncio.Event) -> None:
    """等待轮询任务结束，防止执行体退出后重新写入已清理的取消状态。"""
    stopped.set()
    if task is not None:
        await task


def _is_cancelled(run: Any) -> bool:
    """同时识别运行对象和旧数据字符串中的取消终态。"""
    status = getattr(run, "status", None)
    return str(getattr(status, "value", status)).lower() == "cancelled"


async def iter_with_workflow_cancellation(
    stream: AsyncIterator[Any], run_id: str | None, *, run: Any = None,
) -> AsyncIterator[Any]:
    """同步取消并过滤当前运行的成功尾事件，退出时等待同步器停止并关闭源流。

    Args:
        stream: 框架对象事件流；取消后仍消费到结束，保证续跑落库与清理执行。
        run_id: 当前工作流运行标识；子运行终态不影响当前运行。
        run: 可选的运行对象，用于未观察到取消事件时识别取消及修正内存历史。
    """
    watcher = None
    stopped = asyncio.Event()
    cancelled = False
    try:
        if run_id and not await _sync_cancelled_workflow(run_id):
            watcher = asyncio.create_task(
                _watch_workflow_cancellation(run_id, stopped),
                name=f"workflow-cancel:{run_id}",
            )
        async for event in stream:
            if run_id and getattr(event, "run_id", None) == run_id:
                event_name = getattr(event, "event", "")
                if event_name == "WorkflowCancelled":
                    cancelled = True
                elif event_name == "WorkflowCompleted" and (
                    cancelled or _is_cancelled(run)
                    or _is_cancelled(getattr(event, "run_output", None))
                ):
                    # 框架已将尾事件追加到运行对象；仅过滤传输仍会污染历史回放。
                    for output in (run, getattr(event, "run_output", None)):
                        events = getattr(output, "events", None)
                        if isinstance(events, list):
                            events[:] = [stored for stored in events if stored is not event]
                    await _stop_watcher(watcher, stopped)
                    watcher = None
                    continue
                if event_name in {
                    "WorkflowCompleted", "WorkflowCancelled",
                    "WorkflowError", "WorkflowPaused",
                }:
                    await _stop_watcher(watcher, stopped)
                    watcher = None
            yield event
    finally:
        try:
            await _stop_watcher(watcher, stopped)
        finally:
            await stream.aclose()
