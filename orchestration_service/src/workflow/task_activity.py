"""将工作流的整体任务状态异步同步到平台，不等同于单个员工的运行终态。"""

from __future__ import annotations

import threading
import time
from typing import Literal

from agno.utils.log import log_warning

from schema.task import TaskActivityTracker, TaskHITLInfo
from webapi import get_webapi_client


# 进程内递增时间戳的状态。使用 threading.Lock 而非 asyncio.Lock，原因：
# 1. 生成函数本身是同步的，不能 await；
# 2. 即便存在多线程后台任务调用本工具，仍能保证严格递增；
# 3. 在纯 asyncio 单线程环境下，加锁开销可忽略不计。
_TIMESTAMP_LOCK = threading.Lock()
_LAST_TIMESTAMP_NS = 0
_MAX_RETRIES = 3
_RETRY_INTERVAL_SECONDS = 10.0


def _next_update_timestamp_ns() -> int:
    """生成进程全局严格递增的纳秒时间戳。

    设计考量：
    - 直接 ``time.time_ns()`` 可能在同一时刻被多次调用得到相同值，
      或因系统时钟回拨出现非递增；这里在锁内追加 +1 兜底，保证严格递增。
    - 选择墙上时钟而非 ``time.monotonic_ns()``，是因为本字段除用于排序外，
      也便于后端日志按真实时间排查问题；纳秒精度足以避免冲突。
    """
    global _LAST_TIMESTAMP_NS
    with _TIMESTAMP_LOCK:
        now = time.time_ns()
        if now <= _LAST_TIMESTAMP_NS:
            now = _LAST_TIMESTAMP_NS + 1
        _LAST_TIMESTAMP_NS = now
        return now


def sync_task_activity(
    session_id: str | None,
    tracker: TaskActivityTracker,
    *,
    override_status: Literal["running", "review", "completed", "cancelled", "error"] | None = None,
    review: TaskHITLInfo | None = None,
    reason: str = "",
) -> None:
    """以 fire-and-forget 模式将任务状态同步到后端。

    时序说明：
    - ``timestamp`` 必须在本同步函数被调用的瞬间生成（而不是在内部
      ``_do_sync`` 协程实际执行 HTTP 请求时生成），否则在 fire-and-forget
      模型下，多次连续 sync 提交后，asyncio 任务实际执行顺序不可控，
      会导致后端按"最后到达者胜出"的语义错把更早的状态覆盖更晚的状态
      （直连数字员工模式下表现为最终任务状态停留在 running）。
    - 后端按 (session_id, timestamp) 维度判断：若收到的 timestamp 小于
      已存储的值，则丢弃本次更新。
    - HTTP 请求失败后最多重试 3 次，每次间隔 10 秒。同一次状态更新的所有
      尝试复用同一个 timestamp，防止旧状态重试覆盖更新的状态。

    Args:
        session_id: 工作流级别的 session 标识符。
        tracker: 任务状态追踪器，用于生成当前状态快照。
        override_status: 覆盖整体状态值。为 None 时从 tracker 自动推断。
        review: 本次 HITL 需要同步的人工介入详情。
        reason: 上报状态的原因。非空时透传给后端（如 HITL 响应超时取消上报
            ``"hitl timeout"``），便于后端区分取消来源；为空时后端不写入该字段。
    """
    import asyncio

    if not session_id:
        return

    # 会话 post-run run 内一律不上报：post-run run 与外层 run 同会话，而后端按
    # (session_id, timestamp) last-wins 记录任务状态（见下文），post-run 自身的
    # running / error 上报会覆盖外层 run 已上报的终态——把用户已经拿到成功终答的任务
    # 改写成失败（或在外层 run 失败、post-run 成功时反向改写成成功），也可能把状态
    # 卡在 running。这是唯一收口点：本函数的调用方横跨 workflow 步骤、事件适配层与
    # 数字员工代理，逐个加守卫必然漏；在此跳过可保证"会话任务状态只由外层 run 决定"。
    # 延迟 import：避免工具模块在导入期依赖特性包（post_run.runtime 不依赖本模块）。
    from post_run.runtime import is_post_run_run

    if is_post_run_run():
        return

    status = override_status or tracker.get_overall_status()
    detail = tracker.build_status_detail()
    if review is not None:
        detail.review = review

    # 在调用方的同步上下文中立即取号，确保 timestamp 顺序与事件发生顺序一致。
    timestamp = _next_update_timestamp_ns()

    async def _do_sync() -> None:
        client = get_webapi_client()
        for attempt in range(_MAX_RETRIES + 1):
            try:
                await client.activity.save_task_activity(
                    session_id,
                    status,
                    detail,
                    reason=reason,
                    timestamp=timestamp,
                )
                return
            except Exception as exc:  # noqa: BLE001
                if attempt >= _MAX_RETRIES:
                    log_warning(
                        f"sync_task_activity_failed, session_id={session_id}, "
                        f"status={status}, timestamp={timestamp}, "
                        f"attempts={attempt + 1}, error={exc}"
                    )
                    return
                log_warning(
                    f"sync_task_activity_retry, session_id={session_id}, "
                    f"status={status}, timestamp={timestamp}, "
                    f"retry={attempt + 1}/{_MAX_RETRIES}, error={exc}"
                )
                await asyncio.sleep(_RETRY_INTERVAL_SECONDS)

    asyncio.create_task(_do_sync())
