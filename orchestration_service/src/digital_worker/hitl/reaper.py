# coding=utf-8
"""数字员工 HITL 超时巡检与失联执行的兜底清理。

新协议（digital-worker-hitl-fast-path）下，数字员工 HITL 始终走 Redis signal 快路径，
等待用户期间 workflow 保持 ``running``，owner 协程轮询 Redis pending 状态。Redis 中的
``HitlSnapshot`` 带 TTL 兜底，但若用户永不响应，run 会一直挂在 running + SSE buffer +
DB 行 + 各类视图上。本 reaper 协程在 full 模式的 lifespan 启动时拉起，每
``REAPER_INTERVAL_SECONDS`` 秒扫描 ``hitl:by_workflow:*`` Set，对超过 ``deadline_at``
且未 cleaned 的 pending：

1. 原子投递 timeout signal（可覆盖未 claim 的 resume，但 resume_queued 需先度过
   30s claim 宽限期，避免把"接口已接受、owner 尚未轮询到"的按时响应误判为超时；
   不能覆盖已生效的 cancel/consumed）；
   owner 存活时轮询观察到 timeout 状态并完成本地退出。
2. 调 ``orchestration_workflow.acancel_run(workflow_run_id)`` 推进 DB、SSE 与 task
   activity 到 cancelled；其内部 ``cancel_pending_hitl`` 会再次投递 cancel signal
   并 fire-and-forget 通知远程数字员工 cancel，保证 owner pod 已死亡时仍能收尾。

reaper MUST NOT 仅投递 timeout signal 而不推进顶层终态。

多 pod 部署下各 pod 都跑 reaper，但每轮扫描前必须获取带 TTL 且可续租的 Redis
全局锁，避免多个 reaper 并行推进同一批 workflow；pod 异常退出后锁会自动过期。
"""

from __future__ import annotations

import asyncio
import math
import os
import time
from typing import Any, Callable, Coroutine
from uuid import uuid4

from agno.utils.log import log_debug, log_exception, log_info, log_warning
from settings import get_settings

from utils.cancel_user_context import bind_cancel_reason, bind_cancel_session_id
from digital_worker.hitl.config import read_hitl_max_wait_seconds
from digital_worker.hitl.registry import HitlStoreUnavailable, get_hitl_registry
from digital_worker.hitl.signal_protocol import (
    SIGNAL_STATE_WAITING,
    SIGNAL_STATE_RESUME_QUEUED,
    SIGNAL_STATE_TIMEOUT_QUEUED,
)
from utils.redis_client import get_async_redis_client

# 巡检间隔：默认 10 分钟。短于 ``HITL_MAX_WAIT_SECONDS`` 即可。
_REAPER_LOCK_KEY = "hitl:reaper:lock"

_RENEW_REAPER_LOCK_LUA = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('EXPIRE', KEYS[1], ARGV[2])
else
    return 0
end
"""

_RELEASE_REAPER_LOCK_LUA = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
else
    return 0
end
"""


def _read_reaper_interval_seconds() -> int:
    """读取共享巡检间隔，保留最低 60 秒的保护。"""
    return max(60, get_settings().hitl.reaper_interval_seconds)


def _read_reaper_lock_ttl_seconds() -> int:
    """读取 reaper 分布式锁租约时长，最低 30 秒。"""
    return max(30, get_settings().hitl.reaper_lock_ttl_seconds)


async def _scan_and_reap_unlocked(
    *,
    cancel_workflow_fn: Callable[[str], Coroutine[Any, Any, Any]],
    now: float | None = None,
) -> list[str]:
    """扫描所有数字员工 HITL pending，对超过 deadline 且未 cleaned 的投递 timeout
    并取消顶层 workflow。

    新协议（digital-worker-hitl-fast-path）下，数字员工 HITL 始终走 Redis signal 快路径，
    不再升级 paused。reaper 对到达 ``deadline_at`` 且尚未 cleaned 的 pending：
    1. 原子投递 timeout signal（可覆盖未 claim 的 resume，但 resume_queued 需先度过
       30s claim 宽限期，避免把按时响应误判为超时；不能覆盖已生效的 cancel）；
       owner 存活时轮询观察到 timeout 状态并完成本地退出。
    2. 调 ``cancel_workflow_fn(workflow_run_id)``（即 ``OrchestrationWorkflow.acancel_run``），
       绑定 ``reason="hitl timeout"``，推进 DB、SSE 与 task activity 终态；其内部
       ``cancel_pending_hitl`` 会再次投递 cancel signal（覆盖 timeout）并
       fire-and-forget 通知远程数字员工 cancel，保证 owner pod 已死亡时仍能收尾。

    reaper MUST NOT 仅投递 timeout signal 而不推进顶层终态。

    Args:
        cancel_workflow_fn: 异步 cancel 调用，输入 workflow_run_id。
            生产环境注入 ``orchestration_workflow.acancel_run``，由其负责信号、
            远端通知和工作流终态收尾；回调返回值不作为持久化成功的凭据。
        now: 当前时间戳（秒）。测试时可固定。

    Returns:
        已完成取消回调的 workflow_run_id 列表（去重），不表示远端已确认取消。
    """
    registry = get_hitl_registry()
    current = now if now is not None else time.time()
    if not math.isfinite(current) or current <= 0:
        log_warning(f"HITL reaper 跳过无效巡检时间 now={current}")
        return []
    cancelled_workflow_ids: set[str] = set()
    scanned_workflow_count = 0  # 本轮实际巡检的 workflow 数，用于常规巡检日志
    expired_workflow_count = 0  # 本轮判定超时的 workflow 数

    try:
        async for workflow_run_id, hitl_ids in registry.iter_pending_workflows():
            scanned_workflow_count += 1

            # 检查 Set 中所有 hitl_id 的 deadline_at；任一超时即投递 timeout + cancel workflow
            expired = False
            cancellation_source = "hitl_timeout"
            session_id: str | None = None
            for hitl_id in hitl_ids:
                try:
                    snap = await registry.load_pending(hitl_id)
                except HitlStoreUnavailable as exc:
                    # 单条快照不可读只跳过该条：reaper 是超时兜底，不能因为一条
                    # 损坏/读超时的 pending 让整批巡检停摆到下一轮。
                    log_warning(
                        f"HITL reaper 读取快照失败，跳过 hitl_id={hitl_id}: {exc}"
                    )
                    continue
                if snap is None:
                    continue
                if snap.hitl_id != hitl_id or snap.workflow_run_id != workflow_run_id:
                    log_warning(
                        f"HITL reaper 跳过归属不符的快照 "
                        f"workflow_run_id={workflow_run_id} hitl_id={hitl_id}"
                    )
                    continue
                if getattr(snap, "claim_settled", False):
                    try:
                        await registry.cleanup_hitl(hitl_id)
                    except Exception as error:
                        log_warning(
                            f"HITL reaper 清理已结算请求失败 hitl_id={hitl_id}: {error}"
                        )
                    continue
                if snap.signal_state in {"consumed", "owner_lost"}:
                    if (
                        not snap.signal_id
                        or not math.isfinite(snap.claim_lease_until)
                        or snap.claim_lease_until <= 0
                    ):
                        continue
                    try:
                        lost = await registry.expire_claim_lease(
                            hitl_id, snap.signal_id, current,
                            workflow_run_id=workflow_run_id,
                        )
                    except Exception as error:
                        log_warning(f"HITL claim 失联裁决失败 hitl_id={hitl_id}: {error}")
                        continue
                    if lost:
                        session_id = snap.session_id or None
                        cancellation_source = "owner_lost"
                        expired = True
                        log_warning(
                            f"HITL reaper 确认执行失联 workflow_run_id={workflow_run_id} "
                            f"hitl_id={hitl_id} step_id={snap.step_id} "
                            f"signal_id={snap.signal_id} "
                            f"claim_lease_until={snap.claim_lease_until} now={current}"
                        )
                        break
                    continue
                if snap.signal_state not in {
                    SIGNAL_STATE_WAITING, SIGNAL_STATE_RESUME_QUEUED,
                    SIGNAL_STATE_TIMEOUT_QUEUED,
                }:
                    continue
                # 优先用 snapshot 持久化的绝对 deadline_at 判定超时；缺失时退化为
                # created_at + max_wait_seconds（兼容旧 snapshot / 未设置 deadline 场景）。
                deadline_at = getattr(snap, "deadline_at", 0.0) or 0.0
                max_wait_seconds = (
                    snap.max_wait_seconds
                    if snap.max_wait_seconds is not None
                    else read_hitl_max_wait_seconds()
                )
                if not math.isfinite(deadline_at) or deadline_at < 0:
                    continue
                if deadline_at == 0:
                    created_at = snap.created_at
                    if (
                        not math.isfinite(created_at) or created_at <= 0
                        or not math.isfinite(max_wait_seconds)
                        or max_wait_seconds <= 0
                    ):
                        continue
                    deadline_at = created_at + max_wait_seconds
                is_expired = current >= deadline_at
                if is_expired:
                    session_id = snap.session_id or None
                    # 1. 原子投递 timeout signal：owner 存活时由轮询观察并本地退出；
                    #    timeout 可覆盖未 claim 的 resume，不能覆盖已生效的 cancel/consumed。
                    try:
                        enqueue_result = await registry.enqueue_hitl_signal(
                            hitl_id,
                            signal_type="timeout",
                            reason="hitl timeout",
                            now_ts=current,
                            deadline_at=deadline_at,
                        )
                    except Exception as exc:  # noqa: BLE001
                        log_warning(
                            f"HITL reaper 投递 timeout signal 失败 hitl_id={hitl_id}: {exc}"
                        )
                        continue
                    # enqueue 的 Lua 状态转换是超时判定的线性化点。只有 "ok"
                    # 表示该 HITL 仍在等待或 resume 尚未 claim，且 timeout 已实际生效。
                    # consumed/noop 说明用户响应已生效，missing 说明 consumer 已清理；
                    # 两者都不得继续把顶层 workflow 上报为 HITL 超时。
                    if enqueue_result != "ok":
                        log_info(
                            f"HITL reaper 跳过超时取消 workflow_run_id={workflow_run_id} "
                            f"hitl_id={hitl_id} result={enqueue_result}"
                        )
                        continue
                    log_warning(
                        f"HITL reaper 检测到超时 workflow_run_id={workflow_run_id} "
                        f"hitl_id={hitl_id} session_id={session_id} "
                        f"deadline_at={deadline_at} now={current}"
                    )
                    expired = True
                    break

            if not expired:
                # 未超时：常规巡检日志，便于运维确认 reaper 心跳正常
                log_debug(
                    f"HITL reaper 巡检 workflow_run_id={workflow_run_id} 未超时"
                )
                continue

            expired_workflow_count += 1
            if workflow_run_id in cancelled_workflow_ids:
                continue
            try:
                # reaper 运行在 lifespan 后台任务中，没有 /cancel 请求中间件
                # 注入的 session_id。临时绑定 snapshot 中的 session_id，使
                # acancel_run 能读取 run 并上报 task activity=cancelled。
                # 同时绑定 cancel reason="hitl timeout"，使上报的 cancelled
                # 状态携带超时原因，便于后端区分"超时取消"与"用户主动取消"。
                reason = (
                    "hitl timeout" if cancellation_source == "hitl_timeout"
                    else "hitl owner lost"
                )
                with bind_cancel_session_id(session_id), bind_cancel_reason(
                    reason,
                    source=cancellation_source,
                ):
                    # 2. 调用顶层 acancel_run：推进 DB/SSE/task activity 终态；其内部
                    #    cancel_pending_hitl 会投递 cancel signal（覆盖 timeout）
                    #    并 fire-and-forget 通知远程数字员工 cancel，保证 owner pod
                    #    已死亡时仍能收尾。reaper 不得只写 timeout token。
                    await cancel_workflow_fn(workflow_run_id)
                cancelled_workflow_ids.add(workflow_run_id)
                log_info(
                    f"HITL reaper 取消回调完成 workflow_run_id={workflow_run_id} "
                    f"session_id={session_id} cancel_source={cancellation_source} "
                    f"reason={reason}"
                )
            except Exception as exc:  # noqa: BLE001
                log_warning(
                    f"HITL reaper cancel_workflow_fn({workflow_run_id}) 失败: {exc}"
                )
    except Exception as exc:  # noqa: BLE001
        log_warning(f"HITL reaper 扫描失败: {exc}")
        return list(cancelled_workflow_ids)

    # 本轮巡检汇总：无论是否 cancel 都输出，确认 reaper 心跳正常
    log_info(
        f"HITL reaper 本轮巡检完成 scanned={scanned_workflow_count} "
        f"expired={expired_workflow_count} cancelled={len(cancelled_workflow_ids)}"
    )

    return list(cancelled_workflow_ids)


async def _renew_reaper_lock(client: Any, owner: str, ttl_seconds: int) -> None:
    """定期续租 reaper 锁；锁丢失或 Redis 异常时返回。"""
    renew_interval = max(1.0, ttl_seconds / 3)
    while True:
        await asyncio.sleep(renew_interval)
        try:
            renewed = await client.eval(
                _RENEW_REAPER_LOCK_LUA,
                1,
                _REAPER_LOCK_KEY,
                owner,
                str(ttl_seconds),
            )
        except Exception as exc:  # noqa: BLE001
            log_warning(f"HITL reaper 锁续租失败 owner={owner}: {exc}")
            return
        if not renewed:
            log_warning(f"HITL reaper 锁已丢失 owner={owner}")
            return


async def _release_reaper_lock(client: Any, owner: str) -> None:
    """仅在 owner 匹配时释放 reaper 锁，避免误删其他 pod 的新租约。"""
    try:
        await client.eval(
            _RELEASE_REAPER_LOCK_LUA,
            1,
            _REAPER_LOCK_KEY,
            owner,
        )
    except Exception as exc:  # noqa: BLE001
        log_warning(f"HITL reaper 锁释放失败 owner={owner}: {exc}")


async def _scan_and_reap(
    *,
    cancel_workflow_fn: Callable[[str], Coroutine[Any, Any, Any]],
    now: float | None = None,
) -> list[str]:
    """持有可续租 Redis 全局锁时执行一轮 HITL 超时巡检。

    ``SET NX EX`` 保证多 pod 同时只有一个 reaper 进入扫描；扫描期间后台续租，
    正常结束时使用 owner 校验 Lua 释放。pod 异常退出时无人续租，锁会在 TTL 后
    自动过期，不会永久阻塞后续巡检。
    """
    client = get_async_redis_client()
    if client is None:
        return []

    ttl_seconds = _read_reaper_lock_ttl_seconds()
    pod_name = os.environ.get("HOSTNAME", "unknown-pod")
    owner = f"{pod_name}:{os.getpid()}:{uuid4().hex}"
    try:
        acquired = await client.set(
            _REAPER_LOCK_KEY,
            owner,
            nx=True,
            ex=ttl_seconds,
        )
    except Exception as exc:  # noqa: BLE001
        log_warning(f"HITL reaper 获取分布式锁失败: {exc}")
        return []
    if not acquired:
        log_debug("HITL reaper 跳过本轮：分布式锁由其他 pod 持有")
        return []

    scan_task = asyncio.create_task(
        _scan_and_reap_unlocked(
            cancel_workflow_fn=cancel_workflow_fn,
            now=now,
        )
    )
    renew_task = asyncio.create_task(
        _renew_reaper_lock(client, owner, ttl_seconds)
    )
    try:
        done, _ = await asyncio.wait(
            {scan_task, renew_task},
            return_when=asyncio.FIRST_COMPLETED,
        )
        if scan_task in done:
            return await scan_task

        # 续租任务只会在锁丢失/Redis 异常时结束。立即停止扫描，避免与新 owner
        # 并行推进同一批 workflow 终态。
        log_warning("HITL reaper 因分布式锁失效中止本轮扫描")
        scan_task.cancel()
        try:
            await scan_task
        except asyncio.CancelledError:
            pass
        return []
    finally:
        if not scan_task.done():
            scan_task.cancel()
            try:
                await scan_task
            except asyncio.CancelledError:
                pass
        if not renew_task.done():
            renew_task.cancel()
            try:
                await renew_task
            except asyncio.CancelledError:
                pass
        await _release_reaper_lock(client, owner)


async def _reaper_loop(
    *,
    cancel_workflow_fn: Callable[[str], Coroutine[Any, Any, Any]],
    interval_seconds: int,
) -> None:
    """周期性 reaper 主循环。"""
    log_info(f"HITL reaper 启动 interval={interval_seconds}s")
    while True:
        try:
            await asyncio.sleep(interval_seconds)
            cancelled = await _scan_and_reap(
                cancel_workflow_fn=cancel_workflow_fn,
            )
            # 巡检汇总（scanned/expired/cancelled 计数）已在 _scan_and_reap 末尾输出；
            # 此处仅在确有 cancel 时补充被 cancel 的 workflow_run_id 列表，便于排查。
            if cancelled:
                log_info(f"HITL reaper 本轮被 cancel 的 workflow: {cancelled}")
        except asyncio.CancelledError:
            log_info("HITL reaper 收到 cancel，正常退出")
            raise
        except Exception as exc:  # noqa: BLE001
            # 单次扫描异常不能让 reaper 协程退出，否则后续无人巡检
            log_exception(f"HITL reaper 主循环异常: {exc}")


def start_hitl_reaper(
    *,
    cancel_workflow_fn: Callable[[str], Coroutine[Any, Any, Any]],
) -> asyncio.Task:
    """在当前 event loop 启动数字员工 HITL 兜底 reaper。

    数字员工 Redis signal 快路径启用时（digital-worker-hitl-fast-path，始终为 True），
    reaper 始终启动：对超过 ``deadline_at`` 且未 cleaned 的 pending 投递 timeout signal
    并调用顶层 ``acancel_run`` 收尾。不再由 ``HITL_CROSS_PROCESS_MODE=paused_continue``
    决定是否启动。

    Args:
        cancel_workflow_fn: 异步 cancel 调用入口，注入
            ``orchestration_workflow.acancel_run``。

    Returns:
        启动的 asyncio.Task；Redis 不可用时仍启动任务（``_scan_and_reap`` 内部降级）。
    """
    interval = _read_reaper_interval_seconds()
    loop = asyncio.get_running_loop()
    task = loop.create_task(
        _reaper_loop(
            cancel_workflow_fn=cancel_workflow_fn,
            interval_seconds=interval,
        )
    )
    return task
