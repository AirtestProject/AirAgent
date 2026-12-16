"""HITL 轮询、领取、心跳与取消检测；不修改用户目标或清理快照。"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
import random
from time import monotonic
from typing import Any, AsyncIterator, Awaitable, Callable, Literal

from agno.utils.log import log_debug, log_info, log_warning
from redis.exceptions import RedisError

from schema.task_events import RemoteAgentHITLHeartbeatEvent
from digital_worker.hitl.signal_protocol import (
    SIGNAL_TYPE_CANCEL,
    SIGNAL_TYPE_RESUME,
    SIGNAL_TYPE_TIMEOUT,
    expected_claim_state,
    CLAIM_HEARTBEAT_INTERVAL_SECONDS,
)


# ---------- 心跳 ----------
_HITL_HEARTBEAT_INTERVAL_SECONDS = 60

# ---------- 轮询 ----------
_HITL_POLL_INTERVAL_SECONDS = 2.0
_HITL_POLL_JITTER_SECONDS = 0.2

# ---------- 退避 ----------
_HITL_POLL_RETRY_BASE_SLEEP_SECONDS = 0.5
_HITL_POLL_RETRY_MAX_SLEEP_SECONDS = 5.0


@dataclass(frozen=True)
class HitlWaitResult:
    """等待结果及领取事实；pending 消失不代表获得了清理所有权。"""

    kind: Literal["resume", "cancel", "timeout", "pending_missing"]
    payload: dict[str, Any] | None = None
    reason: str = ""
    end_reason: str | None = None
    signal_id: str | None = None


@asynccontextmanager
async def maintain_claim_lease(
    registry: Any, hitl_id: str, signal_id: str | None, workflow_run_id: str,
):
    """维持已领取响应的控制租约；读模型故障不参与此租约。"""
    async def renew() -> None:
        while True:
            await asyncio.sleep(CLAIM_HEARTBEAT_INTERVAL_SECONDS)
            try:
                if not await registry.renew_claim_lease(hitl_id, signal_id, workflow_run_id):
                    return
            except Exception as error:
                log_warning(f"HITL claim 心跳失败 hitl_id={hitl_id}: {error}")

    task = asyncio.create_task(renew()) if signal_id else None
    try:
        yield
    finally:
        if task is not None:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task


def _retry_backoff(retry_streak: int) -> float:
    """按连续失败次数计算指数退避秒数（streak 从 1 开始）。"""
    return min(
        _HITL_POLL_RETRY_BASE_SLEEP_SECONDS * (2 ** (retry_streak - 1)),
        _HITL_POLL_RETRY_MAX_SLEEP_SECONDS,
    )


async def _external_cancel_reason(
    *,
    cancel_registry: Any,
    registry: Any,
    parent_run_id: str | None,
    workflow_run_id: str | None,
) -> str | None:
    """检测外部取消，返回取消原因文本；未取消返回 None。

    本进程父 run 取消查 agno 取消管理器的内存字典，无网络开销；跨 pod
    workflow 取消标记是一次 Redis EXISTS，查询在 registry 内部兜异常返回
    False，本轮按未取消处理、下一轮重查。
    """
    if parent_run_id and await cancel_registry.is_parent_cancelled(parent_run_id):
        return "parent run cancelled"
    if workflow_run_id and await registry.is_workflow_cancelled(workflow_run_id):
        return "workflow cancelled (cross-process)"
    return None


async def wait_for_hitl_signal(
    *, registry: Any, cancel_registry: Any, hitl_id: str,
    parent_run_id: str | None, workflow_run_id: str | None,
    deadline_at: float,
    clock: Callable[[], float] | None = None,
    sleep: Callable[[float], Awaitable[Any]] | None = None,
) -> AsyncIterator[RemoteAgentHITLHeartbeatEvent | HitlWaitResult]:
    """产出心跳和唯一等待结果；取消检测并入本循环，超时裁决仍由 reaper 执行。"""
    clock = clock or monotonic
    sleep = sleep or asyncio.sleep

    user_payload: dict[str, Any] | None = None
    terminal_signal: str | None = None  # "cancel" / "timeout" claim 成功后置位
    terminal_reason: str = ""
    end_reason: str | None = None
    claimed_signal_id: str | None = None
    elapsed = 0
    pending_missing = False
    # ============================================================
    # 数字员工 HITL Redis signal 等待循环（direct / orchestrated 统一）
    # ============================================================
    # 持有执行协程的 pod 轮询 pending hash；任意 pod 收到 resume/cancel/timeout
    # 后原子推进 signal_state，owner 恢复 Redis 连接后即可观察到状态。
    #
    # - 本轮无 signal → 短暂 sleep。HITL deadline 只由 reaper 判定并推进顶层终态。
    # - 观察到 signal 后必须先 claim；claim 失败表示该 signal 被 cancel/reaper
    #   覆盖，丢弃陈旧 signal，不得 apply payload。
    # - resume claim 成功 → apply payload + stream_remote_continue。
    # - cancel/timeout claim 成功 → 携带正确 auth_token 调度远程 cancel 并 yield 终态。
    #
    # 清理所有权：仅成功 claim signal 的 owner consumer 在正常处理分支后调用
    # ``cleanup_hitl``。asyncio task cancellation / pod shutdown / 未 claim /
    # 未知异常退出时保留 snapshot 供 reaper/TTL 收尾，``CancelledError`` 重新抛出。
    poll_retry_streak = 0
    last_heartbeat_at = clock()
    stale_signal_id: str | None = None
    while user_payload is None and terminal_signal is None:
        try:
            polled = await registry.poll_hitl_signal(hitl_id)
            poll_retry_streak = 0
        except (RedisError, OSError, asyncio.TimeoutError) as exc:
            # Redis 短暂断连/重置时保留 owner 协程，采用指数退避等待连接
            # 自动重建；不要把失败当成“无 signal”快速自旋。
            poll_retry_streak += 1
            backoff = _retry_backoff(poll_retry_streak)
            if poll_retry_streak == 1:
                log_warning(
                    "HITL Redis 轮询失败，退避 %.1fs 后重试 hitl_id=%s: %s",
                    backoff,
                    hitl_id,
                    exc,
                )
            else:
                log_debug(
                    f"HITL Redis 轮询仍失败，退避 {backoff:.1f}s hitl_id={hitl_id}"
                )
            await sleep(backoff)
            continue
        envelope = polled.signal
        if envelope is None:
            # pending 已被外部清理（workflow 取消 / reaper 兜底 / TTL 过期）。
            # 此时 owner 永远无法 claim 到终态 signal，若继续轮询会无限卡死，
            # 导致 workflow 卡在 HITL 等待、内存中的 run events 无法最终落库。
            # 检测到 pending 消失即按 cancelled 终态退出，让 workflow 走到最终
            # 保存（覆盖完整 run events）。是否存在由本轮 HMGET 一并判定，
            # 正常等待期不再多发一次 EXISTS。
            if not polled.pending_exists:
                log_info(
                    f"HITL pending 已消失，按 cancelled 终态退出 hitl_id={hitl_id} "
                    f"workflow_run_id={workflow_run_id}"
                )
                pending_missing = True
                terminal_signal = SIGNAL_TYPE_CANCEL
                terminal_reason = "HITL pending cleaned (workflow cancelled)"
                break
            # 取消检测与主轮询同循环：命中本进程父 run 取消或跨 pod workflow
            # 取消标记时，经 enqueue_hitl_signal 原子投递 cancel signal，下一轮
            # poll 观察 cancel_queued 后由下方 claim 路径统一退出。不本地构造
            # 终态：清理所有权仍以 claim 成功为前提，resume/cancel 竞争由
            # Lua CAS 裁决。resume 已被本轮 poll 观察到时不再先查取消：首个
            # 可观察 signal 胜出，迟到的取消由上层（cancel_pending_hitl 的
            # Lua 覆盖与 acancel_run）收口。enqueue 返回 "unavailable"（Redis
            # 瞬断）或 "missing"（pending 恰被清理）时不特殊处理，落入常规
            # sleep 下一轮重试，取消信号不会因一次失败而永久丢失。
            if parent_run_id or workflow_run_id:
                cancel_reason = await _external_cancel_reason(
                    cancel_registry=cancel_registry, registry=registry,
                    parent_run_id=parent_run_id, workflow_run_id=workflow_run_id,
                )
                if cancel_reason is not None:
                    enqueue_result = await registry.enqueue_hitl_signal(
                        hitl_id, signal_type=SIGNAL_TYPE_CANCEL, reason=cancel_reason,
                    )
                    # 仅 "ok" 保证下一轮 poll 必能读回 cancel_queued，可跳过
                    # sleep 立即重 poll 缩短退出延迟；"noop_*"（已被他方入队
                    # 或 pending 已 consumed）照常 sleep——否则 consumed 态下
                    # poll 永远读不到 *_queued，会形成零 sleep 热自旋。
                    if enqueue_result == "ok":
                        continue
            # 超时判定统一由 reaper 负责；轮询只负责观察状态并定期发送
            # heartbeat。heartbeat 使用单调时钟，不受 Redis 短暂断连影响。
            now = clock()
            if now - last_heartbeat_at >= _HITL_HEARTBEAT_INTERVAL_SECONDS:
                elapsed += int(now - last_heartbeat_at)
                last_heartbeat_at = now
                yield RemoteAgentHITLHeartbeatEvent(
                    hitl_id=hitl_id,
                    elapsed_seconds=elapsed,
                )
                # refresh_pending_ttl 返回 False 表示心跳窗口内 pending 被清理
                # （acancel_run / reaper / TTL）。立即按 cancelled 退出，补上本轮
                # poll 判定与心跳之间的竞态窗口，且避免 EXPIRE 在已删除的 key 上
                # 无意义刷新。传入换算后的 deadline_at，使跨节假日顺延的等待期间
                # pending TTL 刷新到覆盖整个等待窗口（同 persist_pending 的推导）。
                if not await registry.refresh_pending_ttl(hitl_id, deadline_at=deadline_at):
                    log_info(
                        f"HITL pending 心跳时已消失，按 cancelled 终态退出 "
                        f"hitl_id={hitl_id} workflow_run_id={workflow_run_id}"
                    )
                    pending_missing = True
                    terminal_signal = SIGNAL_TYPE_CANCEL
                    terminal_reason = "HITL pending cleaned (workflow cancelled)"
                    break
            await sleep(
                _HITL_POLL_INTERVAL_SECONDS
                + random.uniform(0, _HITL_POLL_JITTER_SECONDS)
            )
            continue

        sig_type = envelope.get("type")
        sig_id = envelope.get("signal_id", "")
        if sig_id and sig_id == stale_signal_id:
            # 同一个 signal 的 claim 已失败；在状态未变化前不要反复
            # apply/claim 紧自旋，等待 cancel/timeout 覆盖出新的 signal_id。
            await sleep(
                _HITL_POLL_INTERVAL_SECONDS
                + random.uniform(0, _HITL_POLL_JITTER_SECONDS)
            )
            continue
        expected_state = expected_claim_state(sig_type)
        if expected_state is None:
            # 未知 signal type：记录并继续等待，不得误处理
            log_warning(
                "HITL polling 收到未知 signal type=%s hitl_id=%s",
                sig_type,
                hitl_id,
            )
            continue
        # claim：确认 signal 仍有效（未被 cancel/reaper 覆盖）。Redis 网络
        # 异常不能当成陈旧 signal，否则 stale_signal_id 会永久屏蔽重试。
        try:
            claimed = await registry.claim_hitl_signal(
                hitl_id,
                expected_state=expected_state,
                expected_signal_id=sig_id,
            )
        except (RedisError, OSError, asyncio.TimeoutError) as exc:
            poll_retry_streak += 1
            backoff = _retry_backoff(poll_retry_streak)
            log_warning(
                "HITL Redis claim 失败，退避 %.1fs 后重试 hitl_id=%s: %s",
                backoff,
                hitl_id,
                exc,
            )
            await sleep(backoff)
            continue
        poll_retry_streak = 0
        if not claimed:
            # 陈旧 signal：丢弃并继续轮询，不 apply payload
            stale_signal_id = sig_id or stale_signal_id
            log_info(
                f"HITL claim 失败丢弃陈旧 signal hitl_id={hitl_id} type={sig_type}"
            )
            continue

        stale_signal_id = None
        claimed_signal_id = sig_id
        end_reason = envelope.get("end_reason")
        if sig_type == SIGNAL_TYPE_RESUME:
            user_payload = envelope.get("payload") or {}
        elif sig_type == SIGNAL_TYPE_CANCEL:
            terminal_signal = SIGNAL_TYPE_CANCEL
            terminal_reason = envelope.get("reason") or "hitl cancelled"
        elif sig_type == SIGNAL_TYPE_TIMEOUT:
            terminal_signal = SIGNAL_TYPE_TIMEOUT
            terminal_reason = envelope.get("reason") or "hitl timeout"

    yield HitlWaitResult(
        kind=("pending_missing" if pending_missing else terminal_signal or "resume"),
        payload=user_payload,
        reason=terminal_reason,
        end_reason=end_reason,
        signal_id=claimed_signal_id,
    )
