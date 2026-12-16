# coding=utf-8
"""数字员工 HITL Redis signal 注册表。

direct 与 orchestrated 数字员工统一把 HITL pending、signal、workflow index 和
取消标记存入 Redis。持有执行协程的 pod 通过轮询 pending hash 中的 signal_state
等待 resume/cancel/timeout；HITL 超时由 reaper 统一判定并推进顶层终态。

模块级单例只负责经项目全局 Redis 客户端工厂取共享客户端，不保存进程内 HITL
业务状态。

## 存储不可用时的降级约定

同一类存储故障（未配置 Redis、命令超时、连接中断）按调用方需要如何决策分三类，
每个方法的 docstring 只描述本方法的选择：

1. **业务事实读**（``load_pending`` / ``list_pending_by_workflow``）：抛
   :class:`HitlStoreUnavailable`。「不存在」是业务结论，「无法确认」不是，两者
   不能都退化成 ``None`` / ``[]``——否则 Redis 瞬断会被上游误译成「该 HITL 不存在」。
2. **轮询控制读**（``is_workflow_cancelled`` / ``refresh_pending_ttl``）：返回保守
   值，由等待协程下一轮重查。轮询本身是自带退避的循环，抛异常只会把重试逻辑
   复制到每个调用方。``poll_hitl_signal`` 例外：它不吞连接异常，由 owner 统一退避。
3. **写操作**（``persist_pending`` / ``mark_workflow_cancelled`` / ``enqueue_hitl_signal``）：
   返回 ``False`` 或协议码，由调用方决定降级方式。

组合了多个读写的用例（``finalize_cancelled_workflow`` / ``complete_claim_handoff``）
无法给出"部分成功"的语义，直接抛 :class:`HitlStoreUnavailable`，由调用方决定重试。

## 滚动升级兼容分支的退出条件

下列分支只为旧 pod（signal 快路径上线前）写入的数据保留，全部 pod 升级并且
``REDIS_PENDING_TTL_SECONDS``（25 小时）过期一次后即可整体删除，同时删除本节：

- pending 不带 ``signal_state``：``poll_hitl_signal`` 补一次 ``EXISTS`` 消歧；
- resume mailbox 是裸 payload：``poll_hitl_signal`` 直接当作 payload；
- 取消标记是 ``"1"`` / ``"workflow_cancelled"``：``workflow_cancel_end_reason`` 归一化。
"""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from time import time
from typing import Any, AsyncIterator
from uuid import uuid4

from agno.utils.log import log_info, log_warning
from redis.exceptions import (
    ConnectionError as RedisConnectionError,
    MaxConnectionsError,
    TimeoutError as RedisTimeoutError,
)

from utils.redis_client import get_async_redis_client
from digital_worker.hitl.signal_protocol import (
    CANCEL_FLAG_TTL_SECONDS as _CANCEL_FLAG_TTL_SECONDS,
    CLAIM_SIGNAL_LUA as _CLAIM_SIGNAL_LUA,
    ENQUEUE_SIGNAL_LUA as _ENQUEUE_SIGNAL_LUA,
    KEY_BY_WORKFLOW as _KEY_BY_WORKFLOW,
    KEY_BY_WORKFLOW_PREFIX as _KEY_BY_WORKFLOW_PREFIX,
    KEY_CANCEL as _KEY_CANCEL,
    KEY_PENDING as _KEY_PENDING,
    KEY_RESUME as _KEY_RESUME,
    REDIS_PENDING_TTL_SECONDS as _REDIS_PENDING_TTL_SECONDS,
    RESUME_PAYLOAD_TTL_SECONDS as _RESUME_PAYLOAD_TTL_SECONDS,
    SIGNAL_NEW_STATE as _SIGNAL_NEW_STATE,
    SIGNAL_STATE_CONSUMED,
    SIGNAL_TYPE_RESUME,
    SIGNAL_VERSION,
    SignalType,
    RENEW_CLAIM_LUA,
    EXPIRE_CLAIM_LUA,
    HANDOFF_CLAIM_LUA,
    SETTLE_CLAIM_LUA,
    build_signal_envelope as _build_signal_envelope,
)
from digital_worker.hitl.snapshot import HitlSnapshot


# 轮询命令本身的总超时。即使共享 Redis client 未配置 socket_timeout，
# 半开连接也不会把 owner 永久挂在单次 HGET/GET 上。
_HITL_POLL_COMMAND_TIMEOUT_SECONDS = 5.0


class HitlStoreUnavailable(RuntimeError):
    """HITL 控制面存储不可用：无法确认 pending 状态。

    调用方据此返回 503 / 走降级，不得当成「该 HITL 不存在」。
    """


@dataclass(frozen=True)
class HitlPollResult:
    """一次 pending 轮询的结果。

    ``signal`` 为空时用 ``pending_exists`` 区分"仍在等待"与"已被清理"：pending
    消失后 owner 永远领不到终态 signal，必须能区分，否则等待协程会无限轮询。
    """

    signal: dict[str, Any] | None = None
    pending_exists: bool = True


def _as_text(value: Any) -> str:
    """把 Redis 返回值统一成文本（共享客户端 ``decode_responses=False`` 返回 bytes）。"""
    if isinstance(value, (bytes, bytearray)):
        return value.decode("utf-8")
    return str(value or "")


def _timed(awaitable: Any) -> Any:
    """给单条 Redis 命令加总超时，避免半开连接把 owner 永久挂住。"""
    return asyncio.wait_for(awaitable, timeout=_HITL_POLL_COMMAND_TIMEOUT_SECONDS)


def _pending_ttl_seconds(deadline_at: float | None) -> int:
    """按绝对 deadline 推导 pending 保留时长，最低 25 小时兜底。

    TTL 以换算后的 deadline 为基准，而非自然时长 ``max_wait_seconds``：HITL 等待
    窗口可能因节假日顺延（节假日冻结倒计时），按自然时长设 TTL 会出现"deadline
    未到而 pending 先过期"，导致跨 pod resume / reaper 失效。deadline 缺失或已过时
    回退到 25 小时兜底。
    """
    if not deadline_at or deadline_at <= 0:
        return _REDIS_PENDING_TTL_SECONDS
    return max(_REDIS_PENDING_TTL_SECONDS, int(deadline_at - time()) + 3600)


class HitlRegistry:
    """数字员工 HITL Redis 状态与 signal 操作入口。"""

    # ------------------------------------------------------------------
    # Redis 客户端解析
    # ------------------------------------------------------------------
    def _get_async_redis(self) -> Any | None:
        """获取共享异步 Redis 客户端（所有 HITL 读写走它）。

        经 :func:`utils.redis_client.get_async_redis_client` 获取（redis.asyncio），
        在 async 协程内调用不会阻塞事件循环。未配置 ``EVENT_BUFFER_REDIS_URL`` 或
        客户端构造失败时返回 None；数字员工 HITL 调用方据此返回不可用。
        本方法同时是测试替换 Redis 的唯一接缝。
        """
        return get_async_redis_client()

    # ==================================================================
    # 数字员工 HITL Redis 持久化层
    # ------------------------------------------------------------------
    # 设计原则：
    # 1. 所有数字员工 HITL 状态只存 Redis，不保留进程内业务状态。
    # 2. 清理失败降级；claim 与租约命令必须明确报告失败，不能伪称控制成功。
    # 3. 所有 Redis key 都有 TTL 兜底；业务超时由 reaper 根据 deadline_at 统一处理。
    # ==================================================================

    async def persist_pending(self, hitl_id: str, snapshot: HitlSnapshot) -> bool:
        """把 HITL 暂停态快照持久化到 Redis。

        把 ``HitlSnapshot`` 写入 ``hitl:pending:{hitl_id}``，并将 ``hitl_id``
        加入 ``hitl:by_workflow:{workflow_run_id}`` Set，支持跨 pod resume、cancel
        与 reaper 超时清理。

        Args:
            hitl_id: HITL 请求标识。
            snapshot: 待持久化的 :class:`HitlSnapshot`。

        Returns:
            True 表示已成功写入 Redis；False 表示 Redis 不可用或写入失败（不抛异常，
            正常流程不受影响——只意味着该 hitl_id 不支持跨进程恢复）。
        """
        client = self._get_async_redis()
        if client is None:
            return False
        try:
            pending_key = _KEY_PENDING.format(hitl_id=hitl_id)
            workflow_key = _KEY_BY_WORKFLOW.format(workflow_run_id=snapshot.workflow_run_id)
            mapping = snapshot.to_redis_mapping()
            pending_ttl_seconds = _pending_ttl_seconds(snapshot.deadline_at)
            # 单实例 Redis 使用同一事务登记快照与索引，避免只完成其中一半。
            pipe = client.pipeline()
            pipe.hset(pending_key, mapping=mapping)
            pipe.expire(pending_key, pending_ttl_seconds)
            pipe.sadd(workflow_key, hitl_id)
            pipe.expire(workflow_key, pending_ttl_seconds)
            await pipe.execute()
            return True
        except Exception as exc:  # noqa: BLE001
            log_warning("HITL persist_pending 失败 hitl_id=%s: %s", hitl_id, exc)
            return False

    async def load_pending(self, hitl_id: str) -> HitlSnapshot | None:
        """从 Redis 加载 HITL 暂停态快照。

        Returns:
            HitlSnapshot 实例；pending 不存在时返回 None。

        Raises:
            HitlStoreUnavailable: 存储未配置、读取失败或快照无法还原，此时无法
                确认 pending 是否存在，调用方不得按"不存在"处理。
        """
        client = self._get_async_redis()
        if client is None:
            raise HitlStoreUnavailable("HITL 控制存储未配置")
        pending_key = _KEY_PENDING.format(hitl_id=hitl_id)
        try:
            raw = await _timed(client.hgetall(pending_key))
        except Exception as exc:  # noqa: BLE001
            log_warning("HITL load_pending 读取失败 hitl_id=%s: %s", hitl_id, exc)
            raise HitlStoreUnavailable("HITL pending 读取失败") from exc
        if not raw:
            return None
        try:
            return HitlSnapshot.from_redis_mapping(raw)
        except Exception as exc:  # noqa: BLE001
            log_warning("HITL load_pending 解析失败 hitl_id=%s: %s", hitl_id, exc)
            raise HitlStoreUnavailable("HITL pending 解析失败") from exc

    async def drop_pending(self, hitl_id: str) -> None:
        """清理与 hitl_id 相关的全部 Redis 残留 key。

        清理顺序：
        1. 先 ``HGET`` 拿 ``workflow_run_id``（用于 SREM 与可能的 cancel key 清理）
        2. 一次 pipeline 删除 ``hitl:pending:{hitl_id}`` / ``hitl:resume:{hitl_id}``
           并从 ``hitl:by_workflow:{workflow_run_id}`` Set 中 SREM 本 hitl_id
        3. 空 Set 由 Redis 自动删除。workflow cancel 标记保留到 TTL 到期，
           供其他 pod 上尚未退出的 owner 协程感知取消。
        """
        client = self._get_async_redis()
        if client is None:
            return
        try:
            pending_key = _KEY_PENDING.format(hitl_id=hitl_id)
            resume_key = _KEY_RESUME.format(hitl_id=hitl_id)
            workflow_run_id = _as_text(await client.hget(pending_key, "workflow_run_id"))

            pipe = client.pipeline()
            pipe.delete(pending_key)
            pipe.delete(resume_key)
            if workflow_run_id:
                workflow_key = _KEY_BY_WORKFLOW.format(workflow_run_id=workflow_run_id)
                pipe.srem(workflow_key, hitl_id)
            await pipe.execute()
        except Exception as exc:  # noqa: BLE001
            log_warning("HITL drop_pending 失败 hitl_id=%s: %s", hitl_id, exc)

    # ==================================================================
    # 数字员工 HITL Redis signal 快路径（digital-worker-hitl-fast-path）
    # ------------------------------------------------------------------
    # direct 与 orchestrated 数字员工 HITL 统一使用 pending hash 的 signal_state
    # 作为跨 pod 投递响应的持久化原语。owner 轮询状态后必须再次 claim，被
    # cancel/reaper 覆盖的陈旧 signal 不得驱动远程数字员工。
    # ==================================================================

    async def enqueue_hitl_signal(
        self,
        hitl_id: str,
        *,
        signal_type: SignalType,
        payload: dict[str, Any] | None = None,
        reason: str | None = None,
        now_ts: float | None = None,
        deadline_at: float | None = None,
        end_reason: str | None = None,
    ) -> str:
        """原子投递一条数字员工 HITL signal。

        状态转换、resume 邮箱和过期时间由 signal_protocol 的 Lua 原子更新。
        响应首次入队后不被重复覆盖；取消可覆盖未领取响应，超时保留领取宽限。

        Args:
            hitl_id: HITL 请求标识。
            signal_type: ``resume`` / ``cancel`` / ``timeout``。
            payload: resume 类型的用户响应 payload（仅 resume 使用）。
            reason: cancel/timeout 的原因文本（仅非 resume 使用）。
            now_ts: 当前时间戳，timeout 校验 deadline 用。None 时取 ``time()``。
            deadline_at: 巡检观察到的绝对截止时间；Lua 还会读取当前记录，
                取更晚的有效截止时间，避免陈旧快照覆盖已延期的等待。
                旧记录未保存截止时间时，由 reaper 传入创建时间加等待上限。
            end_reason: cancel 的结构化结束原因。

        Returns:
            ``"ok"`` / ``"dup"`` / ``"noop_cancel"`` / ``"noop_timeout"`` /
            ``"missing"`` / ``"unavailable"``。``missing`` 表示 pending 已被清理
            （业务终态）；``unavailable`` 表示命令未得到确认（连接失败或超时，
            服务端可能已执行也可能没执行），调用方应按幂等重试处理。
        """
        client = self._get_async_redis()
        if client is None:
            return "unavailable"
        # 状态映射放在 try 外：非法的 signal_type 是调用方编程错误，应直接抛出，
        # 不能被下面的宽泛 except 吞成"存储不可用"而误导重试。
        new_state = _SIGNAL_NEW_STATE[signal_type]
        try:
            signal_id = uuid4().hex
            envelope = _build_signal_envelope(
                signal_id=signal_id,
                signal_type=signal_type,
                payload=payload,
                reason=reason,
                end_reason=end_reason,
            )
            mailbox_value = ""
            if signal_type == SIGNAL_TYPE_RESUME:
                mailbox_value = json.dumps(
                    {"signal_id": signal_id, "payload": payload or {}},
                    ensure_ascii=False,
                    default=str,
                )
            result = await _timed(client.eval(
                _ENQUEUE_SIGNAL_LUA,
                2,
                _KEY_PENDING.format(hitl_id=hitl_id),
                _KEY_RESUME.format(hitl_id=hitl_id),
                signal_type,
                signal_id,
                envelope,
                new_state,
                str(time() if now_ts is None else now_ts),
                str(deadline_at or 0.0),
                mailbox_value,
                str(_RESUME_PAYLOAD_TTL_SECONDS),
                reason or "",
            ))
            result_str = _as_text(result)
            log_info(
                f"HITL enqueue_signal hitl_id={hitl_id} type={signal_type} result={result_str}"
            )
            return result_str
        except Exception as exc:  # noqa: BLE001
            log_warning("HITL enqueue_hitl_signal 失败 hitl_id=%s: %s", hitl_id, exc)
            return "unavailable"

    async def poll_hitl_signal(self, hitl_id: str) -> HitlPollResult:
        """轮询 pending hash，构造当前有效 signal envelope。

        signal_state/signal_id 是持久化真相：即使 Redis 在一次请求后连接重置，
        owner 恢复连接后仍能观察到已提交的 signal。resume mailbox 只读不删除，
        直到成功 claim 后由 cleanup_hitl 清理，避免在 claim 前发生连接异常时
        丢失用户 payload。

        ``signal_state`` 是 ``persist_pending`` 必写字段：它缺失说明这条 pending 不是
        当前版本写入的（可能是滚动升级期的旧快照，也可能已被清理），此时才补一次
        ``EXISTS`` 消歧。正常等待期每轮只有一次 ``HMGET``。

        Returns:
            ``signal``：当前 queued signal 的 envelope；仍在等待时为空。
            ``pending_exists``：False 表示 pending 已被清理，调用方应退出等待。

        Raises:
            Redis 连接/超时异常向调用方传播，由 owner 做退避。
        """
        client = self._get_async_redis()
        if client is None:
            return HitlPollResult()
        pending_key = _KEY_PENDING.format(hitl_id=hitl_id)
        state, signal_id, signal_reason = map(
            _as_text,
            await _timed(client.hmget(
                pending_key,
                ["signal_state", "signal_id", "signal_reason"],
            )),
        )
        if not state:
            # 旧 pod 写入的快照没有 signal_state，仅凭 HMGET 无法区分"已清理"与
            # "旧快照"，补一次 EXISTS 消歧（兼容分支退出条件见模块 docstring）。
            return HitlPollResult(
                pending_exists=bool(await _timed(client.exists(pending_key))),
            )
        if not signal_id or not state.endswith("_queued"):
            return HitlPollResult()

        signal_type = state.removesuffix("_queued")
        if signal_type not in _SIGNAL_NEW_STATE:
            return HitlPollResult()
        envelope: dict[str, Any] = {
            "version": SIGNAL_VERSION,
            "signal_id": signal_id,
            "type": signal_type,
        }
        if signal_type == SIGNAL_TYPE_RESUME:
            raw = await _timed(client.get(_KEY_RESUME.format(hitl_id=hitl_id)))
            if raw is None:
                # 状态转换和 mailbox 是同一 Lua 操作；缺失通常表示旧版本数据或
                # Redis 部分故障，等待下一轮而不是用空 payload 继续执行。
                return HitlPollResult()
            try:
                data = json.loads(_as_text(raw))
            except (TypeError, ValueError):
                log_warning("HITL polling mailbox 解码失败 hitl_id=%s", hitl_id)
                return HitlPollResult()
            if isinstance(data, dict) and "signal_id" in data:
                if str(data.get("signal_id") or "") != signal_id:
                    return HitlPollResult()
                payload = data.get("payload")
            else:
                # 旧版本 endpoint 预写的裸 payload mailbox（兼容分支见模块 docstring）。
                payload = data
            if not isinstance(payload, dict):
                return HitlPollResult()
            envelope["payload"] = payload
        else:
            envelope["reason"] = signal_reason
            envelope["end_reason"] = _as_text(await _timed(
                client.hget(pending_key, "signal_end_reason"),
            )) or None
        return HitlPollResult(signal=envelope)

    async def claim_hitl_signal(
        self,
        hitl_id: str,
        *,
        expected_state: str,
        expected_signal_id: str,
    ) -> bool:
        """按 HITL 标识、预期状态和信号身份原子领取有效消息。

        成功置为 consumed 并返回 True；陈旧信号或 Redis 不可用返回 False。
        连接故障由调用方退避重试，不允许处理未经领取的响应。
        """
        client = self._get_async_redis()
        if client is None:
            return False
        pending_key = _KEY_PENDING.format(hitl_id=hitl_id)

        async def _read_claim_state() -> tuple[str, str]:
            state, signal_id = await _timed(
                client.hmget(pending_key, ["signal_state", "signal_id"])
            )
            return _as_text(state), _as_text(signal_id)

        async def _claim_command() -> bool:
            result = await _timed(
                client.eval(
                    _CLAIM_SIGNAL_LUA,
                    1,
                    pending_key,
                    expected_state,
                    expected_signal_id,
                    str(time()),
                )
            )
            return bool(int(result)) if not isinstance(result, bool) else result

        try:
            ok = await _claim_command()
            if not ok:
                log_info(
                    f"HITL claim_signal stale hitl_id={hitl_id} state={expected_state} sid={expected_signal_id}"
                )
            return ok
        except (RedisConnectionError, RedisTimeoutError, asyncio.TimeoutError) as exc:
            # 连接断开或命令超时都可能发生在服务端 CAS 已生效之后；先回读状态
            # 消歧，避免 consumed signal 因响应丢失而让 owner 永久等待。
            try:
                state_text, sid_text = await _read_claim_state()
                if state_text == SIGNAL_STATE_CONSUMED and sid_text == expected_signal_id:
                    log_warning(
                        "HITL claim 服务端已 consumed 但响应丢失，按成功处理 hitl_id=%s sid=%s",
                        hitl_id,
                        expected_signal_id,
                    )
                    return True
                if state_text == expected_state and sid_text == expected_signal_id:
                    try:
                        retry_ok = await _claim_command()
                        if retry_ok:
                            return True
                        # 初次超时的命令可能仍在服务端执行；重试返回 0 后再做
                        # 一次最终确认，避免把刚完成的 consumed 误判为陈旧 signal。
                        final_state, final_sid = await _read_claim_state()
                        if (
                            final_state == SIGNAL_STATE_CONSUMED
                            and final_sid == expected_signal_id
                        ):
                            log_warning(
                                "HITL claim 重试返回 stale 但服务端已 consumed，按成功处理 hitl_id=%s sid=%s",
                                hitl_id,
                                expected_signal_id,
                            )
                            return True
                        return False
                    except (RedisConnectionError, RedisTimeoutError, asyncio.TimeoutError) as retry_exc:
                        # 重试 CAS 的响应也可能丢失；再做一次有界状态确认。
                        try:
                            final_state, final_sid = await _read_claim_state()
                            if (
                                final_state == SIGNAL_STATE_CONSUMED
                                and final_sid == expected_signal_id
                            ):
                                log_warning(
                                    "HITL claim 重试后服务端已 consumed，按成功处理 hitl_id=%s sid=%s",
                                    hitl_id,
                                    expected_signal_id,
                                )
                                return True
                        except (RedisConnectionError, RedisTimeoutError, asyncio.TimeoutError) as final_exc:
                            log_warning(
                                "HITL claim 最终状态确认失败 hitl_id=%s: %s",
                                hitl_id,
                                final_exc,
                            )
                        raise retry_exc
            except (RedisConnectionError, RedisTimeoutError, asyncio.TimeoutError) as retry_exc:
                log_warning(
                    "HITL claim_hitl_signal 重试失败 hitl_id=%s: %s",
                    hitl_id,
                    retry_exc,
                )
            log_warning("HITL claim_hitl_signal 连接异常 hitl_id=%s: %s", hitl_id, exc)
            # 无法确认服务端是否已完成 CAS 时不能把 signal 标成陈旧；向 owner
            # 传播连接异常，由其统一退避后重新轮询并再次 claim。
            raise
        except MaxConnectionsError as exc:
            log_warning("HITL claim_hitl_signal Redis 暂时不可用 hitl_id=%s: %s", hitl_id, exc)
            raise
        except Exception as exc:  # noqa: BLE001
            log_warning("HITL claim_hitl_signal 失败 hitl_id=%s: %s", hitl_id, exc)
            return False

    async def refresh_pending_ttl(
        self,
        hitl_id: str,
        deadline_at: float | None = None,
    ) -> bool:
        """刷新 pending 的保留时长，不复活已经清理的 pending。

        只发一条 ``EXPIRE``：key 不存在时返回 False（不会像 ``HSET`` 那样创建空
        hash），写入成功或无法确认时返回 True。TTL 按剩余等待时间加一小时推导，
        最低 25 小时。

        Returns:
            False 表示确认 pending 已消失；True 表示已刷新或无法确认。
        """
        client = self._get_async_redis()
        if client is None:
            return True
        try:
            return bool(await _timed(client.expire(
                _KEY_PENDING.format(hitl_id=hitl_id),
                _pending_ttl_seconds(deadline_at),
            )))
        except Exception:  # noqa: BLE001 —— best-effort：Redis 异常不视为 pending 消失
            return True

    async def renew_claim_lease(
        self, hitl_id: str, signal_id: str, workflow_run_id: str,
    ) -> bool:
        """续期已领取响应的 owner，不复活已清理或已围栏的 pending。"""
        client = self._get_async_redis()
        if client is None:
            return False
        return bool(await _timed(client.eval(
            RENEW_CLAIM_LUA, 2, _KEY_PENDING.format(hitl_id=hitl_id),
            _KEY_BY_WORKFLOW.format(workflow_run_id=workflow_run_id), signal_id, str(time()),
        )))

    async def expire_claim_lease(
        self, hitl_id: str, signal_id: str, now: float,
        *, workflow_run_id: str = "",
    ) -> bool:
        """原子确认领取后失联，围栏迟到心跳；已失联时允许重试外部收尾。"""
        client = self._get_async_redis()
        if client is None:
            return False
        return bool(await _timed(client.eval(
            EXPIRE_CLAIM_LUA, 1, _KEY_PENDING.format(hitl_id=hitl_id),
            signal_id, str(now), workflow_run_id,
        )))

    async def settle_claim(
        self, hitl_id: str, signal_id: str, workflow_run_id: str,
    ) -> str:
        """按领取凭据原子结算；存储故障不伪称成功，响应丢失时可幂等重试。"""
        return await self._settle_hitl(
            hitl_id, signal_id, workflow_run_id, expected_state="consumed",
        )

    async def retire_unpublished_pending(
        self, hitl_id: str, workflow_run_id: str,
    ) -> str:
        """撤销本调用已持久化但尚未发布的等待；不能覆盖已入队的用户响应。"""
        return await self._settle_hitl(
            hitl_id, "", workflow_run_id, expected_state="waiting",
        )

    async def _settle_hitl(
        self, hitl_id: str, signal_id: str, workflow_run_id: str,
        *, expected_state: str,
    ) -> str:
        """执行可幂等重试的原子收口，返回服务端确认结果。"""
        client = self._get_async_redis()
        if client is None:
            raise HitlStoreUnavailable("HITL 控制存储未配置")
        for attempt in range(2):
            try:
                result = await _timed(client.eval(
                    SETTLE_CLAIM_LUA, 2,
                    _KEY_PENDING.format(hitl_id=hitl_id),
                    _KEY_CANCEL.format(workflow_run_id=workflow_run_id),
                    signal_id, workflow_run_id, expected_state,
                ))
                return _as_text(result)
            except (
                RedisConnectionError, RedisTimeoutError, asyncio.TimeoutError,
            ) as error:
                if attempt:
                    raise HitlStoreUnavailable("HITL claim 结算写入失败") from error
        raise HitlStoreUnavailable("HITL claim 结算未确认")

    async def complete_claim_handoff(
        self, previous_hitl_id: str, hitl_id: str, workflow_run_id: str,
    ) -> str:
        """新暂停已持久化后原子清理旧轮次，失败时保留旧失联收尾依据。"""
        client = self._get_async_redis()
        if client is None:
            raise HitlStoreUnavailable("HITL 控制存储未配置")
        result = await _timed(client.eval(
            HANDOFF_CLAIM_LUA, 5, _KEY_PENDING.format(hitl_id=previous_hitl_id),
            _KEY_PENDING.format(hitl_id=hitl_id), _KEY_BY_WORKFLOW.format(workflow_run_id=workflow_run_id),
            _KEY_RESUME.format(hitl_id=previous_hitl_id),
            _KEY_CANCEL.format(workflow_run_id=workflow_run_id), previous_hitl_id, workflow_run_id,
        ))
        return _as_text(result)

    async def cleanup_hitl(self, hitl_id: str) -> None:
        """消费者拥有的幂等清理：删除数字员工 pending、resume 邮箱与 workflow index 成员。

        普通执行链由成功 claim signal 的 owner 在正常处理后调用。
        生产者（resume endpoint / cancel watcher / reaper）在 signal 被 claim 前
        MUST NOT 调用本方法，避免删除尚未 claim 的 signal。
        顶层工作流取消的显式例外由 ``finalize_cancelled_workflow`` 统一负责。

        清理幂等：重复执行不报错。异常退出（task cancellation / pod shutdown /
        未 claim / 未知异常）时不调用本方法，保留 snapshot 供 reaper/TTL 收尾。
        """
        await self.drop_pending(hitl_id)

    async def finalize_cancelled_workflow(self, workflow_run_id: str) -> list[str]:
        """由顶层取消入口幂等收尾工作流下全部数字员工 HITL 临时键。

        调用方负责先投递取消标记和信号、通知远端并推进工作流终态。
        此时即使 owner 已死亡或尚未领取信号，也允许清理 pending、resume
        与 workflow index，但保留带 TTL 的 workflow cancel 标记，确保其他 pod 上
        尚未退出的 owner 协程仍能感知取消。reaper 只委派取消，不直接调用本入口。

        Args:
            workflow_run_id: 顶层工作流 run_id。

        Returns:
            本次尝试清理的 hitl_id 列表，不代表数据库或事件流终态的写入结果。

        Raises:
            HitlStoreUnavailable: 无法枚举待清理项时向上传播，避免把"清理失败"
                呈现成"没有需要清理的项"。
        """
        hitl_ids = await self.list_pending_by_workflow(workflow_run_id)
        for hitl_id in hitl_ids:
            await self.cleanup_hitl(hitl_id)
        return hitl_ids

    async def iter_pending_workflows(self) -> AsyncIterator[tuple[str, list[str]]]:
        """异步枚举已登记的工作流及其 HITL 标识，隐藏索引键的存储布局。

        Raises:
            HitlStoreUnavailable: 存储不可用或扫描失败，不返回"空巡检结果"。
        """
        client = self._get_async_redis()
        if client is None:
            raise HitlStoreUnavailable("HITL 控制存储未配置")
        seen: set[str] = set()
        async for raw_key in client.scan_iter(
            match=f"{_KEY_BY_WORKFLOW_PREFIX}*", count=100,
        ):
            key = _as_text(raw_key)
            workflow_run_id = key.removeprefix(_KEY_BY_WORKFLOW_PREFIX)
            if not workflow_run_id or workflow_run_id in seen:
                continue
            seen.add(workflow_run_id)
            yield workflow_run_id, await self.list_pending_by_workflow(workflow_run_id)

    async def list_pending_by_workflow(self, workflow_run_id: str) -> list[str]:
        """返回某个 workflow 下所有 Redis 中登记的 hitl_id（仅供取消级联使用）。

        Raises:
            HitlStoreUnavailable: 存储不可用，调用方不得把空列表当成"没有 pending"。
        """
        client = self._get_async_redis()
        if client is None:
            raise HitlStoreUnavailable("HITL 控制存储未配置")
        if not workflow_run_id:
            return []
        try:
            members = await _timed(client.smembers(
                _KEY_BY_WORKFLOW.format(workflow_run_id=workflow_run_id),
            ))
        except Exception as exc:  # noqa: BLE001
            log_warning(
                "HITL list_pending_by_workflow 失败 workflow_run_id=%s: %s",
                workflow_run_id,
                exc,
            )
            raise HitlStoreUnavailable("HITL workflow 索引读取失败") from exc
        return [_as_text(member) for member in (members or [])]

    async def has_pending_hitl_for_workflow_run(self, workflow_run_id: str) -> bool:
        """判断工作流是否仍有 HITL pending，供会话分叉前校验使用。

        无法确认时返回 True（fail-closed）：分叉校验是安全守卫，宁可拒绝分叉，
        也不能在有人工等待时复制会话。
        """
        try:
            return bool(await self.list_pending_by_workflow(workflow_run_id))
        except HitlStoreUnavailable as exc:
            log_warning(
                "HITL has_pending_hitl_for_workflow_run 无法确认，按存在处理 "
                "workflow_run_id=%s: %s",
                workflow_run_id,
                exc,
            )
            return True

    async def max_deadline_for_workflow(self, workflow_run_id: str) -> float | None:
        """返回某 workflow 下所有数字员工 HITL pending 的最大 deadline_at（墙钟秒）。

        用于主 Agent HITL 暂停时对齐 SSE buffer 的 paused 态 TTL：取到最大的 deadline，
        保证事件回放覆盖整个（可能被节假日顺延的）等待窗口，避免"deadline 未到而事件
        缓冲区先过期"。返回 None 表示无有效 deadline（调用方回退默认 TTL）。

        best-effort 读：单条快照不可读只跳过该条，已算出的最大 deadline 仍然返回，
        不会因为一条损坏的 pending 丢掉整个等待窗口。
        """
        if not workflow_run_id:
            return None
        try:
            hitl_ids = await self.list_pending_by_workflow(workflow_run_id)
        except HitlStoreUnavailable as exc:
            log_warning(
                "HITL max_deadline_for_workflow 无法枚举 pending workflow_run_id=%s: %s",
                workflow_run_id,
                exc,
            )
            return None
        max_deadline: float | None = None
        for hitl_id in hitl_ids:
            try:
                snap = await self.load_pending(hitl_id)
            except HitlStoreUnavailable as exc:
                log_warning(
                    "HITL max_deadline_for_workflow 跳过不可读快照 hitl_id=%s: %s",
                    hitl_id,
                    exc,
                )
                continue
            if snap is None:
                continue
            deadline = snap.deadline_at or 0.0
            if deadline > 0 and (max_deadline is None or deadline > max_deadline):
                max_deadline = deadline
        return max_deadline

    async def is_workflow_cancelled(self, workflow_run_id: str) -> bool:
        """限时查询工作流的跨进程取消标记，失败时返回 False 供下一轮重查。"""
        client = self._get_async_redis()
        if client is None or not workflow_run_id:
            return False
        try:
            return bool(await _timed(
                client.exists(_KEY_CANCEL.format(workflow_run_id=workflow_run_id)),
            ))
        except Exception as exc:  # noqa: BLE001
            log_warning(
                "HITL is_workflow_cancelled 失败 workflow_run_id=%s: %s",
                workflow_run_id,
                exc,
            )
            return False

    async def mark_workflow_cancelled(
        self,
        workflow_run_id: str,
        ttl: int = _CANCEL_FLAG_TTL_SECONDS,
        *, end_reason: str = "workflow_cancelled",
    ) -> bool:
        """在 Redis 中标记某个 workflow 已被取消。

        等待中的 owner 协程会在每轮轮询后检查此标志位，及时调度远端取消。
        """
        client = self._get_async_redis()
        if client is None or not workflow_run_id:
            return False
        try:
            await client.set(
                _KEY_CANCEL.format(workflow_run_id=workflow_run_id), end_reason, ex=ttl, nx=True,
            )
            return True
        except Exception as exc:  # noqa: BLE001
            log_warning(
                "HITL mark_workflow_cancelled 失败 workflow_run_id=%s: %s",
                workflow_run_id,
                exc,
            )
            return False

    async def workflow_cancel_end_reason(self, workflow_run_id: str) -> str | None:
        """读取已生效取消的结构化来源，兼容旧布尔标记。"""
        client = self._get_async_redis()
        if client is not None:
            try:
                value = _as_text(await _timed(
                    client.get(_KEY_CANCEL.format(workflow_run_id=workflow_run_id)),
                ))
                if value in {
                    "cancelled", "user_cancelled", "hitl_timeout", "owner_lost", "pending_missing",
                }:
                    return value
                # 旧 pod 只写布尔标记，归一化成通用取消来源（兼容分支见模块 docstring）。
                if value in {"1", "workflow_cancelled"}:
                    return "workflow_cancelled"
            except Exception as error:
                log_warning(f"HITL 取消来源读取失败 workflow={workflow_run_id}: {error}")
        return None


# 模块级单例；单 worker/pod 场景下天然安全。
_REGISTRY: HitlRegistry | None = None


def get_hitl_registry() -> HitlRegistry:
    """获取进程级 HitlRegistry 单例。"""
    global _REGISTRY
    if _REGISTRY is None:
        _REGISTRY = HitlRegistry()
    return _REGISTRY
