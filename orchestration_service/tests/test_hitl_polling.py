# coding=utf-8
"""数字员工 HITL 状态轮询与 Redis 短暂故障测试。"""

from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError


class _PollRedis:
    def __init__(self) -> None:
        self.hashes: dict[str, dict[str, str]] = {}
        self.strings: dict[str, str] = {}
        self.fail_reads = 0
        self.hmget_calls = 0
        self.exists_calls = 0

    async def hmget(self, key: str, fields):
        self.hmget_calls += 1
        if self.fail_reads:
            self.fail_reads -= 1
            raise RedisConnectionError("temporary redis reset")
        values = self.hashes.get(key, {})
        return [values.get(field) for field in fields]

    async def hget(self, key: str, field: str):
        if self.fail_reads:
            self.fail_reads -= 1
            raise RedisConnectionError("temporary redis reset")
        return self.hashes.get(key, {}).get(field)

    async def hgetall(self, key: str):
        if self.fail_reads:
            self.fail_reads -= 1
            raise RedisConnectionError("temporary redis reset")
        return dict(self.hashes.get(key, {}))

    async def smembers(self, key: str):
        if self.fail_reads:
            self.fail_reads -= 1
            raise RedisConnectionError("temporary redis reset")
        return set()

    async def exists(self, key: str):
        self.exists_calls += 1
        return 1 if key in self.hashes or key in self.strings else 0

    async def expire(self, key: str, ttl: int):
        return 1 if key in self.hashes else 0

    async def get(self, key: str):
        if self.fail_reads:
            self.fail_reads -= 1
            raise RedisConnectionError("temporary redis reset")
        return self.strings.get(key)


@pytest.fixture
def polling_registry(monkeypatch):
    import digital_worker.hitl.registry as mod

    client = _PollRedis()
    monkeypatch.setattr(mod.HitlRegistry, "_get_async_redis", lambda self: client)
    mod._REGISTRY = None
    return mod.get_hitl_registry(), client


@pytest.mark.asyncio
async def test_poll_reads_durable_resume_state_without_list(polling_registry):
    registry, client = polling_registry
    hitl_id = "hitl-poll"
    client.hashes[f"hitl:pending:{hitl_id}"] = {
        "signal_state": "resume_queued",
        "signal_id": "sid-1",
    }
    client.strings[f"hitl:resume:{hitl_id}"] = json.dumps(
        {"signal_id": "sid-1", "payload": {"user_inputs": []}}
    )

    polled = await registry.poll_hitl_signal(hitl_id)

    assert polled.signal == {
        "version": 1,
        "signal_id": "sid-1",
        "type": "resume",
        "payload": {"user_inputs": []},
    }
    assert polled.pending_exists is True
    # 正常等待/有信号时只用一次 HMGET，不再额外发 EXISTS
    assert client.hmget_calls == 1
    assert client.exists_calls == 0


@pytest.mark.asyncio
async def test_poll_waiting_state_costs_single_command(polling_registry):
    """正常 waiting 态每轮只有一次 HMGET，不再额外发 EXISTS 判断 pending 是否存在。"""
    registry, client = polling_registry
    client.hashes["hitl:pending:hitl-wait"] = {
        "signal_state": "waiting", "signal_id": "",
    }

    polled = await registry.poll_hitl_signal("hitl-wait")

    assert polled.signal is None
    assert polled.pending_exists is True
    assert client.hmget_calls == 1
    assert client.exists_calls == 0


@pytest.mark.asyncio
async def test_poll_reports_missing_pending(polling_registry):
    """pending hash 不存在时直接报告已清理，由 owner 退出等待。"""
    registry, client = polling_registry

    polled = await registry.poll_hitl_signal("hitl-gone")

    assert polled.signal is None
    assert polled.pending_exists is False
    assert client.exists_calls == 1


@pytest.mark.asyncio
async def test_poll_keeps_waiting_for_legacy_snapshot_without_signal_state(
    polling_registry,
):
    """旧 pod 写入的快照没有 signal_state，补一次 EXISTS 后仍按等待处理。"""
    registry, client = polling_registry
    hitl_id = "hitl-legacy"
    client.hashes[f"hitl:pending:{hitl_id}"] = {"hitl_id": hitl_id}

    polled = await registry.poll_hitl_signal(hitl_id)

    assert polled.signal is None
    assert polled.pending_exists is True
    assert client.exists_calls == 1


@pytest.mark.asyncio
async def test_poll_propagates_connection_reset_for_owner_backoff(polling_registry):
    registry, client = polling_registry
    hitl_id = "hitl-reset"
    client.fail_reads = 1

    with pytest.raises(RedisConnectionError):
        await registry.poll_hitl_signal(hitl_id)


@pytest.mark.asyncio
async def test_claim_propagates_connection_reset_for_owner_backoff(polling_registry):
    registry, client = polling_registry
    hitl_id = "hitl-claim-reset"
    pending_key = f"hitl:pending:{hitl_id}"
    client.hashes[pending_key] = {
        "signal_state": "resume_queued",
        "signal_id": "sid-claim",
    }

    async def _eval(*_args, **_kwargs):
        raise RedisConnectionError("temporary redis reset during claim")

    client.eval = _eval

    with pytest.raises(RedisConnectionError):
        await registry.claim_hitl_signal(
            hitl_id,
            expected_state="resume_queued",
            expected_signal_id="sid-claim",
        )


@pytest.mark.asyncio
async def test_claim_timeout_after_server_consumed_is_success(polling_registry):
    registry, client = polling_registry
    hitl_id = "hitl-claim-timeout-consumed"
    pending_key = f"hitl:pending:{hitl_id}"
    client.hashes[pending_key] = {
        "signal_state": "consumed",
        "signal_id": "sid-timeout",
    }

    async def _eval(*_args, **_kwargs):
        raise RedisTimeoutError("claim response timed out")

    client.eval = _eval

    assert await registry.claim_hitl_signal(
        hitl_id,
        expected_state="resume_queued",
        expected_signal_id="sid-timeout",
    ) is True


@pytest.mark.asyncio
async def test_claim_timeout_retries_when_still_queued(polling_registry):
    registry, client = polling_registry
    hitl_id = "hitl-claim-timeout-retry"
    pending_key = f"hitl:pending:{hitl_id}"
    client.hashes[pending_key] = {
        "signal_state": "resume_queued",
        "signal_id": "sid-timeout-retry",
    }
    calls = {"eval": 0}

    async def _eval(*_args, **_kwargs):
        calls["eval"] += 1
        if calls["eval"] == 1:
            raise RedisTimeoutError("claim response timed out")
        return 1

    client.eval = _eval

    assert await registry.claim_hitl_signal(
        hitl_id,
        expected_state="resume_queued",
        expected_signal_id="sid-timeout-retry",
    ) is True
    assert calls["eval"] == 2


@pytest.mark.asyncio
async def test_refresh_pending_ttl_has_command_timeout(polling_registry, monkeypatch):
    """心跳刷新命令挂起时按 best-effort 返回，不阻塞等待协程。"""
    registry, client = polling_registry
    monkeypatch.setattr("digital_worker.hitl.registry._HITL_POLL_COMMAND_TIMEOUT_SECONDS", 0.01)

    async def _expire(*_args, **_kwargs):
        await asyncio.sleep(10)

    client.expire = _expire
    assert await registry.refresh_pending_ttl("hitl-heartbeat-timeout") is True


@pytest.mark.asyncio
async def test_refresh_pending_ttl_reports_removed_pending(polling_registry):
    """pending 已被清理时刷新返回 False，供 owner 判定终态（不复活 key）。"""
    registry, client = polling_registry

    assert await registry.refresh_pending_ttl("hitl-not-there") is False
    assert "hitl-not-there" not in client.hashes


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "method_name,kwargs,command_name,expected",
    [
        ("is_workflow_cancelled", {}, "exists", False),
        ("refresh_pending_ttl", {}, "expire", True),
        ("enqueue_hitl_signal", {"signal_type": "cancel"}, "eval", "unavailable"),
    ],
)
async def test_waiting_commands_timeout_preserves_fallback(
    polling_registry, monkeypatch, method_name, kwargs, command_name, expected,
):
    """命令挂起时在限定时间内返回，保留各操作既有的降级结果。"""
    registry, client = polling_registry
    monkeypatch.setattr(
        "digital_worker.hitl.registry._HITL_POLL_COMMAND_TIMEOUT_SECONDS", 0.01,
    )
    cancelled = asyncio.Event()

    async def hang(*args, **kwargs):
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()

    command = AsyncMock(side_effect=hang)
    setattr(client, command_name, command)
    result = await asyncio.wait_for(
        getattr(registry, method_name)("hitl-command-timeout", **kwargs),
        timeout=0.5,
    )

    assert result == expected
    assert cancelled.is_set()
    command.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("method_name", ["load_pending", "list_pending_by_workflow"])
async def test_fact_reads_raise_store_unavailable_on_command_timeout(
    polling_registry, monkeypatch, method_name,
):
    """业务事实读命令挂起时必须报存储不可用，不能返回"不存在"。"""
    from digital_worker.hitl.registry import HitlStoreUnavailable

    registry, client = polling_registry
    monkeypatch.setattr(
        "digital_worker.hitl.registry._HITL_POLL_COMMAND_TIMEOUT_SECONDS", 0.01,
    )

    async def hang(*args, **kwargs):
        await asyncio.Event().wait()

    if method_name == "load_pending":
        client.hgetall = AsyncMock(side_effect=hang)
        awaitable = registry.load_pending("hitl-command-timeout")
    else:
        client.smembers = AsyncMock(side_effect=hang)
        awaitable = registry.list_pending_by_workflow("workflow-command-timeout")

    with pytest.raises(HitlStoreUnavailable):
        await asyncio.wait_for(awaitable, timeout=0.5)


@pytest.mark.asyncio
@pytest.mark.parametrize("parent_run_id", [None, "parent"])
@pytest.mark.parametrize(
    "blocked_operation", ["cancel_check", "cancel_enqueue"],
)
async def test_waiter_consumes_durable_cancel_after_command_timeout(
    polling_registry, monkeypatch, parent_run_id, blocked_operation,
):
    """直连与编排等待中命令挂起后，仍能领取其他连接已投递的取消。"""
    from digital_worker.hitl.waiter import wait_for_hitl_signal

    registry, client = polling_registry
    monkeypatch.setattr(
        "digital_worker.hitl.registry._HITL_POLL_COMMAND_TIMEOUT_SECONDS", 0.01,
    )
    hitl_id = "hitl-waiter-timeout"
    pending_key = f"hitl:pending:{hitl_id}"
    pending = {"signal_state": "waiting", "signal_id": ""}
    client.hashes[pending_key] = pending
    reason = "cancelled by another pod"
    command_cancelled = asyncio.Event()

    async def hang(*args, **kwargs):
        pending.update(
            signal_state="cancel_queued", signal_id="durable-cancel",
            signal_reason=reason, signal_end_reason="workflow_cancelled",
        )
        try:
            await asyncio.Event().wait()
        finally:
            command_cancelled.set()

    async def exists(key):
        # pending 是否存在已并入 HMGET，这里只模拟取消标记查询挂起。
        if blocked_operation == "cancel_check" and key.startswith("hitl:cancel:"):
            await hang()
        return blocked_operation == "cancel_enqueue"

    client.exists = AsyncMock(side_effect=exists)
    client.eval = AsyncMock(side_effect=hang)
    claim = AsyncMock(return_value=True)
    monkeypatch.setattr(registry, "claim_hitl_signal", claim)
    cancel_registry = SimpleNamespace(
        is_parent_cancelled=AsyncMock(
            return_value=blocked_operation == "cancel_enqueue",
        ),
    )
    sleep = AsyncMock()

    async def collect():
        return [item async for item in wait_for_hitl_signal(
            registry=registry, cancel_registry=cancel_registry, hitl_id=hitl_id,
            parent_run_id=parent_run_id, workflow_run_id="workflow",
            deadline_at=0, sleep=sleep,
        )]

    results = await asyncio.wait_for(collect(), timeout=0.5)

    assert len(results) == 1
    assert results[0].kind == "cancel"
    assert results[0].reason == reason
    assert results[0].signal_id == "durable-cancel"
    assert command_cancelled.is_set()
    assert client.hmget_calls == 2
    sleep.assert_awaited_once()
    claim.assert_awaited_once_with(
        hitl_id, expected_state="cancel_queued",
        expected_signal_id="durable-cancel",
    )
