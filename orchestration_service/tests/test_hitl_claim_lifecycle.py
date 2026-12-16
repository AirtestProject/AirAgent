"""真实 Redis 上的 claim 失联围栏、跨进程取消及结构化原因契约。"""

import asyncio
from time import time
from dataclasses import replace
from unittest.mock import AsyncMock

import pytest

from digital_worker.hitl import flow, reaper, waiter
from digital_worker.hitl.registry import HitlRegistry
from digital_worker.hitl.snapshot import HitlSnapshot


@pytest.fixture
def registry(redis_store, monkeypatch):
    """生产协议使用同一个显式临时实例，远端取消出网隔离。"""
    monkeypatch.setattr(HitlRegistry, "_get_async_redis", lambda self: redis_store)
    registry = HitlRegistry()
    monkeypatch.setattr(reaper, "get_hitl_registry", lambda: registry)
    monkeypatch.setattr(flow, "get_hitl_registry", lambda: registry)
    monkeypatch.setattr(flow, "schedule_remote_cancel_from_snapshot", AsyncMock())
    return registry


async def pending(registry):
    """建立一条可响应的暂停记录。"""
    snapshot = HitlSnapshot(
        hitl_id="test-lifecycle-pause", workflow_run_id="test-lifecycle-workflow",
        session_id="session", user_id=None,
        agent_id="worker", kind="agent", endpoint="http://remote.invalid",
        remote_id="worker", remote_run_id="remote", step_id="step", deadline_at=time() + 1,
    )
    assert await registry.persist_pending(snapshot.hitl_id, snapshot)
    return snapshot


async def claim(registry, snapshot):
    """领取响应并取回服务端记录的租约，不靠本地猜测生效。"""
    assert await registry.enqueue_hitl_signal(
        snapshot.hitl_id, signal_type="resume", payload={"user_inputs": []},
    ) == "ok"
    polled = await registry.poll_hitl_signal(snapshot.hitl_id)
    assert await registry.claim_hitl_signal(
        snapshot.hitl_id, expected_state="resume_queued",
        expected_signal_id=polled.signal["signal_id"],
    )
    return await registry.load_pending(snapshot.hitl_id)


@pytest.mark.asyncio
async def test_consumed_owner_alive_then_dead_closes_without_original_consumer(registry):
    """有效续跑不受旧 deadline 影响，owner 死亡后无需原协程仍可终结。"""
    snapshot = await pending(registry)
    claimed = await claim(registry, snapshot)
    cancelled = AsyncMock()
    await reaper._scan_and_reap_unlocked(
        cancel_workflow_fn=cancelled, now=claimed.claim_lease_until - 1,
    )
    cancelled.assert_not_awaited()

    async def cancel(workflow):
        assert (await registry.poll_hitl_signal(snapshot.hitl_id)).pending_exists
        await flow.cancel_pending_hitl(workflow)
        await registry.finalize_cancelled_workflow(workflow)

    assert await reaper._scan_and_reap_unlocked(
        cancel_workflow_fn=cancel, now=claimed.claim_lease_until + 1,
    ) == [snapshot.workflow_run_id]
    assert not (await registry.poll_hitl_signal(snapshot.hitl_id)).pending_exists
    assert not await registry.renew_claim_lease(
        snapshot.hitl_id, claimed.signal_id, snapshot.workflow_run_id,
    )


@pytest.mark.asyncio
async def test_heartbeat_and_reaper_race_is_atomically_fenced(registry, monkeypatch):
    """心跳或失联裁决只有一方获胜，围栏后迟到心跳不能复活执行。"""
    snapshot = await pending(registry)
    claimed = await claim(registry, snapshot)
    now = claimed.claim_lease_until + 1
    monkeypatch.setattr("digital_worker.hitl.registry.time", lambda: now)
    lost, renewed = await asyncio.gather(
        registry.expire_claim_lease(snapshot.hitl_id, claimed.signal_id, now),
        registry.renew_claim_lease(snapshot.hitl_id, claimed.signal_id, snapshot.workflow_run_id),
    )
    assert int(lost) + int(renewed) == 1
    if lost:
        assert await registry.expire_claim_lease(snapshot.hitl_id, claimed.signal_id, now)
        assert not await registry.renew_claim_lease(
            snapshot.hitl_id, claimed.signal_id, snapshot.workflow_run_id,
        )


@pytest.mark.asyncio
async def test_timeout_origin_survives_generic_cancel_and_claim(registry):
    """timeout 被通用 cancel 覆盖后，结构化来源仍是原始 HITL 超时。"""
    snapshot = await pending(registry)
    assert await registry.enqueue_hitl_signal(
        snapshot.hitl_id, signal_type="timeout",
        now_ts=time() + 10, deadline_at=snapshot.deadline_at,
    ) == "ok"
    assert await registry.enqueue_hitl_signal(
        snapshot.hitl_id, signal_type="cancel", reason="workflow cancelled",
    ) == "ok"
    results = [item async for item in waiter.wait_for_hitl_signal(
        registry=registry, cancel_registry=None, hitl_id=snapshot.hitl_id,
        parent_run_id=None, workflow_run_id=None, deadline_at=snapshot.deadline_at,
    )]
    assert results[-1].kind == "cancel"
    assert results[-1].end_reason == "hitl_timeout"


@pytest.mark.asyncio
async def test_claim_heartbeat_is_closed_deterministically(registry, monkeypatch):
    """租约任务在作用域退出时停止。"""
    snapshot = await pending(registry)
    claimed = await claim(registry, snapshot)
    monkeypatch.setattr(waiter, "CLAIM_HEARTBEAT_INTERVAL_SECONDS", 0.01)
    observed = asyncio.Event()
    renew = registry.renew_claim_lease

    async def heartbeat(*args):
        result = await renew(*args)
        observed.set()
        return result

    monkeypatch.setattr(registry, "renew_claim_lease", heartbeat)
    async with waiter.maintain_claim_lease(
        registry, snapshot.hitl_id, claimed.signal_id, snapshot.workflow_run_id,
    ):
        await asyncio.wait_for(observed.wait(), 1)
    after = (await registry.load_pending(snapshot.hitl_id)).claim_lease_until
    await asyncio.sleep(0.03)
    assert (await registry.load_pending(snapshot.hitl_id)).claim_lease_until == after


@pytest.mark.asyncio
async def test_owner_loss_retries_failed_workflow_cleanup(registry):
    """收尾失败保留 owner_lost 围栏，下一轮无需原消费者仍可重试。"""
    snapshot = await pending(registry)
    claimed = await claim(registry, snapshot)
    callback = AsyncMock(side_effect=RuntimeError("temporary"))
    assert await reaper._scan_and_reap_unlocked(
        cancel_workflow_fn=callback, now=claimed.claim_lease_until + 1,
    ) == []
    callback.side_effect = None
    assert await reaper._scan_and_reap_unlocked(
        cancel_workflow_fn=callback, now=claimed.claim_lease_until + 2,
    ) == [snapshot.workflow_run_id]


@pytest.mark.asyncio
async def test_next_pause_handoff_keeps_old_claim_until_new_pending_is_durable(registry):
    """交接失败保留旧控制依据，下一轮建立后才原子清理，不能留下失联空窗。"""
    snapshot = await pending(registry)
    claimed = await claim(registry, snapshot)
    next_id = "test-lifecycle-next"
    assert await registry.complete_claim_handoff(
        snapshot.hitl_id, snapshot.hitl_id, snapshot.workflow_run_id,
    ) == "invalid"
    assert await registry.complete_claim_handoff(
        snapshot.hitl_id, next_id, snapshot.workflow_run_id,
    ) == "pending_missing"
    assert (await registry.poll_hitl_signal(snapshot.hitl_id)).pending_exists
    assert await registry.renew_claim_lease(
        snapshot.hitl_id, claimed.signal_id, snapshot.workflow_run_id,
    )
    assert await registry.persist_pending(
        next_id, replace(snapshot, hitl_id=next_id, deadline_at=time() + 86400),
    )
    assert await registry.complete_claim_handoff(
        snapshot.hitl_id, next_id, snapshot.workflow_run_id,
    ) == "ok"
    assert not (await registry.poll_hitl_signal(snapshot.hitl_id)).pending_exists
    assert (await registry.poll_hitl_signal(next_id)).pending_exists
    assert await registry.list_pending_by_workflow(snapshot.workflow_run_id) == [next_id]


@pytest.mark.asyncio
async def test_generic_cancel_keeps_previously_confirmed_workflow_source(registry):
    """通用取消不得用通用来源覆盖已持久化的用户取消。"""
    snapshot = await pending(registry)
    assert await registry.mark_workflow_cancelled(
        snapshot.workflow_run_id, end_reason="user_cancelled",
    )
    await flow.cancel_pending_hitl(snapshot.workflow_run_id, reason="workflow cancelled")
    polled = await registry.poll_hitl_signal(snapshot.hitl_id)
    assert polled.signal["end_reason"] == "user_cancelled"
