"""HITL 结算及巡检安全边界；可额外使用 Lua 引擎执行生产脚本。"""

import asyncio
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from agno.exceptions import RunCancelledException
from redis.exceptions import ConnectionError as RedisConnectionError

from digital_worker.hitl import reaper
from digital_worker.hitl.claim_scope import manage_hitl_claim
from digital_worker.hitl.registry import HitlRegistry
from digital_worker.hitl.signal_protocol import (
    KEY_BY_WORKFLOW, KEY_PENDING, SETTLE_CLAIM_LUA,
)
from digital_worker.hitl.snapshot import HitlSnapshot
from manual.reproduce_hitl_owner_lost import IncidentRedis
from utils.cancel_user_context import get_cancel_source


@pytest_asyncio.fixture(params=["memory", "lua"])
async def safety(request, monkeypatch):
    """隔离 Redis；Lua 模式缺少可选依赖时跳过，不读取线上连接配置。"""
    if request.param == "lua":
        backend = pytest.importorskip("fakeredis.aioredis")
        client = backend.FakeRedis(decode_responses=True)
    else:
        client = IncidentRedis()
    registry = HitlRegistry()
    monkeypatch.setattr(HitlRegistry, "_get_async_redis", lambda self: client)
    monkeypatch.setattr(reaper, "get_hitl_registry", lambda: registry)
    monkeypatch.setattr(reaper, "get_async_redis_client", lambda: client)
    monkeypatch.setattr("digital_worker.hitl.registry.time", lambda: 1000.0)
    try:
        yield SimpleNamespace(registry=registry, client=client)
    finally:
        close = getattr(client, "aclose", None)
        if close is not None:
            await close()


def snapshot(**changes):
    """构造可结算的旧领取，字段覆盖仅用于指定某个控制边界。"""
    original = HitlSnapshot(
        hitl_id="safety-old", workflow_run_id="safety-workflow",
        session_id="safety-session", user_id=None,
        agent_id="worker", kind="agent", endpoint="http://remote.invalid",
        remote_id="worker", remote_run_id="remote-old", step_id="step_1",
        created_at=900, deadline_at=5000,
        signal_state="consumed", signal_id="claimed", claim_lease_until=999,
    )
    return replace(original, **changes)


async def reap(cancel, now=1000):
    """执行巡检测试接缝，返回已完成取消回调的工作流。"""
    return await reaper._scan_and_reap_unlocked(
        cancel_workflow_fn=cancel, now=now,
    )


@pytest.mark.asyncio
async def test_settled_claim_survives_cleanup_failure_without_cancelling(
    safety, monkeypatch,
):
    """数据删除失败仍有已结算事实，旧租约不能影响新的正常等待。"""
    registry = safety.registry
    old = snapshot()
    new = snapshot(
        hitl_id="safety-new", step_id="step_3", signal_state="waiting",
        signal_id="", claim_lease_until=0,
    )
    for pending in (old, new):
        assert await registry.persist_pending(pending.hitl_id, pending)
    cleanup = registry.cleanup_hitl
    monkeypatch.setattr(
        registry, "cleanup_hitl", AsyncMock(side_effect=OSError("down")),
    )
    with pytest.raises(ValueError, match="remote failed"):
        async with manage_hitl_claim(registry, old.workflow_run_id) as scope:
            await scope.start(old.hitl_id, old.signal_id)
            raise ValueError("remote failed")
    settled = await registry.load_pending(old.hitl_id)
    assert settled.claim_settled and settled.claim_lease_until == 0
    assert settled.signal_state == "consumed"
    assert not await registry.renew_claim_lease(
        old.hitl_id, old.signal_id, old.workflow_run_id,
    )
    cancel = AsyncMock()
    assert await reap(cancel) == []
    cancel.assert_not_awaited()
    monkeypatch.setattr(registry, "cleanup_hitl", cleanup)
    assert await reap(cancel) == []
    assert await registry.load_pending(old.hitl_id) is None
    assert (await registry.load_pending(new.hitl_id)).signal_state == "waiting"


@pytest.mark.asyncio
async def test_settlement_and_owner_loss_have_one_winner(safety):
    """结算与失联裁决竞争只有一方成功，迟到心跳不能复活已结束领取。"""
    registry = safety.registry
    pending = snapshot()
    assert await registry.persist_pending(pending.hitl_id, pending)
    settled, lost = await asyncio.gather(
        registry.settle_claim(
            pending.hitl_id, pending.signal_id, pending.workflow_run_id,
        ),
        registry.expire_claim_lease(
            pending.hitl_id, pending.signal_id, 1000,
            workflow_run_id=pending.workflow_run_id,
        ),
    )
    assert (settled == "ok") != lost
    assert settled in {"ok", "owner_lost"}
    assert not await registry.renew_claim_lease(
        pending.hitl_id, pending.signal_id, pending.workflow_run_id,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["heartbeat", "settlement", "handoff"])
async def test_stale_consumed_snapshot_cannot_authorize_cancel(
    safety, monkeypatch, change,
):
    """快照读取后发生续租、结算或交接，必须由原子命令拒绝旧裁决。"""
    registry = safety.registry
    old = snapshot()
    assert await registry.persist_pending(old.hitl_id, old)
    expire = registry.expire_claim_lease

    async def changed_before_expire(*args, **kwargs):
        if change == "heartbeat":
            assert await registry.renew_claim_lease(
                old.hitl_id, old.signal_id, old.workflow_run_id,
            )
        elif change == "settlement":
            assert await registry.settle_claim(
                old.hitl_id, old.signal_id, old.workflow_run_id,
            ) == "ok"
        else:
            new = snapshot(hitl_id="safety-next", signal_state="waiting", signal_id="")
            assert await registry.persist_pending(new.hitl_id, new)
            assert await registry.complete_claim_handoff(
                old.hitl_id, new.hitl_id, old.workflow_run_id,
            ) == "ok"
        return await expire(*args, **kwargs)

    monkeypatch.setattr(registry, "expire_claim_lease", changed_before_expire)
    cancel = AsyncMock()
    assert await reap(cancel) == []
    cancel.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("state", ["waiting", "resume_queued"])
async def test_extended_deadline_is_rechecked_atomically(safety, monkeypatch, state):
    """读取超时快照后延期，Lua 必须读取最新 deadline 而非盲信旧参数。"""
    registry = safety.registry
    pending = snapshot(signal_state=state, deadline_at=950)
    assert await registry.persist_pending(pending.hitl_id, pending)
    enqueue = registry.enqueue_hitl_signal

    async def extend_before_enqueue(*args, **kwargs):
        await safety.client.hset(
            KEY_PENDING.format(hitl_id=pending.hitl_id),
            mapping={"deadline_at": "5000"},
        )
        return await enqueue(*args, **kwargs)

    monkeypatch.setattr(registry, "enqueue_hitl_signal", extend_before_enqueue)
    cancel = AsyncMock()
    assert await reap(cancel) == []
    cancel.assert_not_awaited()
    assert (await registry.load_pending(pending.hitl_id)).signal_state == state


@pytest.mark.asyncio
async def test_legacy_deadline_respects_resume_claim_grace(safety):
    """旧快照没有绝对截止时间时，也保留已提交响应的领取宽限。"""
    registry = safety.registry
    pending = snapshot(
        signal_state="resume_queued", deadline_at=0, created_at=930,
        max_wait_seconds=60,
    )
    assert await registry.persist_pending(pending.hitl_id, pending)
    cancel = AsyncMock()
    assert await reap(cancel) == []
    cancel.assert_not_awaited()
    remaining = await registry.load_pending(pending.hitl_id)
    assert remaining.signal_state == "resume_queued"


@pytest.mark.asyncio
@pytest.mark.parametrize("state", ["cancel_queued", "unknown", "consumed"])
@pytest.mark.parametrize("invalid", ["nan", "inf", "-1"])
async def test_invalid_state_or_lease_does_not_cancel(safety, state, invalid):
    """未知状态及不可信租约不得成为取消正常会话的依据。"""
    registry = safety.registry
    pending = snapshot(signal_state=state, deadline_at=950)
    assert await registry.persist_pending(pending.hitl_id, pending)
    await safety.client.hset(
        KEY_PENDING.format(hitl_id=pending.hitl_id),
        mapping={"claim_lease_until": invalid},
    )
    cancel = AsyncMock()
    assert await reap(cancel) == []
    cancel.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("invalid", ["nan", "inf", "-1"])
async def test_invalid_deadline_does_not_cancel(safety, invalid):
    """损坏的截止时间不可降级成立即超时。"""
    registry = safety.registry
    pending = snapshot(signal_state="waiting", deadline_at=950)
    assert await registry.persist_pending(pending.hitl_id, pending)
    await safety.client.hset(
        KEY_PENDING.format(hitl_id=pending.hitl_id), mapping={"deadline_at": invalid},
    )
    cancel = AsyncMock()
    assert await reap(cancel) == []
    cancel.assert_not_awaited()


@pytest.mark.asyncio
async def test_wrong_workflow_index_never_cancels_unrelated_run(safety):
    """错挂索引不能把另一个工作流的过期领取用于当前工作流取消。"""
    registry = safety.registry
    pending = snapshot()
    assert await registry.persist_pending(pending.hitl_id, pending)
    await safety.client.srem(
        KEY_BY_WORKFLOW.format(workflow_run_id=pending.workflow_run_id),
        pending.hitl_id,
    )
    await safety.client.sadd(
        KEY_BY_WORKFLOW.format(workflow_run_id="unrelated"), pending.hitl_id,
    )
    cancel = AsyncMock()
    assert await reap(cancel) == []
    cancel.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("source", ["owner_lost", "hitl_timeout"])
async def test_real_expiration_still_cancels_and_retries(safety, source):
    """真正失联和超时仍取消，取消回调暂时失败后保留依据供下一轮重试。"""
    registry = safety.registry
    pending = snapshot()
    if source == "hitl_timeout":
        pending = replace(
            pending, signal_state="waiting", signal_id="", deadline_at=950,
        )
    assert await registry.persist_pending(pending.hitl_id, pending)
    failed = AsyncMock(side_effect=RuntimeError("temporary"))
    assert await reap(failed) == []
    first = await registry.load_pending(pending.hitl_id)
    observed = []

    async def cancel(workflow):
        observed.append(get_cancel_source())

    assert await reap(cancel) == [pending.workflow_run_id]
    assert observed == [source]
    assert (await registry.load_pending(pending.hitl_id)).signal_id == first.signal_id


@pytest.mark.asyncio
async def test_settlement_response_loss_is_idempotently_retried(safety, monkeypatch):
    """服务端已结算但响应丢失，重试不会误报失败或重新启用租约。"""
    registry = safety.registry
    pending = snapshot()
    assert await registry.persist_pending(pending.hitl_id, pending)
    evaluate = safety.client.eval
    failures = 0

    async def lose_response(script, *args):
        nonlocal failures
        result = await evaluate(script, *args)
        if script == SETTLE_CLAIM_LUA and not failures:
            failures += 1
            raise RedisConnectionError("response lost")
        return result

    monkeypatch.setattr(safety.client, "eval", lose_response)
    assert await registry.settle_claim(
        pending.hitl_id, pending.signal_id, pending.workflow_run_id,
    ) == "ok"
    assert failures == 1
    assert (await registry.load_pending(pending.hitl_id)).claim_settled


@pytest.mark.asyncio
async def test_late_execution_cannot_erase_owner_loss(safety):
    """失联围栏已经获胜时，迟到调用不能结算并删除它。"""
    registry = safety.registry
    pending = snapshot(signal_state="owner_lost")
    assert await registry.persist_pending(pending.hitl_id, pending)
    with pytest.raises(RunCancelledException, match="owner_lost"):
        async with manage_hitl_claim(registry, pending.workflow_run_id) as scope:
            await scope.start(pending.hitl_id, pending.signal_id)
            await scope.finish()
    assert (await registry.load_pending(pending.hitl_id)).signal_state == "owner_lost"


@pytest.mark.asyncio
async def test_lost_reaper_lock_aborts_before_cancel(safety, monkeypatch):
    """巡检锁丢失时停止仍在读取的旧扫描，不调用工作流取消。"""
    registry = safety.registry
    pending = snapshot()
    assert await registry.persist_pending(pending.hitl_id, pending)
    reading = asyncio.Event()

    async def blocked_read(hitl_id):
        reading.set()
        await asyncio.Event().wait()

    async def lost_lock(*args):
        await reading.wait()

    monkeypatch.setattr(registry, "load_pending", blocked_read)
    monkeypatch.setattr(reaper, "_renew_reaper_lock", lost_lock)
    cancel = AsyncMock()
    assert await asyncio.wait_for(
        reaper._scan_and_reap(cancel_workflow_fn=cancel), timeout=3,
    ) == []
    cancel.assert_not_awaited()


@pytest.mark.asyncio
async def test_unpublished_wait_retirement_cannot_cancel_or_discard_input(safety):
    """交接失败的新等待可撤销；已有用户响应的等待不允许按未发布请求删除。"""
    registry = safety.registry
    pending = snapshot(
        signal_state="waiting", signal_id="", deadline_at=950,
    )
    assert await registry.persist_pending(pending.hitl_id, pending)
    assert await registry.retire_unpublished_pending(
        pending.hitl_id, pending.workflow_run_id,
    ) == "ok"
    cancel = AsyncMock()
    assert await reap(cancel) == []
    cancel.assert_not_awaited()
    responded = replace(
        pending, hitl_id="safety-responded", signal_state="resume_queued",
        signal_id="user-response", deadline_at=5000,
    )
    assert await registry.persist_pending(responded.hitl_id, responded)
    assert await registry.retire_unpublished_pending(
        responded.hitl_id, responded.workflow_run_id,
    ) == "stale"
    assert (await registry.load_pending(responded.hitl_id)).signal_id == "user-response"
