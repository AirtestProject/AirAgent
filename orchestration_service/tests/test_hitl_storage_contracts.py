"""HITL 快照和工作流索引的事务及清理契约。"""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, call

import pytest

from digital_worker.hitl.registry import HitlRegistry, HitlStoreUnavailable
from digital_worker.hitl.snapshot import HitlSnapshot


@pytest.fixture
def storage(monkeypatch):
    """构造只暴露真实 Redis 命令接口的事务替身。"""
    pipeline = MagicMock()
    pipeline.execute = AsyncMock(return_value=[])
    client = SimpleNamespace(
        pipeline=MagicMock(return_value=pipeline),
        hget=AsyncMock(return_value=b"workflow-1"),
    )
    monkeypatch.setattr(HitlRegistry, "_get_async_redis", lambda self: client)
    return HitlRegistry(), client, pipeline


@pytest.mark.asyncio
async def test_pending_and_index_are_registered_in_one_transaction(storage):
    """一次事务同时登记快照和工作流索引，并设置相同的有效期。"""
    registry, client, pipeline = storage
    snapshot = HitlSnapshot(
        hitl_id="hitl-1", workflow_run_id="workflow-1",
        session_id="session-1", user_id=None,
        agent_id="worker-1", kind="agent", endpoint="https://remote.invalid",
        remote_id="agent-1", remote_run_id="run-1",
        step_id="step-1",
    )

    assert await registry.persist_pending("hitl-1", snapshot)

    client.pipeline.assert_called_once_with()
    pipeline.execute.assert_awaited_once_with()
    assert pipeline.method_calls == [
        call.hset("hitl:pending:hitl-1", mapping=snapshot.to_redis_mapping()),
        call.expire("hitl:pending:hitl-1", 90000),
        call.sadd("hitl:by_workflow:workflow-1", "hitl-1"),
        call.expire("hitl:by_workflow:workflow-1", 90000),
        call.execute(),
    ]


def test_legacy_snapshot_fields_are_ignored_when_loading():
    """旧快照的已删字段在读取时直接忽略，保证滚动升级期间可共读同一份 pending。"""
    snapshot = HitlSnapshot.from_redis_mapping({
        "hitl_id": "hitl-1",
        "workflow_run_id": "workflow-1",
        "session_id": "session-1",
        "agent_id": "worker-1",
        "kind": "agent",
        "endpoint": "https://remote.invalid",
        "remote_id": "agent-1",
        "remote_run_id": "run-1",
        "step_id": "step-1",
        "continue_session_id": "continue",
        "deadline_at": "100.0",
        # 以下均为旧版本写入、当前已不再读取的字段
        "pause_event_json": '{"tools": []}',
        "accumulated_content": "content",
        "route": "direct",
        "plan_id": "plan",
        "tool_call_id": "tool",
        "parent_run_id": "parent",
        "executor_run_id": "executor",
        "session_state_subset": '{"_workflow_run_id": "workflow-1"}',
        "local_session_id": "local",
        "read_timeout_seconds": "30",
    })

    assert snapshot.hitl_id == "hitl-1"
    assert snapshot.continue_session_id == "continue"
    assert snapshot.deadline_at == 100.0
    assert snapshot.signal_state == "waiting"
    for removed in (
        "pause_event_json", "accumulated_content", "route", "plan_id",
        "tool_call_id", "parent_run_id", "executor_run_id",
        "session_state_subset", "local_session_id", "read_timeout_seconds",
    ):
        assert not hasattr(snapshot, removed), removed


@pytest.mark.asyncio
async def test_drop_pending_removes_only_its_own_index_member(storage):
    """清理不检查或删除整个索引，其他并发登记的 HITL 不受影响。"""
    registry, client, pipeline = storage

    await registry.drop_pending("hitl-1")

    client.pipeline.assert_called_once_with()
    assert pipeline.method_calls == [
        call.delete("hitl:pending:hitl-1"),
        call.delete("hitl:resume:hitl-1"),
        call.srem("hitl:by_workflow:workflow-1", "hitl-1"),
        call.execute(),
    ]


@pytest.mark.asyncio
async def test_list_pending_raises_instead_of_returning_empty(monkeypatch):
    """索引读取失败必须抛出，不能把故障当成"没有 pending"。"""
    client = SimpleNamespace(smembers=AsyncMock(side_effect=RuntimeError("reset")))
    monkeypatch.setattr(HitlRegistry, "_get_async_redis", lambda self: client)

    with pytest.raises(HitlStoreUnavailable):
        await HitlRegistry().list_pending_by_workflow("workflow-1")


@pytest.mark.asyncio
async def test_fork_guard_treats_unknown_as_pending(monkeypatch):
    """分叉守卫在存储不可用时按"有 pending"处理，宁拒绝分叉也不复制会话。"""
    registry = HitlRegistry()

    async def unavailable(_workflow_run_id: str) -> list[str]:
        raise HitlStoreUnavailable("redis down")

    monkeypatch.setattr(registry, "list_pending_by_workflow", unavailable)

    assert await registry.has_pending_hitl_for_workflow_run("workflow-1") is True


@pytest.mark.asyncio
async def test_finalize_cancelled_workflow_surfaces_unavailable(monkeypatch):
    """取消收尾无法枚举时向上抛出，避免"清理失败"被呈现成"无需清理"。"""
    registry = HitlRegistry()

    async def unavailable(_workflow_run_id: str) -> list[str]:
        raise HitlStoreUnavailable("redis down")

    monkeypatch.setattr(registry, "list_pending_by_workflow", unavailable)
    cleanup = AsyncMock()
    monkeypatch.setattr(registry, "cleanup_hitl", cleanup)

    with pytest.raises(HitlStoreUnavailable):
        await registry.finalize_cancelled_workflow("workflow-1")
    cleanup.assert_not_awaited()


@pytest.mark.asyncio
async def test_max_deadline_keeps_other_entries_when_one_snapshot_unreadable(
    monkeypatch,
):
    """单条快照不可读只跳过该条，已算出的最大 deadline 仍然返回。"""
    registry = HitlRegistry()

    async def listed(_workflow_run_id: str) -> list[str]:
        return ["hitl-bad", "hitl-ok"]

    async def load(hitl_id: str):
        if hitl_id == "hitl-bad":
            raise HitlStoreUnavailable("broken snapshot")
        return SimpleNamespace(deadline_at=123.0)

    monkeypatch.setattr(registry, "list_pending_by_workflow", listed)
    monkeypatch.setattr(registry, "load_pending", load)

    assert await registry.max_deadline_for_workflow("workflow-1") == 123.0


@pytest.mark.asyncio
async def test_reaper_skips_unreadable_snapshot_and_keeps_scanning(monkeypatch):
    """reaper 遇到不可读快照只跳过该条，其余 workflow 仍被巡检并按期取消。"""
    from digital_worker.hitl import reaper

    class _Registry:
        async def iter_pending_workflows(self):
            yield "workflow-bad", ["hitl-bad"]
            yield "workflow-ok", ["hitl-ok"]

        async def load_pending(self, hitl_id: str):
            if hitl_id == "hitl-bad":
                raise HitlStoreUnavailable("broken snapshot")
            return SimpleNamespace(
                hitl_id=hitl_id,
                workflow_run_id="workflow-ok",
                signal_state="waiting",
                signal_id="",
                claim_lease_until=0.0,
                deadline_at=100.0,
                max_wait_seconds=10,
                created_at=0.0,
                session_id="session-1",
            )

        async def enqueue_hitl_signal(self, *args, **kwargs) -> str:
            return "ok"

    monkeypatch.setattr(reaper, "get_hitl_registry", lambda: _Registry())
    cancel = AsyncMock()

    cancelled = await reaper._scan_and_reap_unlocked(
        cancel_workflow_fn=cancel, now=200.0,
    )

    assert cancelled == ["workflow-ok"]
    cancel.assert_awaited_once_with("workflow-ok")


@pytest.mark.asyncio
async def test_cancel_cascade_survives_unreadable_snapshot(monkeypatch):
    """取消级联遇到不可读快照只跳过远端通知，其余 HITL 照常投递取消。"""
    from digital_worker.hitl import flow

    registry = SimpleNamespace(
        mark_workflow_cancelled=AsyncMock(return_value=True),
        workflow_cancel_end_reason=AsyncMock(return_value=None),
        list_pending_by_workflow=AsyncMock(return_value=["hitl-bad", "hitl-ok"]),
        load_pending=AsyncMock(side_effect=[
            HitlStoreUnavailable("broken snapshot"),
            SimpleNamespace(hitl_id="hitl-ok"),
        ]),
        enqueue_hitl_signal=AsyncMock(return_value="ok"),
    )
    notify = AsyncMock()
    monkeypatch.setattr(flow, "get_hitl_registry", lambda: registry)
    monkeypatch.setattr(flow, "schedule_remote_cancel_from_snapshot", notify)
    monkeypatch.setattr(flow, "get_cancel_source", lambda: None)

    cancelled = await flow.cancel_pending_hitl("workflow-1", reason="cancelled")

    assert cancelled == ["hitl-bad", "hitl-ok"]
    assert registry.enqueue_hitl_signal.await_count == 2
    notify.assert_awaited_once()


@pytest.mark.asyncio
async def test_unconfigured_storage_follows_degradation_convention(monkeypatch):
    """未配置 Redis 时按约定降级：事实读抛出，控制读返回保守值。"""
    monkeypatch.setattr(HitlRegistry, "_get_async_redis", lambda self: None)
    registry = HitlRegistry()

    with pytest.raises(HitlStoreUnavailable):
        await registry.load_pending("hitl-1")
    with pytest.raises(HitlStoreUnavailable):
        await registry.list_pending_by_workflow("workflow-1")
    with pytest.raises(HitlStoreUnavailable):
        await registry.complete_claim_handoff("previous", "next", "workflow-1")
    with pytest.raises(HitlStoreUnavailable):
        async for _ in registry.iter_pending_workflows():
            pass

    assert (await registry.poll_hitl_signal("hitl-1")).pending_exists is True
    assert await registry.enqueue_hitl_signal("hitl-1", signal_type="resume") == "unavailable"
    assert await registry.refresh_pending_ttl("hitl-1") is True
    assert await registry.is_workflow_cancelled("workflow-1") is False
    assert await registry.mark_workflow_cancelled("workflow-1") is False


@pytest.mark.asyncio
async def test_pending_scan_uses_protocol_key_prefix(monkeypatch):
    """reaper 的扫描模式由协议常量派生，键布局只在一处定义。"""
    from digital_worker.hitl.signal_protocol import KEY_BY_WORKFLOW_PREFIX

    patterns: list[str] = []

    class _Client:
        async def scan_iter(self, match: str, count: int):
            patterns.append(match)
            for _ in ():
                yield None

    monkeypatch.setattr(HitlRegistry, "_get_async_redis", lambda self: _Client())
    registry = HitlRegistry()

    assert [item async for item in registry.iter_pending_workflows()] == []
    assert patterns == [f"{KEY_BY_WORKFLOW_PREFIX}*"]
    assert KEY_BY_WORKFLOW_PREFIX == "hitl:by_workflow:"
