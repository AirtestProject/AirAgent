# coding=utf-8
"""``GracefulShutdownManager`` run 注册表与排空等待的单元测试。

覆盖 drain-inflight-runs 变更在管理器一侧的全部语义：

- run 条目登记幂等（保留首次登记时间、刷新登记原因）与活动信号刷新节流；
- 排空等待以"run 注册表与远程任务注册表均清空"为完成条件：任一注册表注销即唤醒、
  仅两表均空才返回 True、超时返回 False 并同时输出两表清单；
- draining 期间 ``register_task`` 不再拒绝（去 ``DrainingError``）；
- 陈旧条目按"无活动时长"剔除、有在途远程任务的 run 不参与剔除（远端长任务只发心跳、
  任务注销后 run 才可剔除）、run 条目剔除后同 session 的残留任务条目联动剔除、有持续
  活动的条目不被剔除、无属主 run 的残留任务条目按同一阈值独立剔除；
- draining 即时日志与周期日志输出 run 清单 + 远程任务统计，探针负载含两套计数。
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from utils import graceful_shutdown as gs
from utils.graceful_shutdown import (
    GracefulShutdownManager,
    build_remote_task_metadata,
    register_health_probe_routes,
)

RUN_ID = "run-1"
SESSION_ID = "sess-1"


def _manager(
    monkeypatch: pytest.MonkeyPatch,
    *,
    threshold: float = 0.01,
    interval: float = 0.02,
) -> GracefulShutdownManager:
    """构造测试用管理器。

    闲置阈值下限（生产为 1800 秒）与 run 活动刷新节流（生产为 30 秒）都改成秒级，
    否则测试无法在合理时间内触发剔除；两处都是模块级常量，属公开行为参数。
    """
    monkeypatch.setattr(gs, "MIN_STALE_ENTRY_THRESHOLD_SECONDS", 0.0)
    monkeypatch.setattr(gs, "_RUN_TOUCH_INTERVAL_SECONDS", 0.0)
    return GracefulShutdownManager(
        stale_entry_threshold_seconds=threshold,
        stale_check_interval_seconds=interval,
    )


def _task(session_id: str | None = SESSION_ID, node_id: str = "node-1"):
    """构造一条远程任务元数据。"""
    return build_remote_task_metadata(
        session_id=session_id,
        agent_id="worker-1",
        node_id=node_id,
        source="loop-tool",
    )


async def _register(manager: GracefulShutdownManager, reason: str = "start") -> None:
    """登记 run 条目。"""
    await manager.register_workflow_run(
        run_id=RUN_ID, session_id=SESSION_ID, register_reason=reason
    )


# ── 登记 / 刷新 / 注销 ──


@pytest.mark.asyncio
async def test_register_workflow_run_is_idempotent(monkeypatch):
    """同一 run 重复登记只保留一个条目，保留首登时间并刷新登记原因。"""
    manager = _manager(monkeypatch)

    await _register(manager, "start")
    first = manager.registered_runs_snapshot()[0]
    await asyncio.sleep(0.01)
    await _register(manager, "resume")
    second = manager.registered_runs_snapshot()[0]

    assert manager.running_run_count() == 1
    assert second["register_reason"] == "resume"
    assert second["started_at"] == first["started_at"]
    assert second["stale"] is False


@pytest.mark.asyncio
async def test_touch_refreshes_only_registered_runs(monkeypatch):
    """活动信号只刷新已登记条目；未登记 run_id 不会凭空建条目。"""
    manager = _manager(monkeypatch)
    await _register(manager)
    before = manager.registered_runs_snapshot()[0]["last_active_at"]

    await asyncio.sleep(0.01)
    manager.touch_workflow_run(RUN_ID)
    manager.touch_workflow_run("unknown-run")

    assert manager.registered_runs_snapshot()[0]["last_active_at"] > before
    assert manager.running_run_count() == 1


@pytest.mark.asyncio
async def test_unregister_is_idempotent(monkeypatch):
    """重复注销（执行体 finally 与事件层兜底都会调）不抛异常。"""
    manager = _manager(monkeypatch)
    await _register(manager)

    await manager.unregister_workflow_run(RUN_ID, "completed")
    await manager.unregister_workflow_run(RUN_ID, "completed")

    assert manager.running_run_count() == 0


# ── 排空等待：求并条件 ──


@pytest.mark.asyncio
async def test_wait_returns_true_when_both_registries_empty(monkeypatch):
    """两表均空时立即返回 True（不等待）。"""
    manager = _manager(monkeypatch)

    assert await manager.wait_for_no_running_runs(0.05) is True


@pytest.mark.asyncio
async def test_wait_wakes_up_on_either_registry_unregister(monkeypatch):
    """任一注册表注销即唤醒；仅一侧清空不得提前完成。"""
    manager = _manager(monkeypatch, threshold=1000.0)
    await _register(manager)
    await manager.register_task(_task())

    waiter = asyncio.create_task(manager.wait_for_no_running_runs(5))
    await asyncio.sleep(0.05)
    assert not waiter.done()

    await manager.unregister_workflow_run(RUN_ID)
    await asyncio.sleep(0.05)
    assert not waiter.done(), "run 已清空但远程任务仍在，不得提前完成"

    await manager.unregister_task(_task().task_id)
    assert await asyncio.wait_for(waiter, timeout=1) is True


@pytest.mark.asyncio
async def test_wait_not_completed_by_run_registry_alone(monkeypatch):
    """task 注册表仍有条目时，run 注册表已空也不得完成（防锚点缺口）。"""
    manager = _manager(monkeypatch, threshold=1000.0)
    await manager.register_task(_task())

    assert await manager.wait_for_no_running_runs(0.1) is False


@pytest.mark.asyncio
async def test_wait_not_completed_by_task_registry_alone(monkeypatch):
    """run 注册表仍有条目时，task 注册表已空也不得完成。"""
    manager = _manager(monkeypatch, threshold=1000.0)
    await _register(manager)

    assert await manager.wait_for_no_running_runs(0.1) is False


@pytest.mark.asyncio
async def test_wait_timeout_logs_both_registries(monkeypatch):
    """超时返回 False，并把 run 清单与 task 快照一并写入错误日志。"""
    manager = _manager(monkeypatch, threshold=1000.0)
    errors: list[str] = []
    monkeypatch.setattr(gs, "log_error", lambda message, **kwargs: errors.append(str(message)))

    await _register(manager)
    await manager.register_task(_task())

    assert await manager.wait_for_no_running_runs(0.1) is False
    assert errors, "超时必须 log_error"
    assert RUN_ID in errors[0]
    assert "running_tasks" in errors[0]


@pytest.mark.asyncio
async def test_wait_completes_after_task_unregister(monkeypatch):
    """仅注册远程任务（run 注册表为空）时，任务注销即完成排空。"""
    manager = _manager(monkeypatch, threshold=1000.0)
    await manager.register_task(_task())

    waiter = asyncio.create_task(manager.wait_for_no_running_runs(5))
    await asyncio.sleep(0.05)
    await manager.unregister_task(_task().task_id)

    assert await asyncio.wait_for(waiter, timeout=1) is True


# ── register_task 去拒绝（design D3） ──


@pytest.mark.asyncio
async def test_register_task_allowed_while_draining(monkeypatch):
    """draining 中注册远程任务不再抛 ``DrainingError``，也不再拒绝。"""
    manager = _manager(monkeypatch)
    manager.begin_draining()
    try:
        await manager.register_task(_task())
        await manager.register_task(_task(node_id="node-2"))
    finally:
        await manager.stop_draining_log()

    assert manager.is_draining() is True
    assert manager.running_task_count() == 2


@pytest.mark.asyncio
async def test_track_remote_task_in_draining_completes(monkeypatch):
    """上下文追踪在 draining 中同样正常登记与注销（在途 run 的延续路径）。"""
    manager = _manager(monkeypatch)
    manager.begin_draining()
    try:
        async with manager.track_remote_task(_task()):
            assert manager.running_task_count() == 1
    finally:
        await manager.stop_draining_log()

    assert manager.running_task_count() == 0


@pytest.mark.asyncio
async def test_track_remote_task_records_consumer_close_as_cancelled(monkeypatch):
    """消费方提前关闭事件流时按 cancelled 注销，不误记为 completed。"""
    manager = _manager(monkeypatch)
    statuses: list[str] = []
    original_unregister = manager.unregister_task

    async def spy(task_id: str, final_status: str = "completed") -> None:
        statuses.append(final_status)
        await original_unregister(task_id, final_status)

    monkeypatch.setattr(manager, "unregister_task", spy)

    async def body():
        async with manager.track_remote_task(_task()):
            yield "event"

    stream = body()
    try:
        assert await anext(stream) == "event"
    finally:
        await stream.aclose()

    assert manager.running_task_count() == 0
    assert statuses == ["cancelled"]


# ── 陈旧条目剔除（design D7） ──


@pytest.mark.asyncio
async def test_stale_run_without_task_evicted_with_alert(monkeypatch):
    """run 条目无活动超过阈值且无在途任务时被剔除出等待条件并告警。"""
    manager = _manager(monkeypatch, threshold=0.02)
    errors: list[str] = []
    monkeypatch.setattr(gs, "log_error", lambda message, **kwargs: errors.append(str(message)))

    await _register(manager)

    await asyncio.sleep(0.05)
    evicted = await manager.evict_stale_entries()

    assert [item["kind"] for item in evicted] == ["run"]
    # 条目保留在可观测性输出中（只从等待条件剔除）
    snapshot = manager.registered_runs_snapshot()[0]
    assert snapshot["stale"] is True
    assert manager.running_run_count() == 1
    # 剔除后不再阻塞排空
    assert await manager.wait_for_no_running_runs(0.1) is True
    assert errors and RUN_ID in errors[0]


@pytest.mark.asyncio
async def test_run_with_inflight_task_not_evicted(monkeypatch):
    """同 session 有在途远程任务的 run 不按闲置剔除，任务注销后才允许剔除。

    远端长任务只发 SSE 注释心跳（不产生工作流事件），run 的 idle 会随任务时长无限
    增长；若按 idle 剔除，draining 会在任务执行途中完成等待、进程退出掐断远端调用。
    """
    manager = _manager(monkeypatch, threshold=0.02, interval=5.0)
    errors: list[str] = []
    monkeypatch.setattr(gs, "log_error", lambda message, **kwargs: errors.append(str(message)))

    await _register(manager)
    await manager.register_task(_task())
    await asyncio.sleep(0.05)

    assert await manager.evict_stale_entries() == []
    snapshot = manager.registered_runs_snapshot()[0]
    assert snapshot["stale"] is False
    # idle 已超阈值，但 run 因在途任务被保留
    assert snapshot["idle_seconds"] >= 0.02
    assert manager.running_task_count() == 1
    assert errors == []
    # 两表仍有待完成条目，排空不得提前完成
    assert await manager.wait_for_no_running_runs(0.05) is False

    # 数字员工调用结束（task 注销）后，run 恢复按自身 idle 判定
    await manager.unregister_task(_task().task_id)
    evicted = await manager.evict_stale_entries()

    assert [item["kind"] for item in evicted] == ["run"]
    assert await manager.wait_for_no_running_runs(0.1) is True


@pytest.mark.asyncio
async def test_task_in_other_session_does_not_protect_run(monkeypatch):
    """只有同 session 的在途任务才保护 run；其它会话的任务不参与该判定。"""
    manager = _manager(monkeypatch, threshold=0.02, interval=5.0)

    await _register(manager)
    await manager.register_task(_task(session_id="other-session"))
    await asyncio.sleep(0.05)
    evicted = await manager.evict_stale_entries()

    assert [item["kind"] for item in evicted] == ["run", "task"]


@pytest.mark.asyncio
async def test_stale_task_does_not_protect_run(monkeypatch):
    """已被剔除（陈旧）的任务条目不再为 run 提供保护。"""
    manager = _manager(monkeypatch, threshold=0.02, interval=5.0)

    # 先让同 session 的任务按"无属主"独立成为陈旧条目
    await manager.register_task(_task())
    await asyncio.sleep(0.05)
    assert [item["kind"] for item in await manager.evict_stale_entries()] == ["task"]

    # 同 session 随后登记的 run 仍按自身 idle 剔除
    await _register(manager)
    await asyncio.sleep(0.05)
    evicted = await manager.evict_stale_entries()

    assert [item["kind"] for item in evicted] == ["run"]


@pytest.mark.asyncio
async def test_entries_under_threshold_not_evicted(monkeypatch):
    """未超过闲置阈值的条目不被剔除，排空继续等待。"""
    manager = _manager(monkeypatch, threshold=30.0)
    await _register(manager)
    await manager.register_task(_task())

    assert await manager.evict_stale_entries() == []
    assert await manager.wait_for_no_running_runs(0.05) is False


@pytest.mark.asyncio
async def test_active_run_never_evicted_however_long(monkeypatch):
    """持续有活动信号的 run 无论存活多久都不被剔除（阈值只判"无活动时长"）。"""
    manager = _manager(monkeypatch, threshold=0.05)
    await _register(manager)
    started = asyncio.get_running_loop().time()

    while asyncio.get_running_loop().time() - started < 0.3:
        manager.touch_workflow_run(RUN_ID)
        assert await manager.evict_stale_entries() == []
        await asyncio.sleep(0.01)

    assert manager.registered_runs_snapshot()[0]["stale"] is False


@pytest.mark.asyncio
async def test_task_with_live_owner_not_evicted_independently(monkeypatch):
    """远程任务有条目活跃的属主 run 时不独立剔除（即使自身登记时长已超阈值）。"""
    manager = _manager(monkeypatch, threshold=0.05)
    await _register(manager)
    await manager.register_task(_task())

    started = asyncio.get_running_loop().time()
    while asyncio.get_running_loop().time() - started < 0.15:
        manager.touch_workflow_run(RUN_ID)
        await asyncio.sleep(0.01)

    # 远程任务已"超龄"，但属主 run 仍活跃：一律不独立剔除
    assert await manager.evict_stale_entries() == []
    assert manager.running_task_count() == 1


@pytest.mark.asyncio
async def test_ownerless_task_evicted_by_same_threshold(monkeypatch):
    """无属主 run 的残留远程任务条目按同一闲置阈值独立剔除。"""
    manager = _manager(monkeypatch, threshold=0.02)
    await manager.register_task(_task(session_id="orphan-session"))

    await asyncio.sleep(0.05)
    evicted = await manager.evict_stale_entries()

    assert [item["kind"] for item in evicted] == ["task"]
    assert await manager.wait_for_no_running_runs(0.05) is True


@pytest.mark.asyncio
async def test_stale_run_revived_by_re_registration(monkeypatch):
    """剔除后的条目被重新登记（续跑）时恢复等待资格。"""
    # 巡检周期取大值：本用例只用显式 evict 触发剔除，避免等待循环自身的巡检介入。
    manager = _manager(monkeypatch, threshold=0.02, interval=5.0)
    await _register(manager)
    await asyncio.sleep(0.05)
    assert await manager.evict_stale_entries() != []
    assert await manager.wait_for_no_running_runs(0.02) is True

    await _register(manager, "resume")

    assert manager.registered_runs_snapshot()[0]["stale"] is False
    assert await manager.wait_for_no_running_runs(0.02) is False


@pytest.mark.asyncio
async def test_task_linked_to_earlier_evicted_run_is_evicted(monkeypatch):
    """run 在前一轮已被剔除、其后同 session 又登记 task：该 task 也必须被剔除。

    只按"本轮新剔除的 run"做联动时，这类 task 会既不被联动剔除、又因"注册表里仍有
    同 session 的 run 条目"而不被独立剔除，于是永久阻塞排空直到硬超时。
    """
    # 巡检周期取大值：本用例只用显式 evict 触发，避免等待循环自身介入。
    manager = _manager(monkeypatch, threshold=0.02, interval=5.0)
    await _register(manager)
    await asyncio.sleep(0.05)
    assert [item["kind"] for item in await manager.evict_stale_entries()] == ["run"]

    await manager.register_task(_task())
    evicted = await manager.evict_stale_entries()

    assert [item["kind"] for item in evicted] == ["task"]
    assert await manager.wait_for_no_running_runs(0.05) is True


@pytest.mark.asyncio
async def test_task_of_live_run_not_evicted_by_stale_run_in_same_session(monkeypatch):
    """同 session 既有已剔除的泄漏 run、又有活跃 run：活跃 run 名下新登记的 task 不得被误剔。

    只做"session 联动"而不要求"无仍在等待的属主 run"时，这类刚登记的 task 会被当作
    陈旧条目剔除出等待条件（N2 回归）。
    """
    # 巡检周期取大值：本用例只用显式 evict 触发，避免等待循环自身介入。
    manager = _manager(monkeypatch, threshold=0.02, interval=5.0)

    # 泄漏 run：先让它超龄并被剔除
    await manager.register_workflow_run(
        run_id="leaked-run", session_id=SESSION_ID, register_reason="start"
    )
    await asyncio.sleep(0.05)
    assert [item["kind"] for item in await manager.evict_stale_entries()] == ["run"]

    # 同 session 的活跃 run（持续有活动）+ 它名下刚登记的远程任务
    await _register(manager, "resume")
    manager.touch_workflow_run(RUN_ID)
    await manager.register_task(_task())

    assert [item["kind"] for item in await manager.evict_stale_entries()] == []

    # 两者都超龄也不剔除：task 仍在途，run 由它保护（同 session 有在途任务）
    await asyncio.sleep(0.05)
    assert await manager.evict_stale_entries() == []
    runs = {item["run_id"]: item for item in manager.registered_runs_snapshot()}
    assert runs[RUN_ID]["stale"] is False

    # 数字员工调用结束（task 注销）后，run 才按自身 idle 剔除
    await manager.unregister_task(_task().task_id)
    evicted = await manager.evict_stale_entries()
    assert [item["kind"] for item in evicted] == ["run"]


@pytest.mark.asyncio
async def test_wait_loop_evicts_stale_entries_and_finishes(monkeypatch):
    """等待循环自身的巡检能剔除陈旧条目并让排空完成（不依赖周期日志任务）。"""
    manager = _manager(monkeypatch, threshold=0.02, interval=0.02)
    await _register(manager)

    assert await manager.wait_for_no_running_runs(2.0) is True

    # 条目仍保留在可观测性输出中，只从等待条件剔除
    snapshot = manager.registered_runs_snapshot()[0]
    assert snapshot["stale"] is True
    assert manager.running_run_count() == 1


# ── 配置下限 ──


def test_stale_threshold_clamped_to_silence_floor(monkeypatch):
    """闲置阈值低于"最长合法静默期"下限时被向上收敛（避免误剔真在途条目）。"""
    monkeypatch.setattr(gs, "MIN_STALE_ENTRY_THRESHOLD_SECONDS", 1800.0)

    manager = GracefulShutdownManager(stale_entry_threshold_seconds=1.0)

    assert manager.stale_entry_threshold_seconds == 1800.0


# ── 可观测性 ──


@pytest.mark.asyncio
async def test_draining_logs_include_run_list_and_task_stats(monkeypatch):
    """进入 draining 的即时日志与周期日志都输出 run 清单 + 远程任务统计。"""
    manager = _manager(monkeypatch, threshold=1000.0, interval=0.02)
    infos: list[str] = []
    monkeypatch.setattr(gs, "log_info", lambda message, **kwargs: infos.append(str(message)))

    await _register(manager)
    await manager.register_task(_task())

    infos.clear()  # 清掉登记日志，只观察 draining 状态日志
    manager.begin_draining()
    try:
        immediate = [message for message in infos if RUN_ID in message]
        assert len(immediate) == 1, "进入 draining 必须立即输出一次 run 清单"
        assert "running_tasks=1" in immediate[0]

        infos.clear()
        await asyncio.sleep(0.1)
    finally:
        await manager.stop_draining_log()

    periodic = [message for message in infos if RUN_ID in message]
    assert periodic, "draining 周期日志必须输出 run 清单"
    assert "running_tasks=1" in periodic[0]
    assert "reason=start" in periodic[0]
    # spec 要求 run 清单含 age 与闲置时长（用于区分真在途与条目滞留）
    assert "age=" in periodic[0]
    assert "idle=" in periodic[0]
    # 远程任务统计同样带登记时长
    assert manager.running_tasks_snapshot()[0]["age_seconds"] >= 0


def test_health_probes_report_run_and_task_counts(monkeypatch):
    """readiness 在 draining 返回 503、liveness 返回 200，负载同时含两套计数。"""
    manager = _manager(monkeypatch, threshold=1000.0)
    app = FastAPI()
    register_health_probe_routes(app, manager)

    with TestClient(app) as client:
        live = client.get("/health/live")
        assert live.status_code == 200
        assert live.json()["running_runs"] == 0
        assert live.json()["running_tasks"] == 0

        drain = client.post("/health/drain")
        assert drain.status_code == 200
        assert drain.json()["state"] == "draining"

        ready = client.get("/health/ready")
        assert ready.status_code == 503
        assert ready.json()["state"] == "draining"
        assert client.get("/health/live").status_code == 200


def test_remote_task_metadata_snapshot_keeps_started_at():
    """远程任务快照仍是可序列化字典（可观测性字段不回退）。"""
    metadata = _task()

    assert metadata.to_dict()["started_at"] == metadata.started_at.isoformat()
    assert metadata.last_status == "running"


def test_manager_defaults_match_design():
    """默认阈值与巡检周期与 design D7 / D4 对齐（1 小时 / 每分钟）。"""
    manager = GracefulShutdownManager()

    assert manager.stale_entry_threshold_seconds == gs.DEFAULT_STALE_ENTRY_THRESHOLD_SECONDS
    assert manager.stale_check_interval_seconds == gs.DEFAULT_STALE_CHECK_INTERVAL_SECONDS
    assert manager.state.value == "running"
    assert manager.stale_entry_threshold_seconds >= gs.MIN_STALE_ENTRY_THRESHOLD_SECONDS


def test_snapshot_reports_age_and_idle(monkeypatch):
    """run 快照同时给出登记时长（age）与无活动时长（idle），供日志区分真在途与滞留。"""
    manager = GracefulShutdownManager()
    now = datetime.now(UTC)
    entry = gs.WorkflowRunEntry(
        run_id="r",
        session_id="s",
        register_reason="start",
        started_at=now - timedelta(seconds=120),
        last_active_at=now - timedelta(seconds=30),
    )

    snapshot = entry.to_dict(now=now)

    assert snapshot["age_seconds"] == 120.0
    assert snapshot["idle_seconds"] == 30.0
