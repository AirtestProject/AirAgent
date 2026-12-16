# coding=utf-8
"""run 落库前的执行快照瘦身行为。

覆盖两个独立动作：
1. 剥离事件内 ``step_executor_runs`` 副本（``WorkflowCompletedEvent`` /
   ``WorkflowPausedEvent``）；
2. 终态按 ``run_id`` 去重（同一 agent run 的累积快照只留最后一份）。

共同不变量：只影响落库副本，退出后内存对象必须恢复；暂停态一律不去重。
"""

from __future__ import annotations

import asyncio
import json
from typing import Any

import pytest
from agno.models.message import Message
from agno.run.agent import RunOutput
from agno.run.base import RunStatus
from agno.run.workflow import (
    WorkflowCompletedEvent,
    WorkflowPausedEvent,
    WorkflowRunOutput,
)

from workflow.event_storage_filter import EventStorageFilterMixin
from workflow.executor_run_lookup import find_latest_executor_run
from workflow.run_storage_slim import (
    DEDUPE_EXECUTOR_RUNS_ENV,
    STRIP_EVENT_EXECUTOR_RUNS_ENV,
    dedupe_executor_runs,
    is_terminal_status,
    slim_executor_runs_for_storage,
)


@pytest.fixture(autouse=True)
def _force_default_switches(monkeypatch: pytest.MonkeyPatch) -> None:
    """固定两个开关为默认开启，避免宿主环境变量让用例结果飘。"""
    monkeypatch.setenv(STRIP_EVENT_EXECUTOR_RUNS_ENV, "1")
    monkeypatch.setenv(DEDUPE_EXECUTOR_RUNS_ENV, "1")


def _snapshot(run_id: str, message_count: int) -> RunOutput:
    """构造一份带消息数量的执行快照（模拟逐次累积的 RunOutput）。"""
    return RunOutput(
        run_id=run_id,
        agent_id="main-agent",
        agent_name="Main Agent",
        session_id="s1:loop",
        messages=[
            Message(role="user", content=f"msg-{index}")
            for index in range(message_count)
        ],
    )


def _snapshots(run_id: str = "agent-run-1") -> list[RunOutput]:
    """6 份同一 agent run 的累积快照（19→91 条消息的缩小版）。"""
    return [_snapshot(run_id, index) for index in range(1, 7)]


def _run(
    *,
    status: RunStatus = RunStatus.completed,
    runs: list[RunOutput] | None = None,
    with_events: bool = True,
) -> WorkflowRunOutput:
    """构造带终态事件与快照列表的 workflow run。"""
    snapshots = _snapshots() if runs is None else runs
    events = []
    if with_events:
        events = [
            WorkflowPausedEvent(run_id="wf-run-1", step_executor_runs=snapshots[:3]),
            WorkflowCompletedEvent(run_id="wf-run-1", step_executor_runs=snapshots),
        ]
    return WorkflowRunOutput(
        run_id="wf-run-1",
        session_id="s1",
        status=status,
        events=events,
        step_executor_runs=snapshots,
    )


# ── 去重规则 ──


def test_dedupe_keeps_last_snapshot_per_run_id():
    """同一 run_id 的 6 份快照只留最后一份，其它 run_id 原样保留。"""
    other = _snapshot("agent-run-2", 3)
    runs = _snapshots() + [other]

    deduped = dedupe_executor_runs(runs)

    assert deduped is not None
    assert len(deduped) == 2
    assert deduped[0] is runs[5]
    assert deduped[1] is other


def test_dedupe_returns_same_object_when_nothing_to_do():
    """无重复时返回原列表对象，调用方据此跳过引用替换。"""
    single = _snapshots("agent-run-1")[:1]
    assert dedupe_executor_runs(single) is single

    distinct = [_snapshot(f"agent-run-{index}", 1) for index in range(4)]
    assert dedupe_executor_runs(distinct) is distinct
    assert dedupe_executor_runs(None) is None
    assert dedupe_executor_runs([]) == []


def test_dedupe_keeps_entries_without_run_id():
    """run_id 缺失的条目无法判定重复，必须原样保留（不塌缩、不丢条目）。"""
    anonymous = RunOutput(run_id=None, agent_id="main-agent")
    runs = _snapshots() + [anonymous]

    deduped = dedupe_executor_runs(runs)

    assert deduped is not None
    assert len(deduped) == 2
    assert deduped[-1] is anonymous


def test_is_terminal_status():
    """只有 completed / cancelled / error 视为可去重的终态。"""
    assert is_terminal_status(RunStatus.completed)
    assert is_terminal_status(RunStatus.cancelled)
    assert is_terminal_status(RunStatus.error)
    assert is_terminal_status("COMPLETED")
    assert is_terminal_status("completed")
    assert not is_terminal_status(RunStatus.paused)
    assert not is_terminal_status(RunStatus.running)
    assert not is_terminal_status(None)


# ── 剥离事件副本 + 恢复 ──


def test_slim_strips_event_copies_and_restores_memory():
    """落库期间事件副本被剥离，退出后事件字段与顶层列表全部恢复。"""
    run = _run()
    original_runs = run.step_executor_runs
    paused_event, completed_event = run.events

    with slim_executor_runs_for_storage(run):
        assert paused_event.step_executor_runs is None
        assert completed_event.step_executor_runs is None
        # 顶层必须保留：续跑路径读的就是它
        assert run.step_executor_runs is not original_runs
        assert len(run.step_executor_runs) == 1

    assert paused_event.step_executor_runs is not None
    assert len(paused_event.step_executor_runs) == 3
    assert completed_event.step_executor_runs is not None
    assert len(completed_event.step_executor_runs) == 6
    assert run.step_executor_runs is original_runs


def test_slim_does_not_dedupe_paused_run():
    """暂停态不裁快照：paused 那份就是下一次续跑的输入。"""
    run = _run(status=RunStatus.paused)
    original_runs = run.step_executor_runs

    with slim_executor_runs_for_storage(run):
        assert run.step_executor_runs is original_runs
        assert len(run.step_executor_runs) == 6
        # 事件副本仍然要剥离（与状态无关，重载后无人消费）
        assert run.events[1].step_executor_runs is None


@pytest.mark.parametrize("status", [RunStatus.cancelled, RunStatus.error])
def test_slim_dedupes_all_terminal_statuses(status):
    """cancelled / error 与 completed 同属终态，同样只留最后一份。"""
    run = _run(status=status)

    with slim_executor_runs_for_storage(run):
        assert len(run.step_executor_runs) == 1

    assert len(run.step_executor_runs) == 6


def test_slim_restores_on_exception():
    """落库抛异常时同样必须恢复内存对象。"""
    run = _run()
    original_runs = run.step_executor_runs

    with pytest.raises(RuntimeError):
        with slim_executor_runs_for_storage(run):
            raise RuntimeError("persist failed")

    assert run.step_executor_runs is original_runs
    assert len(run.events[1].step_executor_runs) == 6


def test_slim_kill_switches(monkeypatch: pytest.MonkeyPatch):
    """两个开关都能独立关闭，关闭后行为与引入前一致。"""
    monkeypatch.setenv(STRIP_EVENT_EXECUTOR_RUNS_ENV, "0")
    run = _run()
    with slim_executor_runs_for_storage(run):
        assert run.events[1].step_executor_runs is not None
        assert len(run.step_executor_runs) == 1

    monkeypatch.setenv(STRIP_EVENT_EXECUTOR_RUNS_ENV, "1")
    monkeypatch.setenv(DEDUPE_EXECUTOR_RUNS_ENV, "0")
    from settings import reset_settings

    reset_settings()
    run = _run()
    with slim_executor_runs_for_storage(run):
        assert run.events[1].step_executor_runs is None
        assert len(run.step_executor_runs) == 6


def test_resume_lookup_still_works_after_slim():
    """瘦身不影响续跑取值：内存对象恢复后仍能按 run_id 取到（暂停态）最新快照。"""
    run = _run(status=RunStatus.paused)
    with slim_executor_runs_for_storage(run):
        pass

    paused_snapshot = find_latest_executor_run(run, "agent-run-1")
    assert paused_snapshot is run.step_executor_runs[-1]


# ── 接入 run 写入口 ──


class _RunSink:
    """承接 ``super().save_run`` / ``asave_run``，记录被序列化落库的内容。"""

    def __init__(self) -> None:
        self.persisted: list[dict[str, Any]] = []

    def save_run(self, run: Any, session_id: str, user_id: Any = None, run_index: Any = None) -> None:
        self.persisted.append(run.to_dict())

    async def asave_run(self, run: Any, session_id: str, user_id: Any = None, run_index: Any = None) -> None:
        self.persisted.append(run.to_dict())


class _Host(EventStorageFilterMixin, _RunSink):
    """最小宿主：只验证 run 写入口的落库形态。"""


def test_save_run_persists_slimmed_payload():
    """落库副本里事件无 step_executor_runs、顶层只剩最后一份快照。"""
    host = _Host()
    run = _run()
    original_runs = run.step_executor_runs

    host.save_run(run, "s1", "u1")

    stored = host.persisted[0]
    assert len(stored["step_executor_runs"]) == 1
    assert stored["step_executor_runs"][0]["run_id"] == "agent-run-1"
    for event in stored["events"]:
        assert "step_executor_runs" not in event
    # 内存对象恢复，后续 post-run / 唤醒尾部读到的仍是完整列表
    assert run.step_executor_runs is original_runs
    assert len(run.events[1].step_executor_runs) == 6


def test_asave_run_persists_slimmed_payload():
    """异步入口与同步入口落库形态一致。"""
    host = _Host()
    run = _run()
    original_runs = run.step_executor_runs

    asyncio.run(host.asave_run(run, "s1", "u1"))

    stored = host.persisted[0]
    assert len(stored["step_executor_runs"]) == 1
    assert all("step_executor_runs" not in event for event in stored["events"])
    assert run.step_executor_runs is original_runs


def test_save_run_keeps_paused_snapshots():
    """暂停态落库：快照一份不少（续跑依赖 paused 那份）。"""
    host = _Host()
    run = _run(status=RunStatus.paused)

    host.save_run(run, "s1", "u1")

    stored = host.persisted[0]
    assert len(stored["step_executor_runs"]) == 6
    assert all("step_executor_runs" not in event for event in stored["events"])


def test_reload_from_slimmed_payload_stays_resume_capable():
    """落库副本重载后仍可续跑：顶层快照完整、查找可命中、事件里没有死副本。"""
    host = _Host()
    run = _run()
    host.save_run(run, "s1", "u1")

    reloaded = WorkflowRunOutput.from_dict(json.loads(json.dumps(host.persisted[0])))

    assert len(reloaded.step_executor_runs) == 1
    snapshot = reloaded.step_executor_runs[0]
    assert snapshot.run_id == "agent-run-1"
    # 消息未被裁剪：续跑要用它重建主 Agent 上下文
    assert len(snapshot.messages) == 6
    assert find_latest_executor_run(reloaded, "agent-run-1") is snapshot

    completed_events = [
        event
        for event in reloaded.events
        if getattr(event, "event", None) == "WorkflowCompleted"
    ]
    assert completed_events
    assert getattr(completed_events[0], "step_executor_runs", None) in (None, [])


def test_write_failure_still_restores_and_reraises():
    """底层写入抛异常时：异常上抛、内存对象恢复（可重试写库）。"""

    class _FailingSink:
        """底层 sink 抛错：确保失败发生在瘦身窗口内（而不是绕过 mixin）。"""

        def save_run(self, run: Any, session_id: str, user_id: Any = None, run_index: Any = None) -> None:
            raise RuntimeError("db down")

    class _FailingHost(EventStorageFilterMixin, _FailingSink):
        """不覆盖 save_run，走 mixin 的写入口。"""

    host = _FailingHost()
    run = _run()
    original_runs = run.step_executor_runs

    with pytest.raises(RuntimeError):
        host.save_run(run, "s1", "u1")

    assert run.step_executor_runs is original_runs
    assert len(run.events[1].step_executor_runs) == 6
