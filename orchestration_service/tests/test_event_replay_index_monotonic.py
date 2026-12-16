# coding=utf-8
"""DB 回放序号收口与自定义事件重建的回归测试。

覆盖三处 ``/resume`` 断线重连的缺陷：

1. 写库/读回重建 CustomEvent 子类时丢失非 dataclass 字段 ``event_index``；
2. DB 回放对缺失序号的事件改用列表位置编号，与真实序号混排（23 -> 16、132 -> 28）；
3. 事件从 DB 读回后被 agno 降级为通用 CustomEvent，回放的二次 ``to_dict()``
   丢掉 ``custom_event`` / ``payload`` / ``hitl_id`` 等业务字段。
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import pytest

os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")

from agno.run.base import RunStatus  # noqa: E402

_SRC_DIR = Path(__file__).resolve().parent.parent / "src"
if str(_SRC_DIR) not in sys.path:
    sys.path.insert(0, str(_SRC_DIR))

from workflow.event_replay import (  # noqa: E402
    stored_event_replay_dicts,
    stored_event_replay_frames,
)

RUN_ID = "run-index-regression"


class _Event:
    """最小事件替身：只暴露回放需要的 ``to_dict`` 语义。"""

    def __init__(self, event: str, event_index: int | None = None) -> None:
        self.event = event
        self.run_id = RUN_ID
        if event_index is not None:
            self.event_index = event_index

    def to_dict(self) -> dict:
        payload = {"event": self.event, "run_id": self.run_id}
        if getattr(self, "event_index", None) is not None:
            payload["event_index"] = self.event_index
        return payload


class _RunOutput:
    def __init__(self, events: list[_Event]) -> None:
        self.events = events
        self.status = RunStatus.completed


def _smoke_like_events() -> list[_Event]:
    """按真实冒烟 run 的落库顺序复刻：两段无序号 CustomEvent 夹在真实序号中。"""
    indices = [
        0, 1, 3, 4, 6, 7, 9, 10, 12, 13, 15, 16, 18, 19, 21, 23,
    ]
    events = [_Event("Step", index) for index in indices]
    events.extend(_Event("CustomEvent") for _ in range(4))
    events.extend(
        _Event("Run", index)
        for index in (27, 28, 29, 128, 129, 130, 131, 132)
    )
    events.extend(_Event("CustomEvent") for _ in range(3))
    events.extend(
        _Event("Step", index)
        for index in (137, 138, 140, 141, 143, 144, 146, 147, 149, 150, 152, 153)
    )
    return events


def test_db_replay_keeps_stamped_indices_and_synthesizes_gaps():
    """真实序号原样保留；缺失序号在空洞内合成，不回退、不推高后续序号。"""
    dicts = stored_event_replay_dicts(_RunOutput(_smoke_like_events()), RUN_ID, 0)
    emitted = [item["event_index"] for item in dicts]

    assert emitted, "回放不应为空"
    assert all(right >= left for left, right in zip(emitted, emitted[1:])), emitted
    # 真实序号不被重编号：客户端既有 cursor 空间保持不变。
    assert set(emitted) >= {23, 27, 132, 137, 153}
    # 132 后的三条无序号事件必须落在 (132, 137) 内，且 137 不被顶到 138。
    tail = emitted[emitted.index(132) : emitted.index(137) + 1]
    assert tail == [132, 133, 134, 135, 137]
    assert emitted[-1] == 153


def test_db_replay_floor_filters_stamped_but_not_unstamped():
    """真实序号按 floor 截断；合成序号从 floor + 1 起步。"""
    dicts = stored_event_replay_dicts(_RunOutput(_smoke_like_events()), RUN_ID, 23)
    emitted = [item["event_index"] for item in dicts]

    assert 23 not in emitted
    assert emitted[0] > 23
    assert emitted[-1] == 153
    assert all(right >= left for left, right in zip(emitted, emitted[1:]))


def test_synthetic_indices_stable_across_floors():
    """同一份历史 run 在任意 floor 下序号一致，只做统一过滤，不重新编号。"""
    run = _RunOutput(_smoke_like_events())
    base = [item["event_index"] for item in stored_event_replay_dicts(run, RUN_ID, None)]

    for floor in (0, 5, 23, 24, 26, 100, 132, 136, 153):
        emitted = [
            item["event_index"]
            for item in stored_event_replay_dicts(run, RUN_ID, floor)
        ]
        assert emitted == [index for index in base if index > floor], floor


def test_reconnect_past_synthetic_index_does_not_resend():
    """断点落在合成序号上时，该批历史无序号事件不会被重新编号后重发。"""
    run = _RunOutput(_smoke_like_events())
    base = [item["event_index"] for item in stored_event_replay_dicts(run, RUN_ID, None)]
    for floor in (24, 25, 26):
        emitted = [
            item["event_index"]
            for item in stored_event_replay_dicts(run, RUN_ID, floor)
        ]
        assert all(index > floor for index in emitted)
        assert all(index not in emitted for index in range(16, floor + 1))


def test_stored_indices_are_not_clamped():
    """真实序号原样保留；即使旧行顺序异常也不做 max 修正。"""
    events = [_Event("A", 10), _Event("B", 5)]
    emitted = [
        item["event_index"]
        for item in stored_event_replay_dicts(_RunOutput(events), RUN_ID, None)
    ]
    assert emitted == [10, 5]


def test_db_replay_frames_meta_total_matches_events():
    """SSE 元帧的 total_events 与实际回放帧数一致。"""
    frames = stored_event_replay_frames(_RunOutput(_smoke_like_events()), RUN_ID, 0)
    assert frames[0].startswith("event: replay\n")
    assert f'"total_events": {len(frames) - 1}' in frames[0]


# ---------------------------------------------------------------------------
# DB 回放：自定义事件载荷无损（agno 读回时降级为通用 CustomEvent）
# ---------------------------------------------------------------------------


def _install_event_factory_patches() -> None:
    """安装事件工厂与 run 反序列化补丁（与进程启动时一致，幂等）。"""
    import agno_monkey_patch

    agno_monkey_patch._patch_agno_workflow_run_output_from_dict()
    agno_monkey_patch._patch_agno_run_output_event_from_dict()


def _stored_event_dict(event: object) -> dict:
    """事件落库形态：``to_dict()`` + 真实序号，再过一遍 JSON（与 run 行一致）。"""
    event_dict = event.to_dict()
    if getattr(event, "event_index", None) is not None:
        event_dict["event_index"] = event.event_index
    return json.loads(json.dumps(event_dict))


def _load_run_from_db(event_dict: dict):
    """模拟 runs 表读取：事件 dict → ``WorkflowRunOutput.from_dict``。"""
    from agno.run.workflow import WorkflowRunOutput

    _install_event_factory_patches()
    run_dict = {
        "run_id": RUN_ID,
        "session_id": "session-custom-event",
        "workflow_id": "workflow-custom-event",
        "status": "PAUSED",
        "events": [event_dict],
    }
    return WorkflowRunOutput.from_dict(run_dict)


def test_db_replay_keeps_plan_custom_event_fields():
    """DB 回放不得丢掉 PlanUpdated 的 custom_event/plan_id/steps/goal。"""
    from schema.task_events import PlanUpdatedEvent

    event = PlanUpdatedEvent(
        run_id=RUN_ID,
        plan_id="plan-1",
        steps=[{"step_id": "s1"}],
        goal="交付一个登录页",
    )
    event.event_index = 5

    replayed = stored_event_replay_dicts(
        _load_run_from_db(_stored_event_dict(event)), RUN_ID
    )

    assert len(replayed) == 1
    assert replayed[0]["custom_event"] == "PlanUpdated"
    assert replayed[0]["plan_id"] == "plan-1"
    assert replayed[0]["steps"] == [{"step_id": "s1"}]
    assert replayed[0]["goal"] == "交付一个登录页"
    assert replayed[0]["event_index"] == 5


def test_db_replay_keeps_remote_hitl_fields():
    """HITL 表单字段（hitl_id/steps/requires_user_input）必须保留。"""
    from schema.task_events import RemoteAgentHITLRequestEvent

    event = RemoteAgentHITLRequestEvent(
        run_id=RUN_ID,
        hitl_id="hitl-1",
        content="请确认",
        steps=[{"step_id": "s1"}],
        requires_user_input=True,
    )
    event.event_index = 6

    replayed = stored_event_replay_dicts(
        _load_run_from_db(_stored_event_dict(event)), RUN_ID
    )

    assert replayed[0]["custom_event"] == "RemoteAgentHITLRequest"
    assert replayed[0]["hitl_id"] == "hitl-1"
    assert replayed[0]["steps"] == [{"step_id": "s1"}]
    assert replayed[0]["requires_user_input"] is True


def test_db_replay_keeps_legacy_row_without_base_fields():
    """历史行缺基类声明字段（asdict 会抛 AttributeError）时仍能完整回放。"""
    legacy_event = {
        "event": "CustomEvent",
        "custom_event": "PlanUpdated",
        "run_id": RUN_ID,
    }

    replayed = stored_event_replay_dicts(_load_run_from_db(legacy_event), RUN_ID)

    assert replayed[0]["custom_event"] == "PlanUpdated"
    assert replayed[0]["run_id"] == RUN_ID


def test_db_replay_degrades_event_without_snapshot():
    """无原始 dict 且 to_dict() 失败时降级为实例属性，不中断回放。"""
    from agno.run.agent import CustomEvent

    event = CustomEvent(event="CustomEvent", custom_event="PlanUpdated", run_id=RUN_ID)

    replayed = stored_event_replay_dicts(_RunOutput([event]), RUN_ID)

    assert replayed[0]["event"] == "CustomEvent"
    assert replayed[0]["custom_event"] == "PlanUpdated"


# ---------------------------------------------------------------------------
# /resume PATH 2：agno:run 元数据残留但事件 Stream 已删
# ---------------------------------------------------------------------------


def _parse_frames(frames: list[str]) -> list[dict]:
    parsed = []
    for frame in frames:
        data_lines = [
            line[5:].lstrip()
            for line in frame.splitlines()
            if line.startswith("data:")
        ]
        if data_lines:
            parsed.append(json.loads("\n".join(data_lines)))
    return parsed


class _EmptyCompletedStream:
    """``agno:run`` 元数据仍为 COMPLETED，但事件 Stream 已空/被删。"""

    async def get_run_status(self, run_id: str):
        return RunStatus.completed

    async def get_event_count(self, run_id: str) -> int:
        # 元数据 next_index 口径：只删 Stream 时仍可能 > 0。
        return 5

    async def get_physical_event_count(self, run_id: str) -> int:
        return 0

    async def aiter_replay_pages(self, run_id: str, last_event_index=None):
        if False:
            yield []


class _CaughtUpCompletedStream(_EmptyCompletedStream):
    """Stream 仍在（物理条数 > 0），但客户端 floor 已追上最高序号。"""

    async def get_physical_event_count(self, run_id: str) -> int:
        return 5


class _EmptyRunningStream(_EmptyCompletedStream):
    async def get_run_status(self, run_id: str):
        return RunStatus.running

    async def tail(self, run_id: str, last_event_index=None):
        if False:
            yield (0, "")


class _DbWorkflow:
    def __init__(self, run_output: "_RunOutput | None") -> None:
        self.run_output = run_output
        self.calls = 0

    async def aget_run_output(self, run_id: str, session_id: str, user_id=None):
        self.calls += 1
        return self.run_output


async def _resume_frames(
    monkeypatch, stream, workflow, last_event_index: int = 0
) -> list[str]:
    import agno.os.event_streams as event_streams
    from agno.os.routers.workflows import router as workflows_router

    import agno_monkey_patch as amp

    original_stream = event_streams.get_event_stream()
    event_streams.set_event_stream(stream)
    monkeypatch.setattr(
        workflows_router,
        "_resume_stream_generator",
        workflows_router._resume_stream_generator,
    )
    amp._patch_workflows_resume_generator()
    try:
        generator = workflows_router._resume_stream_generator(
            workflow,
            RUN_ID,
            last_event_index,
            "session-index-regression",
        )
        return [frame async for frame in generator]
    finally:
        event_streams.set_event_stream(original_stream)


@pytest.mark.asyncio
async def test_path2_empty_stream_falls_back_to_db(monkeypatch):
    """终态 run 只剩元数据时，PATH 2 必须回退 DB，不能只发声称有事件的 meta。"""
    run_output = _RunOutput(_smoke_like_events())
    workflow = _DbWorkflow(run_output)

    frames = await _resume_frames(monkeypatch, _EmptyCompletedStream(), workflow)
    parsed = _parse_frames(frames)

    assert parsed[0]["event"] == "replay"
    event_frames = [item for item in parsed[1:] if item.get("event") != "replay"]
    assert event_frames, "空 stream 的 PATH 2 回退后必须产生真实事件帧"
    assert parsed[0]["total_events"] == len(event_frames)
    assert workflow.calls == 1


@pytest.mark.asyncio
async def test_path2_empty_stream_does_not_swallow_running_run(monkeypatch):
    """仍为 RUNNING 的 run 遇空 stream 不得走 DB 回放（还在跑，不能被当成终态）。"""
    workflow = _DbWorkflow(None)

    frames = await _resume_frames(monkeypatch, _EmptyRunningStream(), workflow)
    parsed = _parse_frames(frames)

    assert any(item.get("event") == "subscribed" for item in parsed)
    assert workflow.calls == 0


@pytest.mark.asyncio
async def test_path2_empty_stream_without_db_row_stays_meta0(monkeypatch):
    """Stream 已删且 DB 也无该 run：返回正常 meta 0，不报 not found。"""
    workflow = _DbWorkflow(None)

    frames = await _resume_frames(monkeypatch, _EmptyCompletedStream(), workflow)
    parsed = _parse_frames(frames)

    assert parsed[0]["event"] == "replay"
    assert parsed[0]["total_events"] == 0
    assert all(item.get("event") != "error" for item in parsed)


@pytest.mark.asyncio
async def test_path2_caught_up_floor_does_not_fallback_to_db(monkeypatch):
    """Stream 仍在且 floor 已追齐：保持原 meta 0，不误走 DB/not found。"""
    workflow = _DbWorkflow(None)

    frames = await _resume_frames(
        monkeypatch,
        _CaughtUpCompletedStream(),
        workflow,
        last_event_index=10,
    )
    parsed = _parse_frames(frames)

    assert parsed[0]["event"] == "replay"
    assert parsed[0]["total_events"] == 0
    assert workflow.calls == 0
