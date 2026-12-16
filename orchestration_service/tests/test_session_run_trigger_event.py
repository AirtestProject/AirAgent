# coding=utf-8
"""``SessionRunTriggered`` 事件契约、顺序、持久化与故障隔离。

覆盖本次变更的核心不变量：

- 事件是唤醒 run 的**首个**事件（索引 0），``WorkflowStarted`` 紧随其后；
- ``run_input`` 与 run 行的 ``input`` 同源、不截断；
- 只对携带触发 metadata 的 run 产出，普通 run 零产出；
- 事件保存后重新加载仍能恢复为 ``SessionRunTriggeredEvent``；
- 事件写入失败不阻断 run，缺 metadata / 形状不符时静默跳过。
"""

from __future__ import annotations

import os
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")

import pytest
from agno.os import managers
from agno.os.managers import EventsBuffer
from agno.run import RunContext
from agno.run.base import RunStatus
from agno.run.workflow import CustomEvent, WorkflowRunOutput, WorkflowStartedEvent
from agno.workflow.workflow import Workflow

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)


def _workspace_db_path(name: str) -> str:
    """在项目约定的 ``src/tmp`` 下生成一次性 SQLite 文件路径。"""
    tmp_dir = Path(_SRC_DIR) / "tmp"
    tmp_dir.mkdir(parents=True, exist_ok=True)
    return str(tmp_dir / f"{name}-{uuid4().hex}.db")

from schema.workflow_events import (  # noqa: E402
    SESSION_RUN_TRIGGERED_CUSTOM_EVENT,
    SessionRunTriggeredEvent,
    TRIGGER_SOURCE_MAILBOX,
    build_session_run_triggered_event,
)
from utils.session_run_trigger import (  # noqa: E402
    discard_session_run_trigger,
    pending_session_run_trigger_ids,
    pop_session_run_trigger,
    register_session_run_trigger,
)
from workflow.event_storage_filter import EventStorageFilterMixin  # noqa: E402
from workflow.session_run_trigger import (  # noqa: E402
    emit_session_run_triggered_event,
)

SESSION_ID = "s-trigger"
RUN_ID = "r-trigger"
WORKFLOW_ID = "wf-trigger"
WORKFLOW_NAME = "OrchestrationWorkflow"
INPUT_TEXT = "收到异步任务的执行结果（job_id：job_1）：任务结果正文"
# 历史/伪造用的 metadata 键：实现已不再读取它，只用于证明普通 /runs 注入无效。
_SPOOF_METADATA_KEY = "session_run_trigger"


class _EventWorkflow(EventStorageFilterMixin, Workflow):
    """只保留事件处理能力的轻量 workflow（不执行真实步骤）。"""


@pytest.fixture
def memory_buffer(monkeypatch):
    """用进程内事件缓冲替代 Redis，隔离用例状态。"""
    buffer = EventsBuffer()
    monkeypatch.setattr(managers, "event_buffer", buffer)
    return buffer


@pytest.fixture(autouse=True)
def clear_pending_triggers():
    """清理进程内触发登记，避免用例之间串扰。"""
    for run_id in pending_session_run_trigger_ids():
        discard_session_run_trigger(run_id)
    yield
    for run_id in pending_session_run_trigger_ids():
        discard_session_run_trigger(run_id)


def _run_output(run_input: str = INPUT_TEXT) -> WorkflowRunOutput:
    """构造一个最小 run 输出；``input`` 即事件里 ``run_input`` 的来源。"""
    return WorkflowRunOutput(
        run_id=RUN_ID,
        session_id=SESSION_ID,
        input=run_input,
        workflow_id=WORKFLOW_ID,
        workflow_name=WORKFLOW_NAME,
        status=RunStatus.running,
    )


def _trigger_metadata(wakeup_source: str = "ingest") -> dict[str, Any]:
    """触发信息的最小形状（与 wakeup 侧实际写入的键一致）。"""
    return {
        _SPOOF_METADATA_KEY: {
            "trigger_source": TRIGGER_SOURCE_MAILBOX,
            "origin": {
                "wakeup_source": wakeup_source,
                "message_id": "m-1",
                "source": "async_task_callback",
                "envelope_type": "message",
            },
        }
    }


def _register_trigger(wakeup_source: str = "ingest") -> None:
    """把触发信息登记到进程内注册表（与 _adrive 的实际写入形状一致）。"""
    trigger = _trigger_metadata(wakeup_source)[_SPOOF_METADATA_KEY]
    assert register_session_run_trigger(RUN_ID, trigger)


# ---------------------------------------------------------------------------
# 契约与构建
# ---------------------------------------------------------------------------


def test_register_pop_is_one_shot_and_normalizes_origin():
    """注册表一次性消费：pop 返回 trigger_source 与 dict 化 origin，再次 pop 为 None。"""
    assert register_session_run_trigger(
        RUN_ID,
        {"trigger_source": TRIGGER_SOURCE_MAILBOX, "origin": {"wakeup_source": "run_tail"}},
    )

    trigger = pop_session_run_trigger(RUN_ID)

    assert trigger == {
        "trigger_source": TRIGGER_SOURCE_MAILBOX,
        "origin": {"wakeup_source": "run_tail"},
    }
    assert pop_session_run_trigger(RUN_ID) is None
    assert RUN_ID not in pending_session_run_trigger_ids()


def test_register_rejects_malformed_trigger():
    """run_id 为空 / trigger 形状不符 / trigger_source 为空时不登记。"""
    assert register_session_run_trigger(None, {"trigger_source": "mailbox"}) is False
    assert register_session_run_trigger(RUN_ID, None) is False
    assert register_session_run_trigger(RUN_ID, {"trigger_source": ""}) is False
    assert register_session_run_trigger(RUN_ID, {"origin": {"a": 1}}) is False
    assert RUN_ID not in pending_session_run_trigger_ids()


def test_discard_removes_pending_trigger():
    """驱动退出兜底：discard 清掉尚未消费的登记。"""
    register_session_run_trigger(
        RUN_ID, {"trigger_source": TRIGGER_SOURCE_MAILBOX, "origin": {}}
    )

    discard_session_run_trigger(RUN_ID)

    assert pop_session_run_trigger(RUN_ID) is None


def test_build_event_keeps_run_input_and_json_origin():
    """事件字段完整；origin 可 JSON 序列化；非字符串 origin 值降级为空 dict。"""
    event = build_session_run_triggered_event(
        run_id=RUN_ID,
        session_id=SESSION_ID,
        workflow_id=WORKFLOW_ID,
        workflow_name=WORKFLOW_NAME,
        trigger_source=TRIGGER_SOURCE_MAILBOX,
        run_input=INPUT_TEXT,
        origin={"message_id": "m-1", "job_id": "job_1"},
    )

    assert event.custom_event == SESSION_RUN_TRIGGERED_CUSTOM_EVENT
    assert event.trigger_source == TRIGGER_SOURCE_MAILBOX
    assert event.run_input == INPUT_TEXT
    assert event.origin == {"message_id": "m-1", "job_id": "job_1"}

    dropped = build_session_run_triggered_event(
        run_id=RUN_ID,
        session_id=SESSION_ID,
        workflow_id=WORKFLOW_ID,
        workflow_name=WORKFLOW_NAME,
        trigger_source=TRIGGER_SOURCE_MAILBOX,
        run_input=INPUT_TEXT,
        origin={"bad": object()},
    )
    assert dropped.origin == {}


def test_event_str_is_empty():
    """事件字符串化为空串，避免正文被拼进无关输出。"""
    event = build_session_run_triggered_event(
        run_id=RUN_ID,
        session_id=SESSION_ID,
        workflow_id=WORKFLOW_ID,
        workflow_name=WORKFLOW_NAME,
        trigger_source=TRIGGER_SOURCE_MAILBOX,
        run_input=INPUT_TEXT,
        origin={},
    )

    assert str(event) == ""


# ---------------------------------------------------------------------------
# 产出：只构建事件；落库/发布由调用方与消费方负责
# ---------------------------------------------------------------------------


def _workflow() -> _EventWorkflow:
    """构造一个只承载事件处理的轻量 workflow。"""
    return _EventWorkflow(name=WORKFLOW_NAME, store_events=True, telemetry=False)


def test_emit_builds_event_and_consumes_registry_once(memory_buffer):
    """产出辅助只构建事件并一次性消费注册表，不碰事件缓冲与 run 事件列表。"""
    workflow = _workflow()
    run_output = _run_output()
    _register_trigger("ingest")

    emitted = emit_session_run_triggered_event(
        workflow,
        session_id=SESSION_ID,
        run_id=RUN_ID,
        workflow_run_response=run_output,
    )

    assert isinstance(emitted, SessionRunTriggeredEvent)
    assert emitted.run_input == INPUT_TEXT
    assert emitted.trigger_source == TRIGGER_SOURCE_MAILBOX
    assert emitted.origin["wakeup_source"] == "ingest"
    # 3.x 执行循环不做传输：本函数既不写事件缓冲、也不写 run 事件列表。
    assert memory_buffer.get_events(RUN_ID) == []
    assert not run_output.events
    # 注册表已一次性消费：再次产出零结果。
    assert pop_session_run_trigger(RUN_ID) is None
    assert (
        emit_session_run_triggered_event(
            workflow,
            session_id=SESSION_ID,
            run_id=RUN_ID,
            workflow_run_response=run_output,
        )
        is None
    )


def test_emit_keeps_long_run_input_verbatim(memory_buffer):
    """``run_input`` 不截断：长文本原样进入事件。"""
    long_input = "长" * 50_000
    _register_trigger("ingest")

    emitted = emit_session_run_triggered_event(
        _workflow(),
        session_id=SESSION_ID,
        run_id=RUN_ID,
        workflow_run_response=_run_output(long_input),
    )

    assert emitted is not None
    assert emitted.run_input == long_input
    assert len(emitted.run_input) == len(long_input)
    assert "…" not in emitted.run_input


def test_emit_skips_non_string_run_input(memory_buffer):
    """非字符串 run input 不伪造：跳过事件，避免与落库值不一致。"""
    run_output = _run_output()
    run_output.input = {"not": "a string"}
    _register_trigger("ingest")

    emitted = emit_session_run_triggered_event(
        _workflow(),
        session_id=SESSION_ID,
        run_id=RUN_ID,
        workflow_run_response=run_output,
    )

    assert emitted is None
    assert memory_buffer.get_events(RUN_ID) == []
    assert not run_output.events


def test_emit_skips_empty_run_input(memory_buffer):
    """空 run input 同样跳过（事件契约要求非空）。"""
    _register_trigger("ingest")

    emitted = emit_session_run_triggered_event(
        _workflow(),
        session_id=SESSION_ID,
        run_id=RUN_ID,
        workflow_run_response=_run_output(""),
    )

    assert emitted is None
    assert memory_buffer.get_events(RUN_ID) == []


def test_build_event_requires_trigger_source():
    """trigger_source 必填：空值直接抛错，由产出辅助捕获后跳过事件。"""
    with pytest.raises(ValueError):
        build_session_run_triggered_event(
            run_id=RUN_ID,
            session_id=SESSION_ID,
            workflow_id=WORKFLOW_ID,
            workflow_name=WORKFLOW_NAME,
            trigger_source="   ",
            run_input=INPUT_TEXT,
            origin={},
        )


def test_emit_failure_does_not_raise(monkeypatch, memory_buffer):
    """事件构建抛错时只降级，不把异常抛给 run。"""
    import workflow.session_run_trigger as srt

    def _boom(**kwargs: Any) -> Any:
        raise RuntimeError("build down")

    monkeypatch.setattr(srt, "build_session_run_triggered_event", _boom)
    _register_trigger("ingest")

    emitted = emit_session_run_triggered_event(
        _workflow(),
        session_id=SESSION_ID,
        run_id=RUN_ID,
        workflow_run_response=_run_output(),
    )

    assert emitted is None
    assert memory_buffer.get_events(RUN_ID) == []


# ---------------------------------------------------------------------------
# 顺序：WorkflowStarted 之前
# ---------------------------------------------------------------------------


def _bare_orchestration_workflow() -> Any:
    """绕开完整构造的 OrchestrationWorkflow 替身：只装配 _aexecute_stream 依赖。"""
    import workflow.orchestration_workflow as ow

    workflow = object.__new__(ow.OrchestrationWorkflow)
    workflow.id = WORKFLOW_ID
    workflow.name = WORKFLOW_NAME
    workflow.store_events = True
    workflow.events_to_skip = []

    async def _noop(*args: Any, **kwargs: Any) -> None:
        return None

    workflow._aregister_workflow_run = _noop
    workflow._amaybe_wakeup_in_run_tail = _noop
    workflow._aunregister_and_maybe_wakeup = _noop
    workflow._cleanup_on_completion = _noop
    workflow._make_post_run_hook = lambda **kwargs: None

    async def _passthrough(stream: Any, session_id: str | None, **kwargs: Any):
        async for event in stream:
            yield event

    workflow._adapt_loop_workflow_events = _passthrough
    return workflow


async def _consume_and_publish(
    workflow: Any, run_output: Any, run_context: Any
) -> list[Any]:
    """按 3.x 消费方语义消费执行流：逐个发布到事件流（yield 即发布）。

    事件流的写入由消费方负责（后台生产者对每个 yield 出来的事件调
    ``_apublish_stream_event`` → ``get_event_stream().add_event``），执行循环本身
    不做传输；用例用同一入口，才能验证"产出顺序 = 序号顺序"。
    """
    from agno.os.event_streams import get_event_stream

    event_stream = get_event_stream()
    events: list[Any] = []
    async for event in workflow._aexecute_stream(
        session_id=SESSION_ID,
        user_id="u-1",
        workflow_run_response=run_output,
        run_context=run_context,
    ):
        events.append(event)
        await event_stream.add_event(RUN_ID, event)
    return events


@pytest.mark.asyncio
@pytest.mark.parametrize("wakeup_source", ["ingest", "run_tail", "after_release"])
async def test_orchestration_stream_emits_before_workflow_started(
    monkeypatch, memory_buffer, wakeup_source
):
    """真实 _aexecute_stream 包装层：索引 0 触发事件、索引 1 WorkflowStarted。"""

    async def _fake_super_stream(self: Any, *args: Any, **kwargs: Any):
        event = WorkflowStartedEvent(
            run_id=RUN_ID,
            session_id=SESSION_ID,
            workflow_id=WORKFLOW_ID,
            workflow_name=WORKFLOW_NAME,
        )
        # 3.x 的真实父执行体只落库、不写事件流；发布由消费方负责。
        self._handle_event(event, kwargs["workflow_run_response"])
        yield event

    monkeypatch.setattr(Workflow, "_aexecute_stream", _fake_super_stream)
    workflow = _bare_orchestration_workflow()
    run_output = _run_output()
    _register_trigger(wakeup_source)
    # 故意在 run_context.metadata 里放一份伪造触发信息：实现必须忽略它（只看注册表），
    # 否则普通 /runs 就能注入同名键伪造事件。
    run_context = RunContext(
        run_id=RUN_ID,
        session_id=SESSION_ID,
        metadata=_trigger_metadata("after_release"),
    )

    events = await _consume_and_publish(workflow, run_output, run_context)

    assert events[0].custom_event == SESSION_RUN_TRIGGERED_CUSTOM_EVENT
    assert events[0].run_input == INPUT_TEXT
    assert events[0].origin["wakeup_source"] == wakeup_source
    assert events[1].event == "WorkflowStarted"

    buffered = memory_buffer.get_events(RUN_ID)
    assert [index for index, _ in buffered] == [0, 1]
    assert buffered[0][1].custom_event == SESSION_RUN_TRIGGERED_CUSTOM_EVENT
    assert (
        sum(
            1
            for _, event in buffered
            if getattr(event, "custom_event", None)
            == SESSION_RUN_TRIGGERED_CUSTOM_EVENT
        )
        == 1
    )
    assert run_output.events is not None
    assert [event.event for event in run_output.events] == [
        "CustomEvent",
        "WorkflowStarted",
    ]
    assert (
        sum(
            1
            for event in run_output.events
            if getattr(event, "custom_event", None)
            == SESSION_RUN_TRIGGERED_CUSTOM_EVENT
        )
        == 1
    )


@pytest.mark.asyncio
async def test_metadata_injection_does_not_produce_trigger_event(
    monkeypatch, memory_buffer
):
    """普通 /runs 注入同名 metadata 不产出事件；只有注册表登记才生效。

    这是 Blocker 的回归用例：触发来源不能是调用方可写的 metadata。
    """

    async def _fake_super_stream(self: Any, *args: Any, **kwargs: Any):
        event = WorkflowStartedEvent(run_id=RUN_ID, session_id=SESSION_ID)
        self._handle_event(event, kwargs["workflow_run_response"])
        yield event

    monkeypatch.setattr(Workflow, "_aexecute_stream", _fake_super_stream)
    workflow = _bare_orchestration_workflow()
    run_output = _run_output()
    # 伪造一个"完整的"触发 metadata，但没有注册表登记。
    run_context = RunContext(
        run_id=RUN_ID,
        session_id=SESSION_ID,
        metadata=_trigger_metadata("ingest"),
    )

    events = await _consume_and_publish(workflow, run_output, run_context)

    assert [event.event for event in events] == ["WorkflowStarted"]
    assert memory_buffer.get_events(RUN_ID)[0][1].event == "WorkflowStarted"
    assert run_output.events is not None
    assert [event.event for event in run_output.events] == ["WorkflowStarted"]


@pytest.mark.asyncio
async def test_real_arun_orders_trigger_event_first(monkeypatch, memory_buffer):
    """真实 agno 父执行体（空步骤）下，触发事件仍是索引 0。

    与上面的 fake-parent 用例互补：这里走真实的 ``arun`` → ``_arun`` → 真实父
    ``_aexecute_stream``（会话加载 + WorkflowStarted + 空步骤 + WorkflowCompleted）。
    """
    import workflow.orchestration_workflow as ow

    workflow = ow.OrchestrationWorkflow()
    workflow.steps = []
    workflow.store_events = True

    async def _noop(*args: Any, **kwargs: Any) -> None:
        return None

    # 去掉与外部服务/环境相关的收尾动作，只保留事件链。
    monkeypatch.setattr(workflow, "_cleanup_on_completion", _noop)
    monkeypatch.setattr(workflow, "_amaybe_wakeup_in_run_tail", _noop)
    monkeypatch.setattr(workflow, "_aunregister_and_maybe_wakeup", _noop)

    _register_trigger("ingest")
    events = [
        event
        async for event in workflow.arun(
            input=INPUT_TEXT,
            session_id=SESSION_ID,
            user_id="u-1",
            run_id=RUN_ID,
        )
    ]

    assert events[0].custom_event == SESSION_RUN_TRIGGERED_CUSTOM_EVENT
    assert events[0].run_input == INPUT_TEXT
    assert events[1].event == "WorkflowStarted"
    # 前台流（background=False）不写事件流，与 agno 原生一致；这里只验证产出顺序，
    # 序号语义由上面的"消费方发布"用例覆盖。
    assert memory_buffer.get_events(RUN_ID) == []


# ---------------------------------------------------------------------------
# 保存 / 加载恢复
# ---------------------------------------------------------------------------


def test_trigger_event_survives_to_dict_and_from_dict():
    """DB 回放依赖的 round-trip：to_dict 后再 from_dict 仍是子类且字段完整。"""
    from agno_monkey_patch import (
        _patch_agno_run_output_event_from_dict,
        _patch_agno_workflow_run_output_from_dict,
    )

    # 生产环境由 ``agno_monkey_patch.patch()`` 同时安装这些层；测试按最小依赖安装：
    # workflow run 的 status/事件恢复 + Agent 事件工厂的子类分派。
    _patch_agno_run_output_event_from_dict()
    _patch_agno_workflow_run_output_from_dict()
    event = build_session_run_triggered_event(
        run_id=RUN_ID,
        session_id=SESSION_ID,
        workflow_id=WORKFLOW_ID,
        workflow_name=WORKFLOW_NAME,
        trigger_source=TRIGGER_SOURCE_MAILBOX,
        run_input=INPUT_TEXT,
        origin={"wakeup_source": "ingest", "message_id": "m-1"},
    )
    run_output = WorkflowRunOutput(
        run_id=RUN_ID,
        session_id=SESSION_ID,
        input=INPUT_TEXT,
        workflow_id=WORKFLOW_ID,
        workflow_name=WORKFLOW_NAME,
        status=RunStatus.completed,
        events=[event],
    )

    data = run_output.to_dict()
    assert data["events"][0]["custom_event"] == SESSION_RUN_TRIGGERED_CUSTOM_EVENT
    assert data["events"][0]["run_input"] == INPUT_TEXT

    loaded = WorkflowRunOutput.from_dict(data)

    assert isinstance(loaded.events[0], SessionRunTriggeredEvent)
    assert loaded.events[0].trigger_source == TRIGGER_SOURCE_MAILBOX
    assert loaded.events[0].run_input == INPUT_TEXT
    assert loaded.events[0].origin == {"wakeup_source": "ingest", "message_id": "m-1"}
    assert (
        loaded.to_dict()["events"][0]["custom_event"]
        == SESSION_RUN_TRIGGERED_CUSTOM_EVENT
    )


def test_trigger_event_from_dict_restores_event_index():
    """``event_index`` 不是 dataclass 字段，from_dict 必须按基类语义还原。

    run 行落库 / 事件流回放都依赖该序号做客户端 floor 截断；丢失后只能按列表
    位置重新编号，重试与续跑造成的序号空洞会被压平。
    """
    event = build_session_run_triggered_event(
        run_id=RUN_ID,
        session_id=SESSION_ID,
        workflow_id=WORKFLOW_ID,
        workflow_name=WORKFLOW_NAME,
        trigger_source=TRIGGER_SOURCE_MAILBOX,
        run_input=INPUT_TEXT,
        origin={"wakeup_source": "ingest"},
    )
    event.event_index = 7
    data = event.to_dict()
    data["event_index"] = 7

    restored = SessionRunTriggeredEvent.from_dict(data)

    assert restored.event_index == 7


@pytest.mark.asyncio
async def test_event_survives_workflow_session_db_round_trip():
    """真实 SQLite 会话行：保存 → 读取后事件子类与字段完整。

    数据库文件放在 ``src/tmp``（项目约定的测试临时目录）而不是 pytest 的
    ``tmp_path``：部分受限环境下进程无法写入系统临时目录。
    """
    from agno.db.sqlite import SqliteDb
    from agno.session.workflow import WorkflowSession

    from agno_monkey_patch import (
        _patch_agno_run_output_event_from_dict,
        _patch_agno_workflow_run_output_from_dict,
    )

    _patch_agno_run_output_event_from_dict()
    _patch_agno_workflow_run_output_from_dict()

    db = SqliteDb(db_file=_workspace_db_path("trigger-session"))
    event = build_session_run_triggered_event(
        run_id=RUN_ID,
        session_id=SESSION_ID,
        workflow_id=WORKFLOW_ID,
        workflow_name=WORKFLOW_NAME,
        trigger_source=TRIGGER_SOURCE_MAILBOX,
        run_input=INPUT_TEXT,
        origin={"wakeup_source": "run_tail", "message_id": "m-1"},
    )
    run_output = WorkflowRunOutput(
        run_id=RUN_ID,
        session_id=SESSION_ID,
        input=INPUT_TEXT,
        workflow_id=WORKFLOW_ID,
        workflow_name=WORKFLOW_NAME,
        status=RunStatus.completed,
        events=[event],
    )
    session = WorkflowSession(
        session_id=SESSION_ID,
        user_id="u-1",
        workflow_id=WORKFLOW_ID,
        workflow_name=WORKFLOW_NAME,
        runs=[run_output],
    )
    db.upsert_session(session, deserialize=False)
    # 3.x 起 session 行只存元数据（``to_dict(include_runs=False)``），run 必须单独
    # 写入 runs 表；只保存 session 会静默丢 run。
    db.upsert_run(run_output, session_id=SESSION_ID, user_id="u-1")

    loaded = db.get_run(RUN_ID)

    assert loaded is not None
    assert isinstance(loaded.events[0], SessionRunTriggeredEvent)
    assert loaded.events[0].run_input == INPUT_TEXT
    assert loaded.events[0].origin["wakeup_source"] == "run_tail"
    # 直接覆盖"事件 run_input 与 run 行落库 input 逐字一致"。
    assert loaded.input == loaded.events[0].run_input
    # run 行也按 session 归属可查（跨 pod 重连按 run_id 直查的兜底）。
    assert [run.run_id for run in db.get_runs(session_id=SESSION_ID)] == [RUN_ID]


def test_redis_buffer_deserialization_restores_trigger_event():
    """Redis 缓冲回放：反序列化后仍是子类，且 to_dict 保留字段。"""
    from agno_monkey_patch import _patch_agno_run_output_event_from_dict

    _patch_agno_run_output_event_from_dict()
    import redis_event_buffer

    event = build_session_run_triggered_event(
        run_id=RUN_ID,
        session_id=SESSION_ID,
        workflow_id=WORKFLOW_ID,
        workflow_name=WORKFLOW_NAME,
        trigger_source=TRIGGER_SOURCE_MAILBOX,
        run_input=INPUT_TEXT,
        origin={"wakeup_source": "ingest", "message_id": "m-1"},
    )

    restored = redis_event_buffer._deserialize_event("workflow", event.to_dict())

    assert isinstance(restored, SessionRunTriggeredEvent)
    payload = restored.to_dict()
    assert payload["custom_event"] == SESSION_RUN_TRIGGERED_CUSTOM_EVENT
    assert payload["run_input"] == INPUT_TEXT
    assert payload["origin"] == {"wakeup_source": "ingest", "message_id": "m-1"}


def test_storage_restore_rebuilds_trigger_event():
    """保存前恢复：通用 CustomEvent 被重建为显式字段子类。"""
    generic = CustomEvent(
        custom_event=SESSION_RUN_TRIGGERED_CUSTOM_EVENT,
        trigger_source=TRIGGER_SOURCE_MAILBOX,
        run_input=INPUT_TEXT,
        origin={"message_id": "m-1"},
        run_id=RUN_ID,
        session_id=SESSION_ID,
    )

    restored = EventStorageFilterMixin._restore_custom_event_for_storage(generic)

    assert isinstance(restored, SessionRunTriggeredEvent)
    assert restored.run_input == INPUT_TEXT
    assert restored.origin == {"message_id": "m-1"}


# ---------------------------------------------------------------------------
# mailbox 侧：origin 与 metadata 传递
# ---------------------------------------------------------------------------


def test_build_trigger_origin_has_mailbox_details():
    """origin 含唤醒入口与邮件细节，且全部可 JSON 序列化。"""
    from agent_mailbox.schema import EnvelopeType, MailboxEnvelope
    from agent_mailbox.wakeup import _build_trigger_origin

    envelope = MailboxEnvelope(
        message_id="m-1",
        session_id=SESSION_ID,
        envelope_type=EnvelopeType.message,
        source="async_task_callback",
        content="任务结果正文",
        payload={"job_id": "job_1"},
    )

    origin = _build_trigger_origin(envelope, wakeup_source="after_release")

    assert origin["wakeup_source"] == "after_release"
    assert origin["message_id"] == "m-1"
    assert origin["source"] == "async_task_callback"
    assert origin["envelope_type"] == "message"
    assert origin["job_id"] == "job_1"
    assert isinstance(origin["created_at"], str)


@pytest.mark.asyncio
async def test_adrive_registers_trigger_for_workflow_to_pop():
    """_adrive 在驱动前登记触发信息；workflow 侧 pop 后不再残留。"""
    from agent_mailbox.wakeup import WakeupHost, _adrive

    captured: dict[str, Any] = {}

    async def _get_session(**kwargs: Any) -> None:
        return None

    async def _save_run(**kwargs: Any) -> None:
        return None

    def _runner() -> Any:
        def _arun(**kwargs: Any) -> Any:
            # 模拟 workflow 在流首消费注册表；消费不到就记录空。
            captured.update(pop_session_run_trigger(kwargs["run_id"]) or {})

            async def _stream():
                yield SimpleNamespace(event="WorkflowCompleted")

            return _stream()

        return _arun

    host = WakeupHost(
        aget_session=_get_session, asave_run=_save_run, runner=_runner
    )

    await _adrive(
        host,
        session_id=SESSION_ID,
        run_id=RUN_ID,
        input_text=INPUT_TEXT,
        user_id="u-1",
        source="ingest",
        trigger_origin={"message_id": "m-1", "wakeup_source": "ingest"},
    )
    assert captured == {
        "trigger_source": TRIGGER_SOURCE_MAILBOX,
        "origin": {"message_id": "m-1", "wakeup_source": "ingest"},
    }
    assert pop_session_run_trigger(RUN_ID) is None

    captured.clear()
    await _adrive(
        host,
        session_id=SESSION_ID,
        run_id=f"{RUN_ID}-2",
        input_text=INPUT_TEXT,
        user_id="u-1",
        source="ingest",
    )
    assert captured == {}


@pytest.mark.asyncio
async def test_adrive_discards_unconsumed_trigger_when_run_fails():
    """run 在首事件前失败时，注册表条目由 _adrive finally 清理，不残留。"""
    from agent_mailbox.wakeup import WakeupHost, _adrive

    async def _get_session(**kwargs: Any) -> None:
        return None

    async def _save_run(**kwargs: Any) -> None:
        return None

    def _runner() -> Any:
        def _arun(**kwargs: Any) -> Any:
            async def _stream():
                raise RuntimeError("run boom")
                yield  # pragma: no cover - 使函数成为异步生成器

            return _stream()

        return _arun

    host = WakeupHost(
        aget_session=_get_session, asave_run=_save_run, runner=_runner
    )

    await _adrive(
        host,
        session_id=SESSION_ID,
        run_id=RUN_ID,
        input_text=INPUT_TEXT,
        user_id="u-1",
        source="ingest",
        trigger_origin={"message_id": "m-1", "wakeup_source": "ingest"},
    )

    assert RUN_ID not in pending_session_run_trigger_ids()
