# coding=utf-8
"""唤醒事件流回归：消费方逐个发布，每个事件只发布一次。

agno 3.x 起执行循环**不做传输**（``Workflow._aexecute_stream`` 只 ``yield``，不写事件流），
唤醒 run 的事件由它唯一的消费方 ``agent_mailbox.wakeup._adrive`` 对每个 yield 出来的
事件调 ``wakeup._default_mirror_event``（→ ``get_run_event_stream().add_event``）发布。
因此本文件断言的是"消费方唯一发布者"语义，与 2.x 时代"执行循环自己写缓冲、mirror 只补写
未缓冲事件"完全不同：

- 唤醒 run 的**每个**事件在事件流里恰好一条、序号从 0 连续（漏写即该事件不存在）；
- 执行器直接产出的 ``StepOutput`` / ``WorkflowError`` 同样可见（不再有"补写"这条旁路）；
- 事件流保留原始事件形态，run 行则按 ``EventStorageFilterMixin`` 的落库口径过滤/合并；
- 对象不像事件（没有 ``event`` 字段）时消费方不发布——它不该进入事件流。

已删除的 ``workflow.async_handle_event_mixin.AsyncHandleEventMixin`` 不再参与本文件：
MRO 与 ``OrchestrationWorkflow`` 一致，直接使用框架的执行循环。
"""

from __future__ import annotations

import asyncio
import os
import sys
from collections import Counter
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from agno.db.sqlite import SqliteDb
from agno.os.event_streams import InMemoryEventStream, get_event_stream, set_event_stream
from agno.os.managers import EventsBuffer
from agno.run.agent import RunContentEvent
from agno.run.base import RunStatus
from agno.run.workflow import (
    StepExecutorPausedEvent,
    StepOutputEvent,
    WorkflowCompletedEvent,
    WorkflowErrorEvent,
    WorkflowStartedEvent,
)
from agno.workflow.step import Step
from agno.workflow.types import StepOutput
from agno.workflow.workflow import Workflow

os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from mailbox_testkit import new_store_engine  # noqa: E402

from agent_mailbox import store, wakeup  # noqa: E402
from agent_mailbox.schema import EnvelopeType, MailboxEnvelope  # noqa: E402
from schema.workflow_events import PlanExecutorEvent  # noqa: E402
from utils import session_activity  # noqa: E402
from utils.event_stream import get_run_event_stream  # noqa: E402
from workflow.event_storage_filter import EventStorageFilterMixin  # noqa: E402

SESSION_ID = "wakeup-events-session"
RUN_ID = "wakeup-events-run"


class _Workflow(EventStorageFilterMixin, Workflow):
    """保留真实执行、事件过滤与数据库保存，只省略生产环境依赖。

    MRO 与 ``OrchestrationWorkflow`` 同形：``EventStorageFilterMixin`` 在前，执行循环用
    框架自带的 ``Workflow._aexecute_stream``（复制的 ``AsyncHandleEventMixin`` 已删除）。
    """

    def arun(self, **kwargs: Any) -> Any:
        """与编排工作流一样，默认启用对象事件流。"""
        return super().arun(**kwargs, stream=True, stream_events=True)


@pytest.fixture(autouse=True)
def isolated_state(monkeypatch):
    """隔离邮件存储与会话占用，禁止平台通知出网。"""
    engine = new_store_engine()
    assert store.configure_engine(engine)
    monkeypatch.setattr(session_activity, "_get_redis", lambda: None)
    monkeypatch.setattr(session_activity, "_run_sessions", {})
    monkeypatch.setattr(session_activity, "_local_sessions", {})
    monkeypatch.setattr(session_activity, "_last_touch_at", {})
    monkeypatch.setattr(wakeup, "_wakeup_tasks", set())
    monkeypatch.setattr(wakeup, "notify_new_run", lambda *args: None)
    monkeypatch.setattr(wakeup, "_accepts_new_run", lambda host: True)
    yield
    store.configure_engine(None)
    engine.dispose()


@pytest.fixture
def event_stream() -> InMemoryEventStream:
    """安装**真实**内存事件流：断言读到的是消费方真正写进去的事件。

    用 ``set_event_stream`` 显式安装（与 ``agentos_main`` 在启动早期安装事件流一致），而不是
    monkeypatch ``agno.os.managers.event_buffer``：业务写入一律经
    ``utils.event_stream.get_run_event_stream()`` 门面，安装真实实现能同时覆盖"安装生效"与
    "门面取到同一实例"两件事。``tests/conftest.py`` 每个用例前把全局事件流重置为未创建，
    故本实例不会跨用例泄漏。
    """
    stream = InMemoryEventStream(EventsBuffer())
    set_event_stream(stream)
    return stream


def _event_samples() -> list[Any]:
    """覆盖常规、自定义、暂停、内容、子工作流、错误与完成事件（每类一条）。"""
    return [
        WorkflowStartedEvent(run_id=RUN_ID),
        PlanExecutorEvent(run_id=RUN_ID, custom_event="PlanExecutorStarted"),
        StepExecutorPausedEvent(run_id=RUN_ID, step_name="worker"),
        RunContentEvent(run_id="worker-run", workflow_run_id=RUN_ID, content="结果"),
        StepOutputEvent(run_id="child-run"),
        WorkflowErrorEvent(run_id="child-run", error="失败"),
        WorkflowCompletedEvent(run_id="post-run"),
    ]


async def _published(run_id: str) -> list[tuple[int, Any]]:
    """回放某 run 已发布的事件：读侧走与业务相同的全局事件流入口。"""
    return await get_event_stream().replay(run_id)


def _mirror_host() -> wakeup.WakeupHost:
    """只用于验证发布入口的最小宿主（不需要真的驱动 run）。"""

    async def _no_session(*, session_id: str) -> Any:
        raise AssertionError("发布路径不应读取会话")

    async def _no_save(run: Any, *, session_id: str, user_id: Any = None) -> None:
        raise AssertionError("发布路径不应保存 run 行")

    return wakeup.WakeupHost(
        aget_session=_no_session,
        asave_run=_no_save,
        runner=lambda: None,  # type: ignore[arg-type,return-value]
        mirror_event=wakeup._default_mirror_event,
    )


@pytest.mark.asyncio
async def test_business_facade_uses_installed_stream(event_stream):
    """业务门面取到的就是用例安装的事件流（写入与断言是同一个缓冲）。"""
    assert get_run_event_stream() is event_stream
    assert get_event_stream() is event_stream


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "trigger",
    [
        wakeup.trigger_from_ingest,
        wakeup.trigger_before_session_release,
        wakeup.trigger_after_session_release,
    ],
    ids=["ingest", "before_release", "after_release"],
)
@pytest.mark.parametrize("stop", [False, True], ids=["normal", "early_stop"])
async def test_real_workflow_events_published_once(
    trigger, stop, event_stream, tmp_path
):
    """三个唤醒入口中，真实工作流事件每个只发布一次，步骤输出与落库结果完整。"""

    async def finish(step_input):
        """模拟数字员工结果已返回，不访问远端服务。"""
        return StepOutput(content="异步任务结果", stop=stop)

    workflow = _Workflow(
        name="wakeup-events",
        db=SqliteDb(db_file=str(tmp_path / "sessions.db")),
        steps=[Step(name="finish", executor=finish)],
        store_events=True,
        telemetry=False,
    )
    seed_events = [
        event
        async for event in workflow.arun(
            input="首轮", session_id=SESSION_ID, run_id="seed-run"
        )
    ]
    assert seed_events[-1].event == "WorkflowCompleted"
    # 前台执行循环不做传输：本次消费方（测试自己）没有逐个发布，故 seed-run 的事件流为空。
    # 这正是唤醒 run 必须由 _adrive 发布的原因（漏写即等于该事件不存在）。
    assert await _published("seed-run") == []

    await store.enqueue(
        MailboxEnvelope(
            message_id="async-result",
            envelope_type=EnvelopeType.message,
            session_id=SESSION_ID,
            content="异步任务结果",
        )
    )
    current_run_id = "current-run"
    if trigger is wakeup.trigger_before_session_release:
        session_activity.mark_active(SESSION_ID, current_run_id)

    decision = await trigger(workflow, SESSION_ID)
    assert decision.triggered
    await asyncio.gather(*list(wakeup._wakeup_tasks))

    buffered = await _published(decision.run_id)
    counts = Counter(event.event for _, event in buffered)
    expected_counts = {
        "WorkflowStarted": 1,
        "StepStarted": 1,
        "StepOutput": 1,
        "WorkflowCompleted": 1,
    }
    if not stop:
        expected_counts["StepCompleted"] = 1
    # 每个事件恰好一次；执行器直接产出的 StepOutput 也由消费方发布（2.x 的"补写"旁路已不存在）。
    assert counts == expected_counts
    # 事件序号连续（事件流自己分配，消费方按序发布，不允许出现跳号）。
    assert [index for index, _ in buffered] == list(range(len(buffered)))
    output = next(event for _, event in buffered if event.event == "StepOutput")
    assert output.content == "异步任务结果"
    # _adrive 的 finally 在收尾时写事件流终态（状态 + 唤醒 tail 的哨兵）。
    run_status = await get_event_stream().get_run_status(decision.run_id)
    assert run_status == RunStatus.completed

    session = await workflow.aget_session(session_id=SESSION_ID)
    rows = [run for run in session.runs if run.run_id == decision.run_id]
    assert len(rows) == 1
    assert rows[0].status == RunStatus.completed
    assert rows[0].content == "异步任务结果"
    assert rows[0].input == decision.input_text
    stored_counts = Counter(event.event for event in rows[0].events)
    assert stored_counts["WorkflowStarted"] == 1
    assert stored_counts["StepCompleted"] == (0 if stop else 1)
    assert stored_counts["WorkflowCompleted"] == 1
    assert await store.peek(session_id=SESSION_ID, limit=10) == []
    expected_active = (
        (current_run_id,)
        if trigger is wakeup.trigger_before_session_release
        else ()
    )
    assert session_activity.active_run_ids(SESSION_ID) == expected_active


@pytest.mark.asyncio
@pytest.mark.parametrize("event", _event_samples(), ids=lambda event: event.event)
async def test_default_mirror_publishes_every_event(event, event_stream):
    """每一类事件都会被发布（消费方是唯一发布者，不存在"跳过某类事件"）。"""
    await wakeup._default_mirror_event(RUN_ID, event)

    assert await _published(RUN_ID) == [(0, event)]


@pytest.mark.asyncio
async def test_default_mirror_publishes_events_in_order(event_stream):
    """连续发布时序号严格递增、顺序与消费顺序一致。"""
    events = _event_samples()

    for event in events:
        await wakeup._default_mirror_event(RUN_ID, event)

    assert await _published(RUN_ID) == list(enumerate(events))
    assert await get_event_stream().get_last_index(RUN_ID) == len(events) - 1


@pytest.mark.asyncio
async def test_default_mirror_does_not_skip_already_buffered_event(event_stream):
    """3.x 语义：mirror 不再判断"该事件是否已缓冲"。

    2.x 时代执行循环自己写缓冲，mirror 必须跳过已缓冲事件才能避免双写；3.x 起执行循环
    不做传输，"已缓冲"只可能来自消费方自己的另一次发布，因此 mirror 必须无条件发布
    （去重是消费方的责任，不是发布入口的责任）。
    """
    event = WorkflowStartedEvent(run_id=RUN_ID)
    await get_event_stream().add_event(RUN_ID, event)

    await wakeup._default_mirror_event(RUN_ID, event)

    published = [(index, item.event) for index, item in await _published(RUN_ID)]
    assert published == [(0, "WorkflowStarted"), (1, "WorkflowStarted")]


@pytest.mark.asyncio
async def test_default_mirror_skips_objects_without_event_field(event_stream):
    """不像事件的对象（没有 ``event`` 字段）不进入事件流。

    跳过点在消费方的发布入口 ``wakeup._amirror``：``_default_mirror_event`` 只承接事件
    对象（它要按事件序列化，非事件对象会在序列化时失败），故守卫必须在调用它之前。
    """
    host = _mirror_host()

    await wakeup._amirror(host, RUN_ID, object())
    await wakeup._amirror(host, RUN_ID, SimpleNamespace(run_id=RUN_ID))
    assert await _published(RUN_ID) == []

    # 同一入口对真正的事件照常发布（证明上面的空流来自守卫，而不是整条路径失效）。
    await wakeup._amirror(host, RUN_ID, WorkflowCompletedEvent(run_id=RUN_ID))
    assert [item.event for _, item in await _published(RUN_ID)] == [
        "WorkflowCompleted"
    ]


@pytest.mark.asyncio
async def test_identical_content_chunks_are_not_deduplicated(event_stream):
    """相同内容的两个合法增量仍各发布一次，不按内容做错误去重。"""
    events = [
        RunContentEvent(run_id="worker-run", workflow_run_id=RUN_ID, content="哈")
        for _ in range(2)
    ]

    for event in events:
        await wakeup._default_mirror_event(RUN_ID, event)

    assert await _published(RUN_ID) == list(enumerate(events))


@pytest.mark.asyncio
async def test_real_stream_publishes_each_content_chunk(event_stream, tmp_path):
    """真实执行器的两个相同内容增量都发布；落库时合并为一条（发布与落库口径不同）。"""

    async def finish(step_input):
        """模拟数字员工逐条返回内容和最终结果。"""
        for _ in range(2):
            yield RunContentEvent(run_id="worker-run", content="哈")
        yield StepOutput(content="哈哈")

    workflow = _Workflow(
        name="wakeup-content",
        db=SqliteDb(db_file=str(tmp_path / "content.db")),
        steps=[Step(name="worker", executor=finish)],
        stream_executor_events=True,
        store_events=True,
        telemetry=False,
    )
    host = wakeup.WakeupHost(
        aget_session=workflow.aget_session,
        asave_run=workflow.asave_run,
        runner=lambda: workflow.arun,
        mirror_event=wakeup._default_mirror_event,
    )
    await wakeup._adrive(
        host,
        session_id=SESSION_ID,
        run_id=RUN_ID,
        input_text="结果",
        user_id="user",
        source="ingest",
    )

    buffered = await _published(RUN_ID)
    assert Counter(event.event for _, event in buffered) == {
        "WorkflowStarted": 1,
        "StepStarted": 1,
        "RunContent": 2,
        "StepOutput": 1,
        "StepCompleted": 1,
        "WorkflowCompleted": 1,
    }
    assert [index for index, _ in buffered] == list(range(len(buffered)))
    # 两条增量都发布了（不按内容去重）。不按"逐条内容"断言：``_handle_event`` 的阶段一合并
    # 会就地改写末尾那条事件对象，而事件流持有同一对象引用，故首条的 content 可能已被合并成
    # 整段（SSE 帧在发布时即序列化，线上看到的分片不受影响）。
    published_content = [
        event.content for _, event in buffered if event.event == "RunContent"
    ]
    assert len(published_content) == 2
    assert all("哈" in content for content in published_content)

    session = await workflow.aget_session(session_id=SESSION_ID)
    run = next(item for item in session.runs if item.run_id == RUN_ID)
    assert run.status == RunStatus.completed
    stored_content = [event for event in run.events if event.event == "RunContent"]
    assert len(stored_content) == 1
    assert stored_content[0].content == "哈哈"


@pytest.mark.asyncio
async def test_real_workflow_error_published(event_stream, tmp_path):
    """工作流直接产出的错误由消费方发布，预置运行收口为错误且释放占用。"""

    async def finish(step_input):
        """模拟执行器在步骤开始前失败。"""
        return StepOutput(content="未执行")

    workflow = _Workflow(
        name="wakeup-error",
        db=SqliteDb(db_file=str(tmp_path / "error.db")),
        steps=[Step(name="worker", executor=finish)],
        store_events=True,
        telemetry=False,
    )
    async for _ in workflow.arun(
        input="首轮", session_id=SESSION_ID, run_id="seed-run"
    ):
        pass

    def fail_before_step(**kwargs):
        """注入工作流级异常，以覆盖直接产出的 WorkflowError。"""
        raise RuntimeError("workflow failed before step")

    workflow._create_step_input = fail_before_step
    await store.enqueue(
        MailboxEnvelope(
            message_id="error-result",
            envelope_type=EnvelopeType.message,
            session_id=SESSION_ID,
            content="结果",
        )
    )
    decision = await wakeup.trigger_after_session_release(workflow, SESSION_ID)
    assert decision.triggered
    await asyncio.gather(*list(wakeup._wakeup_tasks))

    buffered = await _published(decision.run_id)
    assert Counter(event.event for _, event in buffered) == {
        "WorkflowStarted": 1,
        "WorkflowError": 1,
    }
    assert [index for index, _ in buffered] == list(range(len(buffered)))
    assert buffered[-1][1].error == "workflow failed before step"
    # 异常路径同样要写事件流终态，否则重连客户端等不到结束信号。
    run_status = await get_event_stream().get_run_status(decision.run_id)
    assert run_status == RunStatus.error
    session = await workflow.aget_session(session_id=SESSION_ID)
    row = next(run for run in session.runs if run.run_id == decision.run_id)
    assert row.status == RunStatus.error
    assert "workflow failed before step" in row.content
    assert session_activity.active_run_ids(SESSION_ID) == ()
