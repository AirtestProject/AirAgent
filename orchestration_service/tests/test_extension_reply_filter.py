"""员工回复整理的分类、交付顺序、接续及错误契约。"""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from agno.models.message import Message

from extensions import worker_runtime, workers
from extensions.contracts import OriginalOutputIdentity, RunIdentity


def _register(key, attempt):
    """用真实注册和资源作用域装配尝试。"""
    processor = workers.WorkerProcessor()
    processor.open_attempt = AsyncMock(return_value=attempt)
    workers.register(key, SimpleNamespace(open=lambda context: processor))


async def _open(**kwargs):
    """以独立逻辑调用打开宿主。"""
    context = workers.WorkerContext(
        RunIdentity(agent_id="target"), "logical", "input", "agent",
    )
    return await worker_runtime.open_execution(context, **kwargs)


async def _event(execution, event):
    """模拟展示补全前已经冻结远端归属的流事件。"""
    identity = OriginalOutputIdentity.from_event(event)
    return await execution.aprocess_event(event, event.event, identity=identity)


@pytest.mark.asyncio
@pytest.mark.parametrize(("name", "content", "kind"), [
    ("RunContent", "body", "content"),
    ("TeamRunContent", "body", "team_content"),
    ("RunIntermediateContent", "draft", "intermediate"),
    ("TeamRunIntermediateContent", "draft", "intermediate"),
    ("RunCompleted", "", "completed"),
    ("TeamRunCompleted", "done", "completed"),
    ("WorkflowCompleted", "done", "completed"),
    ("RunCompleted", None, None),
    ("RunCompleted", {"field": "value"}, "non_text"),
    ("RunStarted", None, "started"),
    ("TeamRunStarted", None, "started"),
    ("WorkflowStarted", None, "started"),
    ("RunError", "error", "error"),
    ("TeamRunError", "error", "error"),
    ("WorkflowError", "error", "error"),
    ("RunPaused", None, None),
    ("ToolCallCompleted", "tool", None),
])
async def test_reply_items_keep_original_identity_and_shape(name, content, kind):
    """只整理表内的文字；缺失和空完成稿、展示身份和远端归属分别处理。"""
    attempt = workers.WorkerAttempt()
    attempt.filter_reply = AsyncMock(wraps=attempt.filter_reply)
    _register("capture", attempt)
    execution = await _open()
    event = SimpleNamespace(event=name, content=content, run_id="display", agent_id="display")
    try:
        assert await execution.aprocess_event(
            event, name, identity=OriginalOutputIdentity(),
        ) == (event,)
        assert event.content is content
        assert event.run_id == "display"
        items = [call.args[0] for call in attempt.filter_reply.await_args_list]
        assert items[0] == workers.ReplyStart()
        if kind is None:
            assert len(items) == 1
        else:
            identity = RunIdentity()
            if kind in ("started", "error", "non_text"):
                expected = workers.ReplyNotice(kind, name, identity)
            else:
                expected = workers.ReplyText(kind, name, content, identity)
            assert items[1:] == [expected]
    finally:
        await execution.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("end", ("pause", "terminal", "closed", "cancelled"))
async def test_reply_chain_releases_in_order_and_isolates_resume_data(end):
    """补放正文先过下游；暂停按注册键带回数据，关闭或取消不补放。"""
    calls = []

    class Filter(workers.WorkerAttempt):
        def __init__(self, label):
            self.label = label

        async def filter_reply(self, item):
            calls.append((self.label, item))
            if isinstance(item, workers.ReplyStart):
                return workers.ReplyResult(text=item.delivered_text + self.label)
            if isinstance(item, workers.ReplyText):
                return workers.ReplyResult(
                    released="held" if self.label == "a" else "",
                    text=item.text + self.label,
                )
            if isinstance(item, workers.ReplyPause):
                return workers.ReplyResult(released=self.label, resume_data=self.label)
            return workers.ReplyResult(released=self.label)

    workers.register("no_factory", SimpleNamespace(open=lambda context: None))
    _register("first", Filter("a"))
    _register("no_attempt", None)
    _register("second", Filter("b"))
    execution = await _open(delivered_text="old", resume_state={"first": "A", "second": "B"})
    try:
        assert calls == [
            ("a", workers.ReplyStart("old", "A")), ("b", workers.ReplyStart("olda", "B")),
        ]
        assert execution.initial_accumulated_content == "oldab"
        await execution.note_remote_run_id("outer")
        event = SimpleNamespace(event="RunContent", content="text", run_id="inner", agent_id="remote")
        released, original = await _event(execution, event)
        assert original is event
        assert [released.content, event.content] == ["heldb", "textab"]
        assert (released.run_id, released.agent_id) == ("inner", "target")
        ownership = RunIdentity(remote_run_id="inner", agent_id="remote")
        assert calls[-2:] == [
            ("b", workers.ReplyText("content", "RunContent", "held", ownership)),
            ("b", workers.ReplyText("content", "RunContent", "texta", ownership)),
        ]
        if end == "pause":
            await _event(execution, SimpleNamespace(event="RunPaused", run_id="inner"))
            await execution.afinalize_pause()
            assert execution.resume_state == {"first": "a", "second": "b"}
        elif end == "terminal":
            await execution.afinalize_terminal(SimpleNamespace(status="completed", remote_run_id="outer"))
            assert calls[-1][1].result.status == "completed"
        elif end == "closed":
            await execution.close()
        else:
            await execution.afinalize_interrupted(asyncio.CancelledError())
        tail = execution.take_final_events()
        if end in ("pause", "terminal"):
            assert [event.content for event in tail] == ["ab", "b"]
            assert [event.run_id for event in tail] == [
                "inner" if end == "pause" else "outer",
            ] * 2
            assert isinstance(calls[-2][1], workers.ReplyText)
        else:
            assert tail == ()
            assert [(label, item.kind) for label, item in calls[-2:]] == [("a", end), ("b", end)]
            assert all(item.result is None for _, item in calls[-2:])
    finally:
        await execution.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(("invalid", "error_type"), [
    (None, TypeError),
    (workers.ReplyResult(), TypeError),
    (workers.ReplyResult(text="text", released=None), TypeError),
    (workers.ReplyResult(text="text", resume_data="private"), ValueError),
    (RuntimeError("item failed"), RuntimeError),
])
async def test_reply_item_failure_closes_all_without_releasing_tail(invalid, error_type):
    """本项失败不交付；即使清理再次出错，所有插件也只收到关闭。"""
    endings = []

    class Filter(workers.WorkerAttempt):
        def __init__(self, broken):
            self.broken = broken

        async def filter_reply(self, item):
            if isinstance(item, workers.ReplyEnd):
                endings.append(item)
                if self.broken:
                    raise RuntimeError("cleanup failed")
                return workers.ReplyResult(released="never delivered")
            if self.broken and isinstance(item, workers.ReplyText):
                if isinstance(invalid, Exception):
                    raise invalid
                return invalid
            if isinstance(item, workers.ReplyText):
                return workers.ReplyResult(released="held", text="changed")
            return await super().filter_reply(item)

    _register("release", Filter(False))
    _register("broken", Filter(True))
    execution = await _open()
    event = SimpleNamespace(event="RunContent", content="original")
    try:
        with pytest.raises(error_type) as raised:
            await _event(execution, event)
        assert event.content == "original"
        await execution.afinalize_interrupted(raised.value)
        assert execution.take_final_events() == ()
    finally:
        await execution.close()
    assert endings == [workers.ReplyEnd("closed")] * 2


@pytest.mark.asyncio
async def test_reply_start_cannot_release_text():
    """安全初值只进入累计，不允许借开始项补发正文。"""
    attempt = workers.WorkerAttempt()
    attempt.filter_reply = AsyncMock(side_effect=[
        workers.ReplyResult(released="never delivered", text="old"),
        workers.ReplyResult(),
    ])
    _register("bad_start", attempt)
    with pytest.raises(ValueError, match="不能补发"):
        await _open(delivered_text="old")
    assert attempt.filter_reply.await_args.args[0] == workers.ReplyEnd("closed")


@pytest.mark.asyncio
@pytest.mark.parametrize("fails", (False, True))
async def test_event_input_is_masked_before_delivery(monkeypatch, fails):
    """用现有日志遮盖链处理消息内容，不改变源消息；失败时只告警。"""
    warnings = []
    monkeypatch.setattr(worker_runtime, "log_warning", lambda message, **kwargs: warnings.append(message))
    attempt = workers.WorkerAttempt()
    attempt.trace_input = AsyncMock(
        side_effect=RuntimeError("must not log this") if fails else lambda text: text.replace("private", ""),
    )
    _register("mask", attempt)
    message = Message(role="user", content="prompt private")
    event = SimpleNamespace(event="ToolCallStarted", additional_input=[message, {"nested": ("private",)}])
    execution = await _open()
    try:
        assert await _event(execution, event) == (event,)
        assert message.content == "prompt private"
        if fails:
            assert event.additional_input[0] is message
            assert warnings == ["员工事件输入副本遮盖失败：RuntimeError"]
        else:
            assert event.additional_input == [
                message.model_copy(update={"content": "prompt "}), {"nested": ("",)},
            ]
            assert warnings == []
    finally:
        await execution.close()
