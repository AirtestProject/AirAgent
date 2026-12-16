"""通用员工处理器的输入、正文、缓冲及资源组合。"""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from extensions import workers
from extensions.contracts import OriginalOutputIdentity, RunIdentity
from extensions.worker_runtime import WorkerCall, WorkerExecution, open_execution


@pytest.mark.asyncio
async def test_pipeline_composes_input_events_and_buffered_tail():
    """多个插件独立加工，补放和缓冲尾部都经过后续插件，关闭顺序相反。"""
    calls = []

    class Attempt(workers.WorkerAttempt):
        def __init__(self, name):
            """本次尝试保存独立缓冲。"""
            self.name = name

        async def before_send(self, instruction):
            """输入按声明顺序加工。"""
            return instruction + self.name

        async def filter_reply(self, item):
            """下游同时整理增量及上游暂停时补放的尾部。"""
            if isinstance(item, workers.ReplyText):
                if self.name == "first":
                    return workers.ReplyResult(text=item.text + "!")
                return workers.ReplyResult(released="extra", text=item.text.upper())
            if isinstance(item, workers.ReplyPause) and self.name == "first":
                return workers.ReplyResult(released="tail")
            return await super().filter_reply(item)

        async def close(self, error=None):
            """逆序关闭尝试。"""
            calls.append(("attempt", self.name))

    class Processor(workers.WorkerProcessor):
        def __init__(self, name):
            """跨尝试保留本插件的逻辑调用状态。"""
            self.name = name

        async def open_attempt(self, call):
            """每次真实发送独立创建。"""
            calls.append(("open", self.name, call.attempt_id))
            return Attempt(self.name)

        async def close(self, error=None):
            """所有尝试结束后才关闭逻辑处理器。"""
            calls.append(("processor", self.name))

    for name in ("first", "second"):
        workers.register(name, SimpleNamespace(
            open=lambda context, name=name: Processor(name),
        ))
    owner = await WorkerCall().open(workers.WorkerContext(
        RunIdentity(), "logical", "input:", "agent",
    ))
    execution = await WorkerExecution(owner).open()
    assert execution.instruction == "input:secondfirst"
    events = await execution.aprocess_event(
        SimpleNamespace(content="body"), "RunContent", identity=OriginalOutputIdentity(),
    )
    assert [event.content for event in events] == ["extra", "BODY!"]
    await execution.afinalize_pause()
    tail = execution.take_final_events()
    assert [event.content for event in tail] == ["extra", "TAIL"]
    await execution.close()
    await owner.close()
    assert calls[-4:] == [
        ("attempt", "second"), ("attempt", "first"),
        ("processor", "second"), ("processor", "first"),
    ]


@pytest.mark.asyncio
async def test_filter_cannot_remove_authoritative_terminal():
    """正文可以被暂扣或过滤，宿主的真实终态事实必须保留。"""
    class Filter(workers.WorkerAttempt):
        async def filter_reply(self, item):
            """清空完成稿，不影响宿主的完成事件。"""
            if isinstance(item, workers.ReplyText):
                return workers.ReplyResult(text="")
            return await super().filter_reply(item)

    execution = await _execution_with_attempts((Filter(),))
    try:
        event = SimpleNamespace(content="done", event="RunCompleted")
        [completion] = await execution.aprocess_event(
            event, event.event, identity=OriginalOutputIdentity(),
        )
        assert completion is event and completion.content == ""
        terminal = SimpleNamespace(
            status="completed", remote_run_id="remote", last_event=completion,
        )
        await execution.afinalize_terminal(terminal)
        execution.settle_output(terminal)
        assert execution.result.output == ""
    finally:
        await execution.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ("error", "timeout", "cancelled"))
async def test_local_stream_exit_does_not_publish_remote_terminal(status):
    """本地 EOF、超时和取消不能被扩展当成已确认的远端终态。"""
    outcomes = []

    class Attempt(workers.WorkerAttempt):
        async def filter_reply(self, item):
            """记录宿主传入的可信退出种类。"""
            if isinstance(item, workers.ReplyEnd):
                outcomes.append(item)
            return await super().filter_reply(item)

    execution = await _execution_with_attempts((Attempt(),))
    try:
        await execution.afinalize_terminal(SimpleNamespace(status=status, last_event=None))
        assert len(outcomes) == 1
        assert outcomes[0].kind == ("cancelled" if status == "cancelled" else "exception")
        assert outcomes[0].result is None
    finally:
        await execution.close()


@pytest.mark.asyncio
async def test_preparation_failure_notifies_all_and_closes_in_reverse():
    """发送前加工失败也发布未发送事实，随后释放所有已经打开的尝试。"""
    outcomes, closed = [], []

    class Attempt(workers.WorkerAttempt):
        def __init__(self, name):
            """保存本插件的逻辑身份。"""
            self.name = name

        async def before_send(self, instruction):
            """第二个插件拒绝发送。"""
            if self.name == "first":
                raise RuntimeError("prepare failed")
            return instruction

        async def on_request_end(self, outcome):
            """即使没有实际出网也收到明确的错误事实。"""
            outcomes.append((self.name, outcome))

        async def close(self, error=None):
            """保留导致退出的错误类型。"""
            closed.append((self.name, type(error)))

    class Processor(workers.WorkerProcessor):
        def __init__(self, name):
            """保存本插件的配置。"""
            self.name = name

        async def open_attempt(self, call):
            """为本次发送准备独立对象。"""
            return Attempt(self.name)

    for name in ("first", "second"):
        workers.register(name, SimpleNamespace(
            open=lambda context, name=name: Processor(name),
        ))
    owner = await WorkerCall().open(workers.WorkerContext(
        RunIdentity(), "logical", "input", "agent",
    ))
    try:
        with pytest.raises(RuntimeError, match="prepare failed"):
            await WorkerExecution(owner).open()
        assert [name for name, outcome in outcomes] == ["first", "second"]
        assert all(
            not outcome.send_started and outcome.error.kind == "RuntimeError"
            for name, outcome in outcomes
        )
        assert closed == [("second", RuntimeError), ("first", RuntimeError)]
    finally:
        await owner.close()


async def _execution_with_attempts(attempts):
    """通过真实资源作用域打开给定处理器，返回拥有逻辑调用的执行对象。"""
    for index, attempt in enumerate(attempts):
        processor = workers.WorkerProcessor()
        processor.open_attempt = AsyncMock(return_value=attempt)
        workers.register(f"lifecycle-{index}", SimpleNamespace(
            open=lambda context, processor=processor: processor,
        ))
    return await open_execution(workers.WorkerContext(
        RunIdentity(), "logical", "input", "agent",
    ))


@pytest.mark.asyncio
@pytest.mark.parametrize("ending", ("pause", "terminal", "interrupted", "close"))
async def test_stream_finalization_and_close_run_once(ending):
    """各退出入口共享一次收尾，尾部只交付一次，资源重复关闭也不重复释放。"""
    outcomes = []

    class Filter(workers.WorkerAttempt):
        async def filter_reply(self, item):
            """只记录收尾项并尝试补放正文。"""
            if isinstance(item, (workers.ReplyPause, workers.ReplyEnd)):
                outcomes.append(item)
                return workers.ReplyResult(released="tail")
            return await super().filter_reply(item)

    attempt = Filter()
    attempt.close = AsyncMock()
    execution = await _execution_with_attempts((attempt,))
    terminal = SimpleNamespace(status="completed", remote_run_id="remote")
    try:
        if ending == "pause":
            await execution.afinalize_pause()
        elif ending == "terminal":
            await execution.afinalize_terminal(terminal)
        elif ending == "interrupted":
            await execution.afinalize_interrupted(RuntimeError("interrupted"))
        else:
            await execution.close()
        await execution.afinalize_pause()
        await execution.afinalize_terminal(terminal)
        await execution.afinalize_interrupted()
        assert [event.content for event in execution.take_final_events()] == (
            [] if ending == "close" else ["tail"]
        )
        assert execution.take_final_events() == ()
        [outcome] = outcomes
        if ending == "pause":
            assert isinstance(outcome, workers.ReplyPause)
        else:
            assert outcome.kind == {
                "terminal": "terminal", "interrupted": "exception", "close": "closed",
            }[ending]
    finally:
        await execution.close()
        await execution.close()
    attempt.close.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("boundary", ("end", "tail"))
@pytest.mark.parametrize("failure_type", (RuntimeError, asyncio.CancelledError))
async def test_failed_finalization_cleans_remaining_attempts(boundary, failure_type):
    """收尾或尾部加工失败后清理剩余处理器，保留原异常且不重放已执行的收尾。"""
    failure = failure_type("finalization failed")
    outcomes = []

    class Filter(workers.WorkerAttempt):
        def __init__(self, index):
            self.index = index

        async def filter_reply(self, item):
            """在第二个插件的收尾或补放加工中注入指定错误。"""
            if isinstance(item, workers.ReplyText) and self.index == 1 and boundary == "tail":
                raise failure
            if isinstance(item, workers.ReplyEnd):
                outcomes.append((self.index, item.kind))
                if self.index == 1 and boundary == "end":
                    raise failure
                if self.index == 2:
                    raise RuntimeError("cleanup failed")
                return workers.ReplyResult(released="tail" if self.index == 0 else "")
            return await super().filter_reply(item)

    attempts = [Filter(index) for index in range(3)]
    for attempt in attempts:
        attempt.close = AsyncMock()
    execution = await _execution_with_attempts(attempts)
    try:
        with pytest.raises(failure_type) as raised:
            await execution.afinalize_terminal(SimpleNamespace(
                status="completed", remote_run_id="remote",
            ))
        assert raised.value is failure
        assert execution.take_final_events() == ()
        await execution.afinalize_pause()
        await execution.afinalize_interrupted(failure)
    finally:
        await execution.close(failure)
    cleanup_kind = "cancelled" if failure_type is asyncio.CancelledError else "closed"
    for attempt in attempts:
        attempt.close.assert_awaited_once()
    assert outcomes == [
        (0, "terminal"), (1, "terminal" if boundary == "end" else cleanup_kind),
        (2, cleanup_kind),
    ]


@pytest.mark.asyncio
async def test_cancelled_request_notification_reaches_remaining_attempts():
    """请求记账期间取消也通知其余处理器，之后保留取消且不重复记账。"""
    failure = asyncio.CancelledError("accounting cancelled")
    attempts = [workers.WorkerAttempt() for _ in range(2)]
    for attempt in attempts:
        attempt.on_request_end = AsyncMock()
    attempts[0].on_request_end.side_effect = failure
    execution = await _execution_with_attempts(attempts)
    try:
        with pytest.raises(asyncio.CancelledError) as raised:
            await execution.finish("exception", exc=failure)
        assert raised.value is failure
        await execution.finish("exception", exc=failure)
        for attempt in attempts:
            attempt.on_request_end.assert_awaited_once()
        assert (
            attempts[0].on_request_end.await_args.args[0]
            is attempts[1].on_request_end.await_args.args[0]
        )
    finally:
        await execution.close(failure)


@pytest.mark.asyncio
@pytest.mark.parametrize("failure_type", (RuntimeError, asyncio.CancelledError))
async def test_failed_fallback_open_does_not_reuse_previous_attempts(failure_type):
    """重开部分失败时仅释放新资源，不向旧处理器重复记账或补发流收尾。"""
    attempts = [workers.WorkerAttempt() for _ in range(2)]
    for attempt in attempts:
        attempt.on_request_end = AsyncMock()
        attempt.filter_reply = AsyncMock(wraps=attempt.filter_reply)
        attempt.close = AsyncMock()
    execution = await _execution_with_attempts(attempts)
    original_call = execution.call
    replacement = workers.WorkerAttempt()
    replacement.close = AsyncMock()
    failure = failure_type("reopen failed")
    execution.owner.processors["lifecycle-0"].open_attempt.return_value = replacement
    execution.owner.processors["lifecycle-1"].open_attempt.side_effect = failure
    execution.send_started = True
    try:
        with pytest.raises(failure_type, match="reopen failed") as raised:
            await execution.on_background_fallback()
        assert raised.value is failure
        assert execution.call.attempt_id != original_call.attempt_id
        assert execution.attempts == ()
        for attempt in attempts:
            attempt.on_request_end.assert_awaited_once()
            assert attempt.on_request_end.await_args.args[0].call is original_call
            attempt.filter_reply.assert_awaited_once_with(workers.ReplyStart())
            attempt.close.assert_awaited_once()
        replacement.close.assert_awaited_once_with(failure)
    finally:
        await execution.close(failure)
