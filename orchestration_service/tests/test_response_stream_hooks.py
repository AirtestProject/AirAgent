"""通用响应流钩子的顺序、发送证据与资源所有权回归。"""

import asyncio

import pytest
from agno.models.message import Message
from agno.models.response import ModelResponse

from mailbox_testkit import MailboxTestModel, build_run_output, drive
from mixin.response_stream_mixin import (
    ResponseStreamBoundary,
    ResponseStreamHook,
    ResponseStreamHookResult,
    ResponseStreamMixin,
)


class _RecordingHook(ResponseStreamHook):
    """记录真实循环调用到的边界及发送结论。"""

    def __init__(self, context, name, log):
        """保存本流记录及序号，便于区分同一模型上的不同响应流。"""
        super().__init__(context)
        self.name = name
        self.log = log
        self.outcomes = []
        self.error = None
        self.finishes = 0

    async def on_boundary(self, boundary):
        """按顺序记录边界，并在工具批次后向活动消息追加内容。"""
        self.log.append((self.name, boundary.value))
        if boundary == ResponseStreamBoundary.AFTER_TOOL_BATCH:
            assert any(message.role == "tool" for message in self.context.messages)
            self.context.messages.append(Message(role="user", content=self.name))
        return ResponseStreamHookResult()

    async def before_send(self):
        """记录确定发送之前的边界。"""
        self.log.append((self.name, "before_send"))

    async def after_send(self, outcome):
        """记录发送结论，并返回便于检查交付时机的事件。"""
        self.log.append((self.name, "after_send"))
        self.outcomes.append(outcome)
        return (f"{self.name}-sent",)

    async def close(self, error):
        """记录关闭顺序和收到的原始异常。"""
        self.log.append((self.name, "close"))
        self.error = error


def _model_with_hooks(names=("first", "second")):
    """只注册测试钩子，不触发 mailbox 或记忆的业务操作。"""
    model = MailboxTestModel()
    log = []
    opened = []

    def factory(context):
        """每条响应流创建独立钩子实例。"""
        hook = _RecordingHook(context, names[len(opened) % len(names)], log)
        opened.append(hook)
        return hook

    model.response_stream_hook_factories = (factory,) * len(names)
    return model, log, opened


@pytest.mark.asyncio
async def test_hooks_follow_model_and_checkpoint_boundaries():
    """注册顺序稳定，工具结果后的加工先于 checkpoint，流退出逆序关闭。"""
    model, log, opened = _model_with_hooks()
    model.script = [{"tool_calls": True}, {}]
    messages = [Message(role="user", content="task")]

    async def checkpoint(response):
        """确认工具批次钩子加工的正是框架将持久化的列表。"""
        assert [message.content for message in messages[-2:]] == ["first", "second"]
        log.append(("core", "checkpoint"))

    events = await drive(
        model, build_run_output(), messages=messages, after_tool_results=checkpoint
    )

    expected_phases = (
        "before_cache", "before_request", "before_send", "after_send",
        "after_tool_batch", "checkpoint", "before_request", "before_send",
        "after_send", "before_finish",
    )
    expected = []
    for phase in expected_phases:
        expected.extend(
            [("core", phase)] if phase == "checkpoint"
            else [("first", phase), ("second", phase)]
        )
    assert log == expected + [("second", "close"), ("first", "close")]
    assert model.messages_seen[1][-2:] == ["first", "second"]
    assert events == ["first-sent", "second-sent"] * 2
    assert all(len(hook.outcomes) == 2 for hook in opened)
    assert MailboxTestModel.aresponse_stream is ResponseStreamMixin.aresponse_stream


@pytest.mark.asyncio
async def test_cache_hit_closes_hooks_without_sending(monkeypatch):
    """缓存命中仅执行缓存前加工和流清理，不进入真实发送边界。"""
    model, log, opened = _model_with_hooks()
    model.cache_response = True
    monkeypatch.setattr(model, "_get_model_cache_key", lambda *args, **kwargs: "key")
    monkeypatch.setattr(
        model, "_get_cached_model_response",
        lambda key: {"streaming_responses": []},
    )

    assert await drive(model, build_run_output()) == []

    assert log == [
        ("first", "before_cache"), ("second", "before_cache"),
        ("second", "close"), ("first", "close"),
    ]
    assert model.calls == 0
    assert all(not hook.outcomes for hook in opened)


@pytest.mark.asyncio
async def test_continue_requires_an_explicit_decision():
    """单纯返回事件不触发重生成，只有结束候选点的显式决定会继续循环。"""
    model, log, opened = _model_with_hooks(("only",))

    async def boundary(phase):
        """第一次结束时追加上下文并继续，第二次只交付通知。"""
        hook = opened[0]
        if phase != ResponseStreamBoundary.BEFORE_FINISH:
            return ResponseStreamHookResult()
        hook.finishes += 1
        if hook.finishes == 1:
            hook.context.messages.append(Message(role="user", content="follow-up"))
        return ResponseStreamHookResult(
            ("notice",), continue_response=hook.finishes == 1
        )

    original_factory = model.response_stream_hook_factories[0]

    def factory(context):
        """替换本流边界回调，保留其他发送与清理记录。"""
        hook = original_factory(context)
        hook.on_boundary = boundary
        return hook

    model.response_stream_hook_factories = (factory,)
    events = await drive(model, build_run_output())

    assert model.calls == 2
    assert model.messages_seen[1][-1] == "follow-up"
    assert events == ["only-sent", "notice"] * 2


@pytest.mark.asyncio
@pytest.mark.parametrize("response_seen", [False, True])
@pytest.mark.parametrize("exit_kind", ["error", "cancel", "close"])
async def test_stream_exit_preserves_response_evidence(
    monkeypatch, response_seen, exit_kind
):
    """响应前后异常、取消和关闭都收口一次，异常期间不交付钩子事件。"""
    model, log, opened = _model_with_hooks(("only",))
    failure = asyncio.CancelledError() if exit_kind == "cancel" else RuntimeError("failed")

    async def provider(**kwargs):
        """模拟真实流增量与失败，不把本地 Started 当成响应证据。"""
        if response_seen:
            yield ModelResponse(content="partial")
        if exit_kind != "close":
            raise failure

    monkeypatch.setattr(model, "aprocess_response_stream", provider)
    stream = model.aresponse_stream([Message(role="user", content="task")])
    await anext(stream)
    if response_seen:
        assert (await anext(stream)).content == "partial"
    if exit_kind == "close":
        await stream.aclose()
    else:
        with pytest.raises(type(failure)) as raised:
            await anext(stream)
        assert raised.value is failure

    hook = opened[0]
    if exit_kind == "close" and not response_seen:
        assert not hook.outcomes
    else:
        assert len(hook.outcomes) == 1
        outcome = hook.outcomes[0]
        assert outcome.send_started
        assert outcome.response_seen is response_seen
        assert outcome.error is hook.error
    assert log[-1] == ("only", "close")
    if exit_kind == "close":
        assert isinstance(hook.error, GeneratorExit)
    else:
        assert hook.error is failure


@pytest.mark.asyncio
async def test_before_send_failure_is_not_a_real_request():
    """发送准备失败也通知收口，不能伪造已发送或已响应事实。"""
    model, log, opened = _model_with_hooks(("only",))
    failure = RuntimeError("seal failed")

    async def before_send():
        """模拟发送前持久化失败。"""
        raise failure

    original_factory = model.response_stream_hook_factories[0]

    def factory(context):
        """只替换发送前回调。"""
        hook = original_factory(context)
        hook.before_send = before_send
        return hook

    model.response_stream_hook_factories = (factory,)
    with pytest.raises(RuntimeError, match="seal failed"):
        await drive(model, build_run_output())

    outcome, = opened[0].outcomes
    assert not outcome.send_started and not outcome.response_seen
    assert outcome.error is failure
    assert model.calls == 0
    assert log[-1] == ("only", "close")


@pytest.mark.asyncio
@pytest.mark.parametrize("names", [(), ("only",)])
async def test_hook_state_belongs_to_each_stream(names):
    """同一模型的多条流独立创建钩子，也支持完全不注册业务钩子。"""
    model, log, opened = _model_with_hooks(names)

    await drive(model, build_run_output())
    await drive(model, build_run_output())

    assert model.calls == 2
    assert len(opened) == 2 * len(names)
    if opened:
        assert opened[0] is not opened[1]
        assert opened[0].context is not opened[1].context
        assert all(len(hook.outcomes) == 1 for hook in opened)
    else:
        assert not log


@pytest.mark.asyncio
async def test_partial_factory_failure_closes_opened_hooks():
    """后续工厂构造失败也释放此前已创建的流级钩子。"""
    model, log, opened = _model_with_hooks(("only",))
    failure = RuntimeError("factory failed")

    def failing_factory(context):
        """模拟后续钩子无法构造。"""
        raise failure

    model.response_stream_hook_factories += (failing_factory,)
    with pytest.raises(RuntimeError, match="factory failed"):
        await drive(model, build_run_output())

    assert log == [("only", "close")]
    assert opened[0].error is failure
    assert model.calls == 0


@pytest.mark.asyncio
async def test_boundary_events_are_delivered_before_the_next_hook():
    """收到首个邮件事件后关闭流，不应提前执行后续能力的准备操作。"""
    model, log, opened = _model_with_hooks()
    first_factory, second_factory = model.response_stream_hook_factories

    async def boundary(phase):
        """首个钩子在缓存前产生事件。"""
        log.append(("first", phase.value))
        return ResponseStreamHookResult(("mail",))

    def factory(context):
        """保留首个钩子的生命周期，只替换消息边界处理。"""
        hook = first_factory(context)
        hook.on_boundary = boundary
        return hook

    model.response_stream_hook_factories = (factory, second_factory)
    stream = model.aresponse_stream([Message(role="user", content="task")])
    assert await anext(stream) == "mail"
    await stream.aclose()

    assert log == [
        ("first", "before_cache"), ("second", "close"), ("first", "close"),
    ]
    assert not any(hook.outcomes for hook in opened)
    assert model.calls == 0


def test_capability_registration_is_idempotent(monkeypatch):
    """能力钩子重复注册幂等，不向模型类添加业务方法。"""
    from agent_mailbox.response_stream import MailboxStreamHook, register_mailbox_hook
    from model_provider import ModelProvider, ModelSpec

    monkeypatch.setattr(ResponseStreamMixin, "response_stream_hook_factories", ())
    register_mailbox_hook()
    register_mailbox_hook()

    model = ModelProvider.get_model(ModelSpec(id="independent-hook-test"))
    assert model.response_stream_hook_factories == (MailboxStreamHook,)
    assert not issubclass(MailboxStreamHook, ResponseStreamMixin)
    assert not hasattr(model, "_drain_mailbox")
