"""验证扩展边界的决策语义、状态投影和资源所有权。"""

import asyncio
from types import SimpleNamespace

import pytest
from agno.models.message import Message

from extensions import events, execution, projections, workers
from extensions.contracts import CallIdentity, Failure, RequestOutcome, RunIdentity


@pytest.fixture(autouse=True)
def registrations():
    """隔离每个用例的进程级声明。"""
    modules = (events, execution, projections, workers)
    for module in modules:
        module.reset()
    yield
    for module in modules:
        module.reset()


@pytest.mark.asyncio
async def test_partial_projection_providers_use_base_defaults():
    """只实现 data 或 history 的投影是合法注册，派发使用基类默认语义。"""
    projections.register("data-only", SimpleNamespace(
        data=lambda value, target, identity: {"cleaned": True},
    ))
    state = {"private": "secret"}
    assert projections.project_data_sync(
        state, projections.StateProjection.REMOTE, RunIdentity(),
    ) == {"cleaned": True}

    projections.reset()
    history_calls = []

    async def history(document, target, identity):
        """记录只实现历史边界的提供者被调用。"""
        history_calls.append(target)

    projections.register("history-only", SimpleNamespace(history=history))
    document = projections.SessionDocument()
    assert await projections.project_history(
        document, projections.StateProjection.FORK, RunIdentity(),
    ) is not document
    assert history_calls == [projections.StateProjection.FORK]
    assert projections.project_data_sync(
        state, projections.StateProjection.REMOTE, RunIdentity(),
    ) is state


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", (RuntimeError, asyncio.CancelledError))
async def test_partial_attempt_open_closes_all_owned_resources(failure):
    """后续构造失败或取消时，逆序关闭已有对象，普通关闭错误不妨碍其余清理。"""
    closed = []

    class Attempt(workers.WorkerAttempt):
        def __init__(self, name):
            """保存用于验证关闭顺序的名称。"""
            self.name = name

        async def close(self, error=None):
            """模拟一个对象清理失败，其他对象仍须关闭。"""
            closed.append((self.name, type(error)))
            if self.name == "second":
                raise RuntimeError("cleanup")

    class Processor(workers.WorkerProcessor):
        def __init__(self, name):
            """指定本次构造成功或失败。"""
            self.name = name

        async def open_attempt(self, call):
            """在第三个对象打开时注入失败或取消。"""
            if self.name == "broken":
                raise failure()
            return Attempt(self.name)

    processors = {name: Processor(name) for name in ("first", "second", "broken")}
    with pytest.raises(failure):
        async with workers.open_attempts(
            processors, CallIdentity(RunIdentity(), "logical", "attempt"),
        ):
            pytest.fail("部分打开失败不能进入执行体")
    assert closed == [("second", failure), ("first", failure)]


@pytest.mark.asyncio
async def test_independent_history_projection_preserves_source():
    """历史投影不依赖原请求实例；嵌套消息可清理，源会话始终不变。"""
    class Cleaner(projections.ProjectionProvider):
        def data(self, value, target, identity):
            """返回删除测试专用内部载体后的新字典。"""
            return {key: item for key, item in value.items() if key != "private"}

        async def history(self, document, target, identity):
            """清除子运行中的私有消息。"""
            document.runs[0].children[0].messages.clear()

    projections.register("cleaner", Cleaner())
    target = projections.StateProjection.FORK
    original = projections.SessionDocument(runs=[projections.RunDocument(children=[
        projections.RunDocument(messages=[Message(role="system", content="private")]),
    ])])
    cleaned = await projections.project_history(original, target, RunIdentity())
    assert cleaned.runs[0].children[0].messages == []
    assert len(original.runs[0].children[0].messages) == 1
    assert projections.project_data_sync({"private": "secret"}, target, RunIdentity()) == {}


def test_event_restore_uses_named_copy_and_unknown_events_pass_through():
    """注册恢复器只拿副本；未知事件不被擅自改写。"""
    def restore(event):
        """在副本上标记完成恢复。"""
        event["payload"]["restored"] = True
        return event

    original = {"payload": {}}
    events.register("private-event", SimpleNamespace(restore=restore))
    assert events.restore_event("unknown", original) is original
    assert events.restore_event("private-event", original)["payload"] == {"restored": True}
    assert original == {"payload": {}}


@pytest.mark.asyncio
async def test_trace_projection_and_failed_request_notification():
    """观测文本与发送文本分离，单个记账失败不跳过后续提供者。"""
    outcomes = []

    class Attempt(workers.WorkerAttempt):
        async def trace_input(self, instruction):
            """返回观测用安全文本。"""
            return "masked"

        async def on_request_end(self, outcome):
            """模拟记录结果后报告记账故障。"""
            outcomes.append(outcome)
            raise RuntimeError("accounting")

    actual = "private instruction"
    assert await workers.project_trace_input([Attempt()], actual) == "masked"
    assert actual == "private instruction"
    outcome = RequestOutcome(
        call=CallIdentity(RunIdentity(), "logical", "attempt"), error=Failure("prepare"),
    )
    await workers.notify_request_end([Attempt(), Attempt()], outcome)
    assert outcomes == [outcome, outcome]
