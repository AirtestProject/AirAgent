"""扩展契约的隔离、调用边界和流收尾回归验证。"""

import asyncio
from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest
from extensions import lifecycle, projections, workers
from extensions.contracts import (
    CallIdentity, Failure, RequestOutcome, RunIdentity, RunResult, TerminalStatus,
)
from extensions.registry import Registry


@pytest.fixture(autouse=True)
def registrations():
    """每个测试使用独立装配集合，不向其余测试传播订阅。"""
    modules = (lifecycle, projections, workers)
    for module in modules:
        module.reset()
    yield
    for module in modules:
        module.reset()


def test_registry_rejects_invalid_or_late_registration_atomically():
    """错误注册和运行期修改均不破坏此前成功的声明。"""
    registry = Registry({"open": False})
    valid = SimpleNamespace(open=lambda ctx: None)
    registry.register("first", valid)
    with pytest.raises(ValueError):
        registry.register("first", valid)
    with pytest.raises(TypeError):
        registry.register("bad", object())
    registry.freeze()
    with pytest.raises(RuntimeError):
        registry.unregister("first")
    assert registry.registered() == (valid,)


def test_lifecycle_rejects_synchronous_run_started():
    """装配时拒绝不能等待的首跑通知。"""
    def synchronous(value):
        """模拟不能等待的首跑通知。"""

    with pytest.raises(TypeError, match="on_run_started"):
        lifecycle.register("bad", SimpleNamespace(on_run_started=synchronous))
    assert lifecycle.registered() == ()


def test_results_preserve_empty_outputs():
    """空输出是合法权威结果，发送前中止不携带远端响应证据。"""
    identity = RunIdentity(workflow_run_id="root")
    result = RunResult(identity, TerminalStatus.COMPLETED, output="", has_output=True)
    assert result.has_output and result.output == ""
    call = CallIdentity(identity, "logical", "attempt")
    aborted = RequestOutcome(call=call, error=Failure("prepare"))
    assert not aborted.send_started and not aborted.response_seen


@pytest.mark.asyncio
async def test_partial_lifecycle_subscriber_skips_missing_hooks():
    """只实现部分时刻的订阅者是合法注册，不因缺少 configure/其它钩子阻断启动。"""
    async def on_shutdown():
        """模拟只关心退出时刻的订阅者。"""

    lifecycle.register("partial", SimpleNamespace(on_shutdown=on_shutdown))
    lifecycle.configure_extensions(object())
    await lifecycle.notify_startup()
    await lifecycle.notify_shutdown()


@pytest.mark.asyncio
async def test_cancellation_is_not_swallowed():
    """取消控制异常必须离开生命周期派发。"""
    class Cancelled(lifecycle.LifecycleSubscriber):
        async def on_startup(self):
            """模拟钩子被外部取消。"""
            raise asyncio.CancelledError()

    lifecycle.register("cancel", Cancelled())
    with pytest.raises(asyncio.CancelledError):
        await lifecycle.notify_startup()


def test_projection_failure_does_not_modify_original():
    """出站加工失败时保留宿主原始状态。"""
    class BrokenProjection(projections.ProjectionProvider):
        def data(self, state, target, identity):
            """模拟投影失败，不修改入参。"""
            raise RuntimeError("project")

    state = {"nested": {"value": "original"}}
    projections.register("broken", BrokenProjection())
    with pytest.raises(RuntimeError):
        projections.project_data_sync(
            state, projections.StateProjection.REMOTE, RunIdentity()
        )
    assert state["nested"]["value"] == "original"


@pytest.mark.asyncio
async def test_start_hook_shares_live_state_in_order_and_isolates_failures(monkeypatch):
    """开始通知就地传递活状态和请求私有字段，一个订阅者失败不会跳过后来者。"""
    identity = RunIdentity(workflow_run_id="root", session_id="session", user_id="user")
    state = {"started": [], "secret": "request", "keep": 1}
    warning = Mock()
    monkeypatch.setattr(lifecycle, "log_warning", warning)

    class Subscriber:
        """记录本钩子的派发顺序。"""

        request_state_keys = ("secret",)

        def __init__(self, name):
            """保存进程级的订阅者名称。"""
            self.name = name

        async def on_run_started(self, event):
            """验证事件归属和只读私有字段，再记录活状态的变更。"""
            assert event.identity is identity
            assert event.session_state is state
            assert dict(event.request_state) == {"secret": "request"}
            with pytest.raises(TypeError):
                event.request_state["secret"] = "changed"
            event.session_state["started"].append(self.name)
            if self.name == "broken":
                raise RuntimeError("private")

    for name in ("first", "broken", "last"):
        lifecycle.register(name, Subscriber(name))
    request_state = lifecycle.pop_request_state(state)
    assert "secret" not in state and state["keep"] == 1
    # 合并库态后的第二次调用只清理残留，不影响已取出的本次值。
    state["secret"] = "stale"
    assert dict(lifecycle.pop_request_state(state)) == {"secret": "stale"}
    await lifecycle.notify_run_started(identity, state, request_state)

    assert state["started"] == ["first", "broken", "last"]
    assert warning.call_args_list == [
        call(
            "生命周期钩子执行失败（已跳过）hook=%s subscriber=%s error=%s",
            "on_run_started", "Subscriber", "RuntimeError", exc_info=False,
        ),
    ]
