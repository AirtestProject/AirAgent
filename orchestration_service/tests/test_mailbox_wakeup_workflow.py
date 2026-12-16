# coding=utf-8
"""空闲会话唤醒的 workflow 侧单测（检查步骤 + 两段式收尾 + 统一退出收口）。

覆盖：

- 检查步骤的只读性与结论形状（它只是**观测**，不再是触发判据）；
- 收尾第一段（``_amaybe_wakeup_in_run_tail``）：现场探测、忽略旧结论、post-run 与终态守卫；
- 收尾第二段（``_amaybe_wakeup_after_release``）：空闲探测、无 post-run 守卫、有界超时；
- 统一退出收口（``_aunregister_and_maybe_wakeup``）的顺序：先注销占用再尝试唤醒；
- 两条退出路径都经该收口：首跑 ``_aexecute_stream``、续跑 ``_aiter_continue_events``
  （非流式续跑已下线，续跑只剩流式一条执行体）。
"""

from __future__ import annotations

import asyncio
import os
import sys
from types import SimpleNamespace
from typing import Any

os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")

import pytest
from agno.run.base import RunStatus
from agno.workflow.workflow import Workflow as AgnoWorkflow

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)
_TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
if _TESTS_DIR not in sys.path:
    sys.path.insert(0, _TESTS_DIR)

from mailbox_testkit import new_store_engine  # noqa: E402

import workflow.orchestration_workflow as ow  # noqa: E402
from agent_mailbox import store  # noqa: E402
from agent_mailbox.schema import (  # noqa: E402
    DEFAULT_MAILBOX_SOURCE,
    EnvelopeType,
    MailboxEnvelope,
    MailboxState,
)
from post_run.runtime import PostRunRuntime, post_run_runtime  # noqa: E402
from workflow.orchestration_workflow import OrchestrationWorkflow  # noqa: E402

SESSION = "wf-session"


@pytest.fixture(autouse=True)
def setup_store():
    engine = new_store_engine()
    assert store.configure_engine(engine) is True
    yield engine
    store.configure_engine(None)


def _message(**overrides: Any) -> MailboxEnvelope:
    payload: dict[str, Any] = {
        "message_id": "m-1",
        "envelope_type": EnvelopeType.message,
        "session_id": SESSION,
        "source": DEFAULT_MAILBOX_SOURCE,
        "content": "结果正文",
    }
    payload.update(overrides)
    return MailboxEnvelope(**payload)


def _step_input(session_id: str = SESSION) -> Any:
    return SimpleNamespace(workflow_session=SimpleNamespace(session_id=session_id))


def _run_output(*, status: RunStatus, check: Any = None) -> Any:
    """构造运行对象替身。

    ``check`` 是检查步骤落库的结论（``None`` 表示步骤缺失/被 skip）——它只作观测，
    唤醒判定不读它，故这里的取值只影响"证明不读它"的用例。
    """
    step_results = []
    if check is not None:
        step_results.append(
            SimpleNamespace(
                step_name=ow.STEP_MAILBOX_WAKEUP_CHECK,
                content={"trigger": check, "reason": "triggerable_mail", "message_id": "m-1"},
            )
        )
    return SimpleNamespace(status=status, step_results=step_results)


def _workflow_stub() -> OrchestrationWorkflow:
    """只带收尾逻辑所需依赖的 workflow 替身（不构造真实 agent 图）。"""
    return object.__new__(OrchestrationWorkflow)


def _decision(**overrides: Any) -> Any:
    """唤醒判定结果的替身（默认"已触发"）。"""
    payload: dict[str, Any] = {
        "triggered": True,
        "run_id": "run-new",
        "message_id": "m-1",
        "reason": "triggered",
    }
    payload.update(overrides)
    return SimpleNamespace(**payload)


# ---------------------------------------------------------------------------
# 检查步骤（纯观测）
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_check_step_is_read_only_and_reports_hit():
    """检查步骤只读：命中时不消费邮件，且结论写入步骤输出。"""
    await store.enqueue(_message())

    output = await _workflow_stub()._check_mailbox_wakeup(_step_input())

    assert output.content == {
        "trigger": True,
        "reason": "triggerable_mail",
        "message_id": "m-1",
    }
    # 只读：邮件仍在待处理集合中（未被认领、未被确认）。
    pending = await store.peek(session_id=SESSION, limit=10)
    assert [item.state for item in pending] == [MailboxState.pending]


@pytest.mark.asyncio
async def test_check_step_reports_no_mail():
    """没有可唤醒邮件时结论为未命中。"""
    output = await _workflow_stub()._check_mailbox_wakeup(_step_input())

    assert output.content["trigger"] is False
    assert output.content["reason"] == "no_triggerable_mail"


@pytest.mark.asyncio
async def test_check_step_skips_inside_post_run_run():
    """post-run 嵌套 run 不做检查（同会话的外层 run 收尾会现场探测）。"""
    await store.enqueue(_message())

    with post_run_runtime(PostRunRuntime(agent_id="w-1", session_id=SESSION)):
        output = await _workflow_stub()._check_mailbox_wakeup(_step_input())

    assert output.content == {
        "trigger": False,
        "reason": "post_run_run",
        "message_id": None,
    }


@pytest.mark.asyncio
async def test_check_step_degrades_when_store_unavailable():
    """mailbox 不可用时检查按未命中降级（不影响本轮 run）。"""
    store.configure_engine(None)

    output = await _workflow_stub()._check_mailbox_wakeup(_step_input())

    assert output.content["trigger"] is False
    assert output.content["reason"] == "store_unavailable"


def test_check_step_is_registered_before_final_output_step():
    """检查步骤存在于步骤表中，且紧邻最后一步之前。"""
    workflow = OrchestrationWorkflow()
    names = [getattr(step, "name", None) for step in workflow.steps]

    assert ow.STEP_MAILBOX_WAKEUP_CHECK in names
    assert names[names.index(ow.STEP_MAILBOX_WAKEUP_CHECK) + 1] == ow.STEP_RETURN_FINAL_OUTPUT


# ---------------------------------------------------------------------------
# 收尾第一段：占用释放之前（强制占位 + 现场探测）
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_run_tail_starts_wakeup_for_completed_run(monkeypatch):
    """正常完成时以本实例为宿主做现场探测并起新一轮。"""
    calls: list[tuple[Any, str]] = []

    async def _trigger(orchestrator: Any, session_id: str) -> Any:
        calls.append((orchestrator, session_id))
        return _decision()

    monkeypatch.setattr(ow, "trigger_before_session_release", _trigger)
    workflow = _workflow_stub()

    await workflow._amaybe_wakeup_in_run_tail(
        session_id=SESSION, run_output=_run_output(status=RunStatus.completed)
    )

    assert calls == [(workflow, SESSION)]


@pytest.mark.asyncio
@pytest.mark.parametrize("check", [False, None])
async def test_run_tail_ignores_stale_check_verdict(monkeypatch, check):
    """旧检查结论不再是否决条件：``False`` 与"步骤缺失"都照常现场探测。

    这是本设计的核心修复点——检查步骤在最后一步之前执行，拿它的落库结论当判据会漏掉
    "探测之后、占用释放之前"到达的邮件（其间还夹着 cleanup 与整轮内联 post-run run）。
    """
    calls: list[str] = []

    async def _trigger(orchestrator: Any, session_id: str) -> Any:
        calls.append(session_id)
        return _decision()

    monkeypatch.setattr(ow, "trigger_before_session_release", _trigger)

    await _workflow_stub()._amaybe_wakeup_in_run_tail(
        session_id=SESSION,
        run_output=_run_output(status=RunStatus.completed, check=check),
    )

    assert calls == [SESSION]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status",
    [RunStatus.paused, RunStatus.cancelled, RunStatus.error, RunStatus.running],
)
async def test_run_tail_skips_for_non_completed_status(monkeypatch, status):
    """非 completed 终态（暂停 / 取消 / 异常 / 未完）一律不启动新一轮。"""
    calls: list[Any] = []

    async def _trigger(orchestrator: Any, session_id: str) -> Any:
        calls.append(session_id)
        return _decision()

    monkeypatch.setattr(ow, "trigger_before_session_release", _trigger)

    await _workflow_stub()._amaybe_wakeup_in_run_tail(
        session_id=SESSION, run_output=_run_output(status=status)
    )

    assert calls == []


@pytest.mark.asyncio
async def test_run_tail_skips_for_post_run_run(monkeypatch):
    """本轮自身即 post-run run 时不启动：本段是强制占位，无法识别外层 run 仍占着会话。"""
    calls: list[Any] = []

    async def _trigger(orchestrator: Any, session_id: str) -> Any:
        calls.append(session_id)
        return _decision()

    monkeypatch.setattr(ow, "trigger_before_session_release", _trigger)

    with post_run_runtime(PostRunRuntime(agent_id="w-1", session_id=SESSION)):
        await _workflow_stub()._amaybe_wakeup_in_run_tail(
            session_id=SESSION, run_output=_run_output(status=RunStatus.completed)
        )

    assert calls == []


@pytest.mark.asyncio
async def test_run_tail_swallows_trigger_failure(monkeypatch):
    """启动失败绝不上抛（外层 producer 的异常分支会用过期会话副本整行覆盖）。"""

    async def _trigger(orchestrator: Any, session_id: str) -> Any:
        raise RuntimeError("trigger boom")

    monkeypatch.setattr(ow, "trigger_before_session_release", _trigger)

    # 不抛异常即为通过。
    await _workflow_stub()._amaybe_wakeup_in_run_tail(
        session_id=SESSION, run_output=_run_output(status=RunStatus.completed)
    )


@pytest.mark.asyncio
async def test_run_tail_skips_without_session_or_run_output(monkeypatch):
    """缺少会话标识或运行对象时直接返回（不启动、不抛）。"""
    calls: list[Any] = []

    async def _trigger(orchestrator: Any, session_id: str) -> Any:
        calls.append(session_id)
        return _decision()

    monkeypatch.setattr(ow, "trigger_before_session_release", _trigger)
    workflow = _workflow_stub()
    run_output = _run_output(status=RunStatus.completed)

    await workflow._amaybe_wakeup_in_run_tail(session_id=None, run_output=run_output)
    await workflow._amaybe_wakeup_in_run_tail(session_id=SESSION, run_output=None)

    assert calls == []


# ---------------------------------------------------------------------------
# 收尾第二段：占用释放之后（空闲原子占位）
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_after_release_starts_wakeup_for_completed_run(monkeypatch):
    """占用已释放且正常完成时，现场探测并在会话空闲时起新一轮。"""
    calls: list[tuple[Any, str]] = []

    async def _trigger(orchestrator: Any, session_id: str) -> Any:
        calls.append((orchestrator, session_id))
        return _decision()

    monkeypatch.setattr(ow, "trigger_after_session_release", _trigger)
    workflow = _workflow_stub()

    await workflow._amaybe_wakeup_after_release(
        session_id=SESSION, run_output=_run_output(status=RunStatus.completed)
    )

    assert calls == [(workflow, SESSION)]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status",
    [RunStatus.paused, RunStatus.cancelled, RunStatus.error, RunStatus.running],
)
async def test_after_release_skips_for_non_completed_status(monkeypatch, status):
    """非 completed 终态不启动（paused 的占用成员也会让空闲占位失败，这里提前返回）。"""
    calls: list[Any] = []

    async def _trigger(orchestrator: Any, session_id: str) -> Any:
        calls.append(session_id)
        return _decision()

    monkeypatch.setattr(ow, "trigger_after_session_release", _trigger)

    await _workflow_stub()._amaybe_wakeup_after_release(
        session_id=SESSION, run_output=_run_output(status=status)
    )

    assert calls == []


@pytest.mark.asyncio
async def test_after_release_has_no_post_run_guard(monkeypatch):
    """本段刻意不按"是不是 post-run"判：嵌套时靠空闲占位失败挡，续跑的 post-run 则要补判。

    故在 post-run 运行期上下文里它**仍然调用**触发入口——是否真的起 run 由
    ``session_activity`` 的原子占位决定（见 tests/test_mailbox_wakeup.py）。
    """
    calls: list[str] = []

    async def _trigger(orchestrator: Any, session_id: str) -> Any:
        calls.append(session_id)
        return _decision(triggered=False, run_id=None, reason="session_active")

    monkeypatch.setattr(ow, "trigger_after_session_release", _trigger)

    with post_run_runtime(PostRunRuntime(agent_id="w-1", session_id=SESSION)):
        await _workflow_stub()._amaybe_wakeup_after_release(
            session_id=SESSION, run_output=_run_output(status=RunStatus.completed)
        )

    assert calls == [SESSION]


@pytest.mark.asyncio
async def test_after_release_skips_without_session_or_run_output(monkeypatch):
    """缺少会话标识或运行对象时直接返回。"""
    calls: list[Any] = []

    async def _trigger(orchestrator: Any, session_id: str) -> Any:
        calls.append(session_id)
        return _decision()

    monkeypatch.setattr(ow, "trigger_after_session_release", _trigger)
    workflow = _workflow_stub()

    await workflow._amaybe_wakeup_after_release(session_id=None, run_output=object())
    await workflow._amaybe_wakeup_after_release(session_id=SESSION, run_output=None)

    assert calls == []


@pytest.mark.asyncio
async def test_after_release_swallows_timeout_and_failure(monkeypatch):
    """本段是有界的收尾步骤：超时与异常都只告警，绝不打断执行体退出。"""

    async def _slow(orchestrator: Any, session_id: str) -> Any:
        await asyncio.sleep(1.0)
        raise AssertionError("超时后不应继续执行")

    async def _boom(orchestrator: Any, session_id: str) -> Any:
        raise RuntimeError("trigger boom")

    monkeypatch.setattr(ow, "_WAKEUP_AFTER_RELEASE_TIMEOUT_SECONDS", 0.01)
    monkeypatch.setattr(ow, "trigger_after_session_release", _slow)
    await _workflow_stub()._amaybe_wakeup_after_release(
        session_id=SESSION, run_output=_run_output(status=RunStatus.completed)
    )

    monkeypatch.setattr(ow, "_WAKEUP_AFTER_RELEASE_TIMEOUT_SECONDS", 5.0)
    monkeypatch.setattr(ow, "trigger_after_session_release", _boom)
    await _workflow_stub()._amaybe_wakeup_after_release(
        session_id=SESSION, run_output=_run_output(status=RunStatus.completed)
    )


# ---------------------------------------------------------------------------
# 统一退出收口：顺序与三条退出路径
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_exit_helper_releases_before_waking(monkeypatch):
    """统一退出收口必须先注销占用再尝试唤醒（顺序写错则空闲占位必然失败）。"""
    order: list[tuple[Any, ...]] = []

    async def _unregister(self: Any, run_id: Any, final_status: Any = None) -> None:
        order.append(("release", run_id, getattr(final_status, "value", final_status)))

    async def _wakeup(self: Any, *, session_id: Any, run_output: Any) -> None:
        order.append(("wakeup", session_id, run_output))

    monkeypatch.setattr(OrchestrationWorkflow, "_aunregister_workflow_run", _unregister)
    monkeypatch.setattr(OrchestrationWorkflow, "_amaybe_wakeup_after_release", _wakeup)

    run_output = _run_output(status=RunStatus.completed)
    await _workflow_stub()._aunregister_and_maybe_wakeup(
        run_id="run-1", session_id=SESSION, run_output=run_output
    )

    assert order == [
        ("release", "run-1", RunStatus.completed.value),
        ("wakeup", SESSION, run_output),
    ]


@pytest.mark.asyncio
async def test_runs_stream_exit_runs_tail_then_release_then_wakeup(monkeypatch):
    """首跑执行体的完整收尾顺序：cleanup → 尾部现场探测 → 注销占用 → 释放后探测。"""
    order: list[str] = []

    async def _fake_stream(self: Any, *args: Any, **kwargs: Any) -> Any:
        if False:  # pragma: no cover - 空事件流
            yield None

    async def _register(self: Any, run_id: Any, **kwargs: Any) -> None:
        order.append("register")

    async def _unregister(self: Any, run_id: Any, final_status: Any = None) -> None:
        order.append("release")

    async def _wakeup_after_release(self: Any, *, session_id: Any, run_output: Any) -> None:
        order.append("wakeup_after_release")

    async def _tail_trigger(orchestrator: Any, session_id: str) -> Any:
        order.append("run_tail_probe")
        return _decision(triggered=False, run_id=None, reason="no_triggerable_mail")

    async def _cleanup(self: Any, **kwargs: Any) -> None:
        order.append("cleanup")

    async def _adapt(self: Any, *args: Any, **kwargs: Any) -> Any:
        if False:  # pragma: no cover - 空事件流
            yield None

    def _no_hook(self: Any, **kwargs: Any) -> None:
        return None

    # 执行循环用框架自身的 ``Workflow._aexecute_stream``（复制的 AsyncHandleEventMixin 已删除）；
    # OrchestrationWorkflow 的覆写层仍在其外层（register → cleanup → run tail → release）。
    monkeypatch.setattr(AgnoWorkflow, "_aexecute_stream", _fake_stream)
    monkeypatch.setattr(OrchestrationWorkflow, "_aregister_workflow_run", _register)
    monkeypatch.setattr(OrchestrationWorkflow, "_aunregister_workflow_run", _unregister)
    monkeypatch.setattr(
        OrchestrationWorkflow, "_amaybe_wakeup_after_release", _wakeup_after_release
    )
    monkeypatch.setattr(OrchestrationWorkflow, "_cleanup_on_completion", _cleanup)
    monkeypatch.setattr(OrchestrationWorkflow, "_make_post_run_hook", _no_hook)
    monkeypatch.setattr(OrchestrationWorkflow, "_adapt_loop_workflow_events", _adapt)
    monkeypatch.setattr(ow, "trigger_before_session_release", _tail_trigger)

    workflow = _workflow_stub()
    run_output = _run_output(status=RunStatus.completed)
    events = [
        event
        async for event in workflow._aexecute_stream(
            session_id=SESSION,
            run_context=SimpleNamespace(run_id="run-1", session_state={}),
            workflow_run_response=run_output,
        )
    ]

    assert events == []
    assert order == [
        "register",
        "cleanup",
        "run_tail_probe",
        "release",
        "wakeup_after_release",
    ]


@pytest.mark.asyncio
async def test_continue_stream_exit_funnels_through_unified_hook(monkeypatch):
    """HITL 流式续跑的退出同样经统一收口（此前该路径完全没有收尾唤醒）。"""
    recorded: dict[str, Any] = {}

    async def _register(self: Any, run_id: Any, **kwargs: Any) -> None:
        recorded["register"] = (run_id, kwargs.get("session_id"))

    async def _adapt(self: Any, *args: Any, **kwargs: Any) -> Any:
        if False:  # pragma: no cover - 空事件流
            yield None

    def _no_hook(self: Any, **kwargs: Any) -> None:
        return None

    async def _exit(self: Any, *, run_id: Any, session_id: Any, run_output: Any) -> None:
        recorded["exit"] = (run_id, session_id, run_output)

    monkeypatch.setattr(OrchestrationWorkflow, "_aregister_workflow_run", _register)
    monkeypatch.setattr(OrchestrationWorkflow, "_adapt_loop_workflow_events", _adapt)
    monkeypatch.setattr(OrchestrationWorkflow, "_make_post_run_hook", _no_hook)
    monkeypatch.setattr(OrchestrationWorkflow, "_aunregister_and_maybe_wakeup", _exit)

    async def _empty() -> Any:
        if False:  # pragma: no cover - 空事件流
            yield None

    run_response = _run_output(status=RunStatus.completed)
    events = [
        event
        async for event in _workflow_stub()._aiter_continue_events(
            source_stream=_empty(),
            session_id=SESSION,
            run_id="run-resume",
            run_response=run_response,
            main_agent_continue_tracker=None,
        )
    ]

    assert events == []
    assert recorded["register"] == ("run-resume", SESSION)
    assert recorded["exit"] == ("run-resume", SESSION, run_response)
