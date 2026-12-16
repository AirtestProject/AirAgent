# coding=utf-8
"""编排 run 排空锚点（登记 / 注销 / 活跃信号）的单元与集成测试。

覆盖 drain-inflight-runs 变更在 ``OrchestrationWorkflow`` 一侧的语义：

- 首跑与续跑的执行体入口登记、执行体退出（终态 / paused 归还执行权 / 取消 / 异常 /
  客户端断开导致生成器 close）注销；
- 事件层只作幂等兜底，且只匹配 workflow 级终态事件（子 agent / team 事件不触发）；
- 数字员工 HITL 驻留等待期条目保持并阻塞排空，主 Agent HITL 的 paused run 不阻塞排空
  （同一测试内对照）；
- draining 中续跑仍被登记、远程任务注册不再被拒绝（不产生 SERVICE_DRAINING FAILED）；
- draining 中新 run 仍被首步准入闸门拒绝。

终态只写事件缓冲、不流经事件适配层的旁路覆盖对照（design D2 中仍适用的两条）：

1. paused run 被 `/cancel` / HITL 超时 reaper 取消 —— 由"执行体以 paused 退出即注销"覆盖
   （``test_paused_run_releases_drain_while_resident_run_blocks_it``）；取消发生在 paused 之后，
   条目本就不存在，不会滞留。
2. 后台续跑异常 —— 由 ``test_resume_stream_unregisters_on_error`` 覆盖。

``/continue`` 的非流式分支已下线（``acontinue_run`` 拒绝 stream=False），
``test_resume_rejects_non_stream`` 固定该契约。

驱动方式与 ``tests/post_run_testkit.py`` 同源：驱动**真实**的 ``_aexecute_stream`` /
``acontinue_run`` / ``_aiter_continue_events`` / ``_apublish_stream_event``，只把内层事件流、
事件适配器、post-run hook 与任务状态上报这些接缝替换掉。
"""

import asyncio
import os

# 与 src/agentos_main 一致：导入 sandbox 配置前先给出最小沙箱环境，避免 preload 校验失败。
os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")

from types import SimpleNamespace
from typing import Any, AsyncIterator

import pytest
from agno.run.agent import RunCompletedEvent, RunContentEvent
from agno.run.base import RunStatus
from agno.run.team import RunCompletedEvent as TeamRunCompletedEvent
from agno.run.workflow import (
    WorkflowCancelledEvent,
    WorkflowCompletedEvent,
    WorkflowErrorEvent,
    WorkflowRunOutput,
)
from agno.workflow.workflow import Workflow

import workflow.orchestration_workflow as ow
from schema.task import InputPart, TaskContext
from utils import graceful_shutdown as gs
from utils.graceful_shutdown import GracefulShutdownManager, build_remote_task_metadata
from workflow.orchestration_workflow import OrchestrationWorkflow

RUN_ID = "run-anchor-1"
SESSION_ID = "sess-anchor-1"


def _manager(monkeypatch: pytest.MonkeyPatch, **kwargs: Any) -> GracefulShutdownManager:
    """构造隔离的管理器（不污染进程共享单例）。"""
    monkeypatch.setattr(gs, "MIN_STALE_ENTRY_THRESHOLD_SECONDS", 0.0)
    monkeypatch.setattr(gs, "_RUN_TOUCH_INTERVAL_SECONDS", 0.0)
    kwargs.setdefault("stale_entry_threshold_seconds", 0.02)
    kwargs.setdefault("stale_check_interval_seconds", 0.02)
    return GracefulShutdownManager(**kwargs)


def _workflow(monkeypatch: pytest.MonkeyPatch, manager: GracefulShutdownManager) -> OrchestrationWorkflow:
    """构造真实 workflow 实例并注入隔离管理器，同时屏蔽与本主题无关的收尾接缝。"""
    monkeypatch.setattr(ow, "sync_task_activity", lambda *args, **kwargs: None)

    async def _noop_summarize(*args: Any, **kwargs: Any) -> None:
        return None

    monkeypatch.setattr(ow, "try_summarize_token_cost", _noop_summarize)

    workflow = OrchestrationWorkflow()
    workflow._graceful_shutdown_manager = manager

    async def _passthrough(
        self,
        stream: AsyncIterator[Any],
        session_id: str | None,
        run_id: str | None = None,
        **kwargs: Any,
    ) -> AsyncIterator[Any]:
        async for event in stream:
            yield event

    async def _cleanup(self, *, session_id: str | None, run_id: str | None) -> None:
        return None

    monkeypatch.setattr(OrchestrationWorkflow, "_adapt_loop_workflow_events", _passthrough)
    monkeypatch.setattr(OrchestrationWorkflow, "_cleanup_on_completion", _cleanup)
    monkeypatch.setattr(OrchestrationWorkflow, "_make_post_run_hook", lambda self, **kwargs: None)
    return workflow


def _run_response(status: RunStatus = RunStatus.running) -> WorkflowRunOutput:
    """构造本 run 的 ``WorkflowRunOutput``（只保留锚点逻辑读取的字段）。"""
    return WorkflowRunOutput(
        run_id=RUN_ID,
        session_id=SESSION_ID,
        workflow_id="wf-anchor",
        workflow_name="OrchestrationWorkflow",
        status=status,
        events=[],
    )


def _first_run_kwargs(run_response: WorkflowRunOutput) -> dict[str, Any]:
    """``_aexecute_stream`` 的本项目覆写层会读取的入参。"""
    return {
        "session_id": SESSION_ID,
        "user_id": "u1",
        "run_context": SimpleNamespace(run_id=RUN_ID, session_state=None),
        "workflow_run_response": run_response,
    }


def _install_inner_stream(monkeypatch: pytest.MonkeyPatch, body) -> None:
    """把 agno 内层执行体替换为给定 async generator 工厂。"""

    async def _inner(self, *args: Any, **kwargs: Any) -> AsyncIterator[Any]:
        async for event in body():
            yield event

    monkeypatch.setattr(Workflow, "_aexecute_stream", _inner)


def _stub_framework_publish(monkeypatch: pytest.MonkeyPatch) -> None:
    """把框架的事件流发布替换为空操作，只验证本项目覆写层的排空兜底。"""

    async def _publish(self, event: Any, run_id: str, websocket_handler: Any = None) -> int:
        return 0

    monkeypatch.setattr(Workflow, "_apublish_stream_event", _publish)


def _install_inner_continue(monkeypatch: pytest.MonkeyPatch, body) -> None:
    """把基类续跑执行体替换为给定实现（返回异步事件流或 run 结果）。"""
    monkeypatch.setattr(Workflow, "acontinue_run", body)


async def _drain(agen: AsyncIterator[Any]) -> list[Any]:
    """消费剩余事件。"""
    return [event async for event in agen]


# ── 首跑锚点 ──


@pytest.mark.asyncio
async def test_first_run_registers_on_entry_and_unregisters_on_completion(monkeypatch):
    """首跑：执行体入口登记（reason=start），终态退出后注销。"""
    manager = _manager(monkeypatch)
    workflow = _workflow(monkeypatch, manager)
    run_response = _run_response()

    async def body():
        yield RunContentEvent(content="hello", run_id=RUN_ID)
        run_response.status = RunStatus.completed

    _install_inner_stream(monkeypatch, body)

    agen = workflow._aexecute_stream(**_first_run_kwargs(run_response))
    first = await agen.__anext__()
    assert isinstance(first, RunContentEvent)
    snapshot = manager.registered_runs_snapshot()
    assert [item["run_id"] for item in snapshot] == [RUN_ID]
    assert snapshot[0]["register_reason"] == "start"
    assert snapshot[0]["session_id"] == SESSION_ID

    assert await _drain(agen) == []
    assert manager.running_run_count() == 0


@pytest.mark.asyncio
async def test_first_run_registration_is_idempotent_within_body(monkeypatch):
    """首跑期间重复登记（例如同 run 再次进入执行体）不会产生重复条目。"""
    manager = _manager(monkeypatch)
    workflow = _workflow(monkeypatch, manager)
    run_response = _run_response()

    async def body():
        yield RunContentEvent(content="hello", run_id=RUN_ID)
        run_response.status = RunStatus.completed

    _install_inner_stream(monkeypatch, body)

    agen = workflow._aexecute_stream(**_first_run_kwargs(run_response))
    await agen.__anext__()
    await manager.register_workflow_run(
        run_id=RUN_ID, session_id=SESSION_ID, register_reason="start"
    )
    assert manager.running_run_count() == 1

    await _drain(agen)
    assert manager.running_run_count() == 0


@pytest.mark.asyncio
async def test_first_run_unregisters_on_error(monkeypatch):
    """首跑异常终态：异常照常上抛，但条目必须注销（不滞留到超时）。"""
    manager = _manager(monkeypatch)
    workflow = _workflow(monkeypatch, manager)
    run_response = _run_response()

    async def body():
        yield RunContentEvent(content="hello", run_id=RUN_ID)
        run_response.status = RunStatus.error
        raise RuntimeError("boom")

    _install_inner_stream(monkeypatch, body)

    agen = workflow._aexecute_stream(**_first_run_kwargs(run_response))
    with pytest.raises(RuntimeError, match="boom"):
        await _drain(agen)
    assert manager.running_run_count() == 0


@pytest.mark.asyncio
async def test_first_run_unregisters_on_cancellation(monkeypatch):
    """首跑取消：``RunCancelledException`` 被覆写层吞掉，条目同样注销。"""
    from agno.exceptions import RunCancelledException

    manager = _manager(monkeypatch)
    workflow = _workflow(monkeypatch, manager)
    run_response = _run_response()

    async def body():
        yield RunContentEvent(content="hello", run_id=RUN_ID)
        run_response.status = RunStatus.cancelled
        raise RunCancelledException("cancelled by user")

    _install_inner_stream(monkeypatch, body)

    agen = workflow._aexecute_stream(**_first_run_kwargs(run_response))
    assert [type(event) for event in await _drain(agen)] == [RunContentEvent]
    assert manager.running_run_count() == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("exit_kind", ["cancelled", "early_cancel", "error"])
async def test_first_run_fallback_preserves_billing_identity(monkeypatch, exit_kind):
    """三种兜底出口均显式传归属，不依赖进程内已有账本。"""
    from agno.exceptions import RunCancelledException

    manager = _manager(monkeypatch)
    workflow = _workflow(monkeypatch, manager)
    run_response = _run_response()
    state = {"real_user_id": "qa_person@example.com"}
    summaries = []

    async def record_summary(run_id, session_state, **kwargs):
        summaries.append((run_id, session_state, kwargs))

    monkeypatch.setattr(ow, "try_summarize_token_cost", record_summary)

    async def body():
        yield RunContentEvent(content="hello", run_id=RUN_ID)
        if exit_kind == "error":
            run_response.status = RunStatus.error
            raise RuntimeError("billing fallback")
        run_response.status = RunStatus.cancelled
        if exit_kind == "early_cancel":
            raise RunCancelledException("cancelled")

    _install_inner_stream(monkeypatch, body)
    kwargs = _first_run_kwargs(run_response)
    kwargs["run_context"].session_state = state
    if exit_kind == "error":
        with pytest.raises(RuntimeError, match="billing fallback"):
            await _drain(workflow._aexecute_stream(**kwargs))
    else:
        await _drain(workflow._aexecute_stream(**kwargs))
    assert summaries == [(RUN_ID, state, {
        "session_id": SESSION_ID,
        "real_user_id": state["real_user_id"],
    })]
    assert manager.running_run_count() == 0


@pytest.mark.asyncio
async def test_first_run_unregisters_when_checkpoint_restore_mismatches(monkeypatch):
    """登记后的前置异常（checkpoint 恢复目标不匹配）：原样上抛且条目注销。

    该路径在 except 分支里会引用 ``_session_state``，故同时守住"前置异常不得把它变成
    未绑定局部变量"（N1 回归）。
    """
    from utils.workflow_checkpoint import (
        CheckpointRestoreDescriptor,
        CheckpointRestoreRuntime,
        checkpoint_restore_runtime,
    )

    manager = _manager(monkeypatch)
    workflow = _workflow(monkeypatch, manager)
    run_response = _run_response()
    _install_inner_stream(monkeypatch, [RunContentEvent(content="x", run_id=RUN_ID)])

    # 记录费用汇总调用：except 分支必须能引用到 _session_state（N1 回归的精确断言——
    # 未绑定局部变量时该调用根本不会发生）
    summaries: list[tuple[Any, Any]] = []

    async def _record_summary(
        run_id_arg: Any, session_state: Any, **kwargs: Any
    ) -> None:
        # 签名须兼容 calculate 兜底调用的 session_id / real_user_id 关键字。
        summaries.append((run_id_arg, session_state))

    monkeypatch.setattr(ow, "try_summarize_token_cost", _record_summary)

    descriptor = CheckpointRestoreDescriptor(
        workflow_id="wf-anchor",
        workflow_session_id=SESSION_ID,
        source_workflow_run_id="source-run",
        source_agent_session_id="source-agent-session",
        source_agent_run_id="source-agent-run",
        source_message_index=1,
        target_workflow_run_id="another-run",  # 与本 run 不匹配 → 触发校验失败
        target_agent_run_id="target-agent-run",
    )
    token = checkpoint_restore_runtime.set(
        CheckpointRestoreRuntime(
            descriptor=descriptor,
            semantic_state=None,  # type: ignore[arg-type]
            source_agent_run=None,  # type: ignore[arg-type]
        )
    )
    try:
        agen = workflow._aexecute_stream(**_first_run_kwargs(run_response))
        with pytest.raises(RuntimeError, match="checkpoint restore target Workflow run mismatch"):
            await _drain(agen)
    finally:
        checkpoint_restore_runtime.reset(token)

    assert summaries == [(RUN_ID, None)]
    assert manager.running_run_count() == 0


@pytest.mark.asyncio
async def test_first_run_unregisters_when_generator_closed(monkeypatch):
    """客户端断开（消费方提前关闭生成器）：``aclose`` 触发 finally 注销。"""
    manager = _manager(monkeypatch)
    workflow = _workflow(monkeypatch, manager)
    run_response = _run_response()
    release = asyncio.Event()

    async def body():
        yield RunContentEvent(content="hello", run_id=RUN_ID)
        await release.wait()

    _install_inner_stream(monkeypatch, body)

    agen = workflow._aexecute_stream(**_first_run_kwargs(run_response))
    await agen.__anext__()
    assert manager.running_run_count() == 1

    await agen.aclose()
    assert manager.running_run_count() == 0
    release.set()


# ── 事件层兜底（只匹配 workflow 级终态事件） ──


@pytest.mark.asyncio
async def test_event_fallback_unregisters_only_on_workflow_terminal_events(monkeypatch):
    """兜底锚点：仅 workflow 级终态事件注销；子 agent / team 事件不改变父 run 条目。"""
    manager = _manager(monkeypatch, stale_entry_threshold_seconds=1000.0)
    workflow = _workflow(monkeypatch, manager)
    _stub_framework_publish(monkeypatch)

    async def _register() -> None:
        await manager.register_workflow_run(
            run_id=RUN_ID, session_id=SESSION_ID, register_reason="start"
        )

    # 子 agent / team 的终态事件：不触发注销
    await _register()
    await workflow._apublish_stream_event(
        RunCompletedEvent(run_id="child-agent-run", workflow_run_id=RUN_ID), RUN_ID
    )
    await workflow._apublish_stream_event(
        TeamRunCompletedEvent(run_id="child-team-run", workflow_run_id=RUN_ID), RUN_ID
    )
    assert manager.running_run_count() == 1

    # workflow 级终态事件：幂等注销
    await workflow._apublish_stream_event(WorkflowCompletedEvent(run_id=RUN_ID), RUN_ID)
    assert manager.running_run_count() == 0
    await workflow._apublish_stream_event(WorkflowCancelledEvent(run_id=RUN_ID), RUN_ID)
    await workflow._apublish_stream_event(
        WorkflowErrorEvent(run_id=RUN_ID, error="boom"), RUN_ID
    )
    assert manager.running_run_count() == 0


@pytest.mark.asyncio
async def test_event_fallback_requires_same_run_and_no_resident_body(monkeypatch):
    """兜底注销的两个必要条件：事件属于本 run，且本实例已无该 run 的驻留执行体。"""
    manager = _manager(monkeypatch, stale_entry_threshold_seconds=1000.0)
    workflow = _workflow(monkeypatch, manager)
    _stub_framework_publish(monkeypatch)
    await manager.register_workflow_run(
        run_id=RUN_ID, session_id=SESSION_ID, register_reason="start"
    )
    await manager.register_workflow_run(
        run_id="other-run", session_id="other-session", register_reason="start"
    )

    # 事件属于其他 run（子 workflow 终态同形）：不影响本 run 条目
    await workflow._apublish_stream_event(WorkflowCompletedEvent(run_id="other-run"), RUN_ID)
    assert sorted(item["run_id"] for item in manager.registered_runs_snapshot()) == [
        "other-run",
        RUN_ID,
    ]

    # 本实例仍作为执行体驻留该 run：终态事件先于收尾落库/post-run 到达，兜底必须让位
    workflow._mark_run_resident(RUN_ID)
    await workflow._apublish_stream_event(WorkflowCompletedEvent(run_id=RUN_ID), RUN_ID)
    assert RUN_ID in [item["run_id"] for item in manager.registered_runs_snapshot()]

    # 执行体退出（标记摘除）后，兜底才生效
    workflow._clear_run_resident(RUN_ID)
    await workflow._apublish_stream_event(WorkflowCompletedEvent(run_id=RUN_ID), RUN_ID)
    assert [item["run_id"] for item in manager.registered_runs_snapshot()] == ["other-run"]


# ── 续跑锚点 ──


def _install_continue_source(
    monkeypatch: pytest.MonkeyPatch,
    events: list[Any],
    *,
    status: RunStatus,
    error: Exception | None = None,
    seen: list[Any] | None = None,
    observe: Any = None,
) -> None:
    """替换基类续跑执行体，产出事件流。

    ``seen`` / ``observe`` 用于在执行体**内部**取证：前者记录调用，后者把当前排空条目数
    追加进 ``seen``（验证"登记先于执行体启动"这类顺序断言）。
    """

    async def _fake(self, *args: Any, **kwargs: Any):
        run_response = kwargs.get("run_response")
        if seen is not None:
            seen.append("called")
            if observe is not None:
                seen.append(observe())

        async def _source():
            for event in events:
                yield event
            if error is not None:
                if run_response is not None:
                    run_response.status = RunStatus.error
                raise error
            if run_response is not None:
                run_response.status = status

        return _source()

    _install_inner_continue(monkeypatch, _fake)


@pytest.mark.asyncio
async def test_resume_stream_registers_and_unregisters(monkeypatch):
    """续跑（stream=True）：登记与"执行体被驱动"严格配对，消费结束注销。

    登记挂在执行体（``_aiter_continue_events``）内而非 ``acontinue_run`` 返回处：
    ``stream=True`` 返回的是惰性异步生成器，未被消费时不存在执行体，也就不该有条目
    （否则条目无人注销，只能等陈旧剔除）。
    """
    manager = _manager(monkeypatch)
    workflow = _workflow(monkeypatch, manager)
    run_response = _run_response(RunStatus.paused)
    events = [RunContentEvent(content="resumed", run_id=RUN_ID)]
    _install_continue_source(monkeypatch, events, status=RunStatus.completed)

    stream = await workflow.acontinue_run(
        run_response=run_response,
        run_id=RUN_ID,
        session_id=SESSION_ID,
        step_requirements=[],
        stream=True,
        stream_events=True,
    )

    # 尚未驱动执行体：无条目
    assert manager.running_run_count() == 0

    assert isinstance(await stream.__anext__(), RunContentEvent)
    snapshot = manager.registered_runs_snapshot()
    assert [item["run_id"] for item in snapshot] == [RUN_ID]
    assert snapshot[0]["register_reason"] == "resume"

    assert await _drain(stream) == []
    assert manager.running_run_count() == 0


@pytest.mark.asyncio
async def test_resume_stream_not_registered_when_never_consumed(monkeypatch):
    """续跑迭代器被丢弃且从未启动：不得留下幽灵条目（M4 回归）。"""
    manager = _manager(monkeypatch)
    workflow = _workflow(monkeypatch, manager)
    run_response = _run_response(RunStatus.paused)
    _install_continue_source(
        monkeypatch, [RunContentEvent(content="resumed", run_id=RUN_ID)], status=RunStatus.completed
    )

    stream = await workflow.acontinue_run(
        run_response=run_response,
        run_id=RUN_ID,
        session_id=SESSION_ID,
        step_requirements=[],
        stream=True,
        stream_events=True,
    )
    await stream.aclose()

    assert manager.running_run_count() == 0
    assert await manager.wait_for_no_running_runs(0.05) is True


@pytest.mark.asyncio
async def test_resume_stream_unregisters_on_error(monkeypatch):
    """续跑后台异常（``/continue?background`` 的消费端异常路径）：条目不滞留。"""
    manager = _manager(monkeypatch)
    workflow = _workflow(monkeypatch, manager)
    run_response = _run_response(RunStatus.paused)
    _install_continue_source(
        monkeypatch,
        [RunContentEvent(content="resumed", run_id=RUN_ID)],
        status=RunStatus.completed,
        error=RuntimeError("background continue failed"),
    )

    stream = await workflow.acontinue_run(
        run_response=run_response,
        run_id=RUN_ID,
        session_id=SESSION_ID,
        step_requirements=[],
        stream=True,
        stream_events=True,
    )
    with pytest.raises(RuntimeError):
        await _drain(stream)
    assert manager.running_run_count() == 0


@pytest.mark.asyncio
async def test_resume_rejects_non_stream(monkeypatch):
    """``/continue`` 非流式分支已下线：显式 stream=False 必须直接拒绝，不启动执行体。"""
    manager = _manager(monkeypatch)
    workflow = _workflow(monkeypatch, manager)
    run_response = _run_response(RunStatus.paused)
    called: list[Any] = []
    _install_continue_source(
        monkeypatch, [], status=RunStatus.completed, seen=called
    )

    with pytest.raises(ValueError, match="仅支持流式续跑"):
        await workflow.acontinue_run(
            run_response=run_response,
            run_id=RUN_ID,
            session_id=SESSION_ID,
            step_requirements=[],
            stream=False,
        )

    # 拒绝发生在委托父类之前：执行体未被启动，也没有留下排空条目
    assert called == []
    assert manager.running_run_count() == 0


@pytest.mark.asyncio
async def test_resume_leaves_no_entry_when_parent_raises(monkeypatch):
    """续跑执行体分发即异常：不留下条目的残留。"""
    manager = _manager(monkeypatch)
    workflow = _workflow(monkeypatch, manager)
    run_response = _run_response(RunStatus.paused)
    observed: list[Any] = []

    async def _explode(self, *args: Any, **kwargs: Any):
        observed.append(manager.running_run_count())
        raise RuntimeError("continue dispatch failed")

    _install_inner_continue(monkeypatch, _explode)

    with pytest.raises(RuntimeError, match="continue dispatch failed"):
        await workflow.acontinue_run(
            run_response=run_response,
            run_id=RUN_ID,
            session_id=SESSION_ID,
            step_requirements=[],
            stream=True,
            stream_events=True,
        )
    assert manager.running_run_count() == 0
    # stream=True 的登记在执行体内，分发失败时尚未登记
    assert observed == [0]


# ── 排空语义：paused 归还执行权 vs 执行体驻留（design D6） ──


@pytest.mark.asyncio
async def test_paused_run_releases_drain_while_resident_run_blocks_it(monkeypatch):
    """对照：主 Agent HITL 的 paused run 不阻塞排空；数字员工 HITL 的驻留 run 阻塞排空。"""
    manager = _manager(monkeypatch, stale_entry_threshold_seconds=1000.0)
    workflow = _workflow(monkeypatch, manager)

    # 场景 1：主 Agent HITL —— 执行体以 paused 归还执行权（状态已落库）
    paused_response = _run_response()

    async def paused_body():
        yield RunContentEvent(content="hitl", run_id=RUN_ID)
        paused_response.status = RunStatus.paused

    _install_inner_stream(monkeypatch, paused_body)
    agen = workflow._aexecute_stream(**_first_run_kwargs(paused_response))
    await _drain(agen)

    assert manager.running_run_count() == 0
    assert await manager.wait_for_no_running_runs(0.05) is True

    # 场景 2：数字员工 HITL —— 执行体仍驻留本 pod（轮询等待远程 claim）
    resident_response = _run_response()
    release = asyncio.Event()

    async def resident_body():
        yield RunContentEvent(content="remote hitl", run_id=RUN_ID)
        await release.wait()
        resident_response.status = RunStatus.completed

    _install_inner_stream(monkeypatch, resident_body)
    resident = workflow._aexecute_stream(**_first_run_kwargs(resident_response))
    await resident.__anext__()

    assert manager.running_run_count() == 1
    assert await manager.wait_for_no_running_runs(0.05) is False

    release.set()
    assert await _drain(resident) == []
    assert manager.running_run_count() == 0


@pytest.mark.asyncio
async def test_active_events_refresh_run_idle_time(monkeypatch):
    """活跃信号刷新：流经事件出口的每个事件都刷新条目 idle（用真实适配器验证接线）。"""
    monkeypatch.setattr(gs, "MIN_STALE_ENTRY_THRESHOLD_SECONDS", 0.0)
    monkeypatch.setattr(gs, "_RUN_TOUCH_INTERVAL_SECONDS", 0.0)
    manager = GracefulShutdownManager(
        stale_entry_threshold_seconds=1000.0, stale_check_interval_seconds=60.0
    )
    workflow = OrchestrationWorkflow()
    workflow._graceful_shutdown_manager = manager
    await manager.register_workflow_run(
        run_id=RUN_ID, session_id=SESSION_ID, register_reason="start"
    )
    before = manager.registered_runs_snapshot()[0]["last_active_at"]

    async def source():
        await asyncio.sleep(0.01)
        yield RunContentEvent(content="tick", run_id=RUN_ID)

    events = [
        event
        async for event in workflow._adapt_loop_workflow_events(
            source(), SESSION_ID, run_id=RUN_ID, registry_run_id=RUN_ID
        )
    ]

    assert len(events) == 1
    assert manager.registered_runs_snapshot()[0]["last_active_at"] > before


# ── draining 语义：在途续跑不拒绝，新 run 仍被闸门拒绝 ──


@pytest.mark.asyncio
async def test_draining_resume_is_counted_and_remote_task_not_rejected(monkeypatch):
    """draining 中续跑在途 run：计入排空等待，且远程任务注册不再被拒绝。"""
    manager = _manager(monkeypatch, stale_entry_threshold_seconds=1000.0)
    workflow = _workflow(monkeypatch, manager)
    run_response = _run_response(RunStatus.paused)

    manager.begin_draining()
    try:
        release = asyncio.Event()

        async def _fake(self, *args: Any, **kwargs: Any):
            async def _source():
                yield RunContentEvent(content="resumed", run_id=RUN_ID)
                await release.wait()
                run_response.status = RunStatus.completed

            return _source()

        _install_inner_continue(monkeypatch, _fake)

        stream = await workflow.acontinue_run(
            run_response=run_response,
            run_id=RUN_ID,
            session_id=SESSION_ID,
            step_requirements=[],
            stream=True,
            stream_events=True,
        )
        # 执行体驻留（首个事件已产出）后条目存在并被计入排空等待
        assert isinstance(await stream.__anext__(), RunContentEvent)
        assert manager.running_run_count() == 1
        assert await manager.wait_for_no_running_runs(0.05) is False

        # 在途 run 的延续：远程任务注册必须成功（不产生 SERVICE_DRAINING FAILED）
        metadata = build_remote_task_metadata(
            session_id=SESSION_ID,
            agent_id="worker-1",
            node_id="node-1",
            source="loop-tool",
        )
        async with manager.track_remote_task(metadata):
            assert manager.running_task_count() == 1
        assert manager.running_task_count() == 0

        release.set()
        await _drain(stream)
    finally:
        await manager.stop_draining_log()

    assert manager.running_run_count() == 0
    assert await manager.wait_for_no_running_runs(0.05) is True


@pytest.mark.asyncio
async def test_terminal_event_before_teardown_keeps_entry_until_body_exits(monkeypatch):
    """M1 回归：终态事件早于执行体收尾（终态落库 / post-run）到达时不得提前注销。

    agno 在**执行体尾部最前面**就 yield ``WorkflowCompletedEvent``，其后还有终态落库
    与 post-run hook。若事件层兜底见事件即注销，最后一个在途 run 会在收尾前被判定
    "排空完成"，进程提前退出会截断终态落库与 post-run。故兜底必须让位于驻留执行体。
    """
    manager = _manager(monkeypatch, stale_entry_threshold_seconds=1000.0)
    workflow = _workflow(monkeypatch, manager)
    run_response = _run_response()
    _stub_framework_publish(monkeypatch)
    # 终态事件处理完那一刻的条目数（执行体仍在收尾，条目必须还在）
    count_right_after_terminal_event: list[int] = []

    async def body():
        yield RunContentEvent(content="hello", run_id=RUN_ID)
        run_response.status = RunStatus.completed
        # 模拟 agno 的执行体尾部顺序：先产出终态事件（消费方随即发布），此后仍有
        # 终态落库 / post-run
        await workflow._apublish_stream_event(WorkflowCompletedEvent(run_id=RUN_ID), RUN_ID)
        count_right_after_terminal_event.append(manager.running_run_count())
        yield RunContentEvent(content="teardown", run_id=RUN_ID)
        run_response.status = RunStatus.completed

    _install_inner_stream(monkeypatch, body)

    agen = workflow._aexecute_stream(**_first_run_kwargs(run_response))
    await agen.__anext__()
    assert manager.running_run_count() == 1

    await _drain(agen)

    assert count_right_after_terminal_event == [1], "终态事件处理时执行体仍驻留，条目不得消失"
    assert manager.running_run_count() == 0
    assert await manager.wait_for_no_running_runs(0.05) is True


class _DrainingStub:
    """``_prepare_session_data`` 的协作成员替身：draining 中拒绝新请求。"""

    class _ShutdownManager:
        @staticmethod
        def is_accepting_requests() -> bool:
            return False

    _graceful_shutdown_manager = _ShutdownManager()
    _post_run_configs_by_run_id: dict = {}

    def _remember_post_run_config(self, run_id, config) -> None:
        return None

    @staticmethod
    def _get_task_context(step_input) -> TaskContext:
        return TaskContext(
            trace_id="trace_draining",
            request_id="req_draining",
            session_id=SESSION_ID,
            user_id="u1",
            inputs=[InputPart(type="text", text="执行任务")],
        )


@pytest.mark.asyncio
async def test_draining_rejects_new_run_at_admission_gate(monkeypatch):
    """draining 中新 run（含 keep-alive 漏网请求）由 workflow 首步闸门拒绝。"""
    from agno.session.workflow import WorkflowSession

    monkeypatch.setattr(ow, "sync_task_activity", lambda *args, **kwargs: None)
    step_input = SimpleNamespace(
        workflow_session=WorkflowSession(session_id=SESSION_ID, session_data={})
    )

    output = await OrchestrationWorkflow._prepare_session_data(_DrainingStub(), step_input)

    assert output.stop is True
    assert output.content["status"] == "FAILED"
    assert any(
        "SERVICE_DRAINING" in error for error in output.content["errors"]
    )
