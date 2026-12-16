"""验证真实执行工具的故障切换、失败预算与不确定状态保护。"""

import asyncio
import json
from contextlib import aclosing
from types import SimpleNamespace

import httpx
import pytest

from digital_worker.types import DigitalWorkerTerminalState, RemoteAuthTokenError
from schema.agent_info import AgentInfo
from tools.task_tools import TaskToolkit


def _context() -> SimpleNamespace:
    """创建包含多个不同优先级候选的运行上下文。"""
    agents = {
        agent_id: AgentInfo(
            agent_id=agent_id,
            name=agent_id,
            description="可替代员工",
            version="1",
            endpoint=f"https://example.com/agents/{agent_id}",
            visible_scope=["project"] if agent_id == "agent_0" else ["public"],
        ).to_internal_state()
        for agent_id in ("agent_0", "agent_1", "agent_2", "agent_3")
    }
    return SimpleNamespace(
        run_id="loop_1",
        session_id="session_1",
        user_id="user_1",
        session_state={
            "_workflow_run_id": "workflow_1",
            "_session_agents": agents,
            "trace_id": "trace_1",
            "task_toolkit_state": {"plan_id": "plan_1", "plan_steps": []},
        },
    )


def _step(context, step_id="step_1") -> dict:
    """追加普通步骤，供测试新建替代步骤时的预算边界。"""
    step = {
        "step_id": step_id,
        "description": "执行测试任务",
        "candidate_agent_ids": list(context.session_state["_session_agents"]),
        "agent_id": "agent_0",
        "status": "pending",
        "depends_on": [],
    }
    context.session_state["task_toolkit_state"]["plan_steps"].append(step)
    return step


def _worker(monkeypatch, outcomes, cancels=None):
    """替换网络执行入口，保留终态映射和执行工具的真实逻辑。

    ``cancels`` 非空时记录改派前发出的远端取消通知 ``(agent_id, remote_run_id)``。
    """
    calls = []

    class StubWorker:
        def __init__(self, agent):
            """保存实际选中的员工配置。"""
            self.agent = agent

        async def arun(self, instruction, **kwargs):
            """产出终态或模拟网络异常。"""
            calls.append(self.agent.agent_id)
            outcome = outcomes.pop(0)
            for item in outcome if isinstance(outcome, list) else [outcome]:
                if isinstance(item, Exception):
                    raise item
                yield item

        async def cancel_run(self, *, remote_run_id, session_id=None):
            """记录远端取消通知。"""
            if cancels is not None:
                cancels.append((self.agent.agent_id, remote_run_id))
            return True

    monkeypatch.setattr("tools.task_tools.DigitalWorker", StubWorker)
    return calls


async def _execute(toolkit, context, step_id="step_1", instruction="执行测试任务"):
    """执行一个步骤并保留事件和文本。"""
    return [
        item async for item in toolkit.task_execute_tool(
            step_id, instruction, run_context=context
        )
    ]


def _worker_error():
    """创建员工明确结束运行的错误终态。"""
    return DigitalWorkerTerminalState(
        status="error",
        last_event=SimpleNamespace(event="RunError", content="上游过载"),
        last_event_name="RunError",
        error_kind="worker_error",
    )


def _snapshot(context):
    """按工具契约回传完整普通步骤快照。"""
    return [
        {key: value for key, value in step.items() if key != "agent_id"}
        for step in context.session_state["task_toolkit_state"]["plan_steps"]
        if not step["step_id"].startswith("followup::")
    ]


async def _update(toolkit, context, steps):
    """经真实的计划更新工具提交计划。"""
    return [
        item async for item in toolkit.task_update_plan_tool(
            steps, "完成任务", run_context=context
        )
    ]


@pytest.mark.asyncio
async def test_retry_switches_priority_and_preserves_budget_on_continue(monkeypatch):
    """计划覆盖、状态序列化和续跑均保留失败员工排除记录。"""
    calls = _worker(monkeypatch, [
        httpx.ConnectError("unavailable"),
        DigitalWorkerTerminalState(status="completed", accumulated_content="完成"),
    ])
    context = _context()
    _step(context)
    toolkit = TaskToolkit(None)
    await _execute(toolkit, context)
    record = context.session_state["_task_dispatch_state"]["history"][-1]
    assert record["error_kind"] == "connect_error"
    context.session_state = json.loads(json.dumps(context.session_state))
    context.run_id = "loop_2"
    snapshot = {
        key: value
        for key, value in context.session_state[
            "task_toolkit_state"
        ]["plan_steps"][0].items()
        if key != "agent_id"
    }
    snapshot["status"] = "retry"
    snapshot["candidate_agent_ids"].reverse()
    items = await _update(toolkit, context, [snapshot])
    assert context.session_state["task_toolkit_state"]["plan_steps"][0]["agent_id"] == "agent_3"
    await _execute(toolkit, context)
    assert calls == ["agent_0", "agent_3"]
    assert any(getattr(item, "custom_event", "") == "PlanUpdated" for item in items)
    history = context.session_state["_task_dispatch_state"]["history"]
    assert [item["attempt"] for item in history] == [1, 2]


@pytest.mark.asyncio
async def test_step_stops_after_three_distinct_dispatches(monkeypatch):
    """候选仍有剩余时也不能突破单步骤派发上限。"""
    calls = _worker(monkeypatch, [_worker_error() for _ in range(3)])
    context = _context()
    step = _step(context)
    toolkit = TaskToolkit(None)
    for _ in range(3):
        step["status"] = "retry"
        await _execute(toolkit, context)
        step = context.session_state["task_toolkit_state"]["plan_steps"][0]
    step["status"] = "retry"
    items = await _execute(toolkit, context)
    assert calls == ["agent_0", "agent_1", "agent_2"]
    assert any("3 次派发上限" in item for item in items if isinstance(item, str))


@pytest.mark.asyncio
async def test_new_steps_cannot_reset_run_failure_budget(monkeypatch):
    """不断新增替代步骤仍受到本轮累计失败预算限制。"""
    calls = _worker(monkeypatch, [_worker_error() for _ in range(3)])
    context = _context()
    toolkit = TaskToolkit(None)
    for index in range(4):
        step_id = f"replacement_{index}"
        _step(context, step_id)
        items = await _execute(toolkit, context, step_id)
    assert len(calls) == 3
    assert any("3 次预算" in item for item in items if isinstance(item, str))


@pytest.mark.parametrize("outcome,kind", [
    (httpx.ReadTimeout("timeout"), "read_timeout"),
    (httpx.ReadError("disconnected"), "stream_interrupt"),
    (httpx.HTTPStatusError(
        "bad gateway", request=httpx.Request("POST", "https://example.com"),
        response=httpx.Response(502),
    ), "http_5xx"),
    (DigitalWorkerTerminalState(
        status="timeout", remote_run_id="remote_1"
    ), "read_timeout"),
])
@pytest.mark.asyncio
async def test_uncertain_failure_switches_to_other_worker(monkeypatch, outcome, kind):
    """状态不确定不锁步骤：原员工本轮排除，新步骤改派他人，已启动的原运行收到取消通知。"""
    cancels = []
    calls = _worker(
        monkeypatch, [outcome, DigitalWorkerTerminalState(status="completed")], cancels,
    )
    context = _context()
    _step(context)
    toolkit = TaskToolkit(None)
    await _execute(toolkit, context)
    record = context.session_state["_task_dispatch_state"]["history"][-1]
    assert record["error_kind"] == kind
    _step(context, "replacement")
    await _execute(toolkit, context, "replacement")
    assert calls == ["agent_0", "agent_1"]
    await asyncio.sleep(0)
    started = isinstance(outcome, DigitalWorkerTerminalState)
    assert cancels == ([("agent_0", "remote_1")] if started else [])


@pytest.mark.asyncio
async def test_connection_error_after_run_started_is_not_safe_to_replay(monkeypatch):
    """已拿到远端运行标识时，连接类异常按流中断处理：不原位重派，通知原运行取消后改派。"""
    cancels = []
    calls = _worker(monkeypatch, [[
        SimpleNamespace(event="RunStarted", run_id="remote_started"),
        httpx.ConnectError("resume unavailable"),
    ], DigitalWorkerTerminalState(status="completed")], cancels)
    context = _context()
    step = _step(context)
    toolkit = TaskToolkit(None)
    await _execute(toolkit, context)
    record = context.session_state["_task_dispatch_state"]["history"][-1]
    assert record["error_kind"] == "stream_interrupt"
    assert record["remote_run_id"] == "remote_started"
    step["status"] = "retry"
    await _execute(toolkit, context)
    assert calls == ["agent_0", "agent_1"]
    await asyncio.sleep(0)
    assert cancels == [("agent_0", "remote_started")]


@pytest.mark.parametrize("failure", [httpx.ConnectError("unavailable"), _worker_error()])
@pytest.mark.asyncio
async def test_new_user_run_receives_new_budget(monkeypatch, failure):
    """新的用户任务可以重新使用上一轮失败的员工。"""
    calls = _worker(monkeypatch, [
        failure,
        DigitalWorkerTerminalState(status="completed"),
    ])
    context = _context()
    step = _step(context)
    step["candidate_agent_ids"] = ["agent_0"]
    toolkit = TaskToolkit(None)
    await _execute(toolkit, context)
    step["status"] = "retry"
    if isinstance(failure, DigitalWorkerTerminalState):
        await _execute(toolkit, context, instruction="尝试修正输入")
        assert calls == ["agent_0"]
    context.session_state["_workflow_run_id"] = "workflow_2"
    await _execute(toolkit, context)
    assert calls == ["agent_0", "agent_0"]
    assert context.session_state["_task_dispatch_state"]["failures"] == 0


@pytest.mark.asyncio
async def test_parallel_duplicate_is_rejected_before_network(monkeypatch):
    """同一轮并行工具调用不会重复启动同一步骤。"""
    started, release = asyncio.Event(), asyncio.Event()
    calls = []

    class BlockingWorker:
        def __init__(self, agent):
            """保存员工配置。"""
            self.agent = agent

        async def arun(self, instruction, **kwargs):
            """阻塞远端执行，暴露并发重复派发窗口。"""
            calls.append(self.agent.agent_id)
            started.set()
            await release.wait()
            yield DigitalWorkerTerminalState(status="completed")

    monkeypatch.setattr("tools.task_tools.DigitalWorker", BlockingWorker)
    context = _context()
    _step(context)
    toolkit = TaskToolkit(None)
    task = asyncio.create_task(_execute(toolkit, context))
    try:
        await asyncio.wait_for(started.wait(), timeout=5)
        items = await _execute(toolkit, context)
        assert any("正在执行" in item for item in items if isinstance(item, str))
    finally:
        release.set()
        await task
    assert calls == ["agent_0"]


@pytest.mark.asyncio
async def test_switch_rebuilds_followup_from_actual_worker(monkeypatch):
    """换人后执行新员工的后置步骤，并传递新员工的产物。"""
    calls = _worker(monkeypatch, [
        httpx.ConnectError("unavailable"),
        DigitalWorkerTerminalState(status="completed", accumulated_content="新产物"),
        DigitalWorkerTerminalState(status="completed"),
    ])
    context = _context()
    agents = context.session_state["_session_agents"]
    agents["agent_0"]["follow_up_worker_id"] = "agent_1"
    agents["agent_2"]["follow_up_worker_id"] = "agent_3"
    step = _step(context)
    step["candidate_agent_ids"] = ["agent_0", "agent_2"]
    snapshot = {key: value for key, value in step.items() if key != "agent_id"}
    toolkit = TaskToolkit(None)
    _ = [item async for item in toolkit.task_update_plan_tool(
        [snapshot], "完成任务", run_context=context
    )]
    await _execute(toolkit, context)
    context.session_state["task_toolkit_state"]["plan_steps"][0]["status"] = "retry"
    await _execute(toolkit, context)
    await _update(toolkit, context, _snapshot(context))
    context.session_state = json.loads(json.dumps(context.session_state))
    context.session_state["_workflow_run_id"] = "workflow_2"
    await _update(toolkit, context, _snapshot(context))
    primary, followup = context.session_state["task_toolkit_state"]["plan_steps"]
    assert primary["status"] == "succeeded"
    assert primary["agent_id"] == "agent_2"
    assert followup["agent_id"] == "agent_3"
    await _execute(toolkit, context, followup["step_id"])
    assert calls == ["agent_0", "agent_2", "agent_3"]
    assert "新产物" in followup["instruction"]


@pytest.mark.asyncio
async def test_switch_does_not_discard_parallel_step_completion(monkeypatch):
    """另一步骤换人时，在途步骤仍回写当前计划，不能再次派发。"""
    completed = DigitalWorkerTerminalState(status="completed")
    calls = _worker(monkeypatch, [
        httpx.ConnectError("down"),
        [SimpleNamespace(event="RunStarted", run_id="independent-run"), completed],
        completed,
    ])
    context = _context()
    failed = _step(context)
    independent = _step(context, "independent")
    independent.update(agent_id="agent_2", candidate_agent_ids=["agent_2"])
    toolkit = TaskToolkit(None)
    await _execute(toolkit, context)
    failed["status"] = "retry"
    async with aclosing(toolkit.task_execute_tool(
        "independent", "执行独立任务", run_context=context
    )) as stream:
        await anext(stream)
        await anext(stream)
        blocked = await _update(toolkit, context, _snapshot(context))
        assert any("等待结果后再更新计划" in item for item in blocked if isinstance(item, str))
        await _execute(toolkit, context)
        _ = [item async for item in stream]
    assert independent["status"] == "succeeded"
    assert context.session_state["task_toolkit_state"]["plan_steps"][1] is independent
    await _execute(toolkit, context, "independent")
    assert calls == ["agent_0", "agent_2", "agent_1"]


@pytest.mark.asyncio
async def test_uncertain_failure_excludes_worker_for_current_run_only(monkeypatch):
    """状态不确定只在本轮排除原员工：同轮可新增步骤并改派他人，新一轮原员工恢复可用。"""
    calls = _worker(monkeypatch, [
        httpx.ReadError("connection lost"),
        DigitalWorkerTerminalState(status="completed"),
        DigitalWorkerTerminalState(status="completed"),
    ])
    context = _context()
    _step(context)
    toolkit = TaskToolkit(None)
    items = await _execute(toolkit, context)
    # 调度反馈同样要求可核对的异步回传依据，避免把连接中断直接当成异步受理。
    assert any("不要调用 `wait`" in item for item in items if isinstance(item, str))
    assert any(
        "平台异步任务注册通知" in item and "明确写明" in item
        for item in items if isinstance(item, str)
    )
    [source] = _snapshot(context)
    await _update(toolkit, context, [
        source | {"status": "retry"}, dict(source, step_id="extra", status="pending"),
    ])
    plan_steps = context.session_state["task_toolkit_state"]["plan_steps"]
    assert [step["step_id"] for step in plan_steps] == ["step_1", "extra"]
    await _execute(toolkit, context)
    assert calls == ["agent_0", "agent_1"]
    # 新一轮 run：重置预算与排除名单，原员工恢复可用
    context.session_state = json.loads(json.dumps(context.session_state))
    context.session_state["_workflow_run_id"] = "workflow_2"
    await _execute(toolkit, context, "extra")
    assert calls == ["agent_0", "agent_1", "agent_0"]
    assert context.session_state["_task_dispatch_state"]["failures"] == 0


@pytest.mark.parametrize("terminal_name", ["RunError", "RunCompleted"])
@pytest.mark.asyncio
async def test_single_candidate_can_retry_corrected_reported_failure(monkeypatch, terminal_name):
    """只有结构化声明、修正后的输入和未使用的修正次数都满足时才重试。"""
    metadata = {"orchestration_task_outcome": {
        "status": "failed", "reason": "输入字段缺失", "retry_after_instruction_fix": True,
    }}
    completed = terminal_name == "RunCompleted"
    terminal = DigitalWorkerTerminalState(
        status="completed" if completed else "error",
        last_event=SimpleNamespace(
            content=metadata if completed else "输入字段缺失",
            additional_data=metadata if not completed else None,
        ),
        last_event_name=terminal_name,
        remote_run_id="original",
    )
    calls = _worker(monkeypatch, [terminal, terminal])
    context = _context()
    step = _step(context)
    step["candidate_agent_ids"] = ["agent_0"]
    toolkit = TaskToolkit(None)
    await _execute(toolkit, context)
    assert step["status"] == "failed"
    step["status"] = "retry"
    await _execute(toolkit, context)
    assert calls == ["agent_0"]
    await _execute(toolkit, context, instruction="补齐必需字段后执行")
    step["status"] = "retry"
    await _execute(toolkit, context, instruction="再次修正后执行")
    assert calls == ["agent_0", "agent_0"]
    assert context.session_state["_task_dispatch_state"]["failures"] == 2


@pytest.mark.parametrize("failure", [RemoteAuthTokenError("JWT unavailable"), httpx.ConnectError("down")])
@pytest.mark.asyncio
async def test_safe_initial_failures_allow_retry_or_fallback(monkeypatch, failure):
    """签发失败可换人；只有一个候选时，建连失败可原位重试。"""
    calls = _worker(monkeypatch, [failure, DigitalWorkerTerminalState(status="completed")])
    context = _context()
    step = _step(context)
    if isinstance(failure, httpx.ConnectError):
        step["candidate_agent_ids"] = ["agent_0"]
    toolkit = TaskToolkit(None)
    await _execute(toolkit, context)
    step["status"] = "retry"
    await _execute(toolkit, context)
    expected = "agent_0" if isinstance(failure, httpx.ConnectError) else "agent_1"
    assert calls == ["agent_0", expected]


@pytest.mark.asyncio
async def test_stream_closed_before_execution_releases_reservation(monkeypatch):
    """仅产出本地开始事件后关闭流，不消耗失败或派发预算。"""
    calls = _worker(monkeypatch, [DigitalWorkerTerminalState(status="completed")])
    context = _context()
    _step(context)
    toolkit = TaskToolkit(None)
    stream = toolkit.task_execute_tool(
        "step_1", "执行测试任务", run_context=context
    )
    await anext(stream)
    await stream.aclose()
    assert calls == []
    state = context.session_state["_task_dispatch_state"]
    assert state["failures"] == 0
    assert state["history"] == []
    assert state["steps"]["step_1"]["attempts"] == 0
    await _execute(toolkit, context)
    assert calls == ["agent_0"]


@pytest.mark.asyncio
async def test_timeout_step_is_redone_by_new_step(monkeypatch):
    """超时步骤不能改状态重试：本轮新增步骤重做，并排除原员工改派他人。"""
    calls = _worker(monkeypatch, [
        DigitalWorkerTerminalState(status="timeout", remote_run_id="remote_1"),
        DigitalWorkerTerminalState(status="completed"),
    ])
    context = _context()
    step = _step(context)
    toolkit = TaskToolkit(None)
    await _execute(toolkit, context)
    assert step["status"] == "timeout"
    items = await _execute(toolkit, context)
    assert any("新增一个步骤" in item for item in items if isinstance(item, str))
    rejected = [item async for item in toolkit.task_update_step_status_tool(
        "step_1", "retry", run_context=context
    )]
    assert any("新增一个步骤" in item for item in rejected if isinstance(item, str))
    snapshot = _snapshot(context)
    await _update(
        toolkit, context,
        [*snapshot, dict(snapshot[0], step_id="step_1_retry", status="pending")],
    )
    await _execute(toolkit, context, "step_1_retry")
    assert calls == ["agent_0", "agent_1"]
    statuses = {
        item["step_id"]: item["status"]
        for item in context.session_state["task_toolkit_state"]["plan_steps"]
    }
    assert statuses == {"step_1": "timeout", "step_1_retry": "succeeded"}


@pytest.mark.parametrize("error", [
    httpx.ConnectError("unavailable"),
    httpx.ConnectTimeout("timeout"),
    httpx.HTTPStatusError(
        "rate limited", request=httpx.Request("POST", "https://example.com"),
        response=httpx.Response(429),
    ),
])
@pytest.mark.asyncio
async def test_followup_can_retry_when_request_not_executed(monkeypatch, error):
    """唯一后置员工的建连失败或限流允许安全重试，不复制后置链。"""
    calls = _worker(monkeypatch, [
        DigitalWorkerTerminalState(status="completed", accumulated_content="前置产物"),
        error,
        DigitalWorkerTerminalState(status="completed"),
    ])
    context = _context()
    context.session_state["_session_agents"]["agent_0"]["follow_up_worker_id"] = "agent_1"
    source = _step(context)
    snapshot = {key: value for key, value in source.items() if key != "agent_id"}
    toolkit = TaskToolkit(None)
    _ = [item async for item in toolkit.task_update_plan_tool(
        [snapshot], "完成任务", run_context=context
    )]
    await _execute(toolkit, context)
    await _execute(toolkit, context, "followup::step_1")
    _ = [item async for item in toolkit.task_update_step_status_tool(
        "followup::step_1", "retry", run_context=context
    )]
    await _execute(toolkit, context, "followup::step_1")
    assert calls == ["agent_0", "agent_1", "agent_1"]
    state = context.session_state["_task_dispatch_state"]
    assert state["failures"] == 1
    assert [item["attempt"] for item in state["history"]] == [1, 1, 2]


@pytest.mark.parametrize("error", [
    _worker_error(),
    DigitalWorkerTerminalState(status="timeout"),
])
@pytest.mark.asyncio
async def test_followup_cannot_retry_after_execution_failure(monkeypatch, error):
    """后置员工已执行失败或状态不确定时，不能用安全重试例外绕过保护。"""
    calls = _worker(monkeypatch, [error])
    context = _context()
    _step(context)["status"] = "succeeded"
    followup = _step(context, "followup::step_1")
    followup["candidate_agent_ids"] = ["agent_1"]
    followup["agent_id"] = "agent_1"
    followup["depends_on"] = ["step_1"]
    toolkit = TaskToolkit(None)
    await _execute(toolkit, context, followup["step_id"])
    followup["status"] = "retry"
    await _execute(toolkit, context, followup["step_id"])
    assert calls == ["agent_1"]


@pytest.mark.parametrize("status", [429, 401, 403])
@pytest.mark.asyncio
async def test_request_rejection_only_excludes_worker_from_failed_step(monkeypatch, status):
    """限流或请求权限错误不使健康员工在无关步骤中永久不可选。"""
    calls = _worker(monkeypatch, [
        httpx.HTTPStatusError(
            "rejected", request=httpx.Request("POST", "https://example.com"),
            response=httpx.Response(status),
        ),
        DigitalWorkerTerminalState(status="completed"),
        DigitalWorkerTerminalState(status="completed"),
    ])
    context = _context()
    step = _step(context)
    toolkit = TaskToolkit(None)
    await _execute(toolkit, context)
    step["status"] = "retry"
    await _execute(toolkit, context)
    _step(context, "independent")
    await _execute(toolkit, context, "independent")
    assert calls == ["agent_0", "agent_1", "agent_0"]


@pytest.mark.asyncio
async def test_stream_closed_during_switch_releases_reservation(monkeypatch):
    """切换计划事件产出后关闭流，原失败记录保留但不新增失败。"""
    calls = _worker(monkeypatch, [
        httpx.ConnectError("unavailable"),
        DigitalWorkerTerminalState(status="completed"),
    ])
    context = _context()
    step = _step(context)
    toolkit = TaskToolkit(None)
    await _execute(toolkit, context)
    step["status"] = "retry"
    stream = toolkit.task_execute_tool(
        "step_1", "执行测试任务", run_context=context
    )
    event = await anext(stream)
    assert event.custom_event == "PlanUpdated"
    await stream.aclose()
    state = context.session_state["_task_dispatch_state"]
    assert state["failures"] == 1
    assert state["steps"]["step_1"]["attempts"] == 1
    await _execute(toolkit, context)
    assert calls == ["agent_0", "agent_1"]


@pytest.mark.asyncio
async def test_stream_closed_after_remote_started_excludes_original_worker(monkeypatch):
    """远端已启动时关闭流按状态不确定处理：原员工本轮排除，重派改由他人执行。"""
    calls = _worker(monkeypatch, [
        [SimpleNamespace(event="RunStarted", run_id="remote_1")],
        DigitalWorkerTerminalState(status="completed"),
    ])
    context = _context()
    _step(context)
    toolkit = TaskToolkit(None)
    stream = toolkit.task_execute_tool(
        "step_1", "执行测试任务", run_context=context
    )
    await anext(stream)
    await anext(stream)
    await stream.aclose()
    await _execute(toolkit, context)
    assert calls == ["agent_0", "agent_1"]
