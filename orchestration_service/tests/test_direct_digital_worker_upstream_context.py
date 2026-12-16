# coding=utf-8
"""直连数字员工跨轮历史的**带外投递**（``upstream_context``）单元测试。

背景：声明了 ``input_schema`` 的数字员工会对收到的输入做 ``validate_input``
（字符串必须先能 ``json.loads``），把上一轮终稿按 ``[历史上下文]`` 拼进 input 会让
原本合法的 JSON 载荷在模型看到输入之前就报错。带外通道把同一份历史放进
``session_state["upstream_context"]``，input 原样透传，由数字员工自己决定是否使用。

覆盖验收点：
1. 消费方声明契约：input 不含 ``[历史上下文]`` 前缀且等于用户输入，上一轮终稿出现在
   下发的 ``session_state["upstream_context"]["content"]`` 里；
2. 消费方未声明契约：in-band 拼接逐字不变（含"不重复投递"）；
3. 无交接的三种情形（同一员工 / 上一轮非直连 / 上一轮终稿为空）：input 原样、载荷为空；
4. 同一会话内其它员工（非直连轮次）收到空载荷，看不到生产方正文；
5. 出站载荷只有契约字段，本地私有键仍按 ``remote_session_state`` 的既有过滤/黑名单剔除；
6. 续跑路径：continue 不下发 ``session_state``（沿用首跑投递的那份），HITL 接跑后置员工
   与首轮 follow-up 串跑都整份覆盖为前置员工终稿。
"""

from __future__ import annotations
import digital_worker.request_context as dw_request_context

import os

# 沙箱连接配置在导入期解析环境变量（与既有两个直连测试文件同款前置）。
os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")

import asyncio
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from agno.run.agent import RunEvent
from agno.run.base import RunStatus

import agents.digital_worker_proxy_agent as proxy_mod
from agents.digital_worker_proxy_agent import DigitalWorkerProxyAgent
from digital_worker.context_injection import (
    UPSTREAM_CONTEXT_SESSION_KEY,
    build_context_injection,
    build_upstream_context,
    resolve_consumer_input_schema,
)
from digital_worker.direct import DIRECT_PLAN_STEP_ID, LOOP_DIRECT_INSTRUCTION_KEY
from digital_worker.followup import followup_step_id
from digital_worker.hitl.continuation import stream_remote_continue
from digital_worker.types import DigitalWorkerPauseSignal
from schema.agent_info import AgentInfo, AgentProto
from schema.task import InputPart, TaskContext
from workflow.orchestration_workflow import (
    DigitalWorkerRoute,
    OrchestrationWorkflow,
    SessionAgents,
)

_SCHEMA = {"type": "object", "properties": {"q": {"type": "string"}}}
_USER_TEXT = '{"q": "本轮任务"}'


def _agent(agent_id: str, *, input_schema: dict[str, Any] | None = None, follow_up: str | None = None) -> AgentInfo:
    """构造最小可用的数字员工记录。"""
    return AgentInfo(
        agent_id=agent_id,
        name=agent_id,
        description=f"{agent_id} 描述",
        version="1.0",
        proto=AgentProto.AGNO,
        endpoint=f"https://example.com/api/agents/{agent_id}",
        visible_scope=["public"],
        input_schema=input_schema,
        follow_up_worker_id=follow_up,
    )


def _step_input_with_previous_direct_run(
    *,
    agent_id: str = "worker-a",
    output: str = "上一员工的执行结果",
    direct: bool = True,
) -> SimpleNamespace:
    """构造包含上一轮直连结果的最小 StepInput 替身。"""
    previous_run = SimpleNamespace(
        status=RunStatus.completed,
        step_results=[
            SimpleNamespace(
                step_name="resolve_digital_workers",
                content={
                    "is_direct_routing": direct,
                    "agent_id": agent_id,
                    "digital_workers": [],
                },
            ),
            SimpleNamespace(step_name="loop_execute", content=output),
        ],
    )
    return SimpleNamespace(workflow_session=SimpleNamespace(runs=[previous_run]))


def _decide(
    step_input: SimpleNamespace,
    *,
    consumer_agent: str,
    user_text: str,
    schema: dict[str, Any] | None = None,
    state: dict[str, Any] | None = None,
) -> tuple[str, str | None]:
    """调用投递判定（可选把载荷写进 ``state``）。"""
    return OrchestrationWorkflow._build_direct_instruction(
        step_input,
        consumer_agent=consumer_agent,
        user_text=user_text,
        consumer_input_schema=schema,
        child_session_state=state,
    )


# ── 验收 1/2：投递形式按消费方契约分叉 ──


def test_schema_consumer_gets_user_text_and_out_of_band_history() -> None:
    """消费方声明契约：input 原样、历史走带外载荷。"""
    step_input = _step_input_with_previous_direct_run(output="A 的终稿")
    state: dict[str, Any] = {UPSTREAM_CONTEXT_SESSION_KEY: build_upstream_context()}

    instruction, producer = _decide(
        step_input, consumer_agent="worker-b", user_text=_USER_TEXT, schema=_SCHEMA, state=state
    )

    assert producer == "worker-a"
    assert instruction == _USER_TEXT  # input 与用户输入逐字相同
    assert "[历史上下文]" not in instruction
    assert state[UPSTREAM_CONTEXT_SESSION_KEY] == {"content": "A 的终稿"}


def test_no_schema_consumer_keeps_in_band_injection_byte_for_byte() -> None:
    """消费方未声明契约：in-band 拼接逐字不变，且不重复走带外。"""
    step_input = _step_input_with_previous_direct_run(output="A 的终稿")
    state: dict[str, Any] = {UPSTREAM_CONTEXT_SESSION_KEY: build_upstream_context()}

    instruction, producer = _decide(
        step_input, consumer_agent="worker-b", user_text="本轮任务", state=state
    )

    assert producer == "worker-a"
    assert instruction == build_context_injection("A 的终稿", "本轮任务")
    assert instruction == "[历史上下文]\nA 的终稿\n\n[当前任务]\n本轮任务"
    # 同一份历史只走一条通道：未声明契约时带外载荷保持空
    assert state[UPSTREAM_CONTEXT_SESSION_KEY] == {"content": ""}


@pytest.mark.parametrize(
    ("label", "step_input"),
    [
        ("同一员工", _step_input_with_previous_direct_run(agent_id="worker-b", output="A 的终稿")),
        ("上一轮非直连", _step_input_with_previous_direct_run(output="A 的终稿", direct=False)),
        ("上一轮终稿为空", _step_input_with_previous_direct_run(output="")),
    ],
)
def test_no_handoff_keeps_user_text_and_empty_payload(label: str, step_input: SimpleNamespace) -> None:
    """无交接的三种情形：input 原样、载荷为空（契约员工不再丢载荷）。"""
    state: dict[str, Any] = {UPSTREAM_CONTEXT_SESSION_KEY: build_upstream_context()}

    instruction, producer = _decide(
        step_input, consumer_agent="worker-b", user_text=_USER_TEXT, schema=_SCHEMA, state=state
    )

    assert producer is None, label
    assert instruction == _USER_TEXT, label
    assert state[UPSTREAM_CONTEXT_SESSION_KEY] == {"content": ""}, label


def test_decision_without_state_is_pure() -> None:
    """不给会话状态字典时只做判定、不写任何状态（纯判定调用方口径）。"""
    step_input = _step_input_with_previous_direct_run(output="A 的终稿")
    instruction, producer = _decide(
        step_input, consumer_agent="worker-b", user_text=_USER_TEXT, schema=_SCHEMA
    )
    assert producer == "worker-a"
    assert instruction == _USER_TEXT


# ── 契约读取的 fail-open ──


def test_resolve_consumer_input_schema_fail_open() -> None:
    """拿不到契约信息时按"未声明契约"处理，绝不外抛。"""
    assert resolve_consumer_input_schema(_agent("a", input_schema=_SCHEMA)) == _SCHEMA
    assert resolve_consumer_input_schema(_agent("a")) is None
    assert resolve_consumer_input_schema(None) is None
    # 取值形态漂移（空字典 / 非字典）按未声明处理
    assert resolve_consumer_input_schema(SimpleNamespace(input_schema={})) is None
    assert resolve_consumer_input_schema(SimpleNamespace(input_schema=["x"])) is None

    class _Boom:
        @property
        def input_schema(self) -> Any:
            raise RuntimeError("boom")

    assert resolve_consumer_input_schema(_Boom()) is None


# ── 验收 3/4：prepare 步骤的整份覆盖与"其它员工收到空载荷" ──


def _new_workflow() -> OrchestrationWorkflow:
    """不跑 __init__ 的 workflow 实例（只用不依赖构造期状态的方法）。"""
    workflow = object.__new__(OrchestrationWorkflow)
    workflow._loop_orchestration_agent = None
    workflow._post_run_configs_by_run_id = {}
    return workflow


def _prepare_step_input(
    *,
    route: DigitalWorkerRoute,
    agents: dict[str, AgentInfo] | None = None,
    user_text: str = _USER_TEXT,
    previous_runs: list[Any] | None = None,
) -> SimpleNamespace:
    """构造 ``_prepare_loop_agent_input`` 所需的最小 StepInput 替身。"""
    step_input = SimpleNamespace(
        workflow_session=SimpleNamespace(
            session_data={"extra_data": {}, "session_state": {}},
            runs=previous_runs or [],
        )
    )

    def _get_step_output(step_name: str) -> Any:
        if step_name == "resolve_digital_workers":
            return SimpleNamespace(content=route)
        if step_name == "prepare_session_agents":
            return SimpleNamespace(content=SessionAgents(agents=agents or {}))
        return None

    step_input.get_step_output = _get_step_output
    step_input.input = TaskContext(
        trace_id="t",
        request_id="r",
        session_id="s-1",
        user_id="proj_u@x.com",
        inputs=[InputPart(type="text", text=user_text)],
    )
    return step_input


def test_prepare_loop_agent_input_delivers_history_out_of_band_for_schema_consumer() -> None:
    """直连轮 + 跨员工交接 + 契约消费方：instruction 原样、载荷带上一轮终稿。"""
    workflow = _new_workflow()
    route = DigitalWorkerRoute(is_direct_routing=True, agent_id="worker-b")
    step_input = _prepare_step_input(
        route=route,
        agents={"worker-b": _agent("worker-b", input_schema=_SCHEMA)},
        previous_runs=_step_input_with_previous_direct_run(output="A 的终稿").workflow_session.runs,
    )
    run_context = SimpleNamespace(run_id="run-2", session_state={})

    asyncio.run(workflow._prepare_loop_agent_input(step_input, run_context))

    state = run_context.session_state
    assert state[LOOP_DIRECT_INSTRUCTION_KEY] == _USER_TEXT
    assert state[UPSTREAM_CONTEXT_SESSION_KEY] == {"content": "A 的终稿"}


def test_prepare_loop_agent_input_keeps_in_band_for_worker_without_schema() -> None:
    """直连轮 + 跨员工交接 + 无契约消费方：instruction 仍是既有拼接。"""
    workflow = _new_workflow()
    route = DigitalWorkerRoute(is_direct_routing=True, agent_id="worker-b")
    step_input = _prepare_step_input(
        route=route,
        agents={"worker-b": _agent("worker-b")},
        user_text="本轮任务",
        previous_runs=_step_input_with_previous_direct_run(output="A 的终稿").workflow_session.runs,
    )
    run_context = SimpleNamespace(run_id="run-2", session_state={})

    asyncio.run(workflow._prepare_loop_agent_input(step_input, run_context))

    state = run_context.session_state
    assert state[LOOP_DIRECT_INSTRUCTION_KEY] == "[历史上下文]\nA 的终稿\n\n[当前任务]\n本轮任务"
    assert state[UPSTREAM_CONTEXT_SESSION_KEY] == {"content": ""}


def test_other_worker_in_session_receives_empty_payload() -> None:
    """同一会话内其它员工（非直连轮次）收到空载荷：上一轮正文不残留、不下发。"""
    workflow = _new_workflow()
    route = DigitalWorkerRoute(is_direct_routing=False)
    step_input = _prepare_step_input(route=route)
    run_context = SimpleNamespace(
        run_id="run-3",
        # 会话状态里残留着上一轮写下的生产方正文（跨轮持久化的真实形态）
        session_state={UPSTREAM_CONTEXT_SESSION_KEY: {"content": "上一轮生产方正文"}},
    )

    asyncio.run(workflow._prepare_loop_agent_input(step_input, run_context))

    state = run_context.session_state
    assert state[UPSTREAM_CONTEXT_SESSION_KEY] == {"content": ""}
    outbound = dw_request_context.remote_session_state(state, workflow_run_id="run-3", step_id="loop_execute")
    assert outbound[UPSTREAM_CONTEXT_SESSION_KEY] == {"content": ""}
    assert "上一轮生产方正文" not in str(outbound[UPSTREAM_CONTEXT_SESSION_KEY])


# ── 验收 5：出站载荷只有契约字段，本地私有键不外发 ──


def test_outbound_payload_carries_only_contract_field() -> None:
    """出站只有契约字段 ``content``；本地采集键仍按既有过滤/黑名单剔除。"""
    state: dict[str, Any] = {
        UPSTREAM_CONTEXT_SESSION_KEY: {"content": "A 的终稿"},
        "_l3_evaluate": {"secret": True},
        "_l3_context_handoffs": [{"producer_agent": "a", "consumer_agent": "b", "run_id": "r"}],
        "_session_agents": {"worker-a": {"agent_id": "worker-a"}},
    }

    outbound = dw_request_context.remote_session_state(state, workflow_run_id="run-1", step_id="direct")

    assert outbound[UPSTREAM_CONTEXT_SESSION_KEY] == {"content": "A 的终稿"}
    assert set(outbound[UPSTREAM_CONTEXT_SESSION_KEY]) == {"content"}
    for local_only in ("_l3_evaluate", "_l3_context_handoffs", "_session_agents"):
        assert local_only not in outbound


# ── 验收 6：续跑路径 ──


def _ev(name: str, run_id: str, **kw: Any) -> MagicMock:
    """构造最小可用远程事件（仿 agno SSE 事件）。"""
    ev = MagicMock()
    ev.event = name
    ev.run_id = run_id
    ev.content = kw.pop("content", "")
    ev.is_paused = False
    ev.metrics = None
    return ev


@pytest.mark.asyncio
async def test_continue_does_not_resend_session_state() -> None:
    """continue 不下发 ``session_state``：沿用首跑投递的那份载荷，不重复投递。"""
    captured: dict[str, Any] = {}

    async def _fake_acontinue_run(**kwargs: Any) -> Any:
        captured.update(kwargs)
        yield _ev(RunEvent.run_completed.value, "r1", content="完成")

    runnable = MagicMock()
    runnable.acontinue_run = _fake_acontinue_run
    signal = DigitalWorkerPauseSignal(
        remote_run_id="r1",
        pause_event=_ev(RunEvent.run_paused.value, "r1"),
        accumulated_content="部分",
        runnable=runnable,
    )

    async for _ in stream_remote_continue(
        step_id=DIRECT_PLAN_STEP_ID,
        is_workflow_cancelled=AsyncMock(return_value=False),
        agent_info=_agent("worker-a"),
        paused_signal=signal,
        updated_tool=MagicMock(),
        continue_session_id="sess",
        user_id="u",
        session_state={UPSTREAM_CONTEXT_SESSION_KEY: {"content": "A 的终稿"}},
    ):
        pass

    assert "session_state" not in captured


# ── 验收 6：follow-up 物化点的带外覆盖（首轮串跑 + HITL 接跑）──


class _FakeStore:
    def __init__(self, agents: dict[str, AgentInfo]) -> None:
        self._agents = agents

    async def get(self, agent_id: str) -> AgentInfo | None:
        return self._agents.get(agent_id)


def _proxy(store: dict[str, AgentInfo]) -> DigitalWorkerProxyAgent:
    proxy = DigitalWorkerProxyAgent.__new__(DigitalWorkerProxyAgent)
    proxy.id = "digital_worker_proxy_agent"
    proxy.name = "Digital Worker"
    proxy._agent_store = _FakeStore(store)
    proxy._graceful_shutdown_manager = None
    proxy._activity_trackers_by_session = {}
    proxy._loop_agent = SimpleNamespace(id="loop", name="loop")
    return proxy


def _task_context(session_id: str = "sess_1") -> TaskContext:
    return TaskContext(
        trace_id="trace_1",
        request_id="req_1",
        session_id=session_id,
        user_id="proj_u@x.com",
        inputs=[InputPart(type="text", text="执行任务")],
    )


def _run_output(agent_id: str, content: str) -> Any:
    from agno.run.agent import RunOutput

    return RunOutput(
        run_id=f"{agent_id}:run",
        agent_id=agent_id,
        agent_name=agent_id,
        session_id="sess_1",
        content=content,
        status=RunStatus.completed,
    )


def _stub_stream(
    proxy: DigitalWorkerProxyAgent,
    outputs: dict[str, Any],
    calls: list[dict[str, Any]],
) -> None:
    """替换 ``_stream_remote_direct``：记录每次调用的输入与**调用时刻**的带外载荷。"""

    async def _fake(*, agent_info, instruction, step_id, task_context, session_state, hitl_context=None, **kwargs):
        calls.append(
            {
                "agent_id": agent_info.agent_id,
                "instruction": instruction,
                "step_id": step_id,
                "payload": session_state.get(UPSTREAM_CONTEXT_SESSION_KEY),
            }
        )
        yield outputs[agent_info.agent_id]

    proxy._stream_remote_direct = _fake  # type: ignore[method-assign]


def test_first_run_followup_overwrites_payload_with_predecessor_output() -> None:
    """首轮 A→B 串跑：B 的载荷整份覆盖为 A 的终稿（不是上游留给 A 的那份）。"""
    a = _agent("a", follow_up="b")
    b = _agent("b")
    proxy = _proxy({"a": a, "b": b})
    calls: list[dict[str, Any]] = []
    _stub_stream(proxy, {"a": _run_output("a", "A 的终稿"), "b": _run_output("b", "B 的终稿")}, calls)
    state: dict[str, Any] = {
        "real_user_id": "proj_u@x.com",
        "_session_extra_data": {},
        UPSTREAM_CONTEXT_SESSION_KEY: {"content": "上一轮留给 A 的历史"},
    }

    async def _collect() -> list[Any]:
        return [
            event
            async for event in proxy._run_direct_stream(
                agent_info=a,
                instruction="执行任务",
                plan_display="执行任务",
                task_context=_task_context(),
                session_state=state,
                stream_events=True,
                yield_run_output=True,
            )
        ]

    asyncio.run(_collect())

    assert [c["agent_id"] for c in calls] == ["a", "b"]
    # A 的调用时刻仍看到投给它的那份历史（覆盖发生在 A 之后）
    assert calls[0]["payload"] == {"content": "上一轮留给 A 的历史"}
    assert calls[1]["payload"] == {"content": "A 的终稿"}
    assert state[UPSTREAM_CONTEXT_SESSION_KEY] == {"content": "A 的终稿"}
    # in-band 格式逐字不变（follow-up 通道不改输入格式）
    assert calls[1]["instruction"] == "[历史上下文]\nA 的终稿\n\n[当前任务]\n执行任务"
    assert calls[1]["step_id"] == followup_step_id(DIRECT_PLAN_STEP_ID)
