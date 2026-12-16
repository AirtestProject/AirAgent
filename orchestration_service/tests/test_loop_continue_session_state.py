# coding=utf-8
"""主 Agent HITL 续跑必须复用 workflow 的**活** session_state（回归测试）。

背景（bug）：agno 首次执行时 ``Step.aexecute`` 把 ``run_context.session_state`` 直传引用给
executor，主 Agent 与 workflow 共享同一个 dict；但 executor-HITL 续跑走 agno 的
``executor.acontinue_run(run_response=...)``（既不传 ``session_state`` 也没有 ``run_context``），
主 Agent 内部会 ``load_session_state(agent, session=<{ws}:loop 会话行>, session_state={})``
重新装载**另一份** dict。于是续跑段经由 ``run_context.session_state`` 的写入（L3 采集
``_l3_evaluate``、交接证据、远程 token 记录、计划态…）落在主 Agent 会话那份里，
回读方（``l3_evaluate`` 步骤 / ``calculate_token_cost``）看不到，且下一轮
``merge_dictionaries`` 传入值优先会把它们覆盖掉。

修复：``OrchestrationWorkflow._build_loop_continue_run_context`` 构造携带活字典的
``RunContext`` 注入续跑（流式分支由 ``session_state`` 形参直取；产品的 continue 请求恒为
``stream=True``，非 stream 路径 agno 走 ``_acontinue_execute``／``_route_executor_requirements``，
本项目无调用方，故不注入）。

覆盖：
1. 注入助手本身的字段口径与不可用回退；
2. 流式分支是否真的把活字典注入了 ``acontinue_run``，以及活字典缺失时的回退。
"""

from __future__ import annotations

import os
import sys
from types import SimpleNamespace
from unittest.mock import MagicMock

os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

import pytest  # noqa: E402
from agno.run import RunContext  # noqa: E402
from agno.run.agent import RunOutput  # noqa: E402
from agno.run.base import RunStatus  # noqa: E402
from agno.run.workflow import WorkflowRunOutput  # noqa: E402
from agno.workflow import Step  # noqa: E402

from workflow.orchestration_workflow import STEP_LOOP_EXECUTE, OrchestrationWorkflow  # noqa: E402

PAUSED_AGENT_RUN_ID = "agent-run-paused"
LOOP_SESSION_ID = "sess-1:loop"


def _paused_agent_run() -> RunOutput:
    """构造一个"主 Agent 已暂停"的执行结果快照（供查找 / 注入字段口径断言）。"""
    return RunOutput(
        run_id=PAUSED_AGENT_RUN_ID,
        session_id=LOOP_SESSION_ID,
        user_id="user-1",
        status=RunStatus.paused,
    )


def _workflow_run_response(paused: RunOutput | None = None) -> WorkflowRunOutput:
    """构造携带暂停执行结果的 workflow run 快照。"""
    return WorkflowRunOutput(
        run_id="wf-run-1",
        session_id="sess-1",
        step_executor_runs=[paused or _paused_agent_run()],
    )


def _step_requirement(executor_run_id: str = PAUSED_AGENT_RUN_ID) -> SimpleNamespace:
    """构造 loop_execute 的 executor-HITL 需求（requires_executor_input=True）。"""
    return SimpleNamespace(
        step_name=STEP_LOOP_EXECUTE,
        executor_run_id=executor_run_id,
        requires_executor_input=True,
        executor_requirements=[],
    )


def _minimal_workflow(loop_agent: MagicMock) -> OrchestrationWorkflow:
    """装配只够驱动 ``_aroute_executor_requirements*`` 的最小 workflow 实例。"""
    wf = object.__new__(OrchestrationWorkflow)
    wf.id = "wf-id"
    wf._loop_orchestration_agent = loop_agent
    wf._loop_bookkeepings_by_session = {}
    wf._loop_main_agent_hitl_trackers_by_session = {}
    wf._continue_session_states_by_run = {}
    return wf


def _recording_loop_agent(*, stream_events: list | None = None) -> MagicMock:
    """返回一个记录 ``acontinue_run`` 入参的伪主 Agent。"""
    agent = MagicMock()
    agent.id = "main-agent"
    agent.name = "Main Agent"

    events = list(stream_events or [])

    async def _empty_stream():
        for event in events:
            yield event

    agent.acontinue_run = MagicMock(side_effect=lambda **kwargs: _empty_stream())
    return agent


# ── 1. 注入助手 ──


def test_build_loop_continue_run_context_maps_paused_run_fields():
    """注入件的 run_id / session_id / user_id 取自主 Agent 暂停 run，session_state 复用活字典。"""
    wf = _minimal_workflow(_recording_loop_agent())
    live: dict = {"l3_config": {"redmine_id": 1}}

    context = wf._build_loop_continue_run_context(
        session_state=live, paused_run_response=_paused_agent_run()
    )

    assert isinstance(context, RunContext)
    assert context.session_state is live
    assert context.run_id == PAUSED_AGENT_RUN_ID
    assert context.session_id == LOOP_SESSION_ID
    assert context.user_id == "user-1"
    # 未设置依赖 / 过滤 / metadata：与不传 run_context 时 agno 的解析口径一致。
    assert context.dependencies is None
    assert context.knowledge_filters is None
    assert context.metadata is None


@pytest.mark.parametrize("bad_state", [None, "not-a-dict", []])
def test_build_loop_continue_run_context_returns_none_without_live_dict(bad_state):
    """活字典不可用时返回 None，调用方退回修复前的调用方式。"""
    wf = _minimal_workflow(_recording_loop_agent())

    assert (
        wf._build_loop_continue_run_context(
            session_state=bad_state, paused_run_response=_paused_agent_run()
        )
        is None
    )


# ── 2. 流式分支注入 ──


@pytest.mark.asyncio
async def test_stream_continue_injects_live_session_state():
    """流式续跑把携带活字典的 RunContext 传给主 Agent 的 acontinue_run。"""
    loop_agent = _recording_loop_agent()
    wf = _minimal_workflow(loop_agent)
    live: dict = {"l3_config": {"redmine_id": 1}, "_l3_evaluate": []}

    events = [
        event
        async for event in wf._aroute_executor_requirements_stream(
            step=Step(name=STEP_LOOP_EXECUTE, agent=MagicMock()),
            step_req=_step_requirement(),
            workflow_run_response=_workflow_run_response(),
            session_state=live,
        )
    ]

    assert loop_agent.acontinue_run.call_count == 1
    kwargs = loop_agent.acontinue_run.call_args.kwargs
    assert kwargs["run_context"].session_state is live
    assert kwargs["run_context"].run_id == PAUSED_AGENT_RUN_ID
    assert kwargs["stream"] is True and kwargs["yield_run_output"] is True
    # final_output 缺失时分支仍产出 StepOutput（不因注入而改变事件契约）。
    assert events and events[-1].content == ""


@pytest.mark.asyncio
async def test_stream_continue_without_session_state_falls_back():
    """session_state 不可用时不传 run_context（行为与修复前一致）。"""
    loop_agent = _recording_loop_agent()
    wf = _minimal_workflow(loop_agent)

    [
        event
        async for event in wf._aroute_executor_requirements_stream(
            step=Step(name=STEP_LOOP_EXECUTE, agent=MagicMock()),
            step_req=_step_requirement(),
            workflow_run_response=_workflow_run_response(),
            session_state=None,
        )
    ]

    kwargs = loop_agent.acontinue_run.call_args.kwargs
    assert "run_context" not in kwargs
    assert kwargs["run_response"].run_id == PAUSED_AGENT_RUN_ID


@pytest.mark.asyncio
async def test_framework_continue_loop_injects_registered_session_state(monkeypatch):
    """框架续跑循环不传 session_state：须取 ``_acontinue_execute_stream`` 登记的活字典。

    用桩替换框架的 ``Workflow._acontinue_execute_stream``，按框架口径（不传
    session_state）调用路由方法，断言活字典仍注入主 Agent，且执行体退出后登记被摘除。
    """
    loop_agent = _recording_loop_agent()
    wf = _minimal_workflow(loop_agent)
    live: dict = {"_token_usage": {}}
    run_response = _workflow_run_response()
    # 替换 MRO 中覆写层之后真正承载续跑循环的基类实现（即框架 Workflow）。
    base = next(
        cls
        for cls in OrchestrationWorkflow.__mro__[1:]
        if "_acontinue_execute_stream" in vars(cls)
    )

    async def _framework_loop(self, **kwargs):
        async for event in self._aroute_executor_requirements_stream(
            step=Step(name=STEP_LOOP_EXECUTE, agent=MagicMock()),
            step_req=_step_requirement(),
            workflow_run_response=kwargs["workflow_run_response"],
        ):
            yield event

    monkeypatch.setattr(base, "_acontinue_execute_stream", _framework_loop)

    events = [
        event
        async for event in wf._acontinue_execute_stream(
            workflow_run_response=run_response,
            run_context=RunContext(run_id="wf-run-1", session_id="sess-1", session_state=live),
        )
    ]

    assert events
    assert loop_agent.acontinue_run.call_args.kwargs["run_context"].session_state is live
    assert wf._continue_session_states_by_run == {}
