# coding=utf-8
"""主 Agent HITL 续跑路径的 per-request token 收集回归测试。

背景（bug）：主 Agent 首次运行由 ``DigitalWorkerProxyAgent._adapt_plan_events``
把 ``ModelRequestCompleted`` 事件收集进本 run 的账本，
末尾 ``calculate_token_cost`` 步骤据此集中算费落库。但 HITL 续跑走的是
``_aroute_executor_requirements_stream`` → ``_loop_orchestration_agent.acontinue_run``
→ ``_adapt_loop_continue_executor_events``，该适配器此前不收集 token，
导致续跑后主 Agent 的模型请求没有写入 ``token_usage_log``。

本测试验证续跑适配器 ``_adapt_loop_continue_executor_events``：
  - 对 ``ModelRequestCompleted`` / ``TeamModelRequestCompleted`` 事件旁路收集
    （scope=``loop_agent``，agent_id=主 Agent 标识）；
  - 事件仍正常透传给下游（不透传被中断）；
  - ``session_state`` 为 None 或非目标事件时静默跳过，不影响既有行为。
"""

from __future__ import annotations

import os
import sys
from unittest.mock import MagicMock

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

import pytest  # noqa: E402

from workflow.orchestration_workflow import OrchestrationWorkflow  # noqa: E402


def _mk_event(name: str, run_id: str) -> MagicMock:
    """构造带 event 名与 run_id 的 agno 事件对象（与 test_multimodal_sub_agent 一致）。"""
    ev = MagicMock()
    ev.event = name
    ev.run_id = run_id
    if name in (
        "ModelRequestCompleted",
        "TeamModelRequestCompleted",
    ):
        ev.model = "deepseek-v4-pro"
        ev.input_tokens = 10
        ev.output_tokens = 5
        ev.total_tokens = 15
        ev.cache_read_tokens = 0
        ev.cache_write_tokens = 0
        ev.reasoning_tokens = 0
    return ev


def _minimal_workflow() -> OrchestrationWorkflow:
    """用 ``object.__new__`` 构造最小 workflow 实例，只装配续跑适配器依赖的属性。"""
    wf = object.__new__(OrchestrationWorkflow)
    wf._loop_bookkeepings_by_session = {}
    loop_agent = MagicMock()
    loop_agent.id = None
    loop_agent.name = "Main Agent"
    wf._loop_orchestration_agent = loop_agent
    return wf


@pytest.mark.asyncio
async def test_continue_adapter_collects_main_agent_model_requests():
    """续跑适配器把主 Agent 的模型请求收集进本 run 的账本（``_token_usage``）。"""
    from agno.run.agent import RunEvent
    from agno.run.team import TeamRunEvent

    from billing.usage.staging import USAGE_SESSION_KEY

    async def _fake_stream():
        # RunOutput 先透传；随后两个目标事件应被收集，普通自定义事件不应被收集。
        yield _mk_event(RunEvent.run_started.value, "agent-run-1")
        yield _mk_event(RunEvent.model_request_completed.value, "agent-run-1")
        yield _mk_event(TeamRunEvent.model_request_completed.value, "agent-run-1")
        yield _mk_event("PlanUpdated", "agent-run-1")

    wf = _minimal_workflow()
    session_state: dict = {}

    collected = [
        ev
        async for ev in wf._adapt_loop_continue_executor_events(
            _fake_stream(),
            session_id="sess-1",
            parent_run_id="wf-run-1",
            session_state=session_state,
        )
    ]

    requests = session_state[USAGE_SESSION_KEY]["wf-run-1"]["records"]
    # 两个模型请求都被收集进本 run 分组。
    assert len(requests) == 2, requests
    assert all(r["scope"] == "loop_agent" for r in requests), requests
    assert all(r["agent_id"] == "Main Agent" for r in requests), requests
    assert all(r["model_id"] == "deepseek-v4-pro" for r in requests), requests
    # 所有事件仍透传（含 RunOutput / PlanUpdated），收集是旁路，不吞事件。
    assert len(collected) == 4, collected


@pytest.mark.asyncio
async def test_continue_adapter_skips_when_session_state_none_or_non_target():
    """session_state 为 None 或非目标事件时不收集、不抛异常，事件仍透传。"""
    from agno.run.agent import RunEvent

    async def _fake_stream():
        yield _mk_event(RunEvent.model_request_completed.value, "agent-run-1")

    wf = _minimal_workflow()

    # session_state=None：静默跳过收集，事件仍透传。
    collected_none = [
        ev
        async for ev in wf._adapt_loop_continue_executor_events(
            _fake_stream(),
            session_id="sess-1",
            parent_run_id="wf-run-1",
            session_state=None,
        )
    ]
    assert len(collected_none) == 1, collected_none

    # session_state 存在但事件非目标类型（例如普通 PlanUpdated）不写入。
    ss: dict = {}

    async def _fake_plan_updated():
        yield _mk_event("PlanUpdated", "agent-run-1")

    collected_other = [
        ev
        async for ev in wf._adapt_loop_continue_executor_events(
            _fake_plan_updated(),
            session_id="sess-1",
            session_state=ss,
        )
    ]
    assert len(collected_other) == 1, collected_other
    assert "_token_usage" not in ss, ss
