# coding=utf-8
"""数字员工直连模式的轻量协议常量，以及 loop 代理识别直连路由所需的会话状态写入。"""

from __future__ import annotations

from typing import Any

from schema.agent_info import AgentInfo


DIRECT_PLAN_ID = "direct"
DIRECT_PLAN_STEP_ID = "direct"
LOOP_DIRECT_AGENT_INFO_KEY = "_loop_direct_agent_info"
LOOP_DIRECT_INSTRUCTION_KEY = "_loop_direct_instruction"
LOOP_DIRECT_PLAN_DISPLAY_KEY = "_loop_direct_plan_display"


def set_direct_route_state(
    session_state: dict[str, Any],
    *,
    agent_info: AgentInfo,
    instruction: str,
) -> None:
    """写入 loop 代理识别直连数字员工所需的会话状态。"""
    session_state[LOOP_DIRECT_AGENT_INFO_KEY] = agent_info.to_internal_state()
    session_state[LOOP_DIRECT_INSTRUCTION_KEY] = instruction
