"""智能体可见范围的共享匹配规则，不依赖编排或数字员工执行流程。"""

from __future__ import annotations

from typing import Literal

from schema.agent_info import AgentInfo


def match_agent_visibility(
    agent: AgentInfo,
    project: str | None,
    user_identifier: str | None = None,
) -> Literal["user", "project", "public"] | None:
    """匹配智能体对当前用户生效的可见范围，优先级为用户、项目、公开。

    Args:
        agent: 待判定的智能体。
        project: 当前项目名；为空时不按项目匹配，匹配时区分大小写。
        user_identifier: 当前用户标识；仅匹配含 ``@`` 的条目，忽略大小写。

    Returns:
        命中的可见范围类别；没有任何匹配时返回 None。
    """
    user_key = user_identifier.lower() if user_identifier else None
    if user_key and any(
        "@" in entry and entry.lower() == user_key
        for entry in agent.visible_scope
    ):
        return "user"
    if project and project in agent.visible_scope:
        return "project"
    if "public" in agent.visible_scope:
        return "public"
    return None
