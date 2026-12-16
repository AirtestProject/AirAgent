"""Agent 可见范围过滤模块。

根据用户所属项目组和用户标识过滤和排序可用 Agent 列表，
确保编排器仅能选择对当前用户可见的 Agent；同时对外提供可见范围的优先级标签
（``agent_priority``），供提示词渲染 ``available_agents`` 时标注 ``priority`` 属性。
可见范围匹配由 ``registry.visibility`` 统一提供，本模块保留候选排序与同标识覆盖。
"""

from __future__ import annotations

from registry.visibility import match_agent_visibility
from schema.agent_info import AgentInfo

# ── 优先级标签（渲染进 available_agents 的 priority 属性） ──
# high = 用户专属、normal = 项目专属、low = public。本模块只负责"把可见范围表达给
# 模型"，用户档 / 项目档的口径与 ``filter_agents_by_visibility`` 一致（用户标识含
# '@' 且大小写不敏感，项目名精确匹配）。运行期的保底判定
# （``tools.task_tools._get_agent_scope_level``）仍是执行时的最终裁决，且它的项目档
# 更宽——任何非邮箱、非 public 的条目都算项目档，不看当前 project 是否匹配，因此两者
# 对同一份 visible_scope 可能给出不同档位；正常链路上清单已按同一份 project /
# user_identifier 过滤，不会出现这种输入。运行期那份不因提示词调整而改动。
PRIORITY_HIGH = "high"
PRIORITY_NORMAL = "normal"
PRIORITY_LOW = "low"


def agent_priority(
    agent: AgentInfo,
    project: str | None,
    user_identifier: str | None,
) -> str:
    """判定 agent 的优先级标签。

    判定顺序与 ``filter_agents_by_visibility`` 的可见性规则一致：
    1. ``visible_scope`` 中存在与 ``user_identifier`` 大小写不敏感匹配的用户标识
       条目（含 ``@``）→ ``high``；
    2. ``visible_scope`` 含 ``project`` → ``normal``；
    3. 其余（含 ``"public"``）→ ``low``。

    未命中任何可见条件时同样取 ``low``，而不是省略该属性——三档标签必须齐备，
    否则模型无法对候选排序。注意该降级只保证"最低档"，不等于运行期兜底的同一档：
    运行期对"含项目名条目但当前 project 不匹配"的输入判为项目档，此时本函数的
    ``low`` 会比运行期低一档（正常链路上清单已按同一份 project / user_identifier
    过滤，不会出现这种输入）。

    Args:
        agent: 待判定的 agent。
        project: 用户所属项目名；None 或空串时不按项目匹配。
        user_identifier: 用户标识（邮箱，含 ``@``）；None 或空串时不按用户匹配。

    Returns:
        str: ``high`` / ``normal`` / ``low``。
    """
    visibility = match_agent_visibility(agent, project, user_identifier)
    if visibility == "user":
        return PRIORITY_HIGH
    if visibility == "project":
        return PRIORITY_NORMAL
    return PRIORITY_LOW


def extract_project_name(user_id: str | None) -> str | None:
    """从 user_id 中提取用户所属项目名。

    ``user_id`` 格式约定为 ``{项目名}_{用户邮箱}``，
    取第一个 ``_`` 之前的部分作为项目名。

    Args:
        user_id: 用户标识字符串，格式为 ``{项目名}_{用户邮箱}``。
            为 None 或不含 ``_`` 时返回 None。

    Returns:
        str | None: 项目名，无法提取时返回 None。
    """
    if not user_id or "_" not in user_id:
        return None
    
    # demo项目的项目名是_demo，以下划线开头，需要特殊处理
    if user_id.startswith("_"):
        return "_" + user_id[1:].split("_", 1)[0]
    return user_id.split("_", 1)[0]


def extract_user_identifier(user_id: str | None) -> str | None:
    """从 user_id 中提取用户标识（邮箱部分）。

    ``user_id`` 格式约定为 ``{项目名}_{用户邮箱}``，
    取第一个 ``_`` 之后的完整部分（含 ``@``）作为用户标识。

    Args:
        user_id: 用户标识字符串，格式为 ``{项目名}_{用户邮箱}``。
            为 None 或不含 ``_`` 时返回 None。

    Returns:
        str | None: 用户邮箱标识，无法提取时返回 None。
    """
    if not user_id or "_" not in user_id:
        return None
    if user_id.startswith("_"):
        user_id = user_id[1:]
    return user_id.split("_", 1)[1]


def filter_agents_by_visibility(
    agents: list[AgentInfo],
    project: str | None,
    user_identifier: str | None = None,
) -> list[AgentInfo]:
    """按用户项目和用户标识过滤并排序可用 Agent 列表。

    过滤规则：
    1. ``visible_scope`` 包含 ``"public"`` 的 Agent 对所有用户可见
    2. ``visible_scope`` 包含用户项目名的 Agent 对该用户可见
    3. ``visible_scope`` 中存在与用户标识大小写不敏感匹配的条目时，该 Agent 对用户可见
    4. 不满足上述条件的 Agent 从列表中移除
    5. 若多个可见 Agent 的 ``id`` 相同，则按以下优先级仅保留一个：
       用户专属 > 项目专属 > public

    排序规则：
    - 项目专属 Agent 和用户专属 Agent 排在 public Agent 之前，
      利用 LLM 的位置注意力偏好实现"软优先"。

    Args:
        agents: 当前全量 Agent 列表（通常由 ``agent_store.list_all()`` 返回）。
        project: 用户所属项目名（从 ``user_id`` 解析）。
            为 None 时不按项目匹配。
        user_identifier: 用户标识（邮箱，含 ``@``，从 ``user_id`` 解析）。
            为 None 时不按用户标识匹配。

    Returns:
        list[AgentInfo]: 过滤并排序后的 Agent 列表。
    """
    user_specific_agents: list[AgentInfo] = []
    project_specific_agents: list[AgentInfo] = []
    public_agents: list[AgentInfo] = []

    for agent in agents:
        visibility = match_agent_visibility(agent, project, user_identifier)
        # 覆盖优先级：用户专属 > 项目专属 > public
        if visibility == "user":
            user_specific_agents.append(agent)
        elif visibility == "project":
            project_specific_agents.append(agent)
        elif visibility == "public":
            public_agents.append(agent)
        # 其余 Agent 不满足可见条件，跳过

    # 同 id 覆盖规则：用户专属覆盖项目专属，项目专属覆盖 public
    deduplicated_agents: dict[str, AgentInfo] = {}
    for agent in public_agents + project_specific_agents + user_specific_agents:
        deduplicated_agents[agent.agent_id] = agent

    prioritized_agents: list[AgentInfo] = []
    for agent in user_specific_agents + project_specific_agents + public_agents:
        selected_agent = deduplicated_agents.get(agent.agent_id)
        if selected_agent is agent and agent not in prioritized_agents:
            prioritized_agents.append(agent)

    return prioritized_agents
