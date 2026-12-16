"""从主 Agent 的实时注册表解析专家团候选员工。

平台的 ``expert_team.py`` 在触发时校验权限，编排时仍需核验注册表中的启用状态和可见性。
站点裸名和注册表 ID 的区别见 ``post_run/prepared.py``，同样复用唯一后缀匹配。
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence, Set
from dataclasses import dataclass
from typing import Any

from digital_worker.availability import (
    WorkerUnavailableReason,
    check_worker_availability,
)
from post_run.prepared import resolve_worker_reference
from schema.agent_info import AgentInfo
from webapi.models.session import ExpertTeamPayload, normalize_expert_team_payloads


@dataclass(frozen=True)
class ResolvedTeam:
    """单个团队及按原顺序保留的可用员工。"""

    team_id: str
    title: str
    agents: list[AgentInfo]


@dataclass(frozen=True)
class DroppedMember:
    """被剔除的团队成员及对应的可用性原因码。"""

    team_id: str
    name: str
    reason: WorkerUnavailableReason


@dataclass(frozen=True)
class TeamScopeResult:
    """保序的团队解析结果及用于记录日志的剔除明细。"""

    teams: list[ResolvedTeam]
    dropped: list[DroppedMember]


def parse_expert_teams(raw: Any) -> list[ExpertTeamPayload]:
    """使用会话载荷契约解析原始团队列表或步骤结果中的字典列表。"""
    return normalize_expert_team_payloads(raw)


def _resolve_member(name: str, agents: Sequence[AgentInfo]) -> AgentInfo | None:
    """依次匹配注册表 ID、站点裸名和唯一后缀，返回唯一条目。"""
    by_id = [agent for agent in agents if agent.agent_id == name]
    if by_id:
        return by_id[0] if len(by_id) == 1 else None
    by_key = [agent for agent in agents if agent.platform_agent_key == name]
    if by_key:
        return by_key[0] if len(by_key) == 1 else None
    return resolve_worker_reference(name, agents)


def resolve_team_agents(
    teams: Iterable[ExpertTeamPayload],
    agents: Sequence[AgentInfo],
    *,
    project: str | None,
    user_identifier: str | None,
    exclude: Set[str] = frozenset(),
) -> TeamScopeResult:
    """用当前用户身份核验完整注册表中的团队成员，跳过显式选择的员工。"""
    resolved: list[ResolvedTeam] = []
    dropped: list[DroppedMember] = []
    for team in teams:
        members: dict[str, AgentInfo] = {}
        for member in team.members:
            agent = _resolve_member(member.name, agents)
            if agent is not None and (
                agent.agent_id in exclude or agent.agent_id in members
            ):
                continue
            result = check_worker_availability(
                agent, project=project, user_identifier=user_identifier
            )
            if result.reason is not None:
                dropped.append(DroppedMember(team.team_id, member.name, result.reason))
            elif agent is not None:
                members[agent.agent_id] = agent
        resolved.append(ResolvedTeam(team.team_id, team.title, list(members.values())))
    return TeamScopeResult(resolved, dropped)


def merge_scope_agents(
    explicit: Iterable[AgentInfo],
    teams: Iterable[ResolvedTeam],
) -> list[AgentInfo]:
    """按注册表 ID 合并员工，显式员工优先，保留首次出现的顺序。"""
    merged: dict[str, AgentInfo] = {}
    for agent in explicit:
        merged.setdefault(agent.agent_id, agent)
    for team in teams:
        for agent in team.agents:
            merged.setdefault(agent.agent_id, agent)
    return list(merged.values())
