# coding=utf-8
"""会话额外数据（``/agent/session/data``）相关 DTO。"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

from webapi.models.digital_worker import DigitalWorkerModel
from webapi.models.knowledge import KnowledgeBaseResponse
from webapi.models.skills import SkillsResponse


class AttachmentResponse(BaseModel):
    url: str
    name: str
    file_type: str
    local_path: str = ""


class TestAgentData(BaseModel):
    session_id: str


class KnowledgeData(BaseModel):
    type: str
    endpoint: str
    bucket: str
    personal_space: str
    group_space: str


class PostHook(BaseModel):
    """会话 post-run 配置（``/agent/session/data`` 的 ``post_hook`` 对象）。

    语义：一轮会话结束后，自动运行 ``digital_worker`` 指定的数字员工，并把本轮会话
    终稿注入其输入（判定与执行见 ``post_run`` 包，本模型只描述数据形状）：

    - ``digital_worker``：后置数字员工的 agent_id；为空视为"无 post-run 配置"；
    - ``prompt``：注入给后置员工的提示词；空串表示只注入会话终稿；
    - ``when``：触发条件，取值 ``on_success`` / ``on_failed`` / ``always``，多个成员为
      "或"关系（契约是数组，单个字符串同样接受并按单条件处理）。

    三个字段都带缺省值且容忍 ``null``：上游少传/传空不会让整份会话数据校验失败
    （该响应体校验失败会使本轮会话丢失全部额外数据，见 ``_prepare_session_data``）。
    """

    digital_worker: str | None = ""
    prompt: str | None = ""
    when: list[str] | str | None = Field(default_factory=lambda: ["always"])


class ExpertTeamMemberPayload(BaseModel):
    """专家团成员快照。``name`` 是站点裸名，注册表另有 ``agent_id``。"""

    name: str
    agent_url: str = ""
    description: str = ""
    display_name: str = ""


class ExpertTeamPayload(BaseModel):
    """平台下发的单个专家团快照，成员顺序与载荷一致。"""

    team_id: str = ""
    title: str = ""
    description: str = ""
    members: list[ExpertTeamMemberPayload] = Field(default_factory=list)


def normalize_expert_team_payloads(raw: Any) -> list[ExpertTeamPayload]:
    """把团队列表归一为载荷模型，逐级忽略无效项并保留有效快照。"""
    if not isinstance(raw, list):
        return []

    def string_fields(item: Mapping, *keys: str) -> dict[str, str]:
        """提取契约中的字符串字段，其余字段使用模型默认值。"""
        return {key: item[key] for key in keys if isinstance(item.get(key), str)}

    teams: list[ExpertTeamPayload] = []
    for team in raw:
        if isinstance(team, ExpertTeamPayload):
            teams.append(team)
            continue
        if not isinstance(team, Mapping):
            continue
        members: list[ExpertTeamMemberPayload] = []
        raw_members = team.get("members")
        if isinstance(raw_members, list):
            for member in raw_members:
                if not isinstance(member, Mapping):
                    continue
                name = member.get("name")
                if isinstance(name, str) and name.strip():
                    members.append(
                        ExpertTeamMemberPayload(
                            name=name.strip(),
                            **string_fields(
                                member, "agent_url", "description", "display_name"
                            ),
                        )
                    )
        teams.append(
            ExpertTeamPayload(
                members=members,
                **string_fields(team, "team_id", "title", "description"),
            )
        )
    return teams


class SesssionExtraDataResponse(BaseModel):
    """``/agent/session/data`` 的响应模型（会话额外数据）。

    保留未声明的未知字段（``extra="allow"``）：该接口由上游平台按会话下发，且此后
    仍可能按新能力增补字段。pydantic v2 默认丢弃未声明字段，而
    ``OrchestrationWorkflow._prepare_session_data`` 会 ``model_dump()`` 结果落
    ``session_data["extra_data"]``，若在此丢弃，上游新增字段永远到不了编排侧。
    未声明字段的归一由消费方负责。已声明的可选配置支持独立降级。

    风险面：该模型只用于 ``get_session_extra_data`` 一处，字典用途限于编排会话
    数据透传，上游本就控制该字段集。
    """

    model_config = ConfigDict(extra="allow")

    session_id: str = ""
    skills: list[SkillsResponse]
    bm_docsets: list[KnowledgeBaseResponse]
    attachments: list[AttachmentResponse]
    test_agent: TestAgentData | None = None
    knowledge: KnowledgeData | None = None
    digital_workers: list[DigitalWorkerModel] = Field(default_factory=list)
    expert_teams: list[ExpertTeamPayload] = Field(default_factory=list)
    post_hook: PostHook | None = None
    model: str = ""
    access_token: str | None = None

    @field_validator("expert_teams", mode="before")
    @classmethod
    def _degrade_dirty_expert_teams(cls, value: Any) -> list[ExpertTeamPayload]:
        """单独降级专家团字段，保留同一会话中的其他数据。"""
        return normalize_expert_team_payloads(value)

    @field_validator("post_hook", mode="before")
    @classmethod
    def _degrade_dirty_post_hook(cls, value: Any) -> Any:
        """``post_hook`` 形状脏（非对象）时降级为 ``None``（无 post-run 配置）。

        该字段形状由上游契约规定；但整份响应体校验失败会让本轮会话丢失**全部**额外
        数据（``_prepare_session_data`` 的兜底分支会把 extra_data 整体置空），故单个
        字段的脏值只降级它自己，不牵连 ``skills`` / ``digital_workers`` 等其它字段。
        """
        if value is None or isinstance(value, (Mapping, PostHook)):
            return value
        return None
