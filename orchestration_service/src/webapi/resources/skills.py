# coding=utf-8
"""技能查询端点资源。"""

from __future__ import annotations

from webapi.models.skills import QuerySkillResponse, SkillsResponse
from webapi.response_parsing import parse_response_model, parse_response_models
from webapi.transport import WebPlatformTransport


class SkillsResource:
    """技能端点（``/api/skills/*``、``/agent/chat-session/skills``）。

    只负责"查询技能元数据"；把技能包落到本地目录或沙箱属于物化流程，
    见 ``webapi.provisioning.skill_installer.SkillInstaller``。
    """

    def __init__(self, transport: WebPlatformTransport) -> None:
        self._transport = transport

    async def query_skills(self, skill_ids: list[str]) -> list[SkillsResponse]:
        """查询给定 skill_id 的 skill 信息。"""
        query_url = "/api/skills/batch-detail"
        data = {
            "skills_id": skill_ids,
        }
        # retry=True：显式声明幂等——POST 只是查询入口（批量详情），重放无副作用
        async with self._transport.request(
            query_url, "POST", jsondata=data, retry=True
        ) as response:
            response.raise_for_status()
            resp = parse_response_model(response, QuerySkillResponse, endpoint=query_url)
            return resp.items

    async def list_session_skills(self, session_id: str) -> list[SkillsResponse]:
        """查询会话下发的运行时 skills 信息（含下载地址）。

        Args:
            session_id: 会话 ID。

        Returns:
            list[SkillsResponse]: 该会话的运行时技能清单。
        """
        skills_url = f"/agent/chat-session/skills?session_id={session_id}"
        async with self._transport.request(skills_url) as response:
            response.raise_for_status()
            return parse_response_models(response, SkillsResponse, endpoint=skills_url)
