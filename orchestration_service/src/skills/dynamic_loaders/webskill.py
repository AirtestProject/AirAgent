# coding=utf-8
from pathlib import Path

from agno.skills.loaders.base import SkillLoader
from agno.skills.loaders.local import LocalSkills
from agno.skills.skill import Skill

from webapi import get_webapi_client

# 运行时技能下载根目录：按 session_id 隔离子目录，避免并发会话互相覆盖
_SKILL_ROOT_DIR = Path("skills") / "runtime"


class WebSkillsLoader(SkillLoader):
    """从平台下载并加载运行时技能。"""

    def __init__(self) -> None:
        """初始化运行时技能远程加载客户端。"""
        self.client = get_webapi_client()

    async def load(self, **kwargs) -> list[Skill]:
        """按会话标识拉取并加载运行时技能。

        Args:
            **kwargs: 动态加载参数，需包含 `session_id`。

        Returns:
            当前会话可用的技能列表；当缺少 `session_id` 时返回空列表。
        """
        session_id = kwargs.get("session_id")
        if not session_id:
            return []

        skills_dir = await self.client.skill_installer.install_to_directory(
            session_id, _SKILL_ROOT_DIR / session_id
        )
        local_skills = LocalSkills(path=skills_dir)
        return local_skills.load()
