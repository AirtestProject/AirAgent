# coding=utf-8
"""从指定本地目录同步加载 skills 的 loader。"""

from __future__ import annotations

from pathlib import Path

from agno.skills.loaders.base import SkillLoader
from agno.skills.loaders.local import LocalSkills
from agno.skills.skill import Skill


class LocalDirSkillsLoader(SkillLoader):
    """从给定本地目录路径加载 skills。

    与 agno 内置的 LocalSkills 不同，该 loader 在实际加载时才从参数中获取路径
    """

    def load(self, **kwargs) -> list[Skill]:
        """从当前路径同步加载 skills。

        Args:
            显式指定skill_path参数，类型为str或者Path，表示要加载的技能目录路径

        Returns:
            已加载的 Skill 列表；路径未设置或不存在时返回空列表。
        """
        path = kwargs.get("skill_path")
        if not path:
            return []

        if isinstance(path, str):
            path = Path(path)
        if path is None or not path.exists():
            return []

        return LocalSkills(path=path).load()
