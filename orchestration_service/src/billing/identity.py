# coding=utf-8
"""身份叶子模块：会话 ``user_id`` 的拆分与未知占位值。

``user_id`` 约定格式为 ``{project}_{email}``；本模块只做字符串拆分，不依赖数据库、
定价或其他业务层，供存储写入、报表回填与门面共用。
"""

from __future__ import annotations

# 未找到会话时的兜底 user_id。
UNKNOWN_USER_ID: str = "(unknown)"


def split_user_id(user_id: str | None) -> tuple[str, str]:
    """把会话 ``user_id`` 拆分为 (project, email)。

    约定格式为 ``{project}_{email}``，取第一个 ``_`` 之前为 project、之后为 email。
    特殊处理：demo 项目的项目名是 ``_demo``（以下划线开头），其 user_id 形如
    ``_demo_{email}``，需要先跳过开头的下划线再拆分，得到 project=``_demo``。

    Args:
        user_id: 会话标识，格式 ``{project}_{email}``。None / 空 / 不含 ``_`` 时
            返回 (UNKNOWN_USER_ID, "")，让下游归入未知维度。

    Returns:
        (project, email) 二元组；无法拆分时 project 为 ``UNKNOWN_USER_ID``、email 为空串。
    """
    if not user_id or "_" not in user_id:
        return UNKNOWN_USER_ID, ""
    if user_id.startswith("_"):
        # ``_demo_{email}``：项目名带头部下划线，跳过它再按第一个 ``_`` 拆分。
        rest = user_id[1:]
        head, _, email = rest.partition("_")
        return "_" + head, email
    project, _, email = user_id.partition("_")
    return project, email


__all__ = ["UNKNOWN_USER_ID", "split_user_id"]
