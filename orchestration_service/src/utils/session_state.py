# coding=utf-8
"""会话状态（``session_state``）中平台业务字段的统一读取口径。

``_project``（会话归属项目组，平台侧叫 ``group_name``）与 ``_user_email``（当前登录用户
邮箱）是多个调用方的共同输入，本模块是这些规则的**唯一**实现：新增调用方一律从这里取，不再就地重写。

``real_user_id``（会话发起人 ``{项目名}_{邮箱}``）不在此列：它的读取与拆分规则已由
``workflow.workflow_helper.extract_real_user_id`` 与 ``workflow.agent_filter`` /
``billing.identity.split_user_id`` 承担，统一它们属于另一次改动（涉及计费与可见性口径）。
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

# 会话状态中项目组的键名（写入处：``workflow.orchestration_workflow`` 构造 session_state
# 时由 ``real_user_id`` 推导项目名）。
SESSION_PROJECT_KEY = "_project"

# 会话状态中当前登录用户邮箱的键名（写入处同上：由 ``real_user_id`` 拆出邮箱部分）。
SESSION_USER_EMAIL_KEY = "_user_email"


def resolve_session_text(session_state: Any, key: str) -> str:
    """读取会话状态中的**文本字段**（读侧唯一实现，不做去空白）。

    把缺失 / ``None`` 归一为空串，是为了避免调用方各自 ``str()`` 出 ``"None"`` 字面量
    ——那会被下游当成真实项目名或邮箱使用（见 ``agents.loop_orchestration_agent`` 的
    可用 Agent 快照：空值表示"该档不匹配"）。``session_state`` 形状不符时同样返回空串。

    Args:
        session_state: 会话状态（``run_context.session_state`` /
            ``run_response.session_state`` / ``session_data["session_state"]``）。
        key: 字段名。

    Returns:
        str: 字段值的字符串形态；缺失 / ``None`` / 形状不符时为空串。
    """
    if not isinstance(session_state, Mapping):
        return ""
    return str(session_state.get(key) or "")


def resolve_project(session_state: Any) -> str:
    """从会话状态取项目组名（``group_name``）。

    取值口径（与既有各处内联实现逐字一致）：读 ``_project``，转字符串后去首尾空白；
    键缺失、取值为 ``None`` / 空串 / 纯空白、或整个 ``session_state`` 形状不符时返回空串。
    **不做任何兜底推断**：项目组是会话的客观属性，猜错会变成越权查询。

    Args:
        session_state: 会话状态。

    Returns:
        str: 去空白后的项目组名；取不到时为空串（调用方据此拦截或跳过，绝不编造）。
    """
    return resolve_session_text(session_state, SESSION_PROJECT_KEY).strip()


def resolve_user_email(session_state: Any) -> str:
    """从会话状态取当前登录用户邮箱（``create_user_email`` / ``user_identifier``）。

    取值口径与 :func:`resolve_project` 同构：读 ``_user_email``，去首尾空白；取不到时返回
    空串（调用方据此拦截或按"该档不匹配"处理）。**不做兜底推断**：邮箱决定任务归属与
    可见性，从 ``real_user_id`` 反拆属于调用方自己的口径选择，不在本函数内隐式进行。

    Args:
        session_state: 会话状态。

    Returns:
        str: 去空白后的邮箱；取不到时为空串。
    """
    return resolve_session_text(session_state, SESSION_USER_EMAIL_KEY).strip()


def resolve_project_from_session(session: Any) -> str:
    """从 agno 会话对象取项目组名（``session_data["session_state"]["_project"]``）。

    供手上没有 ``run_response`` 的调用方使用：会话存储读出的会话对象把会话状态挂在
    ``session_data`` 下（与 ``Agent`` 侧读 ``session.session_data["session_state"]``
    的既有口径一致）。

    Args:
        session: agno 会话对象。

    Returns:
        str: 去空白后的项目组名；取不到时为空串。
    """
    session_data = getattr(session, "session_data", None)
    if not isinstance(session_data, Mapping):
        return ""
    return resolve_project(session_data.get("session_state"))
