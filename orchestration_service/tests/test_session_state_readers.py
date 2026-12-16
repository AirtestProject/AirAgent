# coding=utf-8
"""会话状态业务字段读取口径单测（``utils.session_state``）。

``_project``（平台侧 ``group_name``）与 ``_user_email``（当前登录用户邮箱）是异步任务查询 /
回报、定时任务、任务派发可见性、可用 Agent 快照等多个调用方的共同输入：本文件钉住
"读哪个键、怎么归一、取不到时给什么"这一处唯一口径，避免调用方各自内联时出现漂移
（漏 ``strip``、把 ``None`` 变成 ``"None"`` 字面量等）。
"""

from __future__ import annotations

import os
import sys
from types import SimpleNamespace

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

from utils.session_state import (  # noqa: E402
    SESSION_PROJECT_KEY,
    SESSION_USER_EMAIL_KEY,
    resolve_project,
    resolve_project_from_session,
    resolve_session_text,
    resolve_user_email,
)


def test_session_keys_are_the_platform_keys() -> None:
    """键名固定为会话状态里的 ``_project`` / ``_user_email``（编排流程写入处的同一取值）。"""
    assert SESSION_PROJECT_KEY == "_project"
    assert SESSION_USER_EMAIL_KEY == "_user_email"


# ---------------------------------------------------------------------------
# 通用文本读取
# ---------------------------------------------------------------------------


def test_resolve_session_text_normalizes_missing_to_empty() -> None:
    """缺失 / ``None`` 一律归一为空串：不能 ``str()`` 出 ``"None"`` 字面量。"""
    assert resolve_session_text({"_user_email": None}, "_user_email") == ""
    assert resolve_session_text({}, "_user_email") == ""
    assert resolve_session_text({"_user_email": "u1@example.com"}, "_user_email") == (
        "u1@example.com"
    )


def test_resolve_session_text_does_not_strip() -> None:
    """通用读取不改变取值（去空白由 ``resolve_project`` / ``resolve_user_email`` 负责）。"""
    assert resolve_session_text({"_user_email": " u1@example.com "}, "_user_email") == (
        " u1@example.com "
    )


def test_resolve_session_text_tolerates_shapes_without_session_state() -> None:
    """形状不符（``None`` / 列表 / 字符串）按"取不到"处理，不做任何猜测。"""
    assert resolve_session_text(None, "_user_email") == ""
    assert resolve_session_text(["u1@example.com"], "_user_email") == ""
    assert resolve_session_text("u1@example.com", "_user_email") == ""


# ---------------------------------------------------------------------------
# 项目组名
# ---------------------------------------------------------------------------


def test_resolve_project_reads_and_strips() -> None:
    """取 ``_project`` 并去首尾空白；非字符串按 ``str`` 归一。"""
    assert resolve_project({"_project": " prj "}) == "prj"
    assert resolve_project({"_project": 123}) == "123"


def test_resolve_project_missing_or_blank_is_empty() -> None:
    """键缺失、``None``、空串、纯空白一律返回空串（调用方据此拦截，绝不编造项目组）。"""
    assert resolve_project({}) == ""
    assert resolve_project({"_project": None}) == ""
    assert resolve_project({"_project": ""}) == ""
    assert resolve_project({"_project": "   "}) == ""


def test_resolve_project_tolerates_shapes_without_session_state() -> None:
    """形状不符时按"取不到"处理，绝不猜测。"""
    assert resolve_project(None) == ""
    assert resolve_project(["prj"]) == ""
    assert resolve_project("prj") == ""


def test_resolve_project_from_session_reads_session_state() -> None:
    """会话对象路径：``session_data["session_state"]["_project"]``。"""
    session = SimpleNamespace(session_data={"session_state": {"_project": "prj3"}})
    assert resolve_project_from_session(session) == "prj3"


def test_resolve_project_from_session_tolerates_missing_shapes() -> None:
    """会话对象缺 ``session_data`` / 缺 ``session_state`` / 形状不符时返回空串。"""
    assert resolve_project_from_session(SimpleNamespace(session_data=None)) == ""
    assert resolve_project_from_session(SimpleNamespace()) == ""
    assert (
        resolve_project_from_session(
            SimpleNamespace(session_data={"session_state": None})
        )
        == ""
    )
    assert (
        resolve_project_from_session(SimpleNamespace(session_data={"session_state": []}))
        == ""
    )


# ---------------------------------------------------------------------------
# 当前登录用户邮箱
# ---------------------------------------------------------------------------


def test_resolve_user_email_reads_and_strips() -> None:
    """取 ``_user_email`` 并去首尾空白（邮箱进平台接口，带空白会被后端判为非法值）。"""
    assert resolve_user_email({"_user_email": " u1@example.com "}) == (
        "u1@example.com"
    )


def test_resolve_user_email_missing_or_blank_is_empty() -> None:
    """键缺失、``None``、空串、纯空白一律返回空串（调用方据此拦截或按"不匹配"处理）。"""
    assert resolve_user_email({}) == ""
    assert resolve_user_email({"_user_email": None}) == ""
    assert resolve_user_email({"_user_email": ""}) == ""
    assert resolve_user_email({"_user_email": "   "}) == ""


def test_resolve_user_email_does_not_derive_from_real_user_id() -> None:
    """**不**从 ``real_user_id`` 兜底拆邮箱：那是调用方自己的口径选择（拆分规则另有归属）。"""
    assert resolve_user_email({"real_user_id": "prj_u1@example.com"}) == ""
