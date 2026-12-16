"""工作流续跑期间的互斥锁归属与共享会话上下文。"""

from __future__ import annotations

from contextvars import ContextVar, Token
from typing import Any

_CONTINUE_LOCK_OWNER: ContextVar[str | None] = ContextVar(
    "hitl_continue_lock_owner",
    default=None,
)

# HITL 续跑期间 workflow 的**活** session_state 字典。
# agno 的 workflow continue 不会把自定义 kwargs 传给 executor，而恢复用的
# ``RunOutput.session_state`` 是暂停时落库的快照副本：把 token 记录、读超时等
# 写进副本不会影响 workflow 真正的共享状态（``calculate_token_cost`` 读的是活
# 字典）。由 ``OrchestrationWorkflow._aroute_executor_requirements_stream``
# 在委派前设置本 contextvar（续跑只支持流式路径，非流式续跑已下线）。数字员工
# ProxyAgent 在 ``acontinue_run`` 内读取并优先使用活字典，使续跑期间（含
# follow-up 接跑后置员工）的写入真正落到工作流共享状态。未设置时（如 Agent 级
# 单测、非 workflow 调用）回退快照。
_CONTINUE_SESSION_STATE: ContextVar[dict[str, Any] | None] = ContextVar(
    "hitl_continue_session_state",
    default=None,
)


def get_continue_lock_owner() -> str | None:
    """读取当前协程链路中由端点层持有的 continue 锁 owner。"""
    return _CONTINUE_LOCK_OWNER.get()


def set_continue_lock_owner(owner: str) -> Token[str | None]:
    """设置当前协程链路的 continue 锁 owner，并返回可恢复的 token。"""
    return _CONTINUE_LOCK_OWNER.set(owner)


def reset_continue_lock_owner(token: Token[str | None]) -> None:
    """恢复 ``set_continue_lock_owner`` 之前的上下文值。"""
    _CONTINUE_LOCK_OWNER.reset(token)


def get_continue_session_state() -> dict[str, Any] | None:
    """读取当前续跑链路中 workflow 的活 session_state（未设置时为 None）。"""
    return _CONTINUE_SESSION_STATE.get()


def set_continue_session_state(
    session_state: dict[str, Any] | None,
) -> Token[dict[str, Any] | None]:
    """设置当前续跑链路的 workflow 活 session_state，返回可恢复的 token。"""
    return _CONTINUE_SESSION_STATE.set(session_state)


def reset_continue_session_state(
    token: Token[dict[str, Any] | None],
) -> None:
    """恢复 ``set_continue_session_state`` 之前的上下文值。"""
    _CONTINUE_SESSION_STATE.reset(token)
