"""数字员工出站参数、会话投影与鉴权适配。"""

from __future__ import annotations

from contextvars import ContextVar, Token
from typing import Any

from agno.utils.log import log_warning
from jwt.exceptions import PyJWTError

from extensions.contracts import RunIdentity
from extensions.projections import project_data_sync, StateProjection
from schema.agent_info import AgentInfo
from digital_worker.jwt_token_issuer import SigningKey, get_jwt_issuer
from digital_worker.types import RemoteAuthTokenError


_X_USER_ID: ContextVar[str | None] = ContextVar(
    "hitl_x_user_id", default=None,
)


def get_x_user_id() -> str | None:
    """读取当前协程中待通过 X-User-ID 透传的响应人，未绑定时返回 None。"""
    return _X_USER_ID.get()


def set_x_user_id(value: str | None) -> Token[str | None]:
    """在构造远端请求头前绑定响应人，返回用于请求创建后恢复的令牌。"""
    return _X_USER_ID.set(value)


def reset_x_user_id(token: Token[str | None]) -> None:
    """使用绑定时的令牌恢复响应人，避免影响后续首跑和取消请求。"""
    _X_USER_ID.reset(token)


_REMOTE_SESSION_STATE_WHITELIST = frozenset(
    {
        "real_user_id",
        "_session_extra_data",
        "_workflow_run_id",
        "_project",
        "_user_email",
    }
)
_REMOTE_SESSION_STATE_BLACKLIST = frozenset(
    {
        "request_trace_id",
        "trace_id",
        "connectors",
        "session_timeout",
        "session_data",
    }
)
_REMOTE_EXTRA_DATA_STRIP_KEYS = frozenset({"digital_workers", "expert_teams", "post_hook"})
_REMOTE_ARUN_FORWARD_KEYS = frozenset(
    {
        "audio",
        "images",
        "videos",
        "files",
        "retries",
        "knowledge_filters",
        "add_history_to_context",
        "add_dependencies_to_context",
        "add_session_state_to_context",
        "dependencies",
        "metadata",
        "debug_mode",
        "background",
    }
)


def prepare_execution_input(session_state: dict[str, Any] | None) -> None:
    """在原活字典上按需创建扩展数据容器并写入身份。

    这是每次远程执行的共同准备入口：下游出站过滤与已注册的执行扩展均按
    ``_session_extra_data`` 键读取 ``real_user_id``，容器缺失
    会直接抛 ``KeyError``，把装配差异放大成 500，故缺失时按需创建。仍写入同一个
    活字典对象（不替换成副本）；无会话态或无身份时不创建任何键。容器存在但不是
    字典（如 None、字符串）时不覆盖调用方原值，仅记录告警并跳过本次写入。
    """
    if session_state is not None and "real_user_id" in session_state:
        extra_data = session_state.get("_session_extra_data")
        if extra_data is None:
            extra_data = session_state.setdefault("_session_extra_data", {})
        if not isinstance(extra_data, dict):
            log_warning(
                "无法将 real_user_id 写入 _session_extra_data：容器类型为 "
                f"{type(extra_data).__name__}，保留调用方原值"
            )
            return
        extra_data["real_user_id"] = session_state["real_user_id"]


def filter_remote_arun_kwargs(kwargs: dict[str, Any]) -> dict[str, Any]:
    """从本地运行参数中筛选可跨远程边界传递的非空参数。"""
    return {
        key: value
        for key, value in kwargs.items()
        if key in _REMOTE_ARUN_FORWARD_KEYS and value is not None
    }


def resolve_auth_token(
    agent_info: AgentInfo, signing_key: SigningKey | None, user_id: str | None = None
) -> str | None:
    """同步签发令牌；要求鉴权但无法签发时终止，不降级为无鉴权请求。"""
    try:
        token = get_jwt_issuer().issue(agent_info, signing_key, user_id)
    except (ValueError, PyJWTError) as exc:
        raise RemoteAuthTokenError(str(exc)) from exc
    if agent_info.need_auth and not token:
        raise RemoteAuthTokenError(
            f"数字员工 {agent_info.agent_id} 鉴权失败：无法生成访问令牌"
        )
    return token


async def resolve_remote_auth_token(agent_info: AgentInfo) -> str | None:
    """异步统一鉴权入口：取签名密钥并签发服务令牌（不带 ``sub``）。

    远端探测、对象取消、快照取消等"只需令牌、不需保留密钥供同步签名点复用"的
    调用方统一走这里，避免各自组合 ``acquire_signing_key`` 与 ``issue`` 时漏掉
    "需要鉴权却签发失败"的判定，从而降级发出无鉴权请求。失败语义与
    ``resolve_auth_token`` 相同：需要鉴权时抛 ``ValueError``，由调用方按各自路径
    处理失败（运行/续跑终止，取消只记录并跳过远端通知）。

    Args:
        agent_info: 数字员工配置，提供 ``need_auth`` 与签名密钥材料。

    Returns:
        str | None: 员工需要鉴权时返回签发的 JWT；不需要鉴权时返回 None。

    Raises:
        ValueError: 员工需要鉴权但无法生成访问令牌。
    """
    signing_key = await get_jwt_issuer().acquire_signing_key(agent_info)
    return resolve_auth_token(agent_info, signing_key)


def remote_session_state(
    session_state: dict[str, Any] | None,
    *,
    workflow_run_id: str | None = None,
    step_id: str | None = None,
) -> dict[str, Any]:
    """返回过滤并应用已注册投影的出站副本，不修改活字典；本次调用身份交给投影使用。"""
    if not session_state:
        return session_state or {}
    filtered = {
        key: value
        for key, value in session_state.items()
        if key not in _REMOTE_SESSION_STATE_BLACKLIST
        and (
            key in _REMOTE_SESSION_STATE_WHITELIST
            or not key.startswith("_")
        )
    }
    _strip_remote_extra_data_keys(filtered)
    # 顶层规则挡不住嵌套信封；复用内部整键清洗，保留同名业务字段及本地活状态。
    return project_data_sync(filtered, StateProjection.REMOTE, RunIdentity(
        workflow_run_id=workflow_run_id, step_id=step_id,
    ))


def _strip_remote_extra_data_keys(state: dict[str, Any]) -> None:
    """复制并剔除扩展数据中的平台配置，保留其他字段及非字典兼容值。"""
    extra = state.get("_session_extra_data")
    if not isinstance(extra, dict):
        return
    if not any(key in extra for key in _REMOTE_EXTRA_DATA_STRIP_KEYS):
        return
    state["_session_extra_data"] = {
        key: value for key, value in extra.items() if key not in _REMOTE_EXTRA_DATA_STRIP_KEYS
    }
