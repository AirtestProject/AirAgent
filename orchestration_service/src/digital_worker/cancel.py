"""远程数字员工协同取消通知。

框架的取消管理器只标记运行，不会替项目解析远端地址、签发服务令牌或发送 HTTP
请求。因此该模块保留为直连与编排共用的远端适配；不负责本地运行状态和落库。
运行对象与持久化快照统一使用字段式 URL 解析和同一个请求函数，避免两套路由规则。
未直接使用 RemoteAgent/RemoteTeam/RemoteWorkflow.acancel_run，是因为当前框架
入口不能透传 session_id，而项目远端取消需要该参数确认会话归属；快照路径也未必
仍持有运行对象。后续原生接口支持该契约后，才可整体替换此 HTTP 适配。

设计目的：
- 当 OrchestrationWorkflow 因 ``/cancel`` 触发本地取消时，远端的 agno 实例并
  不知情，会继续消耗资源把任务跑完。本模块提供取消通知能力，让远端能尽快协作退出。
- 两种消费形态共用同一套端点解析与请求实现：
  - fire-and-forget：调用方仅需 ``schedule_remote_cancel`` 把请求挂到事件循环上，
    内部用 ``asyncio.create_task`` 启动 HTTP 调用并加短超时；失败仅 warning，
    不阻塞本地退出。
  - 等待结果：``notify_remote_cancel_from_fields`` 允许调用方 await 一次短超时通知
    并拿到是否成功，供 ``DigitalWorker.cancel_run`` 等需要布尔结果的入口使用。
- 路由按 runnable 类型分发：``RemoteAgent → /agents/.../cancel``、
  ``RemoteTeam → /teams/.../cancel``、``RemoteWorkflow → /workflows/.../cancel``，
  与 agno 框架的 ``cancel_*_run`` API 路径一致。
"""

from __future__ import annotations

import asyncio
from typing import Any
from urllib.parse import urlparse, urlencode, urlunparse

import httpx
from agno.agent import RemoteAgent
from agno.team import RemoteTeam
from agno.utils.log import log_debug, log_info, log_warning
from agno.workflow import RemoteWorkflow

from digital_worker.hitl.snapshot import HitlSnapshot
from digital_worker.request_context import resolve_remote_auth_token
from digital_worker.resolver import KIND_MARKERS, strip_remote_endpoint_kind_segment


_DEFAULT_TIMEOUT_SECONDS = 3.0


async def schedule_remote_cancel_from_snapshot(snapshot: HitlSnapshot) -> None:
    """按暂停快照调度远端取消，保留鉴权和会话归属；失败不阻断本地清理。

    鉴权复用 ``resolve_remote_auth_token`` 的统一决策：需要鉴权却无法签发令牌，
    或本 pod 无法还原员工配置、不能判定鉴权要求时，只记录日志并跳过远端通知，
    不降级发送无鉴权请求。
    """
    if not all((
        snapshot.endpoint, snapshot.kind, snapshot.remote_id, snapshot.remote_run_id,
    )):
        return
    try:
        auth_token = await _resolve_snapshot_auth_token(snapshot)
    except Exception as exc:  # noqa: BLE001 —— 取消通知失败只记录，不阻断本地清理
        log_warning(
            f"HITL cancel 鉴权失败，跳过远端取消 hitl_id={snapshot.hitl_id}: {exc}"
        )
        return
    try:
        schedule_remote_cancel_from_fields(
            endpoint=snapshot.endpoint,
            kind=snapshot.kind,
            remote_id=snapshot.remote_id,
            remote_run_id=snapshot.remote_run_id,
            auth_token=auth_token,
            session_id=snapshot.continue_session_id or snapshot.session_id,
        )
    except Exception as exc:
        log_warning(f"HITL cancel 调度失败 hitl_id={snapshot.hitl_id}: {exc}")


async def _resolve_snapshot_auth_token(snapshot: HitlSnapshot) -> str | None:
    """按快照的 agent_id 还原员工配置并签发取消令牌。

    快照只存 agent_id，需要在本 pod 的注册表还原 ``AgentInfo`` 才能判定
    ``need_auth``；配置缺失时无法确认鉴权要求，按失败处理而不是发出无鉴权请求。

    Raises:
        LookupError: 快照缺少 agent_id，或本 pod 未找到对应员工配置。
        ValueError: 员工需要鉴权但无法生成访问令牌（由统一鉴权入口抛出）。
    """
    from registry.store import InMemoryAgentStore

    if not snapshot.agent_id:
        raise LookupError("快照缺少 agent_id，无法确定鉴权要求")
    agent_info = await InMemoryAgentStore.get_instance().get(snapshot.agent_id)
    if agent_info is None:
        raise LookupError(f"未找到数字员工配置 agent_id={snapshot.agent_id}")
    return await resolve_remote_auth_token(agent_info)


def _resolve_cancel_endpoint(runnable: Any, remote_run_id: str) -> str | None:
    """根据 runnable 类型构造 cancel 端点 URL。

    返回完整 URL 字符串；当 runnable 不属于已知 agno 远程类型，或缺少
    base_url / id 时返回 None，调用方应跳过通知。
    """
    base_url = getattr(runnable, "base_url", None)
    if not base_url:
        return None
    for remote_type, kind, identity_field in (
        (RemoteWorkflow, "workflow", "workflow_id"),
        (RemoteTeam, "team", "team_id"),
        (RemoteAgent, "agent", "agent_id"),
    ):
        if isinstance(runnable, remote_type):
            return _resolve_cancel_url_from_fields(
                endpoint=str(base_url), kind=kind,
                remote_id=getattr(runnable, identity_field, None),
                remote_run_id=remote_run_id,
            )
    return None


async def _post_cancel(
    endpoint: str,
    auth_token: str | None,
    timeout: float,
    session_id: str | None = None,
) -> bool:
    """实际发起 cancel HTTP 请求，返回远端是否接受；失败只打日志。

    ``session_id`` 非空时拼到 endpoint 的 query（``?session_id=...``），把
    远程子智能体本次运行的 session_id 透传给远端——远端数字员工同样部署了
    ``register_cancel_user_context_middleware``，据此在自己的
    ``RunCancelledNotifyEvent`` / ``acancel_run`` 里复用同一套取消归属逻辑，
    与上游→我方 cancel 的 query 契约对称。缺失时安全降级（不带 query）。
    """
    if session_id:
        # endpoint 当前不含既有 query（由 _resolve_cancel_endpoint /
        # strip_remote_endpoint_kind_segment 构造），直接 set query 即可；用
        # urlparse/urlunparse 保正后续若 endpoint 出现 query 也能正确合并。
        parsed = urlparse(endpoint)
        endpoint = urlunparse(
            parsed._replace(query=urlencode({"session_id": session_id}))
        )
    headers: dict[str, str] = {}
    if auth_token:
        headers["Authorization"] = f"Bearer {auth_token}"
    try:
        async with httpx.AsyncClient(timeout=timeout) as client:
            response = await client.post(endpoint, headers=headers)
            if response.is_success:
                log_info(
                    f"notify_remote_cancel.ok endpoint={endpoint} status={response.status_code}"
                )
                return True
            log_warning(
                "notify_remote_cancel.bad_status endpoint=%s status=%s body=%s",
                endpoint,
                response.status_code,
                (response.text or "")[:200],
            )
            return False
    except Exception as exc:  # noqa: BLE001 — 取消通知失败只记日志
        # 注意：httpx 的超时类异常（ConnectTimeout/ReadTimeout 等）str() 为空串，
        # 单独用 ``%s`` 格式化会打印出 ``error=`` 后留空，看起来像"没有异常信息"。
        # 这里额外记录异常类型名，确保空 message 异常也能定位到具体类别。
        log_warning(
            "notify_remote_cancel.error endpoint=%s error_type=%s error=%r",
            endpoint,
            type(exc).__name__,
            exc,
        )
        return False


def schedule_remote_cancel(
    *,
    runnable: Any,
    remote_run_id: str | None,
    auth_token: str | None = None,
    timeout: float = _DEFAULT_TIMEOUT_SECONDS,
    session_id: str | None = None,
) -> asyncio.Task | None:
    """fire-and-forget 触发远端 ``/cancel``，不阻塞调用方。

    返回创建出来的 ``asyncio.Task``，主要用于测试或运维场景需要等待时使用；
    业务路径上**不**应 ``await`` 该 Task，应直接继续本地退出。

    当无法解析端点（例如非 agno 远程 runnable、缺少 remote_run_id）时返回
    None，并打 DEBUG 日志，不视为错误。

    ``session_id`` 为远程子智能体本次运行的 session_id（即启动时传入的
    ``run_session_id`` / 续跑时的 ``continue_session_id``），作为 query 参数
    透传给远端 ``/cancel``（详见 ``_post_cancel``）。由调用方显式传入。
    """
    if not remote_run_id:
        log_debug("notify_remote_cancel.skip reason=missing_remote_run_id")
        return None

    endpoint = _resolve_cancel_endpoint(runnable, remote_run_id)
    if endpoint is None:
        log_debug(
            f"notify_remote_cancel.skip reason=unsupported_runnable type={type(runnable).__name__}"
        )
        return None

    log_info(
        f"notify_remote_cancel.dispatch endpoint={endpoint} remote_run_id={remote_run_id}"
    )
    return asyncio.create_task(
        _post_cancel(endpoint, auth_token, timeout, session_id)
    )


def _resolve_cancel_url_from_fields(
    *,
    endpoint: str | None,
    kind: str,
    remote_id: str | None,
    remote_run_id: str | None,
) -> str | None:
    """用持久化字段拼出 cancel URL；字段缺失或类型未知时返回 None。

    ``endpoint`` 可能带 ``/agents/{id}`` 后缀（snapshot 中直接存），需要剥尾段
    得到 base_url 后拼接 cancel 路径，避免出现
    ``/agents/{id}/agents/{remote_id}/runs/{run_id}/cancel`` 双段错误。
    """
    if not remote_run_id or not endpoint or not remote_id:
        log_debug(
            f"notify_remote_cancel_fields.skip reason=missing_fields "
            f"endpoint={endpoint} kind={kind} remote_id={remote_id} remote_run_id={remote_run_id}"
        )
        return None

    kind_marker = KIND_MARKERS.get(kind)
    if kind_marker is None:
        log_debug(f"notify_remote_cancel_fields.skip reason=unknown_kind kind={kind}")
        return None

    base_url = strip_remote_endpoint_kind_segment(endpoint, kind)
    return f"{base_url}/{kind_marker}/{remote_id}/runs/{remote_run_id}/cancel"


async def notify_remote_cancel_from_fields(
    *,
    endpoint: str | None,
    kind: str,
    remote_id: str | None,
    remote_run_id: str | None,
    auth_token: str | None = None,
    timeout: float = _DEFAULT_TIMEOUT_SECONDS,
    session_id: str | None = None,
) -> bool:
    """await 一次短超时远端取消通知，返回远端是否接受。

    与 ``schedule_remote_cancel_from_fields`` 共用端点解析与请求实现，区别只在
    调用方需要布尔结果：字段缺失、未知类型或请求失败都返回 False，调用方据此
    决定是否提示或重试；不抛异常。

    Args:
        endpoint: 远程 endpoint，可带 ``/agents/{id}`` 等尾段。
        kind: 运行体类型（``agent`` / ``team`` / ``workflow``）。
        remote_id: 远端实体 ID。
        remote_run_id: 真实远端运行 ID；Workflow 使用外层 workflow run ID。
        auth_token: 服务令牌；为空时不带认证头。
        timeout: 取消请求的短超时（秒）。
        session_id: 远端运行的会话 ID，按既有 query 契约透传。

    Returns:
        bool: 远端返回 2xx 时为 True，其余情况为 False。
    """
    cancel_url = _resolve_cancel_url_from_fields(
        endpoint=endpoint,
        kind=kind,
        remote_id=remote_id,
        remote_run_id=remote_run_id,
    )
    if cancel_url is None:
        return False
    log_info(
        f"notify_remote_cancel_fields.dispatch endpoint={cancel_url} remote_run_id={remote_run_id}"
    )
    return await _post_cancel(cancel_url, auth_token, timeout, session_id)


def schedule_remote_cancel_from_fields(
    *,
    endpoint: str,
    kind: str,
    remote_id: str,
    remote_run_id: str | None,
    auth_token: str | None = None,
    timeout: float = _DEFAULT_TIMEOUT_SECONDS,
    session_id: str | None = None,
) -> asyncio.Task | None:
    """fire-and-forget 触发远端 ``/cancel``，只需字段信息无需 runnable 对象。

    用于暂停态（paused）清理场景：此时 runnable 对象不在当前进程中，只能从
    ``HitlSnapshot`` 的持久化字段（endpoint / kind / remote_id / remote_run_id）
    构造 cancel URL 并发送通知。

    设计说明：
    - 不导入 ``HitlSnapshot`` 避免循环依赖：调用方自行从 snapshot 取字段传入。
    - ``kind`` 取值与 snapshot 一致：``agent`` / ``team`` / ``workflow``。
    - ``session_id`` 透传给远端 ``/cancel`` query（详见 ``_post_cancel``）；
      调用方（``schedule_remote_cancel_from_snapshot``）从 snapshot 的 session_id
      字段传入。
    """
    cancel_url = _resolve_cancel_url_from_fields(
        endpoint=endpoint,
        kind=kind,
        remote_id=remote_id,
        remote_run_id=remote_run_id,
    )
    if cancel_url is None:
        return None

    log_info(
        f"notify_remote_cancel_fields.dispatch endpoint={cancel_url} remote_run_id={remote_run_id}"
    )
    return asyncio.create_task(
        _post_cancel(cancel_url, auth_token, timeout, session_id)
    )


__all__ = [
    "notify_remote_cancel_from_fields",
    "schedule_remote_cancel",
    "schedule_remote_cancel_from_fields",
]
