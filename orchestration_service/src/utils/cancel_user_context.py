# coding=utf-8
"""上游 cancel 请求附带的用户信息接收 + 注入自定义事件到事件流 / SSE 流。

设计目标：
- agno 框架的 ``POST /workflows/{workflow_id}/runs/{run_id}/cancel`` 路由签名
  固定，不接收 body/query 参数。本模块以 FastAPI middleware 的形式在请求进入
  agno 路由之前抽取上游传入的 ``user_id`` / ``user_display_name`` /
  ``session_id``。
- 主编排通过鉴权与终态检查后向事件流写入 ``CustomEvent``
  （``custom_event=RunCancelled``），实时订阅者可收到取消触发者信息。
- 不修改 agno 框架源码；不影响 agno 原生 cancel 流程（仍由 agno 的路由调用
  ``acancel_run``）。

职责边界：这里只接收请求上下文、发布用户审计并暂存待持久化通知，不控制执行体
停止或数据库终态。取消来源的跨协程传递属于 cancel_registry，跨 pod 审计恢复
和最终保存属于 workflow.cancellation_persistence；ContextVar 不能代替这两者。

其他可选方案（已放弃）：
- 自定义新路由 ``POST /api/cancel``：对前端侵入更大；本方案保持原 URL 不变，
  仅扩展 query 参数。
- 自定义 ``BaseRunCancellationManager``：能在 cancel_run 中拿到 run_id 但拿不到
  HTTP 上下文（user_id 等），仍然需要先经过 middleware 拿参数；放弃以减少层数。
"""

from __future__ import annotations

import re
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Optional

from fastapi import FastAPI, Request

from agno.run.workflow import CustomEvent
from agno.utils.log import log_debug, log_info, log_warning


# 由 cancel 中间件在路由分发前 set、分发后 reset：让 ``acancel_run`` 内部能反查
# 出本次取消请求所属的 ``session_id``。FastAPI 在同一个 asyncio task 上链式
# 调用 middleware → route handler，所以 ContextVar 天然在该协程内透传，且
# 与并发请求隔离，无需额外加锁。
#
# 为什么不直接通过函数参数：agno 框架的 ``cancel_workflow_run`` 路由签名固定，
# 不接收 query / body 参数；想透传必须借用进程级或协程级的隐式上下文。
# 选 ContextVar 而不是模块级 dict[run_id]：避免在异常 / 早返回路径下
# 漏 pop 导致旧 run_id 残留。
_CANCEL_SESSION_ID_VAR: ContextVar[Optional[str]] = ContextVar(
    "cancel_session_id", default=None
)
_CANCEL_USER_ID_VAR: ContextVar[Optional[str]] = ContextVar(
    "cancel_user_id", default=None
)
_CANCEL_USER_DISPLAY_NAME_VAR: ContextVar[Optional[str]] = ContextVar(
    "cancel_user_display_name", default=None
)
# 取消原因：由取消流程在调用 ``acancel_run`` 前绑定，使 ``_handle_run_cancelled``
# 上报 ``cancelled`` 任务状态时能携带 reason，便于后端区分取消来源。两条绑定路径：
# - HITL 超时 reaper：内部协程用 ``bind_cancel_reason("hitl timeout")`` 绑定；
# - 用户主动 /cancel：HTTP 中间件按 query 是否带 user_id 绑定
#   ``"user {user_id} cancelled"`` 或 ``"hitl timeout"``。
# ``_handle_run_cancelled`` 与 ``mark_cancelled`` 经 ``get_cancel_reason()`` 读取，
# 进而透传到两次 ``sync_task_activity`` 上报。reaper 不走中间件，两路径天然隔离。
# 选 ContextVar 而非函数参数，原因与 ``_CANCEL_SESSION_ID_VAR`` 一致：注入的
# ``cancel_workflow_fn`` 回调签名被刻意固定为 ``(workflow_run_id)``，不便加参数。
_CANCEL_REASON_VAR: ContextVar[Optional[str]] = ContextVar(
    "cancel_reason", default=None
)
_CANCEL_SOURCE_VAR: ContextVar[str | None] = ContextVar("cancel_source", default=None)
_CANCEL_NOTIFY_DEFERRED_VAR: ContextVar[bool] = ContextVar("cancel_notify_deferred", default=False)


def get_cancel_source() -> str | None:
    """返回取消事实的明确来源，不从对外展示原因反推。"""
    return _CANCEL_SOURCE_VAR.get()


def get_cancel_session_id() -> Optional[str]:
    """返回当前 cancel 请求 query 中的 ``session_id``（如果在 cancel 协程内）。

    返回值仅在 ``register_cancel_user_context_middleware`` 拦截到的 cancel
    请求处理协程中有效；其它协程读到的均为 ``None``。
    """
    return _CANCEL_SESSION_ID_VAR.get()


@contextmanager
def bind_cancel_session_id(session_id: Optional[str]):
    """为内部取消流程临时绑定 session_id，并在结束后恢复原上下文。

    Args:
        session_id: 需要绑定的工作流会话 ID。

    Yields:
        当前已绑定 cancel session_id 的执行上下文。
    """
    token = _CANCEL_SESSION_ID_VAR.set(session_id)
    try:
        yield
    finally:
        _CANCEL_SESSION_ID_VAR.reset(token)


def get_cancel_reason() -> Optional[str]:
    """返回当前取消流程绑定的 reason（若在绑定的协程上下文内）。

    典型场景：
    - HITL 超时 reaper 在调用 ``acancel_run`` 前绑定 ``"hitl timeout"``；
    - 用户主动 /cancel 由中间件按是否带 user_id 绑定
      ``"user {user_id} cancelled"`` 或 ``"hitl timeout"``。
    ``_handle_run_cancelled`` 据此向上报请求透传 reason。
    """
    return _CANCEL_REASON_VAR.get()


@contextmanager
def bind_cancel_reason(reason: Optional[str], *, source: str | None = None):
    """为内部取消流程临时绑定 reason，并在结束后恢复原上下文。

    Args:
        reason: 取消原因（如 ``"hitl timeout"``）。``None`` 表示不携带 reason。
        source: 明确来源；未提供时保留外层来源，不从文案反推。

    Yields:
        当前已绑定 cancel reason 的执行上下文。
    """
    token = _CANCEL_REASON_VAR.set(reason)
    source_token = _CANCEL_SOURCE_VAR.set(source) if source is not None else None
    try:
        yield
    finally:
        _CANCEL_REASON_VAR.reset(token)
        if source_token is not None:
            _CANCEL_SOURCE_VAR.reset(source_token)


def get_cancel_user_id() -> Optional[str]:
    """返回当前 cancel 请求 query 中的 ``user_id``（如果在 cancel 协程内）。"""
    return _CANCEL_USER_ID_VAR.get()


def get_cancel_user_display_name() -> Optional[str]:
    """返回当前 cancel 请求 query 中的 ``user_display_name``（如果在 cancel 协程内）。"""
    return _CANCEL_USER_DISPLAY_NAME_VAR.get()


@dataclass
class RunCancelledNotifyEvent(CustomEvent):
    """上游 cancel 请求触发的取消通知事件。

    继承 agno ``CustomEvent``，确保被事件流 / 历史回放等通用通道
    按 ``CustomEvent`` 处理；通过 ``custom_event`` 字段固定标识为
    ``"RunCancelled"``，前端据此识别这条事件并展示取消触发者。

    Attributes:
        custom_event: 固定值 ``"RunCancelled"``，与上游约定的事件类型标识。
        user_id: 触发取消的用户 ID。
        user_display_name: 触发取消的用户显示名（可选）。

    说明：
    - ``run_id`` / ``session_id`` / ``created_at`` / ``event`` 等字段由父链
      ``BaseWorkflowRunOutputEvent`` 提供，无需在本类重复声明。
    - 不重写 ``__init__``：父类 ``CustomEvent.__init__`` 是 ``**kwargs``-setattr
      风格，会跳过 dataclass 字段的默认值初始化（``created_at`` 等会缺失）。
      本类作为 ``@dataclass``，由装饰器为我们重新生成包含所有继承字段默认值的
      ``__init__``，避免该问题。
    """

    custom_event: str = "RunCancelled"
    user_id: Optional[str] = None
    user_display_name: Optional[str] = None

# 路径形如：
#   /workflows/{workflow_id}/runs/{run_id}/cancel
#   /agents/{agent_id}/runs/{run_id}/cancel
#   /teams/{team_id}/runs/{run_id}/cancel
# 当前编排链路只暴露 workflow，但保留对 agents/teams 的兼容，避免后续新增路由时遗漏。
_CANCEL_PATH_RE = re.compile(
    r"^/(?P<scope>workflows|agents|teams)/(?P<component_id>[^/]+)/runs/(?P<run_id>[^/]+)/cancel/?$"
)


# 待持久化的 RunCancelledNotifyEvent 暂存区。
# key: run_id, value: RunCancelledNotifyEvent 实例。
# 由中间件在收到 cancel 请求时写入，由 EventStorageFilterMixin 在
# save_session / asave_session 中消费并清除。使用模块级 dict 而非
# ContextVar 是因为事件流 add_event（中间件协程）与
# asave_session（后台任务协程）不在同一个 ContextVar 作用域内。
_PENDING_CANCEL_NOTIFY: dict[str, RunCancelledNotifyEvent] = {}


def pop_pending_cancel_notify_event(run_id: str) -> RunCancelledNotifyEvent | None:
    """获取并移除指定 run_id 对应的待持久化 RunCancelledNotifyEvent。

    Args:
        run_id: 工作流 run_id。

    Returns:
        若存在则返回事件实例，否则返回 None。
    """
    return _PENDING_CANCEL_NOTIFY.pop(run_id, None)


def get_pending_cancel_notify_event(run_id: str) -> RunCancelledNotifyEvent | None:
    """读取待持久化取消通知；写库成功后再由消费者移除，失败时保留以便重试。"""
    return _PENDING_CANCEL_NOTIFY.get(run_id)


async def _emit_run_cancelled_event(
    *,
    run_id: str,
    session_id: Optional[str],
    user_id: str,
    user_display_name: Optional[str],
) -> None:
    """向事件流写入一条 ``RunCancelled`` 自定义事件，并暂存待落库。

    事件字段（与上游约定）：
        - custom_event: 固定 ``"RunCancelled"``
        - user_id
        - user_display_name
        - session_id
        - run_id

    两条持久化路径：
    1. 写入事件流：支持 ``/runs/{run_id}/resume`` 重连时立即回放，
       不等待 DB 落盘。
    2. 暂存到 ``_PENDING_CANCEL_NOTIFY``：由 ``EventStorageFilterMixin``
       在下一次 save_session / asave_session 时注入到 events 列表一并落库，
       保证取消触发者信息随 session 持久化到数据库。

    仅写入事件流和暂存区，不推送 SSE / WebSocket：
    - SSE 通道在 cancel 触发后即将随 run 终止而关闭，重复推送意义不大。

    任何异常都被吞掉（仅日志），因为 cancel 主流程已经/即将由 agno 处理，
    自定义事件只是附加通知，不应阻塞或失败 cancel 主流程。
    """
    try:
        from utils.event_stream import get_run_event_stream

        # 使用项目内定义的 RunCancelledNotifyEvent（继承自 agno CustomEvent），
        # 既复用了 agno CustomEvent 的事件序列化 / 事件流通道，又便于在项目
        # 内类型层面识别 "取消通知" 这一具体子类。
        event = RunCancelledNotifyEvent(
            run_id=run_id,
            session_id=session_id,
            user_id=user_id,
            user_display_name=user_display_name,
        )

        await get_run_event_stream().add_event(run_id, event)
        _PENDING_CANCEL_NOTIFY[run_id] = event

        log_info(
            f"RunCancelled custom event buffered and staged for persistence: "
            f"run_id={run_id} session_id={session_id} user_id={user_id}"
        )
    except Exception as e:
        log_warning(
            "Failed to buffer RunCancelled custom event: %s (run_id=%s)",
            e,
            run_id,
        )


def register_cancel_user_context_middleware(
    app: FastAPI, *, deferred_workflow_id: str | None = None,
) -> None:
    """向 FastAPI app 注册 cancel 请求拦截 middleware。

    必须在 ``agent_os.get_app()`` 拿到 app 之后调用，建议紧跟其后注册，
    保证 middleware 包裹了 agno 的 cancel 路由。
    deferred_workflow_id 只指定主编排，其他工作流和组件保留原有通知时机。
    """

    @app.middleware("http")
    async def _cancel_user_context_middleware(request: Request, call_next):
        # 只在 POST /…/runs/{run_id}/cancel 上做事；其它请求零开销直通。
        if request.method != "POST":
            return await call_next(request)

        match = _CANCEL_PATH_RE.match(request.url.path)
        if not match:
            return await call_next(request)

        run_id = match.group("run_id")
        params = request.query_params
        user_id = params.get("user_id")
        user_display_name = params.get("user_display_name")
        session_id = params.get("session_id")

        # 主动 /cancel 上报 reason：有 user_id 说明是具体用户触发，上报
        # ``"user {user_id} cancelled"``；无 user_id（兼容旧调用方或匿名取消）
        # 归为 ``"hitl timeout"``，与 HITL 超时 reaper 路径的 reason 文案一致，
        # 便于后端统一区分"有人主动取消"与"超时自动取消"。
        cancel_reason = (
            f"user {user_id} cancelled" if user_id else "hitl timeout"
        )

        deferred = (
            match.group("scope") == "workflows"
            and match.group("component_id") == deferred_workflow_id
        )
        # 仅主编排延后发布；其他工作流、智能体和团队保留原有通知行为。
        if user_id and not deferred:
            await _emit_run_cancelled_event(
                run_id=run_id,
                session_id=session_id,
                user_id=user_id,
                user_display_name=user_display_name,
            )
        elif not user_id:
            log_debug(
                f"cancel request without user_id, skip RunCancelled event: path={request.url.path}"
            )

        # 把 session_id / user_id / user_display_name / reason 写入协程级 ContextVar，
        # 使 ``OrchestrationWorkflow.acancel_run`` 内部能反查到取消请求的上下文。
        # 前端约定 cancel 请求的 query 携带这些参数，缺失时（兼容旧调用方）安全降级。
        # reason 经 ``get_cancel_reason()`` 被 ``_handle_run_cancelled`` 与
        # ``mark_cancelled`` 读取，进而透传到两次 ``sync_task_activity`` 上报。
        token_session = _CANCEL_SESSION_ID_VAR.set(session_id)
        token_user = _CANCEL_USER_ID_VAR.set(user_id)
        token_display = _CANCEL_USER_DISPLAY_NAME_VAR.set(user_display_name)
        token_reason = _CANCEL_REASON_VAR.set(cancel_reason)
        token_source = _CANCEL_SOURCE_VAR.set("user_cancelled" if user_id else "cancelled")
        token_notify = _CANCEL_NOTIFY_DEFERRED_VAR.set(deferred)
        try:
            # 透传到 agno 原生 cancel handler，正常完成 acancel_run 流程。
            return await call_next(request)
        finally:
            _CANCEL_SESSION_ID_VAR.reset(token_session)
            _CANCEL_USER_ID_VAR.reset(token_user)
            _CANCEL_USER_DISPLAY_NAME_VAR.reset(token_display)
            _CANCEL_REASON_VAR.reset(token_reason)
            _CANCEL_SOURCE_VAR.reset(token_source)
            _CANCEL_NOTIFY_DEFERRED_VAR.reset(token_notify)


async def publish_workflow_cancel_notification(run_id: str) -> None:
    """在工作流接受取消后发布触发者信息；无用户身份的内部取消不生成用户通知。"""
    user_id = get_cancel_user_id()
    if user_id and _CANCEL_NOTIFY_DEFERRED_VAR.get():
        await _emit_run_cancelled_event(
            run_id=run_id,
            session_id=get_cancel_session_id(),
            user_id=user_id,
            user_display_name=get_cancel_user_display_name(),
        )
