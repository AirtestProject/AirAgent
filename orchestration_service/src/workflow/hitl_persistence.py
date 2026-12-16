# coding=utf-8
"""将远程 HITL 审计事实立即记录到父工作流运行中。

原本只在 ``OrchestrationWorkflow._persist_remote_hitl_event`` 内部实现，现抽到独立
模块：HITL 审计事件（``RemoteAgentHITLResumedEvent`` / ``RemoteAgentHITLRequestEvent``）
落库的逻辑不绑定具体调用方，否则 ``/api/runs/{run_id}/events`` 等接口看不到完整的
HITL 审计事件。

抽函数到独立模块的原因：
- 业务逻辑无状态——只依赖 ``aget_session`` / ``asave_run`` 两个 callable，
  以及 ``session_id`` / ``run_id``
- 避免循环导入：本模块只依赖 ``agno.utils.log``，由调用方注入所有外部能力

agno 3.x 起 run 不再随 session 行落库（``upsert_session`` 走
``session.to_dict(include_runs=False)``），run 由框架单独写 runs 表，因此注入的是
``Workflow.asave_run``（单 run 写入口），继续只保存 session 会静默丢掉这些 HITL
审计事件。
"""

from __future__ import annotations

from typing import Any, Awaitable, Callable

from agno.utils.log import log_warning


def _event_field(event: Any, name: str, default: Any = None) -> Any:
    """读取事件字段，兼容对象事件与历史持久化后的 dict 事件。"""
    if isinstance(event, dict):
        return event.get(name, default)
    return getattr(event, name, default)


def _contains_remote_hitl_event(events: list[Any], event: Any) -> bool:
    """判断 run.events 中是否已有同一个远程 HITL 审计事件。"""
    custom_event = _event_field(event, "custom_event", "")
    hitl_id = _event_field(event, "hitl_id", "")
    if not custom_event or not hitl_id:
        return False
    for existing in events:
        if (
            _event_field(existing, "custom_event", "") == custom_event
            and _event_field(existing, "hitl_id", "") == hitl_id
        ):
            return True
    return False


async def persist_remote_hitl_event_to_run(
    event: Any,
    *,
    session_id: str | None,
    run_id: str | None,
    aget_session: Callable[..., Awaitable[Any]],
    asave_run: Callable[..., Awaitable[None]],
) -> None:
    """远程 HITL 事件到达时立即写入当前 workflow run。

    远程子智能体 HITL 不会让顶层 workflow 进入 paused 状态，主流程会阻塞在工具内部
    等待用户响应。agno 默认只在 workflow 结束或真正 paused 时保存
    ``WorkflowRunOutput.events``，因此请求/恢复事件如果不主动落库，等待期间从 DB
    读取 run 会看不到本次 HITL，异常退出时也可能丢失。

    Args:
        event: 待落库的事件对象，必须含 ``custom_event`` ∈ {"RemoteAgentHITLRequest",
            "RemoteAgentHITLResumed"} 与 ``hitl_id`` 字段。
        session_id: 会话 ID；若为 None 则从 event 字段回退。
        run_id: workflow run ID；若为 None 则从 event 字段（``workflow_run_id`` /
            ``run_id``）回退。
        aget_session: 异步获取 session 的 callable，签名为 ``(session_id=...)``。
        asave_run: 异步保存单个 run 的 callable，签名为
            ``(run, *, session_id, user_id=None)``；生产路径注入
            ``workflow.run_persistence.asave_workflow_run`` 的偏函数（同步 DB 下写库
            不阻塞事件循环）。
    """
    custom_event = getattr(event, "custom_event", "") or ""
    if custom_event not in {"RemoteAgentHITLRequest", "RemoteAgentHITLResumed"}:
        return
    effective_session_id = session_id or getattr(event, "session_id", None)
    effective_run_id = (
        getattr(event, "workflow_run_id", None)
        or getattr(event, "run_id", None)
        or run_id
    )
    if not effective_session_id or not effective_run_id:
        return

    try:
        session = await aget_session(session_id=effective_session_id)
        if session is None:
            return

        target_run = None
        for item in getattr(session, "runs", None) or []:
            if getattr(item, "run_id", None) == effective_run_id:
                target_run = item
                break
        if target_run is None:
            return

        if target_run.events is None:
            target_run.events = []
        if not _contains_remote_hitl_event(target_run.events, event):
            target_run.events.append(event)
            await asave_run(
                target_run,
                session_id=effective_session_id,
                user_id=getattr(target_run, "user_id", None)
                or getattr(session, "user_id", None),
            )
    except Exception as exc:  # noqa: BLE001
        log_warning(
            "persist_remote_hitl_event_failed run_id=%s session_id=%s "
            "custom_event=%s error=%s",
            effective_run_id,
            effective_session_id,
            custom_event,
            exc,
        )
