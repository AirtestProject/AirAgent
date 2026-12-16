"""取消的持久化适配：原子收口、用户审计补齐与发布前保存。

框架负责活跃执行体的取消落库，但不了解项目的共享 SSE 审计和无执行体的 HITL
收口。取消请求只能条件追加数据库最新行；执行体才能保存完整正文与步骤输出。
审计恢复只服务于这两条写入路径，因此放在同一模块，不另建审计存储或状态机。
"""

from typing import Any

from agno.run.base import RunStatus
from agno.utils.log import log_warning

from utils.cancel_user_context import (
    get_pending_cancel_notify_event,
    pop_pending_cancel_notify_event,
)
from utils.event_payload import event_to_dict
from utils.event_stream import get_run_event_stream
from workflow.run_persistence import afinalize_workflow_run, asave_workflow_run


async def restore_cancel_audit(run: Any) -> None:
    """为待保存运行补齐共享取消审计；不从事件流恢复正文或推断运行状态。"""
    from workflow.event_storage_filter import restore_custom_event_for_storage

    run_id = getattr(run, "run_id", None)
    if not run_id:
        return
    notifications = []
    try:
        notifications = [
            event for _, event in await get_run_event_stream().replay(run_id)
            if getattr(event, "run_id", None) == run_id
            and getattr(event, "custom_event", None) == "RunCancelled"
        ]
    except Exception as exc:
        log_warning(f"取消审计回放失败 run_id={run_id}: {exc}")
    pending = get_pending_cancel_notify_event(run_id)
    if pending is not None:
        notifications.append(pending)
    events = list(getattr(run, "events", None) or [])
    for notification in notifications:
        notification = restore_custom_event_for_storage(notification)
        identity = (
            notification.created_at,
            getattr(notification, "user_id", None),
            getattr(notification, "user_display_name", None),
            getattr(notification, "event_index", None),
        )
        if any(
            getattr(stored, "custom_event", None) == "RunCancelled"
            and (
                stored.created_at,
                getattr(stored, "user_id", None),
                getattr(stored, "user_display_name", None),
                getattr(stored, "event_index", None),
            ) == identity
            for stored in events
        ):
            continue
        position = next((
            index for index, stored in enumerate(events)
            if getattr(stored, "event", None) == "WorkflowCancelled"
            and getattr(stored, "run_id", None) == run_id
        ), len(events))
        events.insert(position, notification)
    if isinstance(getattr(run, "events", None), list):
        run.events[:] = events
    else:
        run.events = events


async def persist_cancel_request(workflow: Any, run: Any, event: Any) -> bool:
    """仅收口暂停、排队或失联运行；状态守卫基于事务内最新行，不保存会话。"""
    run_id = run.run_id
    observed_status = RunStatus(str(getattr(run.status, "value", run.status)).upper())
    await restore_cancel_audit(run)
    pending = get_pending_cancel_notify_event(run_id)
    events = [
        event_to_dict(item) for item in run.events or []
        if getattr(item, "custom_event", None) == "RunCancelled"
    ] + [event_to_dict(event)]
    if workflow.db is None:
        updated = True
    else:
        updated = await afinalize_workflow_run(
            workflow, session_id=run.session_id, run_id=run_id,
            user_id=getattr(run, "user_id", None),
            status=RunStatus.cancelled, reason="", markers={},
            expected_statuses=(observed_status,),
            events=events,
        )
    if updated and pending is not None:
        pop_pending_cancel_notify_event(run_id)
    return updated


async def persist_owner_cancel_event(workflow: Any, run: Any, event: Any) -> None:
    """取消终态发布前保存 owner 的完整运行，补齐框架先落库后生成终态事件的缺口。"""
    if (
        run is not None
        and getattr(run, "status", None) == RunStatus.cancelled
        and getattr(event, "run_id", None) == getattr(run, "run_id", None)
        and getattr(event, "event", "") == "WorkflowCancelled"
        and getattr(run, "session_id", None)
        and workflow.db is not None
    ):
        await restore_cancel_audit(run)
        await asave_workflow_run(
            workflow, run, session_id=run.session_id,
            user_id=getattr(run, "user_id", None),
        )
