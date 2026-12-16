# coding=utf-8
"""Webhook 派单可观测日志。

记录派单过程：标准化事件摘要、是否加载辅助 skill（及 skill_id）、决策 Agent 输出
的任务决策列表、候选员工数、决策理由。会话创建 step 的跳过/创建结果由该 step 自身
记录（见 steps.create_sessions_step）。
"""

from __future__ import annotations

from typing import Any

from agno.utils.log import log_info

from webhook_dispatch.contracts import TaskDispatchDecision, WebhookEvent


def log_dispatch(
    *,
    event: WebhookEvent,
    decision: TaskDispatchDecision,
    skill_ids: list[str],
    candidates: list[Any],
) -> None:
    """记录一次派单决策的可观测信息。

    Args:
        event: 标准化事件。
        decision: 决策 Agent 输出的任务决策。
        skill_ids: 本次加载的辅助 skill_id 列表（空表示未加载 skill）。
        candidates: 注入决策 Agent 的候选数字员工列表。
    """
    log_info(
        f"Webhook dispatch 决策完成 subject_id={event.subject_id} event_type={event.event_type} "
        f"skill_loaded={bool(skill_ids)} skill_ids={skill_ids} candidate_count={len(candidates)} "
        f"decision_items={len(decision.items)} reason={decision.reason}"
    )
    for item in decision.items:
        log_info(
            f"Webhook dispatch 决策条目 subject_id={event.subject_id} agent_id={item.agent_id} task={item.task}"
        )


def log_dispatch_result(
    *,
    event: WebhookEvent,
    session_ids: list[str],
    skipped: list[dict[str, str]],
) -> None:
    """记录会话创建 step 的派单结果（spec webhook-worker-dispatch 要求的可观测项）。

    Args:
        event: 标准化事件。
        session_ids: 实际创建成功的 QA 会话 session_id 列表。
        skipped: 被跳过的 agent（离线/不可见/重复/失败）及原因。
    """
    log_info(
        f"Webhook dispatch 派单结果 subject_id={event.subject_id} created={len(session_ids)} skipped={len(skipped)} session_ids={session_ids}"
    )
    for skipped_item in skipped:
        log_info(
            f"Webhook dispatch 跳过条目 subject_id={event.subject_id} agent_id={skipped_item.get('agent_id')} reason={skipped_item.get('reason')}"
        )


__all__ = ["log_dispatch", "log_dispatch_result"]
