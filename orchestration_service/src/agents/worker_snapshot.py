"""主 Agent 本轮员工快照及旧计划的准入规则。"""

from typing import Any

from agno.models.message import Message

from digital_worker.followup import is_followup_step
from schema.agent_info import AgentInfo

WORKER_SNAPSHOT_DEPENDENCY = "_orchestration_worker_snapshot"
WORKER_HISTORY_DEPENDENCY = "_orchestration_worker_history"
WORKER_STATE_KEY = "_session_agents"
WORKER_NOTICE_NAME = "available_agents"


def latest_worker_notice(messages: list[Message]) -> Message | None:
    """返回最近一条由主 Agent 发出的名单通知。"""
    return next(
        (
            message for message in reversed(messages)
            if message.role == "user" and message.name == WORKER_NOTICE_NAME
            and isinstance(message.content, str)
        ),
        None,
    )


def same_worker_notice(previous: Message | None, current: Message) -> bool:
    """忽略员工顺序，比较模型可见的员工条目。"""
    if (
        previous is None
        or not isinstance(previous.content, str)
        or not isinstance(current.content, str)
    ):
        return False
    return set(previous.content.splitlines()) == set(current.content.splitlines())


def capture_worker_snapshot(state: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """独立保存本轮启用的员工，隔离 Agno 的递归会话合并。"""
    snapshot = {}
    for agent_id, raw_agent in (state.get(WORKER_STATE_KEY) or {}).items():
        agent = AgentInfo.model_validate(raw_agent)
        if agent.status == "ENABLED" and agent.agent_id == agent_id:
            snapshot[agent_id] = agent.to_internal_state()
    return snapshot


def resume_worker_snapshot(
    paused_state: dict[str, Any], live_state: dict[str, Any]
) -> dict[str, dict[str, Any]]:
    """续跑保留暂停轮的范围，并应用已知的本轮名单收缩。"""
    live = capture_worker_snapshot(live_state)
    if WORKER_STATE_KEY not in paused_state:
        return live
    paused = capture_worker_snapshot(paused_state)
    if WORKER_STATE_KEY not in live_state:
        return paused
    return {agent_id: live[agent_id] for agent_id in paused if agent_id in live}


def apply_worker_snapshot(
    state: dict[str, Any], snapshot: dict[str, dict[str, Any]]
) -> None:
    """整份覆盖名单并清除可执行步骤的失效委派。"""
    state[WORKER_STATE_KEY] = snapshot
    plan_state = state.get("task_toolkit_state") or {}
    for step in plan_state.get("plan_steps") or []:
        if step.get("status") not in {"pending", "retry"} or is_followup_step(step):
            continue
        candidates = step.get("candidate_agent_ids")
        if isinstance(candidates, list):
            step["candidate_agent_ids"] = [
                candidate for candidate in candidates if candidate in snapshot
            ]
        if step.get("agent_id") not in snapshot:
            step["agent_id"] = ""
