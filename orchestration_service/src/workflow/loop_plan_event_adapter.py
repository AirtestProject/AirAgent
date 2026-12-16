# coding=utf-8
"""Loop 模式计划事件适配工具集。

OrchestrationWorkflow（工作流层）与 DigitalWorkerProxyAgent（Agent 层）都需要把
loop 编排 Agent 产出的 ``PlanUpdated`` / ``PlanStepStarted`` / ``PlanStepCompleted``
事件映射成前端约定的 ``PlanExecutor*`` 事件流。两处的事件循环结构差异较大
（一个对工作流事件流，一个对 Agent 事件流；后者还要联动 ``TaskActivityTracker``），
但其中三件事是完全重复的：

1. 从 ``PlanUpdated.steps`` 中读取每个步骤的 ``step_id`` / ``description`` / ``agent_id``，
   维护 step → description / step → agent 的映射。
2. 把 ``PlanStepStarted`` 改写为 ``PlanExecutorNodeStarted``，附带 description。
3. 把 ``PlanStepCompleted`` 改写为 ``PlanExecutorNodeCompleted``，附带 description / status。

把这些共享逻辑抽到本模块，让两个调用方都能复用，避免修改某一处时遗忘另一处。
更复杂的活动跟踪、HITL 状态同步逻辑仍由各自模块自己持有。
"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel

from schema.task_events import PlanUpdatedEvent
from schema.workflow_events import PlanExecutorNodeEvent


class PlanStepBookkeeping:
    """记录 ``PlanUpdated`` 携带的步骤信息。

    供后续 ``PlanStep*`` 事件转换为 ``PlanExecutor*`` 时回填 ``description`` /
    ``agent_id``，使前端可以在事件流中看到完整的步骤上下文。
    同时也维护步骤的执行状态和计划元信息，用于在步骤完成时构造
    ``PlanUpdatedEvent`` 通知前端最新的计划状态。
    """

    def __init__(self) -> None:
        self._descriptions: dict[str, str] = {}
        self._agents: dict[str, str] = {}
        self._statuses: dict[str, str] = {}
        self._depends_on: dict[str, list[str]] = {}
        self._plan_id: str = ""
        self._goal: str = ""

    def remember(self, plan_updated_event: Any) -> None:
        """从 ``PlanUpdated`` 事件中读取所有步骤信息并记录。

        每次收到 ``PlanUpdated`` 事件时全量重置步骤数据，确保始终反映最新的
        计划状态（支持 ``task_update_plan_tool`` 动态更新计划）。
        同时保留由 ``set_status()`` 记录的实际执行状态，避免被计划中的状态覆盖。

        兼容 ``BaseModel`` / ``dict`` / 任意带属性对象三种形态，避免上游事件
        在不同序列化阶段产生不一致的 step 表示导致的丢字段问题。
        """
        # 记录计划级别的元信息。历史 run 从数据库反序列化后可能是 dict，
        # continue 恢复时必须兼容这种形态，否则无法重建暂停前的计划。
        if isinstance(plan_updated_event, dict):
            event_data = plan_updated_event
        else:
            event_data = None

        if event_data is not None:
            raw_plan_id = event_data.get("plan_id")
            raw_goal = event_data.get("goal")
        else:
            raw_plan_id = getattr(plan_updated_event, "plan_id", "")
            raw_goal = getattr(plan_updated_event, "goal", "")

        plan_id = str(raw_plan_id or "")
        if plan_id:
            self._plan_id = plan_id
        goal = str(raw_goal or "")
        if goal:
            self._goal = goal

        # 保存当前由 set_status() 记录的实际执行状态，避免被计划更新覆盖
        preserved_statuses = dict(self._statuses)

        # 全量重置步骤级别数据，以最新计划为准
        self._descriptions.clear()
        self._agents.clear()
        self._depends_on.clear()
        self._statuses.clear()

        steps = (
            event_data.get("steps")
            if event_data is not None
            else getattr(plan_updated_event, "steps", [])
        )
        for step in steps or []:
            if isinstance(step, BaseModel):
                data = step.model_dump(mode="json")
            elif isinstance(step, dict):
                data = step
            else:
                data = {
                    "step_id": getattr(step, "step_id", ""),
                    "description": getattr(step, "description", ""),
                    "agent_id": getattr(step, "agent_id", ""),
                }
            step_id = str(data.get("step_id", "") or "")
            if not step_id:
                continue
            self._descriptions[step_id] = str(data.get("description", "") or "")
            # 兜底使用 step_id 本身：少数旧事件没有 agent_id，前端展示 agent
            # 列时可以避免出现空串。
            self._agents[step_id] = str(data.get("agent_id", "") or step_id)
            depends_on = data.get("depends_on", [])
            if depends_on:
                self._depends_on[step_id] = list(depends_on)
            self._statuses[step_id] = str(data.get("status", "") or "pending")

        # 恢复实际执行状态：set_status() 记录的值是实际执行事件的真实状态，
        # 优先级高于 PlanUpdated 中计划层面的状态
        for sid, status in preserved_statuses.items():
            if sid in self._statuses:
                self._statuses[sid] = status

    def set_status(self, step_id: str, status: str) -> None:
        """更新指定步骤的执行状态。"""
        if step_id:
            self._statuses[step_id] = status

    def build_plan_updated_event(self, *, run_id: str | None = None) -> PlanUpdatedEvent:
        """基于当前记录的步骤信息构造 ``PlanUpdatedEvent``。

        Args:
            run_id: 工作流 run_id，用于事件关联。

        Returns:
            PlanUpdatedEvent: 携带所有已知步骤最新状态的计划更新事件。
        """
        steps = []
        for step_id in self._descriptions:
            steps.append({
                "step_id": step_id,
                "description": self._descriptions.get(step_id, ""),
                "agent_id": self._agents.get(step_id, step_id),
                "status": self._statuses.get(step_id, "pending"),
                "depends_on": self._depends_on.get(step_id, []),
            })
        return PlanUpdatedEvent(
            run_id=run_id,
            plan_id=self._plan_id,
            steps=steps,
            goal=self._goal,
        )

    def description_of(self, step_id: str) -> str:
        """返回步骤描述；未登记时返回空串。"""
        return self._descriptions.get(step_id, "")

    def agent_of(self, step_id: str) -> str:
        """返回步骤的最终 agent_id；未登记时返回 step_id 自身。"""
        return self._agents.get(step_id, step_id)

    @property
    def descriptions(self) -> dict[str, str]:
        """暴露内部映射给需要直接迭代的调用方。"""
        return self._descriptions

    @property
    def agents(self) -> dict[str, str]:
        """暴露内部映射给需要直接迭代的调用方。"""
        return self._agents


def step_id_of(event: Any) -> str:
    """从事件中提取 ``step_id``，不存在时返回空串。"""
    return str(getattr(event, "step_id", "") or "")


def to_plan_executor_node_started(
    *,
    step_id: str,
    bookkeeping: PlanStepBookkeeping,
    created_at: int | None = None,
    run_id: str | None = None,
) -> PlanExecutorNodeEvent:
    """统一构造 ``PlanExecutorNodeStarted`` 事件。"""
    return PlanExecutorNodeEvent(
        custom_event="PlanExecutorNodeStarted",
        plan_id=step_id,
        plan_description=bookkeeping.description_of(step_id),
        created_at=created_at,
        run_id=run_id,
    )


def to_plan_executor_node_completed(
    *,
    step_id: str,
    bookkeeping: PlanStepBookkeeping,
    node_status: str | None = None,
    created_at: int | None = None,
    run_id: str | None = None,
    remote_run_id: str | None = None,
) -> PlanExecutorNodeEvent:
    """统一构造 ``PlanExecutorNodeCompleted`` 事件。"""
    return PlanExecutorNodeEvent(
        custom_event="PlanExecutorNodeCompleted",
        plan_id=step_id,
        plan_description=bookkeeping.description_of(step_id),
        node_status=node_status,
        created_at=created_at,
        run_id=run_id,
        remote_run_id=remote_run_id,
    )
