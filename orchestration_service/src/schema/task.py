from __future__ import annotations

from datetime import datetime
from functools import cached_property
from typing import Any, Literal

from dataclasses import dataclass

from pydantic import BaseModel, Field, HttpUrl, model_validator


class InputPart(BaseModel):
    type: Literal["text", "image", "file"]
    text: str | None = None
    uri: HttpUrl | None = None
    mime_type: str | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)

    @model_validator(mode="after")
    def validate_payload(self) -> "InputPart":
        if self.type == "text" and not self.text:
            raise ValueError("text input must provide text")
        if self.type in {"image", "file"} and not self.uri:
            raise ValueError("image/file input must provide uri")
        return self


class TaskConstraint(BaseModel):
    timeout_ms: int = Field(default=30000, gt=0)
    max_cost: float | None = Field(default=None, gt=0)
    max_tokens: int | None = Field(default=None, gt=0)
    response_language: str = "zh-CN"
    output_schema: str | None = None


class TaskContext(BaseModel):
    trace_id: str
    request_id: str
    session_id: str | None = None
    user_id: str | None = None
    source: Literal["api", "chat", "webhook"] = "api"
    inputs: list[InputPart]
    constraints: TaskConstraint = Field(default_factory=TaskConstraint)
    metadata: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime = Field(default_factory=datetime.now)

    @cached_property
    def project(self) -> str | None:
        """从 user_id 中解析用户所属项目名称。

        约定 user_id 格式为 ``{项目名}_{用户邮箱}``，取第一个 ``_`` 之前的
        部分作为项目名。user_id 为 None 或不含 ``_`` 时返回 None。

        Returns:
            str | None: 用户所属项目名，无法解析时返回 None。
        """
        if not self.user_id or "_" not in self.user_id:
            return None
        if self.user_id.startswith("_"):
            return "_" + self.user_id[1:].split("_", 1)[0]
        return self.user_id.split("_", 1)[0] or None
    
    @cached_property
    def user_email(self) -> str:
        """从 user_id 中解析用户邮箱。"""
        if not self.user_id or "_" not in self.user_id:
            return self.user_id or ""
        if self.user_id.startswith("_"):
            user_id = self.user_id.lstrip("_")
        else:
            user_id = self.user_id
        return user_id.split("_", 1)[1]        


class TaskRunningAgentStepInfo(BaseModel):
    """ 展示正在运行状态Agent的名称以及其正在执行的任务步骤 """
    name: str
    message: str


class TaskAgentStatus(BaseModel):
    """ 展示任务中已运行和运行中Agent的状态 """
    name: str
    status: Literal["running", "completed", "error", "review", "cancelled"]


class TaskHITLInfo(BaseModel):
    """ 需要人工干预的信息。

    Attributes:
        hitl_id: HITL 请求id，如果是主Agent触发的HITL请求，则该字段为None。
        step_requirements: 主Agent触发HITL请求时，需要同步到后端让后端能够继续任务的数据。
        user_input_schema: 用户输入表单结构，由 ``ToolExecution.user_input_schema``
            序列化得到的 dict 列表。
        user_feedback_schema: 用户反馈选项表单结构，由 ``ToolExecution.user_feedback_schema``
            序列化得到的 dict 列表。
        confirmation_requests: 需要用户 Yes/No 确认的请求列表。每条记录结构为
            ``{"id": str, "message": str, "note": str, "tool_name": str, "tool_args": dict}``。
            其中 ``message`` 为"请确认执行 {工具名}({参数摘要})：{确认说明}"格式的提示文本，
            ``tool_name`` 和 ``tool_args`` 为待确认执行的函数名及原始参数字典。
        output_review_requests: 需要用户审核或修改步骤输出的请求列表。
    """
    hitl_id: str | None = None
    step_requirements: list[dict[str, Any]] | None = None
    user_input_schema: list[dict[str, Any]] | None = None
    user_feedback_schema: list[dict[str, Any]] | None = None
    confirmation_requests: list[dict[str, Any]] | None = None
    output_review_requests: list[dict[str, Any]] | None = None
    external_execution: bool = False


class TaskStatusDetail(BaseModel):
    """ 当前任务的详情，包含当前Agent工作状态、所有涉及Agent的列表以及各自的状态，以及需要HITL的信息 """
    running_agents: list[TaskRunningAgentStepInfo]
    agents: list[TaskAgentStatus]
    review: TaskHITLInfo | None = None


_StepStatus = Literal["running", "completed", "error", "review", "cancelled"]


@dataclass
class _TrackedStep:
    """TaskActivityTracker 内部使用的步骤状态数据。"""
    agent_name: str
    description: str
    status: _StepStatus = "running"


class TaskActivityTracker:
    """任务执行过程中的步骤状态追踪器。

    维护所有已知步骤的当前状态（running / completed / error），
    并按需生成 ``TaskStatusDetail`` 快照供 ``save_task_activity`` 使用。

    每次状态变更后可调用 ``build_status_detail()`` 获取完整的状态快照，
    包含所有已知步骤的最新状态，而非增量事件。

    使用方式：
        tracker = TaskActivityTracker()
        tracker.on_step_started("step-1", "agent-a", "处理数据")
        detail = tracker.build_status_detail()  # 包含 agent-a running
        tracker.on_step_completed("step-1", "completed")
        detail = tracker.build_status_detail()  # 包含 agent-a completed
    """

    def __init__(self) -> None:
        self._steps: dict[str, _TrackedStep] = {}
        self._review_by_step: dict[str, TaskHITLInfo] = {}

    def on_step_started(self, step_id: str, agent_name: str, description: str) -> None:
        """标记步骤开始执行。

        Args:
            step_id: Loop 计划中的步骤唯一标识。
            agent_name: 执行该步骤的智能体名称。
            description: 步骤的任务描述。
        """
        self._steps[step_id] = _TrackedStep(
            agent_name=agent_name,
            description=description,
            status="running",
        )
        self._review_by_step.pop(step_id, None)

    def has_step(self, step_id: str) -> bool:
        """判断指定步骤是否已被追踪。"""
        return step_id in self._steps

    def on_step_completed(self, step_id: str, status: Literal["completed", "error", "cancelled"]) -> None:
        """标记步骤执行完成、失败或取消。

        如果 step_id 未通过 ``on_step_started`` 注册，则忽略本次调用。

        Args:
            step_id: 步骤唯一标识。
            status: 完成状态，``"completed"`` 表示成功，``"error"`` 表示失败，
                ``"cancelled"`` 表示被取消（如直连数字员工 HITL 超时后远程返回
                cancelled 终态，区别于执行失败的 error）。
        """
        step = self._steps.get(step_id)
        if step is None:
            return
        step.status = status
        self._review_by_step.pop(step_id, None)

    def on_step_paused(
        self,
        step_id: str,
        review: TaskHITLInfo | None = None,
    ) -> None:
        """标记步骤因 HITL 暂停，状态置为 review。

        如果 step_id 未通过 ``on_step_started`` 注册，则忽略本次调用。

        Args:
            step_id: 步骤唯一标识。
        """
        step = self._steps.get(step_id)
        if step is None:
            return
        step.status = "review"
        if review is not None:
            self._review_by_step[step_id] = review

    def on_step_resumed(self, step_id: str) -> None:
        """标记步骤从 HITL 恢复运行。

        Args:
            step_id: 步骤唯一标识。
        """
        step = self._steps.get(step_id)
        if step is None:
            return
        step.status = "running"
        self._review_by_step.pop(step_id, None)

    def build_status_detail(self) -> TaskStatusDetail:
        """生成当前所有步骤状态的 ``TaskStatusDetail`` 快照。

        Returns:
            TaskStatusDetail: 包含 running_agents（仅 running 状态）和
                agents（所有已知步骤及状态）的完整快照。
        """
        running_agents: list[TaskRunningAgentStepInfo] = []
        agents: list[TaskAgentStatus] = []

        for step in self._steps.values():
            agents.append(TaskAgentStatus(name=step.agent_name, status=step.status))

            if step.status in ("running", "review"):
                running_agents.append(
                    TaskRunningAgentStepInfo(
                        name=step.agent_name,
                        message=step.description,
                    )
                )

        return TaskStatusDetail(
            running_agents=running_agents,
            agents=agents,
            review=next(reversed(self._review_by_step.values()), None),
        )

    def get_overall_status(self) -> Literal["running", "review", "completed"]:
        """根据所有步骤的当前状态判断任务的整体状态。

        - 无任何步骤时返回 ``"completed"``
        - 存在任一 review 状态的步骤时返回 ``"review"``
        - 存在任一 running 状态的步骤时返回 ``"running"``
        - 所有步骤均已完成（completed / error / cancelled）时返回 ``"completed"``

        注意：``cancelled`` step 不单独产生 ``"cancelled"`` 整体状态——取消场景的
        整体状态由调用方通过 ``sync_task_activity(override_status="cancelled")``
        显式覆盖（如直连数字员工 HITL 超时后 ``_adapt_plan_events`` 流末兜底）。
        本方法仅用于无 override 时的自动推断，取消路径不走此处。

        Returns:
            任务整体状态。
        """
        if not self._steps:
            return "completed"
        for step in self._steps.values():
            if step.status == "review":
                return "review"
        for step in self._steps.values():
            if step.status == "running":
                return "running"
        return "completed"
