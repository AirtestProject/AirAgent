from __future__ import annotations

from pydantic import BaseModel, Field


class ActiveTaskContext(BaseModel):
    """会话级活跃任务上下文。"""

    goal: str = Field(default="", description="当前活跃任务的核心目标")
    plan_summary: str = Field(default="", description="当前活跃任务的编排方案摘要")
    agent_ids: list[str] = Field(
        default_factory=list,
        description="当前活跃任务涉及的执行智能体 ID 列表",
    )
    last_execution_summary: str = Field(
        default="",
        description="最近一次与该任务相关的执行结果或子智能体回复摘要",
    )
    pending_question: str | None = Field(
        default=None,
        description="子智能体或编排器最后一次向用户提出的待回答问题。"
                    "当执行结果中包含向用户的追问、或编排器要求澄清时记录在此，"
                    "帮助编排器在后续轮次中识别用户的简短回复是否是对该问题的回应",
    )
    awaiting_user_input: bool = Field(
        default=False,
        description="该任务当前是否正在等待用户补充信息",
    )
    source_run_id: str | None = Field(
        default=None,
        description="产生该活跃任务上下文的来源运行标识",
    )
    updated_at: str = Field(
        description="最近更新时间，使用 ISO 8601 字符串便于序列化存储",
    )
