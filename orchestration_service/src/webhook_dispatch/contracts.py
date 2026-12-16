"""Webhook 来源注册、事件事实和执行参数的公共契约。"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal, Protocol

from fastapi import Request, Response
from pydantic import BaseModel, ConfigDict, Field, JsonValue, StrictBool


class WebhookSourceSpec(BaseModel):
    """部署方提供的来源声明；入口只能由配置指定，不能来自请求。"""

    model_config = ConfigDict(extra="forbid")

    id: str = Field(pattern=r"^[a-z][a-z0-9_-]*$", strict=True)
    factory: str = Field(min_length=1, strict=True)
    enabled: StrictBool = True
    options: dict[str, JsonValue] = Field(default_factory=dict)


class WebhookEvent(BaseModel):
    """来源中立的事件事实；上下文只作为数据提供给决策模型。"""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    event_type: str = Field(min_length=1)
    event_key: str = Field(min_length=1)
    subject_id: str = Field(min_length=1)
    summary: str | None = None
    context: dict[str, JsonValue] = Field(default_factory=dict)


class WebhookDispatchRequest(BaseModel):
    """适配后的请求；执行项目、凭据和事件事实分别承载。"""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    event: WebhookEvent
    group_name: str = Field(min_length=1)
    request_token: str | None = Field(default=None, repr=False)
    skill_ids: list[str] = Field(default_factory=list)
    user_rules: list[str] = Field(default_factory=list)
    response_fields: dict[str, JsonValue] = Field(default_factory=dict)


class TaskDispatchItem(BaseModel):
    """一名数字员工要执行的一项具体任务。"""

    agent_id: str = Field(min_length=1)
    task: str = Field(min_length=1)


class TaskDispatchDecision(BaseModel):
    """供会话创建步骤消费的结构化派单决策。"""

    items: list[TaskDispatchItem] = Field(default_factory=list)
    reason: str = Field(min_length=1)


class WebhookAdapter(Protocol):
    """来源适配接口；验签、解析和握手均发生在派单之前。"""

    async def prepare(
        self, request: Request,
    ) -> WebhookDispatchRequest | Response:
        """验证并转换请求，或直接响应无需派单的事件。"""
        ...


@dataclass(frozen=True)
class WebhookSource:
    """受信来源工厂的结果，不在构造期获取外部资源。"""

    adapter: WebhookAdapter
    workflow_name: str | None = None
    instructions: str = ""
    decision_model: Literal["flash_llm_model", "llm_model"] = "flash_llm_model"
    decision_agent_id: str = "webhook_decision_agent"
    decision_agent_name: str = "WebhookDispatchDecisionAgent"
    requires_user_jwt: bool = True
