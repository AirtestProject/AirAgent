# coding=utf-8
"""所有已注册来源共享的 webhook 派单工作流。

以 AgentOS workflow 形态部署，按 agno ``Step`` 串联：
    download_skill_step → decision_step → create_sessions_step

webhook 端点解析载荷、去重、标准化后，将事件与 group_name 放入 session_state，
通过 ``arun`` 启动本工作流。

与 ``OrchestrationWorkflow`` 不同，本工作流不承担用户对话编排，只负责"事件 →
决策 → 创建会话"的固定流水线；会话创建走后端 ``WebApiClient.session.create_session``，
由后端记录派单会话。

注：``agent_store`` 作为工作流实例属性持有，通过 ``functools.partial`` 绑定到
决策/会话创建 step 的 executor，SHALL NOT 放入 session_state——agno 会把
session_state 持久化到 DB sessions 表，而 ``InMemoryAgentStore`` 不可 JSON 序列化。
"""

from __future__ import annotations

from functools import partial
from typing import Any

from agno.workflow.step import Step
from agno.workflow.workflow import Workflow

from registry.store import InMemoryAgentStore
from workflow.event_storage_filter import EventStorageFilterMixin
from webhook_dispatch.contracts import WebhookSource
from webhook_dispatch.steps import (
    STEP_CREATE_SESSIONS,
    STEP_DECIDE,
    STEP_DOWNLOAD_SKILL,
    create_sessions_step,
    decision_step,
    download_skill_step,
)


class WebhookDispatchWorkflow(EventStorageFilterMixin, Workflow):
    """来源中立的 webhook 派单工作流。

    与 ``OrchestrationWorkflow`` 一样混入 ``EventStorageFilterMixin``：两者共享同一份
    同步 PostgresDb，run 写库（``to_dict`` / ``sanitize_postgres_strings`` / JSONB 写入）
    必须经 mixin 的 ``asave_run`` 分派到工作线程，否则框架内部的
    ``_apersist_session_and_run`` 会在事件循环里同步写库；会话/run 事件也走同一套
    过滤与瘦身规则。

    Attributes:
        _agent_store: 数字员工注册表，提供在线数字员工候选（与
            OrchestrationWorkflow 同源）。通过 ``functools.partial`` 绑定到
            决策/会话创建 step 的 executor，不放入 session_state。
    """

    def __init__(
        self,
        *,
        source: WebhookSource,
        agent_store: InMemoryAgentStore | None = None,
        workflow_name: str = "WebhookDispatchWorkflow",
        **kwargs: Any,
    ) -> None:
        self._agent_store = agent_store or InMemoryAgentStore()
        # decision/create_sessions step 需要 agent_store 做候选过滤与在线判定，
        # 用 partial 绑定，避免把不可序列化的 agent_store 放入 session_state。
        steps = [
            Step(name=STEP_DOWNLOAD_SKILL, executor=download_skill_step),
            Step(
                name=STEP_DECIDE,
                executor=partial(
                    decision_step, agent_store=self._agent_store, source=source,
                ),
            ),
            Step(
                name=STEP_CREATE_SESSIONS,
                executor=partial(create_sessions_step, agent_store=self._agent_store),
            ),
        ]
        super().__init__(name=workflow_name, steps=steps, **kwargs)


def build_webhook_dispatch_workflow(
    *,
    source_id: str,
    source: WebhookSource,
    agent_store: InMemoryAgentStore | None = None,
    db=None,
) -> WebhookDispatchWorkflow:
    """构造来源绑定的派单工作流，复用宿主数据库与员工存储。

    Args:
        agent_store: 数字员工注册表。为 None 时使用独立 InMemoryAgentStore；
            生产环境应传入与 OrchestrationWorkflow 共享的 agent_store，保证
            候选在线数字员工一致。
        db: agno 数据库实例，用于 session 持久化（透传给 Workflow）。

    Returns:
        WebhookDispatchWorkflow 实例。
    """
    return WebhookDispatchWorkflow(
        source=source,
        workflow_name=source.workflow_name or f"WebhookDispatch-{source_id}",
        agent_store=agent_store,
        db=db,
    )


__all__ = [
    "WebhookDispatchWorkflow",
    "build_webhook_dispatch_workflow",
]
