"""工作流自定义事件定义。

agno 框架的 ``CustomEvent`` 使用 ``**kwargs`` + ``setattr`` 动态设置属性，
但 ``to_dict()`` 依赖 ``dataclasses.asdict()``，该函数只序列化 dataclass
声明的字段，导致动态属性在 WebSocket / SSE 推送时全部丢失。

本模块定义了继承自 ``BaseWorkflowRunOutputEvent`` 的自定义事件 dataclass，
将需要推送到前端的字段显式声明为 dataclass 字段，从而确保
``to_dict()`` / ``to_json()`` 能正确序列化所有字段。
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass, field, fields
from typing import Any, List, Optional

from agno.run.workflow import BaseWorkflowRunOutputEvent, WorkflowRunEvent
from agno.utils.log import log_warning


WORKFLOW_CHECKPOINT_CREATED_CUSTOM_EVENT = "WorkflowCheckpointCreated"


@dataclass
class WorkflowCheckpointCreatedEvent(BaseWorkflowRunOutputEvent):
    """主 Agent 的可恢复 checkpoint 已完成双写。"""

    event: str = WorkflowRunEvent.custom_event.value
    custom_event: Optional[str] = WORKFLOW_CHECKPOINT_CREATED_CUSTOM_EVENT
    checkpoint_key: str = ""
    source_agent_session_id: str = ""
    source_agent_run_id: str = ""
    message_index: int = 0
    continue_from: int = 0
    checkpoint_status: Optional[str] = None


@dataclass
class PlanExecutorEvent(BaseWorkflowRunOutputEvent):
    """计划执行器级别的事件（如整体开始/完成）。

    用于将子工作流的 WorkflowStarted / WorkflowCompleted 等事件
    重命名为 PlanExecutorStarted / PlanExecutorCompleted 后透传给前端。
    """

    event: str = WorkflowRunEvent.custom_event.value
    custom_event: Optional[str] = None


@dataclass
class PlanExecutorNodeEvent(BaseWorkflowRunOutputEvent):
    """计划执行器中单个节点的事件（如节点开始/完成）。

    用于通知前端某个计划节点的执行状态变化，携带节点 ID
    和任务描述以便前端展示进度。
    """

    event: str = WorkflowRunEvent.custom_event.value
    custom_event: Optional[str] = None
    plan_id: Optional[str] = None
    plan_description: Optional[str] = None
    node_status: Optional[str] = None
    remote_run_id: Optional[str] = None


# 用户响应记录事件的 custom_event 名称常量
USER_RESPONSE_RECORDED_CUSTOM_EVENT = "UserResponseRecorded"


@dataclass
class UserResponseRecordedEvent(BaseWorkflowRunOutputEvent):
    """记录用户对 HITL 暂停的响应（自由输入或选项选择）。

    设计目的：
    - agno 框架在 continue 路径上不会发布"用户已回答"类的事件，
      用户填写的 ``value`` / ``selected_options`` 仅保留在
      ``WorkflowRunOutput.step_requirements`` 与 Agent 的 message 历史中。
    - 此事件由 ``OrchestrationWorkflow.acontinue_run`` 在恢复执行前
      从入参 step_requirements 中提取用户填值后注入到事件流首位，
      并写入 ``WorkflowRunOutput.events`` 持久化，便于：
      1) 前端 SSE 实时收到"用户回答"信号；
      2) 历史回放从 events 列表即可还原用户输入；
      3) 审计场景按时间顺序追溯每次 HITL 交互。

    Attributes:
        user_responses: 一次 continue 中收集到的用户响应列表。每个元素
            描述一次 HITL 工具调用的回答，结构如下：
            ``{
                "id": str,                        # RunRequirement 的 id，用于将用户响应与原始请求关联
                "step_id": str,                   # 触发暂停的工作流步骤 ID
                "tool_name": "ask_user" | "get_user_input",
                "user_inputs": [
                    {"name": str, "value": Any},  # get_user_input 字段值
                ] | None,
                "user_selections": [
                    {"question": str, "selected_options": list[str]},
                ] | None,
            }``
    """

    event: str = WorkflowRunEvent.custom_event.value
    custom_event: Optional[str] = USER_RESPONSE_RECORDED_CUSTOM_EVENT
    user_responses: List[dict] = field(default_factory=list)


# 会话 post-run（后置处理）通知事件的 custom_event 名称常量
POST_RUN_NOTIFICATION_CUSTOM_EVENT = "PostRunNotification"


@dataclass
class PostRunNotificationEvent(BaseWorkflowRunOutputEvent):
    """会话 post-run（后置处理）结束时发给请求方的**专用通知事件**。

    为什么不用 RunContent 文本：这条通知需要被**程序化消费**——取出 ``post_run_id``
    去重连/续订（或直接读该 run 的完整记录）、按 ``status`` 更新 UI、按需求展示
    ``result_summary``。让消费方解析中文文本既脆弱又拿不到结构化字段，故升级为自定义事件
    （与 ``UserResponseRecorded`` 等同类：字段必须**显式声明**，否则 agno 的
    ``CustomEvent`` 动态属性会在 ``to_dict()`` 时丢失，见本模块 docstring）。

    Attributes:
        phase: 通知阶段：``started``（后置 run 已提交启动）/ ``finished``（驱动结束，含失败）。
        post_run_id: 后置 run 的 run_id —— 请求方据此重连（``/resume``）或读取完整记录。
        worker_id: 后置数字员工标识（解析后的 ``agent_id``，即实际执行身份）。
        reference: 上游下发的原始引用（``post_hook.digital_worker``）；与 ``worker_id``
            可能不同形（裸名 vs ``{group}-{name}``），排障时比对用。
        status: ``finished`` 阶段的状态：``completed`` / ``failed`` / ``cancelled`` /
            ``paused`` / ``unknown``（整轮未收到终态事件）。``started`` 阶段为 None。
        result_summary: ``finished`` 阶段的结果摘要（截断，完整结果在 ``post_run_id`` 的 run 行里）。
        message: 与文本线索等价的可读文案（兼容只做文本展示的消费方）。
        source: 触发挂载点（``runs`` / ``continue``）。
        parent_run_id: 外层（触发后置处理的）run 的 run_id。
    """

    event: str = WorkflowRunEvent.custom_event.value
    custom_event: Optional[str] = POST_RUN_NOTIFICATION_CUSTOM_EVENT
    phase: str = "started"
    post_run_id: str = ""
    worker_id: str = ""
    reference: str = ""
    status: Optional[str] = None
    result_summary: str = ""
    message: str = ""
    source: str = ""
    parent_run_id: str = ""


# 会话新一轮触发事件的 custom_event 名称。与 POST_RUN_NOTIFICATION 同一命名风格：
# 事件名表达"发生了什么"，取值面向所有触发源（当前只有 mailbox），不是 mailbox 专用。
SESSION_RUN_TRIGGERED_CUSTOM_EVENT = "SessionRunTriggered"

# 触发路径的粗粒度取值。后续新增触发源（定时、webhook 等）在此扩展取值；
# mailbox 内部入口（ingest / run_tail / after_release）放 ``origin.wakeup_source``。
TRIGGER_SOURCE_MAILBOX = "mailbox"


@dataclass
class SessionRunTriggeredEvent(BaseWorkflowRunOutputEvent):
    """会话新一轮被外部消息触发的自定义事件。

    为什么需要它：唤醒 run 是**非请求方发起**的，前端只从平台通知拿到
    ``session_id`` / ``run_id``（通知不带内容，它只是重连信号）。重连后事件流的首个
    事件是 ``WorkflowStarted``，而该事件没有 input 字段；新一轮的输入只存在于 run 行的
    ``input`` 里。本事件把"这一轮由哪条消息触发"放到事件流的最前面，使前端可以在
    回答开始之前展示触发消息。

    设计要点：
    - 字段必须**显式声明**为 dataclass 字段，否则 agno 通用 ``CustomEvent`` 的动态属性
      会在 ``to_dict()`` 时丢失（见本模块 docstring）；
    - ``run_input`` 与 run 行落库的 ``input`` **逐字一致**，不截断、不改写、不重新渲染。
      它可能很大（受 mailbox 单条内容上限约束），且 ``CustomEvent`` 在 Redis 事件缓冲里
      不会被截断——这是已知的体积代价，详见本次变更的 design；
    - ``__str__`` 返回空串，避免事件被字符串化时把消息正文带进无关的输出拼接。

    Attributes:
        trigger_source: 触发路径。本期固定 ``"mailbox"``；后续可扩展新取值。
        run_input: 触发该轮 run 的输入（与 run 行的 ``input`` 相同）。
        origin: 来源细节（邮件幂等键、来源、信封类型、唤醒入口等），JSON 可序列化对象。
    """

    event: str = WorkflowRunEvent.custom_event.value
    custom_event: Optional[str] = SESSION_RUN_TRIGGERED_CUSTOM_EVENT
    trigger_source: str = ""
    run_input: str = ""
    origin: dict[str, Any] = field(default_factory=dict)

    def __str__(self) -> str:
        # 正文只进字段与事件流；字符串化一律返回空串，避免被任何下游拼接逻辑带出。
        return ""

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "SessionRunTriggeredEvent":
        """反序列化：绕过 agno 把 ``run_input`` 当作 ``RunInput`` 解析的逻辑。

        agno 的 ``BaseRunOutputEvent.from_dict`` 对所有事件的 ``run_input`` 调用
        ``RunInput.from_dict``；本事件的 ``run_input`` 是普通字符串，会被它误判为
        结构体而抛 ``AttributeError``。这里只取本 dataclass 声明的字段直接构造，避免
        字段名与框架既有语义冲突导致整条事件反序列化失败。

        ``event_index`` 不是 dataclass 字段（见 agno ``_EventIndexCarrier``），必须在
        构造后按基类同样的方式还原；否则 run 行 / 事件流往返会丢失真实序号，DB 回放
        只能按列表位置重新编号。
        """
        event_index = data.get("event_index")
        allowed = {item.name for item in fields(cls)}
        payload = {key: value for key, value in data.items() if key in allowed}
        # 历史脏数据/异常序列化不应制造类型错误：三个业务字段按声明类型兜底。
        if not isinstance(payload.get("trigger_source"), str):
            payload["trigger_source"] = ""
        if not isinstance(payload.get("run_input"), str):
            payload["run_input"] = ""
        if not isinstance(payload.get("origin"), dict):
            payload["origin"] = {}
        event = cls(**payload)
        if isinstance(event_index, int):
            event.event_index = event_index
        return event


def _normalize_origin(origin: Mapping[str, Any] | None) -> dict[str, Any]:
    """把来源细节规范化为 JSON 可序列化的 dict。

    ``origin`` 会随事件进入 Redis 与数据库，值必须是 JSON 原生类型。这里在写侧做一次
    校验，序列化失败时降级为空 dict 并记告警：宁可少一条来源细节，也不让整条事件
    在缓冲/落库阶段失败。

    Args:
        origin: 原始来源细节。

    Returns:
        dict[str, Any]: 可 JSON 序列化的拷贝；``origin`` 为空时返回空 dict。
    """
    if not origin:
        return {}
    candidate = dict(origin)
    try:
        json.dumps(candidate, ensure_ascii=False)
    except (TypeError, ValueError) as exc:
        log_warning(f"SessionRunTriggered origin 不可 JSON 序列化，已丢弃: {exc}")
        return {}
    return candidate


def build_session_run_triggered_event(
    *,
    run_id: str | None,
    session_id: str | None,
    workflow_id: str | None,
    workflow_name: str | None,
    trigger_source: str,
    run_input: str,
    origin: Mapping[str, Any] | None,
) -> SessionRunTriggeredEvent:
    """构建 ``SessionRunTriggered`` 事件。

    只负责字段拼装与 ``origin`` 规范化；``run_input`` 的取值由调用方保证与 run 行的
    ``input`` 同源（见 ``workflow.session_run_trigger``）。

    Args:
        run_id: 新一轮 run 的标识。
        session_id: 目标会话标识。
        workflow_id: 工作流 id。
        workflow_name: 工作流名。
        trigger_source: 触发路径（必填非空；本期为 ``"mailbox"``）。
        run_input: 该 run 的输入（不截断）。
        origin: 来源细节；``None`` 视为空对象。

    Returns:
        SessionRunTriggeredEvent: 可直接写入事件缓冲与 run 事件列表的事件。

    Raises:
        ValueError: ``trigger_source`` 为空。调用方（``workflow.session_run_trigger``）
            捕获后跳过事件，不影响 run。
    """
    resolved_source = trigger_source.strip() if isinstance(trigger_source, str) else ""
    if not resolved_source:
        raise ValueError("SessionRunTriggered.trigger_source is required")
    return SessionRunTriggeredEvent(
        run_id=run_id or "",
        session_id=session_id,
        workflow_id=workflow_id,
        workflow_name=workflow_name,
        trigger_source=resolved_source,
        run_input=run_input,
        origin=_normalize_origin(origin),
    )

