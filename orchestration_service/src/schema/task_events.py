# coding=utf-8
from dataclasses import dataclass
from typing import Any, Optional

from agno.run.agent import CustomEvent, RunEvent

# ────────────────────────────────────────────────────────────
# Agent 级别的自定义事件（用于 StandaloneOrchestrationAgent）
#
# 这些事件在 Agent 的 agentic loop 中由 async generator 工具 yield，
# 通过 agno 框架的事件管道（asyncio.Queue → stream）推送给前端。
#
# 与 Workflow 级别事件同理：agno 的 CustomEvent 使用动态 setattr，
# 但 to_dict() 依赖 dataclasses.asdict() 只序列化声明字段。
# 因此必须将所有需要推送的字段显式声明为 dataclass 字段。
# ────────────────────────────────────────────────────────────


@dataclass
class PlanStepData:
    """执行计划中单个步骤的数据结构。

    用于 PlanUpdatedEvent 中传递完整的步骤列表快照。
    """

    step_id: str = ""
    description: str = ""
    agent_id: str = ""
    status: str = "pending"
    depends_on: Optional[list[str]] = None


@dataclass
class PlanUpdatedEvent(CustomEvent):
    """执行计划创建或变更事件。

    由 task_update_plan_tool 在计划创建或调整时 yield，
    携带完整的计划步骤快照，前端可据此渲染/更新执行计划视图。

    字段说明:
        custom_event: 事件类型标识，固定为 "PlanUpdated"。
        plan_id: 执行计划唯一标识。
        steps: 完整的步骤列表快照。
        goal: 从用户需求中识别的最终交付结果的一句话总结，用于通知前端。
    """

    event: str = RunEvent.custom_event.value
    custom_event: str = "PlanUpdated"
    run_id: Optional[str] = None
    plan_id: Optional[str] = None
    steps: Optional[list[Any]] = None
    goal: str = ""

    def __str__(self) -> str:
        return ""


@dataclass
class PlanStepStartedEvent(CustomEvent):
    """子任务开始执行事件。

    由 task_execute_tool 在开始调用子智能体时 yield，
    前端可据此将对应步骤标记为 running 状态。

    字段说明:
        custom_event: 事件类型标识，固定为 "PlanStepStarted"。
        plan_id: 所属执行计划标识。
        step_id: 开始执行的步骤标识。
    """

    event: str = RunEvent.custom_event.value
    custom_event: str = "PlanStepStarted"
    run_id: Optional[str] = None
    plan_id: Optional[str] = None
    step_id: Optional[str] = None

    def __str__(self) -> str:
        return ""


@dataclass
class PlanStepCompletedEvent(CustomEvent):
    """子任务执行完成/失败事件。

    由 task_execute_tool 在子智能体执行结束后 yield，
    前端可据此将对应步骤标记为 succeeded 或 failed 状态。

    字段说明:
        custom_event: 事件类型标识，固定为 "PlanStepCompleted"。
        plan_id: 所属执行计划标识。
        step_id: 完成执行的步骤标识。
        status: 执行结果状态（"succeeded" 或 "failed"）。
    """

    event: str = RunEvent.custom_event.value
    custom_event: str = "PlanStepCompleted"
    run_id: Optional[str] = None
    plan_id: Optional[str] = None
    step_id: Optional[str] = None
    status: Optional[str] = None
    remote_run_id: Optional[str] = None

    def __str__(self) -> str:
        return ""


@dataclass
class SessionTitleEvent(CustomEvent):
    """会话标题生成事件。

    在草稿标题（由 save_draft_title_tool）或正式标题（由 SessionSummaryManager）
    生成时 yield，前端收到后直接覆盖展示当前会话标题。

    字段说明:
        custom_event: 事件类型标识，固定为 "SessionTitle"。
        title: 生成的会话标题文本。
    """

    event: str = RunEvent.custom_event.value
    custom_event: str = "SessionTitle"
    run_id: Optional[str] = None
    title: str = ""


@dataclass
class RemoteAgentHITLRequestEvent(CustomEvent):
    """远程子智能体触发 HITL 并请求用户输入的事件。

    当 ``task_execute_tool`` 调用的远程子 Agent / Team / Workflow 进入
    ``RunPaused`` 状态时，``task_execute_tool`` 会：
    1. 生成唯一 ``hitl_id``；
    2. yield 本事件通知前端渲染表单；
    3. 持久化 Redis pending，轮询其中的 ``signal_state`` 等待用户经
       ``POST /api/hitl/resume?session_id=...`` 端点投递 signal。

    前端约定：
    - 识别 ``custom_event == "RemoteAgentHITLRequest"`` 后渲染对应表单；
    - 表单提交时调用 ``/api/hitl/resume?session_id={session_id}``，body
      携带 ``{hitl_id, user_inputs, user_selections}``；
    - ``session_id`` 作为 query 参数保留协议兼容；signal 存储在 Redis，
      resume 请求无需依赖命中原 pod。

    为什么不复用 agno 的 ``RunPausedEvent``：
    - 本方案中主 Agent 并未真正进入 paused 状态，而是由数字员工等待协程消费
      Redis signal 后继续执行，因此不能发 agno 原生 pause 事件；
    - 使用独立的 custom_event 名称让前端明确区分"远程子 Agent HITL"与
      "主 Agent 本地 HITL（``ask_user`` / ``get_user_input``）"两种场景。

    字段说明:
        custom_event: 事件类型标识，固定为 "RemoteAgentHITLRequest"。
        hitl_id: 全局唯一标识，前端 resume 请求必须回传此值。
        step_id: 所属执行计划步骤 ID，用于前端关联展示。
        agent_id: 远程子智能体 ID，优先从远程 RunPausedEvent 复制。
        agent_name: 远程子智能体可读名称，优先从远程 RunPausedEvent 复制。
        content: 来自远程 RunPausedEvent 的内容，通常包含远程 Agent
            在暂停前已产出的文本，前端可用于展示上下文。
        user_input_schema: 由远程 ``ToolExecution.user_input_schema``
            序列化得到的 dict 列表，前端按此渲染文本输入表单。结构示例::

                [{"name": "city", "field_type": "str",
                  "description": "City name", "value": null}]

        user_feedback_schema: 由远程 ``ToolExecution.user_feedback_schema``
            序列化得到的 dict 列表，前端按此渲染选项表单。结构示例::

                [{"question": "...", "header": "...",
                  "options": [{"label": "A", "description": "..."}],
                  "multi_select": false, "selected_options": null}]

        confirmation_requests: 需要用户进行 Yes/No 确认的请求列表。每个 dict
            形如 ``{"id": "<tool_call_id 或 step_id>",
            "message": "<confirmation_message>", "note": "<confirmation_note>"}``，
            前端据此渲染确认对话框。``id`` 与 ``user_input_schema`` 中的 ``id``
            字段含义一致，标识请求来源。
        output_review_requests: 需要用户审核或修改步骤输出的请求列表。
            每个 dict 形如 ``{"id": "<step_id>",
            "message": "<output_review_message>", "step_output": <serialized>}``，
            前端可在此基础上提供"通过 / 修改 / 拒绝"等操作。
        requires_user_input: 是否为 requires_user_input 类型的 HITL 请求。
            前端可根据此字段决定渲染表单输入界面还是确认对话框。
            当为 True 时，HITL 请求携带 ``user_input_schema`` / ``user_feedback_schema``；
            当为 False 时，可能是确认类或外部执行类 HITL。
        remote_run_id: 远程子智能体真实 run_id，调试与审计用，前端无需关心。
        hitl_trigger: HITL 请求来源类型。"tool" 表示由远程 Agent 的工具函数触发
            （如 ``@tool(requires_confirmation=True)``），"step" 表示由远程 Workflow
            的 Step 触发（agno 3.x 起为
            ``Step(human_review=HumanReview(requires_confirmation=True))``）。前端可根据
            该字段对两种来源的 HITL 请求渲染不同的 UI。
    """

    event: str = RunEvent.custom_event.value
    custom_event: str = "RemoteAgentHITLRequest"
    run_id: Optional[str] = None
    hitl_id: str = ""
    step_id: str = ""
    agent_id: str = ""
    agent_name: str = ""
    content: str = ""
    user_input_schema: Optional[list[dict]] = None
    user_feedback_schema: Optional[list[dict]] = None
    confirmation_requests: Optional[list[dict]] = None
    output_review_requests: Optional[list[dict]] = None
    external_execution: bool = False
    requires_user_input: bool = False
    remote_run_id: str = ""
    hitl_trigger: str = "tool"
    # 触发 HITL 的工具调用信息，每条包含 tool_call_id/tool_name/tool_args
    tools: Optional[list[dict]] = None
    # 触发 HITL 的 Workflow Step 信息，每条包含 step_id/step_name
    steps: Optional[list[dict]] = None

    def __str__(self) -> str:
        # 覆写原因：agno 框架在 ``arun_function_calls`` 中，对工具 yield 出来的
        # CustomEvent 会执行 ``function_call_output += str(item)``
        # （见 agno/models/base.py:2710-2711），直接拼接 dataclass 的 repr
        # 会把完整事件内容塞回主 Agent 的 tool_result 上下文，既冗余又会
        # 干扰 LLM 的后续决策。返回空串表示"本事件不贡献工具返回文本"，
        # 真正给 LLM 看的结果由 task_execute_tool 末尾 yield 的汇总文本承载。
        return ""


@dataclass
class RemoteAgentHITLResumedEvent(CustomEvent):
    """远程子智能体 HITL 已收到用户响应并恢复执行的事件。

    字段说明:
        custom_event: 事件类型标识，固定为 "RemoteAgentHITLResumed"。
        hitl_id: 与对应 ``RemoteAgentHITLRequestEvent`` 相同的全局唯一标识。
        step_id: 所属执行计划步骤 ID。
        user_inputs: 用户对 ``user_input_schema`` 文本输入字段的响应，
            结构与 ``POST /api/hitl/resume`` body 中的同名字段一致：
            ``[{"name": "city", "value": "Shanghai"}, ...]``。
            前端可据此回显用户已提交的内容。
        user_selections: 用户对 ``user_feedback_schema`` 选项表单的响应，
            结构与 ``POST /api/hitl/resume`` body 中的同名字段一致：
            ``[{"question": "...", "selected_options": ["A"]}, ...]``。
        confirmations: 用户对 ``confirmation_requests`` 的响应，结构与
            resume body 中同名字段一致：
            ``[{"id": "<tool_call_id 或 step_id>", "confirmed": true,
              "note": "..."}, ...]``。
        output_reviews: 用户对 ``output_review_requests`` 的响应，结构与
            resume body 中同名字段一致：
            ``[{"id": "<step_id>", "approved": true,
              "edited_output": <any>, "feedback": "..."}, ...]``。
    """

    event: str = RunEvent.custom_event.value
    custom_event: str = "RemoteAgentHITLResumed"
    run_id: Optional[str] = None
    hitl_id: str = ""
    step_id: str = ""
    user_inputs: Optional[list[dict]] = None
    user_selections: Optional[list[dict]] = None
    confirmations: Optional[list[dict]] = None
    output_reviews: Optional[list[dict]] = None

    def __str__(self) -> str:
        return ""


@dataclass
class RemoteAgentHITLHeartbeatEvent(CustomEvent):
    """远程子智能体 HITL 阻塞期间的心跳事件。

    当 ``task_execute_tool`` 轮询 Redis pending 等待 HITL signal 时，主 Agent
    的事件流长时间无新事件产出，可能触发 ingress / 反向代理的 idle timeout
    导致 WebSocket 被掐断。本事件以固定间隔（当前 60s）yield，起两个作用：

    1. 作为心跳保持 WebSocket 连接活跃；
    2. 前端可选地展示"已等待 X 秒"状态给用户。

    字段说明:
        custom_event: 事件类型标识，固定为 "RemoteAgentHITLHeartbeat"。
        hitl_id: 与对应 ``RemoteAgentHITLRequestEvent`` 相同，标识正在等待
            的 HITL 请求。
        elapsed_seconds: 自 HITL 请求发起以来累计的等待秒数（近似值，以
            心跳间隔为粒度递增）。
    """

    event: str = RunEvent.custom_event.value
    custom_event: str = "RemoteAgentHITLHeartbeat"
    hitl_id: str = ""
    elapsed_seconds: int = 0

    def __str__(self) -> str:
        # 同 RemoteAgentHITLRequestEvent.__str__，心跳事件仅用于保活，
        # 不应进入主 Agent 的 tool_result。
        return ""
