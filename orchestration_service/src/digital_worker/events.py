"""远程事件事实与运行体身份契约。"""

from __future__ import annotations

from dataclasses import dataclass
import json
from time import monotonic, time_ns
from typing import Any

from agno.run.agent import RunEvent
from agno.run.team import TeamRunEvent
from agno.run.workflow import WorkflowRunEvent
from agno.team import RemoteTeam
from agno.utils.log import log_warning
from agno.workflow import RemoteWorkflow
from pydantic import BaseModel

from schema.remote_events import normalize_remote_custom_event

# ---------------------------------------------------------------------------
# agno 事件名唯一来源。事件名一旦分散成多处字面量，框架升级时会静默失效；
# 这里集中为模块级 frozenset，其他模块只引用，热路径上只做成员判断、不再新建集合。
# ---------------------------------------------------------------------------

TOOL_CALL_STARTED_EVENTS = frozenset(
    {RunEvent.tool_call_started.value, TeamRunEvent.tool_call_started.value}
)
TOOL_CALL_COMPLETED_EVENTS = frozenset(
    {RunEvent.tool_call_completed.value, TeamRunEvent.tool_call_completed.value}
)
TOOL_CALL_ERROR_EVENTS = frozenset(
    {RunEvent.tool_call_error.value, TeamRunEvent.tool_call_error.value}
)
TOOL_CALL_SETTLED_EVENTS = TOOL_CALL_COMPLETED_EVENTS | TOOL_CALL_ERROR_EVENTS
TOOL_CALL_EVENTS = TOOL_CALL_STARTED_EVENTS | TOOL_CALL_SETTLED_EVENTS

RUN_CONTENT_EVENTS = frozenset(
    {RunEvent.run_content.value, TeamRunEvent.run_content.value}
)
MODEL_REQUEST_STARTED_EVENTS = frozenset(
    {RunEvent.model_request_started.value, TeamRunEvent.model_request_started.value}
)
MODEL_REQUEST_COMPLETED_EVENTS = frozenset(
    {RunEvent.model_request_completed.value, TeamRunEvent.model_request_completed.value}
)
# 模型请求开始/完成的并集：热路径只做一次成员判断，不逐事件重建集合。
MODEL_REQUEST_EVENTS = MODEL_REQUEST_STARTED_EVENTS | MODEL_REQUEST_COMPLETED_EVENTS
# 任意层级的完成事件：嵌套 team / workflow 的内层 RunCompleted 也携带 metrics。
COMPLETED_EVENTS = frozenset(
    {
        RunEvent.run_completed.value,
        TeamRunEvent.run_completed.value,
        WorkflowRunEvent.workflow_completed.value,
    }
)
TRACED_EVENTS = (
    MODEL_REQUEST_EVENTS
    | TOOL_CALL_EVENTS
    | RUN_CONTENT_EVENTS
)

AGENT_PAUSED_EVENT_NAMES = frozenset({RunEvent.run_paused.value})
TEAM_PAUSED_EVENT_NAMES = frozenset({TeamRunEvent.run_paused.value})
PAUSED_EVENT_NAMES = frozenset(
    {
        RunEvent.run_paused.value,
        TeamRunEvent.run_paused.value,
        WorkflowRunEvent.step_paused.value,
        WorkflowRunEvent.step_output_review.value,
        WorkflowRunEvent.step_executor_paused.value,
        WorkflowRunEvent.router_paused.value,
        WorkflowRunEvent.condition_paused.value,
    }
)

# 运行体类型 → (完成事件名, 错误事件名)
_TARGET_EVENT_NAMES: dict[str, tuple[str, str]] = {
    "agent": (RunEvent.run_completed.value, RunEvent.run_error.value),
    "team": (TeamRunEvent.run_completed.value, TeamRunEvent.run_error.value),
    "workflow": (
        WorkflowRunEvent.workflow_completed.value,
        WorkflowRunEvent.workflow_error.value,
    ),
}
_DEFAULT_TARGET_EVENT_NAMES = _TARGET_EVENT_NAMES["agent"]


@dataclass(frozen=True)
class ToolCallFacts:
    """单个工具事件的短命事实；结果原文只供本次同步观测使用。"""

    tool_call_id: str
    name: str | None
    arguments: Any
    result: Any
    started_at: float | None = None
    started_ns: int | None = None


class ToolCallTracker:
    """每轮事件消费独占的工具起始事实缓存，不持有 span 或结果原文。"""

    def __init__(self) -> None:
        self._started: dict[str, ToolCallFacts] = {}

    def observe(
        self, event: Any, event_name: str, run_id: str
    ) -> ToolCallFacts | None:
        """提取工具事实；落定后移除起始缓存，观测异常不影响执行。"""
        if event_name not in TOOL_CALL_EVENTS:
            return None
        try:
            tool = getattr(event, "tool", None)
            name = getattr(tool, "tool_name", None) if tool is not None else None
            arguments = getattr(tool, "tool_args", None) if tool is not None else None
            tool_call_id = str(getattr(tool, "tool_call_id", "") or "") if tool is not None else ""
            previous = self._started.get(run_id)
            if event_name.endswith("Started"):
                if tool is None and previous is not None:
                    name, arguments = previous.name, previous.arguments
                facts = ToolCallFacts(
                    tool_call_id, name, arguments, None, monotonic(), time_ns()
                )
                self._started[run_id] = facts
                return facts
            previous = self._started.pop(run_id, None)
            if previous is not None:
                name = name or previous.name
                if arguments is None:
                    arguments = previous.arguments
            result = getattr(tool, "result", None) if tool is not None else None
            if result is None:
                result = getattr(event, "content", None)
            return ToolCallFacts(
                tool_call_id, name, arguments, result,
                previous.started_at if previous else None,
                previous.started_ns if previous else None,
            )
        except Exception as exc:
            log_warning("数字员工工具事实提取失败: %s", exc)
            return None


def runnable_endpoint(runnable: Any) -> str | None:
    """从 agno Remote* 实例上提取 base_url。

    HITL 跨进程恢复需要把这个 endpoint 持久化进 ``HitlSnapshot``，续跑方据此
    重新构造同种类型的 RemoteAgent / RemoteTeam / RemoteWorkflow。提取失败返回
    None，由调用方退化到 ``AgentInfo.endpoint`` 兜底。
    """
    if runnable is None:
        return None
    for attr in ("base_url", "_base_url", "base_uri"):
        value = getattr(runnable, attr, None)
        if value:
            return str(value)
    return None


def enrich_intermediate_content_identity(
    event: Any,
    *,
    agent_id: str,
    agent_name: str,
    remote_run_id: str | None,
) -> None:
    """就地补全 ``RunIntermediateContent`` 事件缺失的身份字段。

    agno 在 ``agent/_run.py`` 构造 ``IntermediateRunContentEvent`` 时只传
    ``content`` / ``content_type``，导致 ``agent_id`` / ``agent_name`` / ``run_id``
    留空。本方法用远程子智能体的 ``agent_info`` 与当前 ``remote_run_id`` 补全，
    使其与同源 ``RunContent`` 等事件身份一致；``run_id`` 补全后由调用方经
    ``_rewrite_run_id`` 统一改写为带前缀格式，便于前端归属展示与按 ``run_id``
    合并落库。仅在字段为空时补全，不覆盖已有值；非 ``RunIntermediateContent``
    事件直接跳过。
    """
    if getattr(event, "event", None) != RunEvent.run_intermediate_content.value:
        return
    if not getattr(event, "agent_id", ""):
        event.agent_id = agent_id
    if not getattr(event, "agent_name", ""):
        event.agent_name = agent_name
    if not getattr(event, "run_id", None) and remote_run_id:
        event.run_id = remote_run_id


def normalize_remote_event(event: Any) -> tuple[Any, str]:
    event_name = getattr(event, "event", "")
    if event_name == RunEvent.custom_event.value:
        event = normalize_remote_custom_event(event)
        event_name = getattr(event, "event", "")
    return event, event_name


def normalize_run_content_for_forward(content: Any) -> Any:
    """把 RunContent 事件的 content 归一化为 str，保证下游按 str 消费不炸。

    ``RunContentEvent.content`` 类型是 ``Optional[Any]``（agno/run/agent.py），
    结构化输出（``output_schema`` 为 dict / pydantic）或多模态场景下 content 是
    dict/list 而非 str。agno 在 ``arun_function_calls`` 消费 async-generator 工具
    输出时执行 ``function_call_output += item.content or ""``（str += dict）会抛
    ``TypeError: can only concatenate str (not "dict") to str``，导致整个工具调用
    失败。

    修复策略：在事件源头（``iter_streaming_events`` 转发前）把非 str 内容序列化为
    JSON 文本；文本流式 content 是 str，原样透传，行为不变。BaseModel 走
    ``model_dump_json()``（与 agno 结构化输出序列化一致）。
    """
    if content is None or isinstance(content, str):
        return content
    if isinstance(content, BaseModel):
        return content.model_dump_json()
    # default=str 兜底：dict/list 内嵌 bytes/datetime/嵌套 BaseModel 等非 JSON 可
    # 序列化对象时，json.dumps 默认抛 TypeError，会向上传播到 agno 消费端被吞掉、
    # 工具输出丢失（与修复前失败表现一致）。default=str 让序列化"全函数"不炸，
    # 罕见值退化为字符串文本，仅影响展示，不影响业务。
    return json.dumps(content, ensure_ascii=False, default=str)


def resolve_paused_event_names(runnable: Any) -> frozenset[str]:
    """根据 runnable 类型返回应监听的暂停事件名集合。

    按 runnable 类型精确匹配暂停事件，避免拿到嵌套子实体的事件而非当前
    runnable 层的事件（例如 RemoteTeam 的 SSE 流中不应提前消费到其内部
    Agent 的 ``RunPaused``——虽然 agno 当前版本下不会同时泄露两层暂停事件，
    但按类型显式过滤比依赖远端行为更可靠）：

    - Agent（默认）：仅匹配 ``RunPaused``
    - Team：仅匹配 ``TeamRunPaused``
    - Workflow：匹配所有暂停事件（Workflow 可嵌套 Agent/Team/Step/Router/
      Condition，各层都可能独立触发 HITL）

    返回的是模块级常量，调用方只做成员判断，不再每次新建集合。
    """
    if isinstance(runnable, RemoteTeam):
        return TEAM_PAUSED_EVENT_NAMES
    if isinstance(runnable, RemoteWorkflow):
        return PAUSED_EVENT_NAMES
    return AGENT_PAUSED_EVENT_NAMES


def is_paused_event(event: Any, event_name: str, runnable: Any) -> bool:
    """仅按运行体层级识别暂停，内部成员暂停不得提前终止 Team。"""
    return event_name in resolve_paused_event_names(runnable)


def resolve_target_event_names(runnable: object) -> tuple[str, str]:
    """根据运行体类型返回唯一的完成与错误事件策略。"""
    return _TARGET_EVENT_NAMES.get(runnable_kind(runnable), _DEFAULT_TARGET_EVENT_NAMES)


def as_run_id(value: Any) -> str | None:
    """把 agno 事件上的 run_id 字段规整为字符串。

    agno 的 run_id 类型约定为 ``str | None``。这里刻意只接受字符串，避免
    单元测试中的 ``MagicMock`` 缺省属性被误当作真实 run_id。
    """
    if isinstance(value, str) and value:
        return value
    return None


def is_workflow_level_event(event_name: str) -> bool:
    """判断事件是否属于 Workflow 自身层级。"""
    return event_name.startswith(
        (
            "Workflow",
            "Step",
            "Router",
            "Condition",
            "Loop",
            "Parallel",
            "Steps",
        )
    )


def resolve_remote_run_id_for_event(
    *,
    event: Any,
    event_name: str,
    runnable: Any,
    current_remote_run_id: str | None,
) -> str | None:
    """从事件中解析远程接口应使用的 remote_run_id。

    ``remote_run_id`` 只表示当前 ``Remote*`` runnable 自身的 run_id，用于
    ``/continue`` 和 ``/cancel``。不能用 Workflow/Team 内部 Agent 事件的
    ``event.run_id`` 覆盖它，否则后续会把 executor run_id 错传给外层
    ``/workflows`` 或 ``/teams`` 接口。
    """
    original_run_id = as_run_id(getattr(event, "run_id", None))

    if isinstance(runnable, RemoteWorkflow):
        workflow_run_id = as_run_id(getattr(event, "workflow_run_id", None))
        if workflow_run_id:
            return workflow_run_id
        if is_workflow_level_event(event_name):
            return original_run_id or current_remote_run_id
        return current_remote_run_id

    if isinstance(runnable, RemoteTeam):
        if event_name.startswith("Team"):
            return original_run_id or current_remote_run_id
        return current_remote_run_id

    return original_run_id or current_remote_run_id


def resolve_executor_run_id_for_workflow_hitl(
    *,
    event: Any,
    event_name: str,
    runnable: Any,
    original_run_id: str | None,
) -> str | None:
    """解析 Workflow executor 级 HITL 需要的内部 executor_run_id。

    ``RemoteWorkflow.acontinue_run`` 的 ``run_id`` 使用外层 workflow run_id；
    ``StepRequirement.executor_run_id`` 则必须指向真正暂停的内部 Agent/Team。
    这两个字段含义不同，不能互相替代。
    """
    if not isinstance(runnable, RemoteWorkflow):
        return None
    explicit_executor_run_id = as_run_id(getattr(event, "executor_run_id", None))
    if explicit_executor_run_id:
        return explicit_executor_run_id
    if event_name in {RunEvent.run_paused.value, TeamRunEvent.run_paused.value}:
        return original_run_id
    return None


def extract_remote_error_text(event: Any) -> str | None:
    """从数字员工错误事件（RunError / TeamRunError / WorkflowError）提取原始错误文本。

    提取顺序与 ``tools.task_tools._extract_error_message`` 对齐：
    结构化 content（dict）优先取 ``error`` / ``text`` 字段，其次纯文本 ``content``
    （Agent/Team 错误事件），最后 ``error`` 字段（Workflow 错误事件）。
    无可用文本时返回 None，调用方保持原有兜底行为。
    """
    if event is None:
        return None
    content = getattr(event, "content", None)
    if isinstance(content, dict):
        for key in ("error", "text"):
            value = content.get(key)
            if isinstance(value, str) and value.strip():
                return value
    elif isinstance(content, str) and content.strip():
        return content
    error = getattr(event, "error", None)
    if isinstance(error, str) and error.strip():
        return error
    return None


def runnable_kind(runnable: Any) -> str | None:
    """按框架类型识别运行体；空值返回空，其余兼容对象按 Agent 处理。"""
    if runnable is None:
        return None
    if isinstance(runnable, RemoteTeam):
        return "team"
    if isinstance(runnable, RemoteWorkflow):
        return "workflow"
    return "agent"


def runnable_entity_id(runnable: Any) -> str | None:
    """从 agno Remote* 实例上提取远端实体 ID。"""
    if runnable is None:
        return None
    for attr in ("agent_id", "team_id", "workflow_id", "id", "_id"):
        value = getattr(runnable, attr, None)
        if value:
            return str(value)
    return None
