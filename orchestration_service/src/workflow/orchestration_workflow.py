"""Main orchestration workflow built with Agno Workflow."""

from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager, nullcontext
from functools import partial
from time import time
from types import MappingProxyType
from typing import Any, AsyncIterator, Literal, Mapping
from uuid import uuid4
from copy import deepcopy
from dataclasses import dataclass, replace

from agno.agent import Agent
from agno.exceptions import RunCancelledException
from agno.run import RunContext
from agno.run.base import RunStatus
from agno.run.agent import RunContentEvent, RunEvent, RunOutput
from agno.run.cancel import araise_if_cancelled
from agno.run.requirement import RunRequirement
from agno.run.team import TeamRunEvent
from agno.run.workflow import StepExecutorPausedEvent, WorkflowRunOutput
from agno.session.workflow import WorkflowSession
from schema.workflow_events import PlanExecutorEvent
from agno.workflow import Step, Workflow
from agno.workflow.types import HumanReview, StepInput, StepOutput
from agno.utils.log import log_debug, log_error, log_info, log_warning
from agno.workflow.workflow import (
    _apply_requirements_to_run_response,
)
from pydantic import BaseModel, Field

from billing.models import LOOP_AGENT_SCOPE
from billing.service import begin_run, clear_usage
from digital_worker import (
    LOOP_DIRECT_PLAN_DISPLAY_KEY,
    UPSTREAM_CONTEXT_SESSION_KEY,
    build_context_injection,
    build_remote_hitl_review,
    build_upstream_context,
    extract_all_unanswered_hitl_payload,
    extract_hitl_schemas,
    resolve_consumer_input_schema,
    set_direct_route_state,
)
from digital_worker.hitl.requirements import build_step_requirement_from_event
from agent_mailbox.schema import mailbox_session_id
from agent_mailbox.wakeup import (
    probe_wakeup,
    trigger_after_session_release,
    trigger_before_session_release,
)
from agents.loop_orchestration_agent import build_loop_orchestration_agent
from agents.worker_snapshot import (
    WORKER_SNAPSHOT_DEPENDENCY,
    WORKER_STATE_KEY,
    resume_worker_snapshot,
)
from agents.digital_worker_proxy_agent import DigitalWorkerProxyAgent
from agents.session_summary import (
    generate_session_title,
    generate_temporary_session_title,
)
from channel import (
    INTENT_STATE_KEY,
    STATE_KEY_AWARENESS,
    STATE_KEY_AWARENESS_ORIGIN,
    is_awareness_enabled,
    validate_awareness_state,
)
from extensions.execution import ExecutionContext, collect_metadata, collect_steps
from extensions.projections import project_data_sync, project_session, StateProjection
from extensions.contracts import RunIdentity
from extensions import lifecycle
from extensions.lifecycle import notify_context_handoff, notify_root_terminal
from registry.store import InMemoryAgentStore
from registry.sync import get_sync_interval_seconds
from schema.agent_info import AgentInfo
from schema.result import AggregationResult
from schema.task import TaskContext
from schema.task import TaskActivityTracker, TaskHITLInfo
from webapi import get_webapi_client
from webapi.models import DigitalWorkerModel, SesssionExtraDataResponse
from webapi.models.session import ExpertTeamPayload
from utils.content_guardrail import scan_content
from utils.event_stream import acomplete_run, get_run_event_stream
from workflow.task_activity import sync_task_activity
from workflow.cancellation_lifecycle import (
    WorkflowCancellationMixin, describe_workflow_cancellation, read_workflow_cancel_output,
)
from workflow.cancellation_persistence import persist_cancel_request, persist_owner_cancel_event
from digital_worker.jwt_token_issuer import cache_signing_key, decrypt_private_key
from utils.cancel_registry import get_cancel_registry
from utils.workflow_cancellation import iter_with_workflow_cancellation
from utils.cancel_user_context import (
    get_cancel_reason,
    get_cancel_session_id,
    publish_workflow_cancel_notification,
)
from digital_worker.hitl.registry import get_hitl_registry
from digital_worker.hitl.flow import cancel_pending_hitl
from utils import session_activity
from utils.graceful_shutdown import (
    GracefulShutdownManager,
    get_graceful_shutdown_manager,
)
from models import resolve_model
from webapi.response_parsing import describe_api_failure
from post_run import (
    POST_RUN_MARKER_KEY,
    PostRunHook,
    PostRunHost,
    PostRunRuntime,
    PreparedPostRunWorker,
    current_post_run_runtime,
    finalize_run_row,
    is_failed_final_text,
    is_post_run_run,
    match_prepared_worker,
    parse_post_run_config,
    post_run_runtime,
    precreate_run_row,
    prepare_post_run_worker,
    read_prepared_worker,
    resolve_worker_reference,
    store_prepared_worker,
    usable_prepared_worker,
)
from workflow.agent_filter import (
    extract_project_name,
    extract_user_identifier,
    filter_agents_by_visibility,
)
from workflow.event_storage_filter import EventStorageFilterMixin
from workflow.expert_team_scope import (
    merge_scope_agents,
    parse_expert_teams,
    resolve_team_agents,
)
from workflow.executor_run_lookup import find_latest_executor_run
from workflow.continue_background_mixin import ContinueBackgroundMixin
from workflow.content_event_coalescer import (
    aclose_live_content_stream,
    create_live_content_coalescer,
    wrap_live_content_events,
)
from workflow.run_persistence import (
    afinalize_workflow_run,
    asave_agent_session_runs,
    asave_session_runs,
    asave_workflow_run,
)
from workflow.session_run_trigger import emit_session_run_triggered_event
from workflow.loop_plan_event_adapter import (
    PlanStepBookkeeping,
    step_id_of,
    to_plan_executor_node_completed,
    to_plan_executor_node_started,
)
from workflow.workflow_helper import (
    current_workflow_run_id,
    extract_real_user_id,
    extract_text_content,
    extract_user_input,
    get_task_context,
    get_visibility_user_id,
    parse_output_model,
    read_step_model,
)
from workflow.session_data_step import (
    STEP_PREPARE_SESSION_DATA,
    build_failure_content,
    resolve_run_session_extra_data,
)
from workflow.token_cost import (
    summarize_token_cost_step,
    try_summarize_token_cost,
)
from schema.workflow_events import UserResponseRecordedEvent
from schema.task_events import (
    RemoteAgentHITLRequestEvent,
)

from configuration import get_active_config
from sandbox.sandbox_client import SandboxClient
from sandbox.workflow_support import (
    local_skill_directory,
    prepare_user_sandbox,
    user_sandbox_enabled,
)


@dataclass
class SessionForkResult:
    """session 级 fork 的产物坐标与复制计数。"""

    session_id: str
    forked_from_session_id: str
    workflow_id: str
    runs_copied: int
    checkpoints_copied: int


class SessionForkError(RuntimeError):
    """session fork 失败，携带 HTTP 状态码与详情供路由层映射响应。"""

    def __init__(self, *, status: int, detail: str) -> None:
        super().__init__(detail)
        self.status = status
        self.detail = detail


# 请求私有字段从 arun 带到首跑开始通知的执行参数名；在 _aexecute_stream 入口取走。
_REQUEST_STATE_KWARG = "_extension_request_state"

# 首步步骤名由 ``workflow.session_data_step`` 定义并导入（步骤结果的形状契约与读取门面
# 同在那里），此处不再重复定义。
STEP_RESOLVE_DIGITAL_WORKERS = "resolve_digital_workers"
STEP_PREPARE_SESSION_AGENTS = "prepare_session_agents"
STEP_DOWNLOAD_SKILLS = "download_skills"
STEP_PREPARE_LOOP_AGENT_INPUT = "prepare_loop_agent_input"
STEP_LOOP_EXECUTE = "loop_execute"
STEP_TEMP_TITLE = "generate_temporary_title"
STEP_PREPARE_SANDBOX = "prepare_sandbox"
STEP_FINAL_TITLE = "generate_final_title"
STEP_CALCULATE_TOKEN_COST = "calculate_token_cost"
# 空闲会话唤醒的检查步骤：插在最后一步（``return_final_output``）之前，只做只读探测并把
# 结论写进步骤输出（可观测）。**它不是唤醒的判据**——唤醒在收尾链上现场探测（见
# ``_amaybe_wakeup_in_run_tail`` / ``_amaybe_wakeup_after_release`` 的顺序约束说明），
# 因为本步骤的探测时刻比 run 真正结束早得多（其后还有 cleanup 与整轮内联 post-run run）。
STEP_MAILBOX_WAKEUP_CHECK = "mailbox_wakeup_check"
STEP_RETURN_FINAL_OUTPUT = "return_final_output"

# 会话占用释放之后那一段唤醒判定的预算（秒）。它是执行体收尾路径上的最后一步，超时即放弃
# （邮件留在 mailbox 由后续门消费），绝不把收尾拖成无限等待。
_WAKEUP_AFTER_RELEASE_TIMEOUT_SECONDS = 5.0
SESSION_TITLE_ROUND1_STARTED_KEY = "session_title_round1_started"
SESSION_TITLE_ROUND1_FINALIZED_KEY = "session_title_round1_finalized"

# 会话态通用开关（请求方在 ``session_state`` 中下发）：真值时即使只配置 1 个数字员工也留在
# 主 Agent 编排，与群聊感知会话并列作为禁用"单员工直连"的来源；假值或缺失时保持既有直连。
FORCE_ORCHESTRATION_STATE_KEY = "_force_orchestration"


@asynccontextmanager
async def _noop_async_context():
    """无需追踪时使用的空异步上下文。"""
    yield


class DigitalWorkerRoute(BaseModel):
    """当前轮次的数字员工路由结果。"""

    is_direct_routing: bool = False
    agent_id: str | None = None
    digital_workers: list[DigitalWorkerModel] = Field(default_factory=list)
    expert_teams: list[ExpertTeamPayload] = Field(default_factory=list)
    # 本 run 是否由会话 post-run hook 驱动（run 级覆盖路由的标记）。
    # 随 step_results 持久化，是"该 run 是 post-run run"的**持久化判据**（设计 D2/D7）：
    # 跨轮直连判定据此跳过 post-run run，防递归的第二重判据也用它
    # （即使运行期 ContextVar 因跨 pod/续跑丢失也成立）。
    from_post_run_hook: bool = False


class SessionAgents(BaseModel):
    """本次会话可用的智能体信息。

    在编排前步骤中根据 agent_store 和数字员工信息准备，
    编排和执行步骤从此对象读取可用 agent，不直接访问 agent_store。

    Attributes:
        agents: 以 agent_id 为键的可用智能体映射。
        post_run_worker: 本会话后置员工（会话数据 ``post_hook`` 指定）的准备结果。
            **不进** ``agents`` 映射：那是主 Agent 可见的候选清单，把"仅用于会话后置处理"
            的员工并进去会放宽会话限定员工的候选范围，与"post-run 不影响会话已指定的
            数字员工"相悖。它只供 post-run 链路使用——hook 的可用性判定与 post-run run
            的员工准备（见 ``post_run/prepared.py`` 说明的两类成因）。
    """

    agents: dict[str, AgentInfo] = Field(default_factory=dict)
    post_run_worker: PreparedPostRunWorker | None = None

    def get_agent(self, agent_id: str) -> AgentInfo | None:
        """根据 agent_id 获取智能体信息。"""
        return self.agents.get(agent_id)

    def list_agents(self) -> list[AgentInfo]:
        """返回所有可用智能体列表。"""
        return list(self.agents.values())

    def to_internal_state(self) -> dict[str, dict[str, Any]]:
        """序列化为内部运行态，保留远程调用所需的鉴权标识。

        ``AgentInfo.need_auth`` 是普通布尔字段，随 ``model_dump`` 正常序列化，
        无敏感信息保护需求（旧 ``auth_token`` 的 exclude/补回逻辑已随字段移除）。
        loop 模式工具调用子 Agent 时据此判断是否签发 JWT 鉴权。
        """
        state: dict[str, dict[str, Any]] = {}
        for agent_id, agent in self.agents.items():
            state[agent_id] = agent.to_internal_state()
        return state


async def load_persisted_plan_state(
    loop_agent: Agent | None,
    loop_session_id: str,
) -> dict[str, Any] | None:
    """从 loop 主 Agent 的持久化会话读取上一轮遗留的执行计划状态。

    多轮会话第二轮起，执行计划持久化在 loop 主 Agent 的 AgentSession
    session_state["task_toolkit_state"] 中（session_id 形如 "{workflow_session}:loop"）。
    返回 plan_steps 非空的快照 dict，供调用方注入本轮 session_state，使 prompt 能
    注入最新计划状态；无遗留计划 / 读取失败时返回 None（尽力而为，静默降级）。

    Args:
        loop_agent: loop 编排主 Agent，可为 None。
        loop_session_id: loop 主 Agent 的会话 id（"{workflow_session}:loop"）。

    Returns:
        dict[str, Any] | None: 上一轮遗留的 task_toolkit_state 快照，无则返回 None。
    """
    if loop_agent is None or not loop_session_id:
        return None
    try:
        session = await loop_agent.aget_session(session_id=loop_session_id)
        db_state = (
            (session.session_data or {}).get("session_state")
            if session is not None
            else None
        )
        if isinstance(db_state, dict):
            plan = db_state.get("task_toolkit_state")
            if isinstance(plan, dict) and plan.get("plan_steps"):
                return plan
    except Exception as exc:  # noqa: BLE001
        log_warning(
            "load_persisted_plan_state 失败 session_id=%s error=%s",
            loop_session_id,
            exc,
        )
    return None


# 等待数字员工重新上线期间的分片 sleep 间隔（秒）：每片结束后检查一次取消，
# 避免用户取消需等满整个同步周期才被感知。
_OFFLINE_WAIT_CANCEL_CHECK_SLICE_SECONDS = 5.0

# 会话 post-run 配置实例缓存的条目上限：单实例可能连续服务同一会话的多轮 run
# （内联驱动的 post-run run 也复用同一实例），只保留最近若干条以免无界增长。
_POST_RUN_CONFIG_CACHE_LIMIT = 8


async def _cancellation_aware_sleep(seconds: float, run_id: str | None) -> None:
    """带取消感知的等待。

    分片 sleep，每片结束后经 ``araise_if_cancelled`` 检查工作流取消状态
    （cancel manager 已替换为 Redis 版，跨进程有效），已取消则抛出
    ``RunCancelledException`` 终止等待；无法取得 run_id 时退化为普通 sleep。

    Args:
        seconds: 总等待秒数。
        run_id: 顶层工作流 run_id，用于取消检查；可为 None。
    """
    remaining = max(seconds, 0.0)
    while True:
        if run_id:
            # 等待边界响应取消：父 run 已标记 cancelled 时抛 RunCancelledException
            await araise_if_cancelled(run_id)
        if remaining <= 0:
            return
        slice_seconds = min(_OFFLINE_WAIT_CANCEL_CHECK_SLICE_SECONDS, remaining)
        await asyncio.sleep(slice_seconds)
        remaining -= slice_seconds


class OrchestrationWorkflow(
    ContinueBackgroundMixin,
    WorkflowCancellationMixin,
    EventStorageFilterMixin,
    Workflow,
):
    """Main orchestration workflow."""

    def __init__(
        self,
        *,
        agent_store: InMemoryAgentStore | None = None,
        loop_orchestration_agent: Agent | None = None,
        graceful_shutdown_manager: GracefulShutdownManager | None = None,
        workflow_name: str = "OrchestrationWorkflow",
        **kwargs
    ) -> None:
        self._agent_store = agent_store or InMemoryAgentStore()
        self._graceful_shutdown_manager = graceful_shutdown_manager or get_graceful_shutdown_manager()
        config = get_active_config()

        # 用于pod的优雅退出
        self._graceful_shutdown_manager.enabled = config.graceful_shutdown_enabled
        self._graceful_shutdown_manager.reject_requests_on_draining = config.graceful_shutdown_reject_requests
        # 排空期间陈旧条目闲置阈值（低于下限时管理器向上收敛，见 graceful_shutdown 模块）。
        self._graceful_shutdown_manager.stale_entry_threshold_seconds = (
            config.graceful_shutdown_stale_entry_seconds
        )

        self._loop_orchestration_agent = (
            loop_orchestration_agent
            or build_loop_orchestration_agent(
                self._agent_store,
                graceful_shutdown_manager=self._graceful_shutdown_manager,
            )
        )
        self._digital_worker_proxy_agent = DigitalWorkerProxyAgent(
            loop_agent=self._loop_orchestration_agent,
            agent_store=self._agent_store,
            graceful_shutdown_manager=self._graceful_shutdown_manager,
        )

        self._loop_main_agent_hitl_trackers_by_session: dict[str, TaskActivityTracker] = {}
        # HITL 暂停时缓存当前 PlanStepBookkeeping，供 /continue 复用。
        # 主 Agent 在 continue 后通常不会再次调用 task_update_plan_tool 重发完整计划，
        # 若新建空 bookkeeping，则后续 PlanStepCompleted 触发 build_plan_updated_event
        # 时会构造 plan_id/goal/steps 全空的 PlanUpdatedEvent，前端会"丢计划"。
        self._loop_bookkeepings_by_session: dict[str, PlanStepBookkeeping] = {}
        # 续跑执行期 workflow 活 session_state 的 run 级登记：框架 ``_acontinue_execute_stream``
        # 调 ``_aroute_executor_requirements_stream`` 时不传 session_state，由本类的
        # ``_acontinue_execute_stream`` 覆写在执行体生命周期内按 run_id 登记、退出时摘除。
        self._continue_session_states_by_run: dict[str, dict[str, Any]] = {}
        # 会话 post-run 配置的 run 级缓存（有界）：``_prepare_session_data`` 解析出配置
        # 后按 run_id 记入，供 hook 在"step_results 尚未补齐"（异常失败分支）时回退读取。
        # 副本重建后该缓存为空——每个请求都会重新跑 ``_prepare_session_data``，故无碍。
        self._post_run_configs_by_run_id: dict[str, Any] = {}

        self.sandbox_client = SandboxClient(config_key="default")

        steps = [
            Step(name=STEP_PREPARE_SESSION_DATA, executor=self._prepare_session_data),
            Step(name=STEP_RESOLVE_DIGITAL_WORKERS, executor=self._resolve_digital_workers),
            Step(name=STEP_PREPARE_SESSION_AGENTS, executor=self._prepare_session_agents),
            Step(name=STEP_TEMP_TITLE, executor=self._generate_temporary_title),
            Step(name=STEP_PREPARE_SANDBOX, executor=self._prepare_sandbox),
            Step(name=STEP_DOWNLOAD_SKILLS, executor=self._download_skills),
        ]
        steps.extend(
            [
                Step(
                    name=STEP_PREPARE_LOOP_AGENT_INPUT,
                    executor=self._prepare_loop_agent_input,
                ),
                Step(
                    name=STEP_LOOP_EXECUTE,
                    agent=self._digital_worker_proxy_agent,
                    add_workflow_history=False,
                    # 关键步骤：失败应直接外抛，而不是默认的 ``skip``——后者会把
                    # 异常吞掉、把 step 标记为 failed/skipped，导致前端"运行数据"
                    # 视图把失败/取消的任务显示成正常完成或错误页。
                    # ``RunCancelledException`` 在 agno 3.1.2 由框架执行循环内部
                    # 捕获并收敛为 cancelled 终态（不再冒泡到外层 except），
                    # 这里的 ``fail`` 仍负责普通执行异常的外抛语义。
                    # agno 3.x 起 ``on_error`` 由 Step 迁到 HumanReview，
                    # 只能用 human_review=HumanReview(on_error=...) 表达。
                    human_review=HumanReview(on_error="fail"),
                    # 关闭 agno Step 的自动重试。直连数字员工时，``_run_direct_stream``
                    # 入口会先 pop 掉路由标记，再调用远程；一旦远程 URL 错误抛异常，
                    # 重试会导致 session_state 已被清理而发生路由漂移。
                    max_retries=0,
                ),
            ]
        )
        steps.append(Step(name=STEP_FINAL_TITLE, executor=self._generate_final_title))

        # cost 汇总步骤：读取 token_usage_log 中本次 workflow 的所有 cost 记录，
        # 汇总为 TokenCostSummary 并返回给前端。放在所有业务步骤之后。
        steps.append(
            Step(
                name=STEP_CALCULATE_TOKEN_COST,
                executor=summarize_token_cost_step,
                # 费用汇总失败不应影响工作流结果
                human_review=HumanReview(on_error="skip"),
            )
        )

        steps.extend(collect_steps())

        # 空闲会话唤醒的检查步骤：放在最后一步（``return_final_output``）**之前** ——
        # 检查结论随 ``step_results`` 落库（前端"运行数据"可见），且其输出不会覆盖业务终态。
        # 只读检查（不消费邮件、不启动 run），失败按 skip 降级（不影响本轮 run）。
        steps.append(
            Step(
                name=STEP_MAILBOX_WAKEUP_CHECK,
                executor=self._check_mailbox_wakeup,
                # agno 3.x 起 on_error 在 HumanReview 上（Step 无该字段）
                human_review=HumanReview(on_error="skip"),
            )
        )

        # 最终结果步骤：把 loop_execute 的业务结果重新作为
        # workflow 最终输出，避免被 calculate_token_cost 的 TokenCostSummary 覆盖。
        steps.append(
            Step(
                name=STEP_RETURN_FINAL_OUTPUT,
                executor=self._return_final_output,
            )
        )

        super().__init__(
            name=workflow_name,
            steps=steps,
            debug_mode=True,
            stream=True,
            stream_events=True,
            events_to_skip=[TeamRunEvent.run_intermediate_content],
            **kwargs
        )

    def initialize_workflow(self) -> None:
        """初始化 Workflow ID，并将稳定身份绑定到 loop 执行代理。"""
        super().initialize_workflow()
        if self._digital_worker_proxy_agent is not None and self.id:
            self._digital_worker_proxy_agent.bind_workflow(str(self.id))

    def arun(
        self,
        input=None,
        additional_data=None,
        user_id=None,
        run_id=None,
        session_id=None,
        session_state=None,
        **kwargs,
    ):
        """重写 arun，统一开启事件流并透传当前 session_id。

        Args:
            input: 工作流输入。
            additional_data: 附加数据。
            user_id: 用户 ID。
            run_id: 运行 ID。
            session_id: 工作流 session_id。
            session_state: 会话状态字典。
            **kwargs: 其他参数透传给框架。

        Returns:
            框架 arun 的返回值。
        """
        if kwargs.get("stream") is not False:
            kwargs["stream"] = True
            kwargs["stream_events"] = True

        if session_state is None:
            session_state = {}
        # 框架会把请求状态与库态原地合并并预保存，请求私有字段必须在此之前移出，
        # 经执行参数带到首跑开始通知（agno 原样把 kwargs 交给 _aexecute_stream）。
        kwargs[_REQUEST_STATE_KWARG] = lifecycle.pop_request_state(session_state)

        return super().arun(
            input=input,
            additional_data=additional_data,
            user_id=user_id,
            run_id=run_id,
            session_id=session_id,
            session_state=session_state,
            **kwargs,
        )

    async def afork_session(
        self,
        source_session_id: str,
        *,
        user_id: str | None = None,
    ) -> "SessionForkResult":
        """把源 workflow session 整段对话复制成全新的独立 workflow session。

        与 run 级 fork（``/continue?fork=true``，同 session 内新建 run）不同，
        session 级 fork 产出独立的 WorkflowSession，分支从最后状态继续，与源
        互不影响，且同一源可被多次 fork 产生并行分支。对应 agno Agent 级
        ``afork_session`` 的 workflow 层等价物，但需额外复制 AgentSession 与
        ``agent_run_checkpoints`` 表，保持三层原子一致。

        约束：仅允许终态分叉。源会话任一 run 处于 paused 或仍有数字员工 HITL
        pending 时拒绝（返回 409），避免迁移挂起的 Redis HITL key 与协程现场。

        Args:
            source_session_id: 源 workflow session_id。
            user_id: 调用方 user_id；非空时用于 ownership 校验，session 不属于
                该 user 则视为不存在。

        Returns:
            新 session 的坐标与复制计数。

        Raises:
            SessionForkError: 源不存在（404）/ 源非终态（409）/ repository 不可用（503）。
        """
        # 步骤 a：加载源 WorkflowSession + 终态校验
        source_ws = await self.aget_session(session_id=source_session_id, user_id=user_id)
        if source_ws is None:
            raise SessionForkError(status=404, detail="source session not found")
        if await self._has_unfinished_hitl(source_ws):
            raise SessionForkError(
                status=409,
                detail="source session has unfinished HITL; resolve or cancel before fork",
            )

        # 步骤 b：deepcopy WorkflowSession，分配新坐标
        new_session_id = str(uuid4())
        new_ws = deepcopy(source_ws)
        await project_session(
            new_ws, StateProjection.FORK, RunIdentity(session_id=new_session_id),
        )
        new_ws.session_id = new_session_id
        new_ws.user_id = user_id or source_ws.user_id
        # workflow_id 是 OrchestrationWorkflow 实例 id，单实例服务所有 session，
        # 多 session 共享是常态，故保持不变。
        new_ws.workflow_id = source_ws.workflow_id
        new_ws.created_at = int(time())
        new_ws.updated_at = int(time())

        # 步骤 c：重写 workflow run 坐标 + lineage + 内嵌 agent run
        workflow_run_id_map: dict[str, str] = {}
        agent_run_id_map: dict[str, str] = {}
        source_session_id_str = source_ws.session_id or ""
        for wf_run in new_ws.runs or []:
            old_wf_run_id = wf_run.run_id or ""
            new_wf_run_id = str(uuid4())
            if old_wf_run_id:
                workflow_run_id_map[old_wf_run_id] = new_wf_run_id
            wf_run.run_id = new_wf_run_id
            wf_run.session_id = new_session_id
            # lineage 写 metadata（WorkflowRunOutput 无原生 forked_from_* 字段）
            wf_run.metadata = {
                **(wf_run.metadata or {}),
                "forked_from_session_id": source_session_id_str,
                "forked_from_run_id": old_wf_run_id,
            }
            # 重写 step_executor_runs 内嵌的主 Agent RunOutput 坐标
            for exec_run in wf_run.step_executor_runs or []:
                # 远程数字员工 member run 不在本地 DB，只重写主 Agent RunOutput
                # （通过 agent_session_id == "{source}:loop" 识别）。
                if not isinstance(exec_run, RunOutput):
                    continue
                old_agent_run_id = exec_run.run_id or ""
                new_agent_run_id = str(uuid4())
                if old_agent_run_id:
                    agent_run_id_map[old_agent_run_id] = new_agent_run_id
                exec_run.run_id = new_agent_run_id
                exec_run.session_id = f"{new_session_id}:loop"
                exec_run.parent_run_id = new_wf_run_id
                # 原生 forked_from_* 字段：仅当为空时写，使嵌套 fork 指向根
                # （参照 agno _build_forked_session 的 only-if-empty 语义）
                if not exec_run.forked_from_session_id:
                    exec_run.forked_from_session_id = source_session_id_str
                if not exec_run.forked_from_run_id:
                    exec_run.forked_from_run_id = old_agent_run_id

        # 步骤 d：处理 session_data["session_state"]
        # 保留业务态（plan / agents 白名单 / task_toolkit_state / session_name 等），
        # 清理 per-run 暂存，避免新 session 首 run token 重复算费或 run_id 漂移。
        # 参照 overlay_checkpoint_state 的清理列表。
        session_data = new_ws.session_data
        if session_data is not None:
            ss = session_data.setdefault("session_state", {})
            ss.pop("_active_task_context", None)
            ss.pop("_workflow_run_id", None)
            clear_usage(ss)
            ss["_eval_plan_snapshots"] = []
            ss["_eval_loop_iterations"] = []
            ss["_eval_loop_meta"] = {}
            # 记忆提供内部键：fork/regenerate 出的新 root **不继承**源的提供授权
            # （design D8：本批没有给 fork 入口签发新可信 context 的协议，故按无记忆降级）。
            # 这里用整份清洗而不是往上面的 pop 列表再加一项：清洗覆盖**任意层级**，将来
            # 新增载体不必再回来改这个列表——漏改一次就是一个静默的跨 root 授权继承。
            session_data["session_state"] = project_data_sync(ss, StateProjection.FORK)
            # 注意：会话级执行观察记录刻意不在此清理——它不是
            # per-run 暂存，而是"本会话调用过哪些数字员工及其工具调用"的会话级记录，
            # fork 出的新会话继承 fork 前的调用历史，与上方保留的 plan / 步骤结果等业务态
            # 一致（清理会导致新会话丢失 fork 前的执行轨迹）。
            # session 级 lineage
            session_data["forked_from_session_id"] = source_session_id_str

        new_ws.metadata = {
            **(new_ws.metadata or {}),
            "forked_from_session_id": source_session_id_str,
            "forked_at": int(time()),
        }

        # 步骤 e：保存新 WorkflowSession（会话行只存元数据）
        await self.asave_session(new_ws)
        # agno 3.x 起 run 独立成 runs 表：fork 复制出的 runs 必须逐个补写，
        # 否则新会话在 DB 里 runs 为空，分支续跑拿不到历史。
        await asave_session_runs(self, new_ws)

        # 步骤 f：复制 AgentSession（{source}:loop -> {new}:loop）
        if self._loop_orchestration_agent is not None:
            await self._fork_agent_session(
                source_session_id=source_session_id_str,
                new_session_id=new_session_id,
                source_user_id=source_ws.user_id,
                user_id=user_id,
                agent_run_id_map=agent_run_id_map,
            )

        # 步骤 g：复制 checkpoint 行
        checkpoints_copied = await self._fork_checkpoints(
            source_workflow_id=source_ws.workflow_id or "",
            source_session_id=source_session_id_str,
            new_session_id=new_session_id,
            workflow_run_id_map=workflow_run_id_map,
            agent_run_id_map=agent_run_id_map,
        )

        log_info(
            f"session forked session_id={new_session_id} forked_from={source_session_id_str} "
            f"runs={len(new_ws.runs or [])} checkpoints={checkpoints_copied}"
        )

        return SessionForkResult(
            session_id=new_session_id,
            forked_from_session_id=source_session_id_str,
            workflow_id=new_ws.workflow_id or "",
            runs_copied=len(new_ws.runs or []),
            checkpoints_copied=checkpoints_copied,
        )

    async def _has_unfinished_hitl(self, ws: WorkflowSession) -> bool:
        """判断源会话是否处于非终态（有未完成 HITL）。

        命中任一即拒绝 fork：
        1. last run 处于 paused（主 Agent HITL 暂停中）；
        2. 任一 workflow run 仍有数字员工 HITL pending（Redis ``hitl:by_workflow``
           Set 非空）。
        """
        runs = ws.runs or []
        if not runs:
            return False
        if getattr(runs[-1], "status", None) == RunStatus.paused:
            return True
        registry = get_hitl_registry()
        for run in runs:
            run_id = getattr(run, "run_id", None)
            if run_id and await registry.has_pending_hitl_for_workflow_run(run_id):
                return True
        return False

    async def _fork_agent_session(
        self,
        *,
        source_session_id: str,
        new_session_id: str,
        source_user_id: str | None,
        user_id: str | None,
        agent_run_id_map: dict[str, str],
    ) -> None:
        """复制主 Agent 的 AgentSession（{source}:loop -> {new}:loop）。

        不复用 agno ``Agent.afork_session``：它不改 workflow_id、不复制 checkpoint
        表，无法与 workflow 层保持原子一致。此处手动 deepcopy + 字段修正。
        """
        main_agent = self._loop_orchestration_agent
        if main_agent is None:
            return
        source_agent_session_id = f"{source_session_id}:loop"
        new_agent_session_id = f"{new_session_id}:loop"
        source_agent_session = await main_agent.aget_session(
            session_id=source_agent_session_id, user_id=source_user_id
        )
        if source_agent_session is None:
            # loop 模式理论上必有 agent session；缺失时跳过，仅防御性处理。
            return
        new_agent_session = deepcopy(source_agent_session)
        await project_session(
            new_agent_session, StateProjection.FORK,
            RunIdentity(session_id=new_session_id),
        )
        new_agent_session.session_id = new_agent_session_id
        new_agent_session.user_id = user_id or source_agent_session.user_id
        new_agent_session.workflow_id = source_agent_session.workflow_id
        new_agent_session.created_at = int(time())
        new_agent_session.updated_at = int(time())
        for run in new_agent_session.runs or []:
            old_agent_run_id = run.run_id or ""
            new_agent_run_id = agent_run_id_map.get(old_agent_run_id) or str(uuid4())
            run.run_id = new_agent_run_id
            run.session_id = new_agent_session_id
            # 嵌套 fork 保留根指针：仅当为空时写
            if not run.forked_from_session_id:
                run.forked_from_session_id = source_session_id
            if not run.forked_from_run_id:
                run.forked_from_run_id = old_agent_run_id
        agent_session_data = new_agent_session.session_data
        if agent_session_data is not None:
            agent_session_data = dict(agent_session_data)
            agent_session_data["forked_from_session_id"] = source_agent_session_id
            new_agent_session.session_data = agent_session_data
        await main_agent.asave_session(new_agent_session)
        # 同上：agent 会话的 runs 也要逐个补写，否则 fork 出的 :loop 会话丢掉主
        # Agent 历史（add_history_to_context / num_history_runs 依赖它）。
        await asave_agent_session_runs(main_agent, new_agent_session)

    async def _fork_checkpoints(
        self,
        *,
        source_workflow_id: str,
        source_session_id: str,
        new_session_id: str,
        workflow_run_id_map: dict[str, str],
        agent_run_id_map: dict[str, str],
    ) -> int:
        """复制源会话的 agent_run_checkpoints 行到新坐标。

        重写 session_id / run_id / workflow_session_id / workflow_run_id 列；
        workflow_id / message_index / schema_version / semantic_state 不变。
        新坐标唯一键不与源行冲突。
        """
        from db.agent_run_checkpoint import (
            AgentRunCheckpoint,
            CheckpointRepositoryUnavailable,
            get_repository,
        )

        try:
            repository = get_repository(required=True)
            assert repository is not None
            repository.require_ready()
        except CheckpointRepositoryUnavailable as exc:
            raise SessionForkError(status=503, detail=str(exc)) from exc

        source_checkpoints = await repository.list_full_for_workflow_session(
            source_workflow_id, source_session_id
        )
        if not source_checkpoints:
            return 0
        new_agent_session_id = f"{new_session_id}:loop"
        forked = [
            AgentRunCheckpoint(
                session_id=new_agent_session_id,
                run_id=agent_run_id_map.get(cp.run_id) or cp.run_id,
                message_index=cp.message_index,
                workflow_id=cp.workflow_id,
                workflow_session_id=new_session_id,
                workflow_run_id=workflow_run_id_map.get(cp.workflow_run_id) or cp.workflow_run_id,
                schema_version=cp.schema_version,
                semantic_state=cp.semantic_state,
                created_at=cp.created_at,
            )
            for cp in source_checkpoints
        ]
        return await repository.bulk_insert_for_fork(forked)

    async def acancel_run(self, run_id: str) -> bool:
        """重写 acancel_run，对所有派生子 run 触发级联取消。

        框架负责当前 run_id 及原生 executor/member 的取消。本项目额外派生的
        远程数字员工和 Loop 子运行不一定在原生成员表中，因此在父类返回后，
        从 ``ParentChildRunRegistry`` 递归传播取消，最后清空映射避免泄漏。
        取消元数据先登记，避免子协程先响应取消而丢失结构化来源。

        额外补强（HITL 取消场景）：
        1. 对本 run_id 关联的数字员工 HITL 原子投递 Redis cancel signal，并从
           snapshot 通知远程数字员工取消，覆盖 owner pod 已退出的场景。
        2. 当工作流自身因为主 Agent 的 ``get_user_input`` / ``ask_user`` 进入
           ``RunStatus.paused`` 时（``arun()`` 已返回，没有任何活跃任务可被打
           断），直接把持久化的 run 改写为 ``cancelled``、写入
           ``WorkflowCancelledEvent`` 到事件流，并清理对应的暂停活动
           快照——使得前端订阅 SSE 时能立刻感知到取消。

        参数:
            run_id: 要取消的父 workflow run_id。

        返回:
            bool: 父类 ``acancel_run`` 的结果。
        """
        # 父类取消失败时仍需继续执行本项目的级联取消、HITL 唤醒和任务状态
        # 上报。先暂存异常，全部后处理结束后再原样抛出，避免子 Agent 与前端
        # 状态因父类单点失败而遗留在 running/review。
        try:
            observed = await read_workflow_cancel_output(self, run_id)
        except Exception as exc:
            log_warning(f"acancel_run preflight failed run_id={run_id}: {exc}")
        else:
            if getattr(observed, "status", None) in {
                RunStatus.completed, RunStatus.error, RunStatus.cancelled,
            }:
                if observed.status == RunStatus.cancelled:
                    await self._finalize_memory_feedback_for_cancel(observed, run_id)
                return False
        await publish_workflow_cancel_notification(run_id)
        super_cancel_error: Exception | None = None
        result = False
        try:
            await get_cancel_registry().mark_cancelled(run_id, get_cancel_reason() or "")
        except Exception as exc:
            log_warning(f"acancel_run cancellation metadata failed run_id={run_id} error={exc}")
        try:
            result = await super().acancel_run(run_id=run_id)
        except Exception as exc:  # noqa: BLE001
            super_cancel_error = exc
            log_warning(
                f"acancel_run parent cancellation failed run_id={run_id} error={exc}"
            )
        try:
            registry = get_cancel_registry()
            await registry.cascade_cancel(run_id)
            await registry.drop_parent(run_id)
        except Exception as exc:  # noqa: BLE001
            log_warning(f"acancel_run cascade failed run_id={run_id} error={exc}")

        # 原子投递数字员工 HITL cancel signal，并从 snapshot 直接通知远端取消。
        # 即使父 cancel_registry 已通过 watcher 协作传播，这里仍需显式投递，
        # 以覆盖 owner pod 已退出、无人消费本地状态的场景。
        try:
            cancelled_hitl_ids = await cancel_pending_hitl(
                run_id,
                reason=f"workflow run {run_id} cancelled",
            )
            if cancelled_hitl_ids:
                log_info(
                    f"acancel_run signalled digital worker hitl run_id={run_id} "
                    f"hitl_ids={cancelled_hitl_ids}"
                )
        except Exception as exc:  # noqa: BLE001
            log_warning(
                f"acancel_run hitl wake failed run_id={run_id} error={exc}"
            )

        # 处理"主 Agent 触发 HITL → workflow 自身处于 paused 状态"的取消场景：
        # 由于 arun() 已返回，没有任何活跃任务，cancellation_manager 标记仅
        # 改变内存态，DB 中的 run 仍是 paused，前端持续看到等待用户输入。
        # 这里直接把 run 改写为 cancelled，并发出 WorkflowCancelledEvent。
        # 同时不论 run 是否处于 paused，都把"运行数据"视图同步成 cancelled，
        # 否则前端会持续看到 review / running 状态。
        try:
            await self._handle_run_cancelled(run_id)
        except Exception as exc:  # noqa: BLE001
            log_warning(
                f"acancel_run cancelled-run handling failed run_id={run_id} error={exc}"
            )

        # 顶层状态与远程 cancel 均已推进后，清除本 workflow 的数字员工 HITL
        # pending/signal/index，避免 reaper 下一轮再次把同一会话判定为超时。
        # workflow cancel 标记自身带 TTL，仍保留用于跨 pod owner 的最终取消感知。
        try:
            cleaned_hitl_ids = await get_hitl_registry().finalize_cancelled_workflow(run_id)
            if cleaned_hitl_ids:
                log_info(
                    f"acancel_run cleaned hitl keys run_id={run_id} "
                    f"hitl_ids={cleaned_hitl_ids}"
                )
        except Exception as exc:  # noqa: BLE001
            log_warning(
                f"acancel_run hitl cleanup failed run_id={run_id} error={exc}"
            )

        if super_cancel_error is not None:
            raise super_cancel_error

        return result

    async def _handle_run_cancelled(self, run_id: str) -> None:
        """``acancel_run`` 的取消后处理：状态持久化与活动同步。

        典型场景：
        - 主 Agent HITL 暂停场景：``arun`` 已返回，DB 中 run.status = paused，
          需要把状态推进到 cancelled 并向事件流推送 cancel 事件，
          让 SSE 订阅者立即感知。
        - 远程子智能体 HITL 场景：workflow 仍 running，Redis cancel signal 与
          级联取消终止等待，但前端"运行数据"视图仍依赖 ``sync_task_activity``
          的最终 cancelled 状态才能跳出 review。

        本方法**始终**尝试同步 ``sync_task_activity(status="cancelled")``：
        即使没有缓存的 tracker，也用空 tracker 兜底，确保后端能把整体状态
        推进到 cancelled，覆盖之前 review/running 的旧值。
        """
        run_response = None
        # ``/cancel`` 路由侧由 ``register_cancel_user_context_middleware`` 把
        # query 中的 ``session_id`` 写入 ContextVar。未提供时经单运行读取门面
        # 查询，不加载或保存整份会话；鉴权和归属校验仍由原生路由负责。
        cancel_session_id = get_cancel_session_id()
        try:
            run_response = await read_workflow_cancel_output(self, run_id)
        except Exception as exc:  # noqa: BLE001
            log_warning(
                f"acancel_run get_run_output failed run_id={run_id} "
                f"session_id={cancel_session_id} error={exc}"
            )

        # reaper 等内部取消路径会从 HITL snapshot 绑定 cancel_session_id。
        # 即使 run_response 临时读取失败，也应使用这个可信会话 ID 上报
        # task activity=cancelled，避免前端状态残留在 review/running。
        session_id: str | None = cancel_session_id
        if run_response is not None:
            session_id = getattr(run_response, "session_id", None) or cancel_session_id
            if getattr(run_response, "status", None) in {
                RunStatus.completed, RunStatus.error,
            }:
                return

        # 仅原子更新最新活跃行，禁止用本请求读取的旧快照覆盖 owner 的历史事件。
        if (
            run_response is not None
            and getattr(run_response, "status", None) in (
                RunStatus.paused, RunStatus.running, RunStatus.pending,
            )
        ):
            await self._advance_paused_run_to_cancelled(run_response, run_id)

        # 记忆反馈 root 收口：取消失败/未读取到 run 时没有可信终态依据，不触发。
        # 放在推进分支之后，使 paused/running 被本入口改写为 cancelled 的情况与
        # 已确认 cancelled 的幂等重入共用同一个挂点；不依赖原执行协程 finally。
        await self._finalize_memory_feedback_for_cancel(run_response, run_id)

        # 不论 run 当前状态如何，统一把任务活动状态同步为 cancelled。
        # 远程子智能体 HITL 在 workflow 仍 running 时被取消时，这里是唯一
        # 把"运行数据"视图从 review/running 推进到 cancelled 的入口。
        # reason 取自 cancel 流程绑定的上下文：HITL 超时 reaper 绑定
        # "hitl timeout"，用户主动 /cancel 由中间件按是否带 user_id 绑定
        # "user {user_id} cancelled" 或 "hitl timeout"，便于后端区分。
        if session_id:
            tracker = (
                self._pop_loop_main_agent_hitl_tracker(session_id)
                or self._pop_loop_activity_tracker(session_id)
                or TaskActivityTracker()
            )
            cancel_reason = get_cancel_reason() or ""
            try:
                sync_task_activity(
                    session_id,
                    tracker,
                    override_status="cancelled",
                    reason=cancel_reason,
                )
            except Exception as exc:  # noqa: BLE001
                log_warning(
                    f"acancel_run sync_task_activity failed run_id={run_id} "
                    f"session_id={session_id} error={exc}"
                )

        await lifecycle.notify_session_cleanup(lifecycle.SessionCleanupEvent(
            agent=getattr(self, "_loop_orchestration_agent", None),
            session_id=session_id or cancel_session_id,
            run_id=run_id,
            reason="cancelled",
        ))

    async def _advance_paused_run_to_cancelled(
        self,
        run_response: Any,
        run_id: str,
    ) -> None:
        """把已读取出的运行或暂停快照推进到 cancelled 并通知前端。

        从 ``_handle_run_cancelled`` 中拆出来，便于职责清晰：
        真正 paused 或 reaper 兜底可直接结束事件流；运行中的 owner 必须先保存完整
        历史再发布终态。取消请求只条件更新最新行，不保存本地旧快照或旧会话。
        """
        from agno.run.workflow import WorkflowCancelledEvent  # 局部 import 避免循环

        diagnostics = await describe_workflow_cancellation(run_response, run_id)
        cancel_message = diagnostics.reason
        if not diagnostics.should_finalize:
            if diagnostics.observed_status == "running":
                log_info(
                    "acancel_run cancellation_requested "
                    f"state_transition=running->cancel_requested phase={diagnostics.phase} "
                    f"cancel_source={diagnostics.source} run_id={run_id} "
                    f"session_id={getattr(run_response, 'session_id', None)} "
                    f"reason={cancel_message!r}"
                )
            return
        cancel_event = WorkflowCancelledEvent(
            run_id=run_id,
            workflow_id=self.id,
            workflow_name=self.name,
            session_id=getattr(run_response, "session_id", None),
            reason=cancel_message,
        )
        try:
            updated = await persist_cancel_request(self, run_response, cancel_event)
        except Exception as exc:  # noqa: BLE001
            log_warning(f"acancel_run persist failed run_id={run_id} error={exc}")
            return
        if not updated:
            log_info(f"acancel_run terminal_or_missing run_id={run_id}, skip stale snapshot")
            return
        run_response.status = RunStatus.cancelled
        if run_response.events is None:
            run_response.events = []
        run_response.events.append(cancel_event)

        try:
            await get_run_event_stream().add_event(run_id, cancel_event)
            await acomplete_run(run_id, RunStatus.cancelled)
        except Exception as exc:  # noqa: BLE001
            log_warning(f"acancel_run event stream write failed run_id={run_id} error={exc}")

        log_info(
            f"acancel_run state_transition={diagnostics.observed_status}->cancelled "
            f"phase={diagnostics.phase} cancel_source={diagnostics.source} "
            f"run_id={run_id} session_id={getattr(run_response, 'session_id', None)} "
            f"reason={cancel_message!r}"
        )

    async def _finalize_memory_feedback_for_cancel(
        self,
        run_response: Any,
        run_id: str,
    ) -> None:
        """取消路径的反馈 root 收口：只在已有可信终态依据时触发。

        与 ``_aunregister_workflow_run`` 分离：该方法的整套注销含撤销 context、
        驻留注销与 drain 唤醒副作用，取消旁路不应为了收口记忆而附带执行它们。
        本方法只组合既有的幂等公共门面 ``finalize_root_terminal``。

        触发条件：
        - ``run_response`` 读取失败（``None``）或状态未知：没有可信终态依据，不触发；
        - 状态为 paused/running：由调用点先改写为 cancelled，再走到这里；
        - 状态已是 completed/error/cancelled：允许幂等重入，门面自身按事实收口。

        门面触发与实际落库分开：这里只负责触发，落库结果由 lifecycle 事务与补偿
        保证；失败只记诊断，不影响取消完成。
        """
        if run_response is None or not run_id:
            return
        status = getattr(run_response, "status", None)
        status_value = str(getattr(status, "value", status) or "").strip().lower()
        if status_value not in ("completed", "error", "cancelled"):
            return
        try:
            await notify_root_terminal(run_id, status_value)
        except Exception as exc:  # noqa: BLE001 - 收口失败不阻断取消链路
            log_warning(
                f"acancel_run 记忆反馈 root 收口失败 run_id={run_id} "
                f"error={type(exc).__name__}"
            )

    async def _cleanup_on_completion(
        self, *, session_id: str | None, run_id: str | None
    ) -> None:
        """正常完成后，在会话后置任务启动前通知扩展清理资源。"""
        await lifecycle.notify_session_cleanup(lifecycle.SessionCleanupEvent(
            agent=getattr(self, "_loop_orchestration_agent", None),
            session_id=session_id,
            run_id=run_id,
            reason="completed",
        ))

    async def _apublish_stream_event(
        self,
        event: Any,
        run_id: str,
        websocket_handler: Any = None,
    ) -> int | None:
        """事件发布出口：workflow 级终态事件发布后幂等注销 run 排空条目。

        agno 3.x 的执行循环不做传输，所有消费方（后台生产者、原生续跑流、本项目的
        后台续跑 / 透传续跑）都对 yield 出来的每个事件调用本方法发布到事件流，故它是
        事件层兜底唯一可靠的挂点。

        这里的注销是**兜底**，不是权威锚点：权威信号是"执行体是否仍驻留本 pod"
        （``_aexecute_stream`` / ``acontinue_run`` 的入口与 ``finally``）。本仓存在若干
        终态只写事件流而不流经本方法的事件旁路（paused run 被 cancel /
        reaper 超时、后台续跑异常、legacy 接管），因此
        MUST NOT 依赖"终态事件必然到达"来保证注销（design D2）。

        兜底的两个必要约束（缺一会造成真实损害）：

        - **只对本实例已无驻留执行体的 run 生效**：agno 在**执行体尾部最前面**就
          ``yield WorkflowCompletedEvent``，其后还有终态落库、本覆写层的
          ``_cleanup_on_completion`` 与会话 post-run hook。若见事件即注销，最后一个在途
          run 会在收尾与 post-run 之前就被判定"排空完成"，进程可能提前退出、截断终态
          落库与 post-run。注意本兜底**不覆盖**"``finally`` 永不到达"的泄漏（那种情况下
          驻留标记同样不会被摘除）：泄漏条目由陈旧剔除 + 23h 硬超时收口（design D1/D7）；
          兜底覆盖的是"执行体已注销但事件后到"与"注销本身失败"这类形态。
        - **只对发布目标 run 自身的终态事件生效**：嵌套子 workflow / post-run run 的终态
          事件同样经外层 run_id 发布，按类型匹配会把父 run 条目误清（spec 要求子 run 不
          影响父 run 条目），故必须比对事件自带的 run_id。

        Returns:
            事件在事件流中的序号；发布失败时为 None（与框架一致）。
        """
        event_index = await super()._apublish_stream_event(  # type: ignore[misc]
            event, run_id, websocket_handler
        )
        from agno.run.workflow import (
            WorkflowCancelledEvent,
            WorkflowCompletedEvent,
            WorkflowErrorEvent,
        )

        if isinstance(event, WorkflowCompletedEvent):
            final_status = "completed"
        elif isinstance(event, WorkflowErrorEvent):
            final_status = "error"
        elif isinstance(event, WorkflowCancelledEvent):
            final_status = "cancelled"
        else:
            return event_index
        event_run_id = getattr(event, "run_id", None)
        if run_id and event_run_id and event_run_id != run_id:
            # 子 workflow / 其他 run 的终态事件：不影响本 run 条目。
            return event_index
        run_id = run_id or event_run_id
        if run_id and self._is_run_resident(run_id):
            return event_index
        await self._aunregister_workflow_run(run_id, final_status)
        return event_index

    def _touch_workflow_run(self, run_id: str | None) -> None:
        """刷新 run 条目的最近活动时间（best-effort）。

        本方法挂在事件流的每个事件上，故 MUST 吞掉一切普通异常：排空记账失败绝不能
        打断业务事件流。失败只告警一次，避免按事件刷日志。
        """
        if not run_id:
            return
        # 会话占用标记的心跳：与排空活动时间同一个"事件流仍在推进"的信号源，节流与
        # 失败遏制都在 utils.session_activity 内（本方法挂在每个事件上，绝不能抛）。
        session_activity.touch_active(run_id)
        try:
            self._get_shutdown_manager().touch_workflow_run(run_id)
        except Exception as exc:  # noqa: BLE001 - 排空记账失败不阻断业务
            if not getattr(self, "_touch_failure_warned", False):
                self._touch_failure_warned = True
                log_warning(
                    f"graceful shutdown touch run failed run_id={run_id} error={exc}"
                )

    def _is_run_resident(self, run_id: str | None) -> bool:
        """本实例当前是否仍持有该 run 的执行体。

        ``object.__new__`` 构造的替身没有 ``_resident_run_ids``，``getattr`` 兜底为空集合
        （等价于"没有驻留执行体"，兜底注销照常生效）。
        """
        if not run_id:
            return False
        return run_id in getattr(self, "_resident_run_ids", ())

    def _mark_run_resident(self, run_id: str | None) -> None:
        """标记本实例正持有该 run 的执行体。"""
        if not run_id:
            return
        if not hasattr(self, "_resident_run_ids"):
            self._resident_run_ids: set[str] = set()
        self._resident_run_ids.add(run_id)

    def _clear_run_resident(self, run_id: str | None) -> None:
        """摘除执行体驻留标记（执行体退出）。"""
        if not run_id:
            return
        resident = getattr(self, "_resident_run_ids", None)
        if resident is not None:
            resident.discard(run_id)

    def _get_shutdown_manager(self) -> GracefulShutdownManager:
        """获取排空管理器，供 run 级登记/注销与活跃信号刷新使用。

        实例属性缺省时回退到进程共享单例：管理器在生产上就是进程级单例
        （``agentos_main`` 与 ``Deep_copy`` 重建的副本都解析到同一个对象），实例属性
        只用于显式注入；``object.__new__`` 构造的替身没有该属性，回退保证锚点逻辑不因
        实例来源而失效。
        """
        manager = getattr(self, "_graceful_shutdown_manager", None)
        if manager is None:
            return get_graceful_shutdown_manager()
        return manager

    async def _aregister_workflow_run(
        self,
        run_id: str | None,
        *,
        session_id: str | None,
        register_reason: str,
    ) -> None:
        """登记 run 级排空条目（幂等，best-effort）。

        排空记账不得影响业务执行，故这里吞掉普通异常只告警（``asyncio.CancelledError``
        是 BaseException，不会被吞掉，取消照常传播）。

        Args:
            run_id: 编排 run 标识；为空时不登记（无法作为注册表键）。
            session_id: 会话 ID，供远程任务条目联动剔除。
            register_reason: 登记原因，``start``（首跑）/ ``resume``（续跑）。
        """
        if not run_id:
            return
        # 驻留标记先于登记：标记代表"本实例持有该 run 的执行体"，供事件层兜底判断
        # 该不该兜底注销（见 ``_apublish_stream_event``）。登记失败也要标记——执行体确实在跑。
        self._mark_run_resident(run_id)
        # mailbox 空闲会话唤醒用的会话占用标记：与排空登记同源（同一"执行体是否驻留"
        # 判据），续跑时重新登记会把暂停态覆盖回活跃态。best-effort，不影响业务。
        session_activity.mark_active(session_id, run_id)
        try:
            await self._get_shutdown_manager().register_workflow_run(
                run_id=run_id,
                session_id=session_id,
                register_reason=register_reason,
            )
        except Exception as exc:  # noqa: BLE001 - 排空记账失败不阻断业务
            log_warning(
                f"graceful shutdown register run failed run_id={run_id} error={exc}"
            )

    async def _aunregister_workflow_run(
        self, run_id: str | None, final_status: Any = None
    ) -> None:
        """注销 run 级排空条目（幂等，best-effort）。

        执行体退出即注销，不区分退出原因：终态（completed / error / cancelled /
        客户端断开导致持久化为 cancelled）与"以 paused 归还执行权"都算执行体已离开
        本 pod。paused 归还执行权同样注销，是因为状态已落库、续跑可由任一 pod 从 DB
        重建，继续等待只会为已不归本 pod 的 run 白等到超时（design D6）。

        Args:
            run_id: 编排 run 标识；为空时直接返回。
            final_status: 退出时的 run 状态（``RunStatus`` 或其字符串），仅用于日志。
        """
        if not run_id:
            return
        status_value = getattr(final_status, "value", final_status)
        # 先摘驻留标记再注销：执行体已退出，事件层兜底此后可以自由接管。
        self._clear_run_resident(run_id)
        # 会话占用标记同步注销：以 ``paused`` 归还执行权时会话**不算结束**（仍在等待人工
        # 介入），故保留成员并换成更长的暂停 TTL（见 utils.session_activity 的失效方向说明）。
        session_activity.release_active(
            run_id,
            paused=str(status_value) == RunStatus.paused.value,
        )
        # 终态撤销（tasks 7.3，design D8）：run 以 completed / error / cancelled 退出时，
        # 立即撤回该 root run 仍活跃的读凭据。paused 是**归还执行权**而非终态（可能随时续跑），
        # 不能在这里撤销；真正失联的暂停由清理执行体按 7 天门槛收口。补报绑定保留——补报
        # 窗口从终态才开始。best-effort：清理失败只记日志，绝不影响退出链路。
        #
        # 按小写比较：事件层兜底传的是字面量 ``"completed"``，执行体退出传的是
        # ``RunStatus.COMPLETED``；两种写法都必须命中，否则跨 pod 的兜底路径会漏掉撤销。
        if str(status_value or "").lower() in ("completed", "error", "cancelled"):
            await notify_root_terminal(run_id, status_value)
        try:
            await self._get_shutdown_manager().unregister_workflow_run(
                run_id,
                str(status_value) if status_value is not None else None,
            )
        except Exception as exc:  # noqa: BLE001 - 排空记账失败不阻断业务
            log_warning(
                f"graceful shutdown unregister run failed run_id={run_id} error={exc}"
            )

    async def _aunregister_and_maybe_wakeup(
        self,
        *,
        run_id: str | None,
        session_id: str | None,
        run_output: Any,
    ) -> None:
        """**执行体退出的统一收口**：先注销会话占用，再在会话空闲时尝试唤醒。

        所有执行体退出点（首跑 ``_aexecute_stream`` 的 ``finally``、续跑
        ``_aiter_continue_events`` 的 ``finally``）都必须经本方法，
        因为它把"两段式唤醒"的第二段的**全部顺序约束**编码在一处（顺序写错就退化成恒不
        触发，见 ``agent_mailbox.wakeup`` 模块 docstring）：

        1. **唤醒必须在 ``release_active`` 之后**：第二段用空闲原子占位
           （``only_if_idle=True``），早于释放则必然失败；
        2. **用的 ``session_id`` 与登记占用（``mark_active``）时同一取值**：否则空闲判定
           读的是另一个 key，闸门失效。

        不放进 ``_aunregister_workflow_run`` 的原因：那个方法还被事件层兜底调用（执行体不
        驻留本实例时的兜底注销），在那里起新 run 等于替别的 pod 的执行体做决定。

        第二段自身只做一次有界探测，异常与超时都被遏制，绝不影响退出。

        Args:
            run_id: 本轮 run 标识。
            session_id: 本轮 workflow session_id（与登记占用时同一个值）。
            run_output: 本轮运行对象（提供终态判据）。
        """
        await self._aunregister_workflow_run(
            run_id, getattr(run_output, "status", None)
        )
        await self._amaybe_wakeup_after_release(
            session_id=session_id, run_output=run_output
        )

    async def _aload_or_create_session(
        self,
        session_id: str,
        user_id: str | None,
        session_state: dict[str, Any] | None,
    ) -> tuple[WorkflowSession, dict[str, Any], dict[str, Any] | None]:
        """加载或创建 workflow 会话，并把同步 DB 读取移出事件循环。

        === 要解决的问题 ===

        agno 3.1.2 的 ``Workflow._aload_or_create_session`` 在同步 DB（本项目生产使用
        ``PostgresDb``）下直接调用 ``read_or_create_session``。该调用读整行
        ``agno_sessions``，psycopg 的 jsonb 解码与 ``WorkflowSession`` 反序列化全部发生在
        事件循环线程上；创建 run 的第一步就是这条读取，单次可能阻塞循环约 100–300ms，
        并发创建会叠加成秒级停顿，拖慢同一 Pod 上的 SSE 推流。

        本方法把整个 ``read_or_create_session`` 交给 ``asyncio.to_thread``。不拆成
        "只把 ``db.get_session`` 放进线程"的原因：``read_or_create_session`` 还包含缓存
        命中、创建新会话、``deepcopy(session_state)`` 与 ``_get_workflow_data()`` 等逻辑，
        拆开复制会与 agno 上游实现漂移。

        === 与 3.1.2 签名的关系 ===

        3.1.2 的该方法返回**三元组** ``(session, prepared_session_state,
        session_metadata)``：``session_metadata`` 是 ``_update_metadata`` 合并
        ``self.metadata`` **之前**的会话元数据快照，供 ``arun()`` 解析 run 级参数
        （调用点见框架 ``Workflow._aexecute`` / ``_aexecute_stream``）。本覆写必须原样
        返回三元组，否则调用点解包失败。

        === 未解决的边界 ===

        - ``Workflow.arun()`` 在同步 DB 下还有一次同步的 ``read_or_create_session`` 预读
          （框架在解析 run 级 metadata 之前调用），该方法本身是同步函数、无法 ``await``
          线程跳转，故那次读取仍留在事件循环上；本覆写只覆盖执行链里的第二次读取（也是
          持有 GIL/jsonb 解码的那次）。
        - 线程化只解决事件循环阻塞，不解决 DB 连接池容量。连接池被占满时工作线程仍会
          等待 ``pool_timeout``；请求变慢，但循环保持可服务。
        - ``asyncio.to_thread`` 不能强制终止已提交的线程。请求被取消时线程会继续读完，
          结果被丢弃；会话读取耗时短，可以接受。

        Args:
            session_id: 会话 ID。
            user_id: 用户 ID，用于所有权过滤。
            session_state: 本轮 run 带来的初始会话状态；None 视为空字典。

        Returns:
            ``(workflow_session, prepared_session_state, session_metadata)``，与 agno
            3.1.2 原实现一致。

        Raises:
            与 ``read_or_create_session`` / ``aread_or_create_session`` 一致。
        """
        if self._has_async_db():
            # 异步 DB 没有阻塞问题，保持 agno 原实现，避免复制上游逻辑。
            (
                workflow_session,
                _session_state,
                session_metadata,
            ) = await super()._aload_or_create_session(
                session_id=session_id,
                user_id=user_id,
                session_state=session_state,
            )
        else:
            from copy import deepcopy

            # 同步 DB：读库 + jsonb 解码 + WorkflowSession 反序列化都在工作线程执行。
            # 用关键字参数透传，避免依赖 agno 方法签名的位置顺序。
            workflow_session: WorkflowSession = await asyncio.to_thread(
                self.read_or_create_session,
                session_id=session_id,
                user_id=user_id,
            )
            # 快照必须在 _update_metadata 合并 self.metadata 之前取（见 3.1.2 实现）。
            session_metadata = deepcopy(workflow_session.metadata)
            self._update_metadata(session=workflow_session)

            _session_state = session_state if session_state is not None else {}
            _session_state = self._load_session_state(
                session=workflow_session, session_state=_session_state
            )

        # 请求私有字段已在 arun 移出，此处只可能是库里的旧残留；在 PENDING 预保存前清掉。
        lifecycle.pop_request_state(_session_state)
        return workflow_session, _session_state, session_metadata

    async def _aexecute_stream(self, *args, **kwargs) -> AsyncIterator[Any]:
        """在对象事件流层适配 loop 事件，避免 SSE 字符串反序列化。"""
        request_state = kwargs.pop(_REQUEST_STATE_KWARG, MappingProxyType({}))
        stream = super()._aexecute_stream(*args, **kwargs)
        session_id = self._extract_stream_session_id(args, kwargs)
        run_id = self._extract_stream_run_id(args, kwargs)
        workflow_run_response = self._extract_stream_run_response(args, kwargs)
        stream = iter_with_workflow_cancellation(
            stream, run_id, run=workflow_run_response,
        )

        async def with_first_event(first_event: Any) -> AsyncIterator[Any]:
            """把预读的开始事件交回原有事件处理链。"""
            if first_event is not None:
                yield first_event
            async for event in stream:
                yield event

        # 首跑执行体登记：登记/注销以"执行体是否驻留本 pod"为准（design D2）。
        # 登记在事件流开始消费之前完成，注销在同一执行体的 finally（覆盖正常返回、
        # 异常、取消与生成器 close 各条路径）。try 紧随登记开始，使登记之后的任何
        # 前置异常（如 checkpoint 恢复目标不匹配）也走 finally 注销。
        await self._aregister_workflow_run(
            run_id, session_id=session_id, register_reason="start"
        )
        try:
            # 从 run_context 取 workflow session_state，供取消/异常兜底算费落库。
            # 必须是 try 的**首条**语句：两个 except 分支都会引用 ``_session_state``，
            # 若放在可能抛异常的前置逻辑（如 checkpoint 恢复校验）之后，该前置逻辑抛出时
            # except 分支会把它读成未绑定局部变量（UnboundLocalError）。
            _run_ctx = kwargs.get("run_context")
            if _run_ctx is None and len(args) > 4:
                _run_ctx = args[4]
            _session_state = getattr(_run_ctx, "session_state", None)
            # 先记入触发事件以保持存储顺序，等开始通知和恢复校验完成后才发布。
            trigger_event = emit_session_run_triggered_event(
                self,
                session_id=session_id,
                run_id=run_id,
                workflow_run_response=workflow_run_response,
            )
            if trigger_event is not None:
                self._handle_event(trigger_event, workflow_run_response)

            events = stream
            if lifecycle.registered():
                # agno 在 WorkflowStarted 前会重新合并库态，提前删除的键会被读回来。
                # 只预读开始事件；通知完成前不发布事件，也不继续执行任何步骤。
                first_event = await anext(stream, None)
                _session_state = getattr(_run_ctx, "session_state", None)
                if first_event is not None and isinstance(_session_state, dict):
                    user_id = kwargs.get("user_id", args[1] if len(args) > 1 else None)
                    await lifecycle.notify_run_started(
                        RunIdentity(
                            workflow_run_id=run_id, session_id=session_id, user_id=user_id,
                        ),
                        _session_state,
                        request_state,
                    )
                events = with_first_event(first_event)

            from utils.workflow_checkpoint import checkpoint_restore_runtime

            restore_runtime = checkpoint_restore_runtime.get()
            if restore_runtime is not None and workflow_run_response is not None:
                descriptor = restore_runtime.descriptor
                if getattr(workflow_run_response, "run_id", None) != descriptor.target_workflow_run_id:
                    raise RuntimeError("checkpoint restore target Workflow run mismatch")
                metadata = dict(getattr(workflow_run_response, "metadata", None) or {})
                metadata["checkpoint_restore"] = descriptor.public_lineage()
                workflow_run_response.metadata = metadata
            if trigger_event is not None:
                yield trigger_event
            # 生成器必须显式关闭：调用方提前 break / 被取消时，直接跳出 ``async for``
            # 不会触发内部生成器的 aclose()，它要等事件循环的 asyncgen 终结器才收尾，
            # 那时合并窗口里未送达的事件已错过补写时机（甚至 run 已写终态）。
            coalesced_stream = self._aiter_coalesced_loop_events(
                events,
                session_id,
                run_id=run_id,
                workflow_run_response=workflow_run_response,
            )
            try:
                async for event in coalesced_stream:
                    await persist_owner_cancel_event(self, workflow_run_response, event)
                    yield event
            finally:
                await coalesced_stream.aclose()
            # agno 3.1.2 的 ``_aexecute_stream`` 在方法内部捕获
            # ``RunCancelledException``，落库并 yield WorkflowCancelled /
            # WorkflowCompleted 后正常 return——执行期取消不会再走到下面的
            # ``except RunCancelledException``。因此按终态补一次算费兜底，
            # 否则被取消 run 的 per-request token 数据不会落库。
            if (
                run_id
                and getattr(workflow_run_response, "status", None)
                == RunStatus.cancelled
            ):
                await try_summarize_token_cost(
                    run_id,
                    _session_state,
                    session_id=session_id,
                    real_user_id=(_session_state or {}).get("real_user_id"),
                )
            if session_id and getattr(workflow_run_response, "status", None) == RunStatus.completed:
                await self._cleanup_on_completion(session_id=session_id, run_id=run_id)
            # 会话 post-run hook：本 run 已有终态与终稿，此处判定并内联驱动新一轮 run。
            # 无 post-run 配置时零产出，行为与引入本能力前逐字一致（含 HITL 暂停的
            # run——暂停终态由 hook 的触发判定直接排除，续跑结束处再判定）。
            post_run_hook = self._make_post_run_hook(
                session_id=session_id,
                run_id=run_id,
                run_output=workflow_run_response,
                session_state=_session_state,
                source="runs",
            )
            if post_run_hook is not None:
                async for event in post_run_hook.aiter_events():
                    yield event
            # 空闲会话唤醒的第一段：run 尾部（本 run 仍占着会话）现场探测并起新一轮。
            # 必须放在 post-run hook **之后**：post-run 也是"同会话的新一轮 run"（内联
            # 驱动），其执行期间会话不占用判定必然为忙；本段用 only_if_idle=False 强制占位，
            # 若排在 post-run 之前会把新 run 与 post-run run 并发写同一会话。
            # 第二段（占用释放之后的空闲占位）在下面的 finally（统一退出钩子）。
            await self._amaybe_wakeup_in_run_tail(
                session_id=session_id, run_output=workflow_run_response
            )
        except RunCancelledException:
            # agno 3.1.2 在 ``_aexecute_stream`` 内部捕获执行期取消并正常 return，
            # 本分支只会命中框架内部 try 之外的取消（如会话加载等前置阶段）。
            # 这里静默并补算费，避免 background producer 的 except Exception 把
            # 取消状态吞成 RunStatus.error；执行期取消的算费已在上面的正常收尾
            # 路径按终态补写。
            # 取消的 run 不触发 post-run（与 follow-up 取消语义一致：顶层已取消
            # 不得再传播出第二个远程 run），故此处不挂载 hook。
            if run_id:
                log_info(f"_aexecute_stream swallowed early RunCancelledException run_id={run_id}")
                await try_summarize_token_cost(
                    run_id,
                    _session_state,
                    session_id=session_id,
                    real_user_id=(_session_state or {}).get("real_user_id"),
                )
        except Exception:
            # 执行过程异常（直连数字员工不可用、网络中断、运行时请求失败等），
            # 同步任务状态为 error，确保前端及时感知到失败状态。
            if session_id:
                try:
                    sync_task_activity(
                        session_id,
                        TaskActivityTracker(),
                        override_status="error",
                    )
                except Exception:
                    pass
            if run_id:
                await try_summarize_token_cost(
                    run_id,
                    _session_state,
                    session_id=session_id,
                    real_user_id=(_session_state or {}).get("real_user_id"),
                )
            # 只有"框架已把本轮 run 标记为 error"才算异常失败终态（status 仍是
            # running 的异常来自会话加载等前置环节，不构成 post-run 的触发依据）。
            if getattr(workflow_run_response, "status", None) != RunStatus.error:
                raise
            # 会话 post-run（when 含 on_failed / always）：异常失败同样满足触发条件。
            # hook 内部先落库外层 error 终态（携带线索事件与降级提示事件）、再驱动
            # post-run run 并透传其事件；触发时**吞掉原异常**（design D13）——外层
            # background producer 持请求开始时加载的过期会话副本，其上抛分支会用该
            # 副本整行覆盖，回滚 post-run 已落库的 runs 与 session_state 数据。
            post_run_hook = self._make_post_run_hook(
                session_id=session_id,
                run_id=run_id,
                run_output=workflow_run_response,
                session_state=_session_state,
                source="runs",
            )
            if post_run_hook is not None:
                async for event in post_run_hook.aiter_events():
                    yield event
                if post_run_hook.triggered:
                    return
            raise
        finally:
            try:
                await stream.aclose()
            finally:
                # 执行体退出即注销排空条目：正常返回、异常、取消与生成器 close 都走到这里。
                # paused 归还执行权同样注销（design D6）。
                # 注销与"释放之后的唤醒"是同一处顺序（先 release 再探测），理由见
                # ``_aunregister_and_maybe_wakeup``。
                await self._aunregister_and_maybe_wakeup(
                    run_id=run_id,
                    session_id=session_id,
                    run_output=workflow_run_response,
                )

    @staticmethod
    def _extract_stream_session_id(args: tuple[Any, ...], kwargs: dict[str, Any]) -> str | None:
        """从 agno ``_aexecute_stream`` 入参中提取 workflow session_id。"""
        if "session_id" in kwargs:
            return kwargs.get("session_id")
        if args:
            return args[0]
        return None

    @staticmethod
    def _extract_stream_run_id(args: tuple[Any, ...], kwargs: dict[str, Any]) -> str | None:
        """从 agno ``_aexecute_stream`` 入参中提取 workflow run_id。"""
        run_context = kwargs.get("run_context")
        if run_context is not None:
            return getattr(run_context, "run_id", None)
        if len(args) > 4:
            return getattr(args[4], "run_id", None)
        workflow_run_response = kwargs.get("workflow_run_response")
        return getattr(workflow_run_response, "run_id", None)

    @staticmethod
    def _extract_stream_run_response(
        args: tuple[Any, ...], kwargs: dict[str, Any]
    ) -> WorkflowRunOutput | None:
        """从 agno ``_aexecute_stream`` 入参中提取运行结果对象。"""
        workflow_run_response = kwargs.get("workflow_run_response")
        if workflow_run_response is not None:
            return workflow_run_response
        if len(args) > 3:
            return args[3]
        return None

    # ── 会话 post-run hook：挂载点共用的员工解析、组装与持久化 ──

    async def _alookup_post_run_worker(self, reference: str) -> AgentInfo | None:
        """按**引用**回源注册表解析后置员工（注册表是权威来源）。

        先按 ``agent_id`` 精确回源（常态：引用就是注册表 id）；未命中再按唯一后缀消解在
        注册表候选里解析——上游下发的是站点侧标识（裸名），不含项目组前缀，直接拿去精确
        回源必然查不到（成因与取舍见 ``post_run/prepared.py``）。消解存在歧义时不猜
        （返回 ``None``，由 hook 按不可用降级），避免把会话终稿发给无关员工。

        Args:
            reference: 上游下发的员工引用（``post_hook.digital_worker``）。

        Returns:
            AgentInfo | None: 解析到的注册表条目；解析不到或存在歧义时返回 None。
        """
        try:
            agent = await self._agent_store.get(reference)
        except Exception as exc:  # noqa: BLE001 - 回源失败按解析不到处理
            log_warning(
                f"会话 post-run 回源 agent_store 失败 reference={reference} error={exc}"
            )
            return None
        if agent is not None:
            return agent
        try:
            candidates = await self._agent_store.list_all()
        except Exception as exc:  # noqa: BLE001 - 候选读取失败按解析不到处理
            log_warning(
                f"会话 post-run 读取注册表候选失败 reference={reference} error={exc}"
            )
            return None
        resolved = resolve_worker_reference(reference, candidates)
        if resolved is not None:
            log_info(
                f"会话 post-run 后置员工引用消解 reference={reference} "
                f"agent_id={resolved.agent_id}"
            )
        return resolved

    async def _aresolve_prepared_post_run_worker(
        self,
        reference: str,
        *,
        run_output: WorkflowRunOutput | None,
        session_state: Mapping[str, Any] | None,
    ) -> PreparedPostRunWorker | None:
        """解析本轮 ``prepare_session_agents`` 已准备的后置员工（hook 的兜底来源）。

        来源顺序：① 本轮 run 的 ``prepare_session_agents`` 步骤输出——它随 ``step_results``
        落库，HITL 续跑挂载点（外层拿不到内存 session_state）也读得到，且与本轮内存会话态
        同源；② 会话态（本轮内存增量；续跑路径上调用方未传时为 ``None``，此时由 ① 覆盖）。

        Args:
            reference: 上游下发的员工引用。
            run_output: 本轮 ``WorkflowRunOutput``（其 step_results 含准备步骤输出）。
            session_state: 本轮内存 session_state（可为 None）。

        Returns:
            PreparedPostRunWorker | None: 匹配的已准备记录；无快照时为 None。
        """
        for step_output in getattr(run_output, "step_results", None) or []:
            if getattr(step_output, "step_name", None) != STEP_PREPARE_SESSION_AGENTS:
                continue
            try:
                session_agents = parse_output_model(
                    getattr(step_output, "content", None), SessionAgents
                )
            except Exception as exc:  # noqa: BLE001 - 脏步骤输出按"无快照"处理
                log_warning(
                    f"会话 post-run 读取已准备员工失败（按无快照处理）error={exc}"
                )
                continue
            prepared = match_prepared_worker(
                getattr(session_agents, "post_run_worker", None), reference
            )
            if prepared is not None:
                return prepared
        return read_prepared_worker(session_state, reference)

    def _make_post_run_hook(
        self,
        *,
        session_id: str | None,
        run_id: str | None,
        run_output: WorkflowRunOutput | None,
        session_state: Mapping[str, Any] | None,
        source: str,
    ) -> PostRunHook | None:
        """组装会话 post-run hook（两条挂载点共用）。

        hook 只决定"做什么"，"事件如何写进缓冲 / 事件列表 / 数据库"由本类经
        ``PostRunHost`` 注入的实现完成（design D12 三写），避免 post_run 包直接依赖
        本项目内部结构与 agno 的事件处理细节。

        组装失败（极端脏数据）与运行对象缺失时返回 ``None``：调用点按"无 post-run
        配置"处理，逐字保持既有行为。

        Args:
            session_id: 当前 workflow session_id。
            run_id: 本轮 run_id。
            run_output: 本轮 ``WorkflowRunOutput``。
            session_state: 本轮 run 的 session_state（自持久化时覆盖新读副本用）。
            source: 触发挂载点标识（``runs`` / ``continue``）。

        Returns:
            PostRunHook | None: 组装好的 hook；不可组装时返回 None。
        """
        if run_output is None or not run_id:
            return None
        try:
            host = PostRunHost(
                run=self.arun,
                persist_event=partial(
                    self._apersist_post_run_event, run_output=run_output
                ),
                persist_run_row=partial(
                    self._aself_persist_current_run,
                    session_id=session_id,
                    run_output=run_output,
                    session_state=session_state,
                ),
                worker_lookup=self._alookup_post_run_worker,
                mirror_event=self._amirror_post_run_event,
                prepared_worker=partial(
                    self._aresolve_prepared_post_run_worker,
                    run_output=run_output,
                    session_state=session_state,
                ),
                visibility_user_id=partial(
                    self._aresolve_post_run_visibility_user_id,
                    session_id=session_id,
                    run_output=run_output,
                    session_state=session_state,
                ),
                config_cache=self._post_run_configs_by_run_id,
                persist_running_run=partial(
                    precreate_run_row,
                    aget_session=self.aget_session,
                    asave_run=partial(asave_workflow_run, self),
                    session_id=session_id,
                    workflow_id=getattr(self, "id", None),
                    workflow_name=getattr(self, "name", None),
                    user_id=getattr(run_output, "user_id", None),
                ),
                finalize_run=partial(
                    finalize_run_row,
                    aget_session=self.aget_session,
                    afinalize_run=partial(afinalize_workflow_run, self),
                    session_id=session_id,
                ),
            )
            return PostRunHook(
                host,
                session_id=session_id,
                run_id=run_id,
                run_output=run_output,
                config_step_name=STEP_PREPARE_SESSION_DATA,
                session_state=session_state,
                source=source,
                is_post_run_run=self._is_post_run_run_output(run_output),
            )
        except Exception as exc:  # noqa: BLE001 - 组装失败按无 post-run 处理
            log_warning(
                f"会话 post-run hook 组装失败（按无 post-run 处理）"
                f"run_id={run_id} error={exc}"
            )
            return None

    async def _amirror_post_run_event(self, event: Any) -> None:
        """把 post-run 事件写进 **post-run run 自己** 的事件流。

        post-run run 由 hook 以前台流方式驱动（``self.arun`` 无 background），agno 3.x 的
        前台流不做任何事件流发布；hook 透传出来的事件由外层消费方（后台生产者 / 续跑
        发布方）按**外层 run_id** 发布，重连外层 run 的客户端据此可见（design D19）。
        但线索事件把 post-run run_id 交给前端续订，该 run_id 自己的流只能靠这一写。

        目标流按事件归属取：子 agent / team 事件取 ``workflow_run_id``（已被 post-run
        workflow 回填为其 run_id），workflow 级事件取 ``run_id``。事件不带 ``event`` 字段
        （框架的 run output 对象）时跳过，与生产者的发布口径一致。

        Args:
            event: hook 正在透传的 post-run 事件。
        """
        if not hasattr(event, "event"):
            return
        target_run_id = getattr(event, "workflow_run_id", None) or getattr(event, "run_id", None)
        if not target_run_id:
            return
        await get_run_event_stream().add_event(target_run_id, event)

    async def _aresolve_post_run_visibility_user_id(
        self,
        *,
        session_id: str | None,
        run_output: WorkflowRunOutput | None,
        session_state: Mapping[str, Any] | None,
    ) -> str | None:
        """解析 post-run 可见性判定用的用户标识（``{项目名}_{邮箱}``）。

        与 ``get_visibility_user_id`` 同源，优先级：本轮内存 session_state →
        会话快照的 session_state → run 的 user_id。中间一档是为 HITL 续跑路径准备的
        （agno 的 ``acontinue_run`` 内部自建 run_context，外层拿不到 session_state）；
        该读取代价是一次会话行读取，故只在 hook 确有 post-run 配置、需要判可见性时发生。

        Args:
            session_id: 当前 workflow session_id。
            run_output: 本轮 ``WorkflowRunOutput``。
            session_state: 本轮内存 session_state（可为 None）。

        Returns:
            str | None: 可见性标识；都取不到时返回 None（此时不做项目/用户匹配）。
        """
        real_user_id = extract_real_user_id(session_state)
        if real_user_id is None and self.db is not None and session_id:
            try:
                session = await self.aget_session(session_id=session_id)
            except Exception as exc:  # noqa: BLE001 - 读失败按取不到处理
                log_warning(
                    f"会话 post-run 读取会话快照失败（可见性退回 run.user_id）"
                    f"session_id={session_id} error={exc}"
                )
                session = None
            if session is not None:
                real_user_id = extract_real_user_id(
                    (session.session_data or {}).get("session_state")
                )
        if real_user_id is None:
            user_id = getattr(run_output, "user_id", None)
            if isinstance(user_id, str) and user_id:
                real_user_id = user_id
        return real_user_id

    async def _apersist_post_run_event(
        self,
        event: Any,
        *,
        run_output: WorkflowRunOutput | None,
    ) -> None:
        """design D12 第 ② 步：合成事件追加进当前 run 的持久化事件列表。

        复用框架的 ``_handle_event``（经 ``EventStorageFilterMixin`` 的合并/过滤）：它只
        负责落库侧。hook 位于当前 run 生成器的尾部，自己 yield 的事件不经过执行循环的
        事件处理，不显式调用就不会入库，DB 回放拿不到（design D12 的硬性前提）。
        第 ① 步（写事件流）不在这里做：hook 随后 yield 该事件，外层消费方（后台生产者 /
        续跑发布方）对每个 yield 的事件发布，这里再写一次就是双写。

        合并语义（实测）：合成事件与"末尾同组内容事件"（同 ``(event, run_id, agent_id)``）
        会被就地合并成一条，落库前的阶段二合并也会把**连续同 run_id 的内容事件**（例如线索
        事件与其后的失败提示事件）并成一条——合并后文本与其中的 ``run_id=`` 仍然完整可读，
        因此"重连可读到线索事件"的契约成立；只是两条合成事件可能以**一条合并内容事件**的
        形态落库，而非各自独立成条。

        Args:
            event: 待持久化的合成事件（run_id 必须是当前 run）。
            run_output: 当前 run 的 ``WorkflowRunOutput``。
        """
        if run_output is None:
            return
        self._handle_event(event, run_output)

    async def _aself_persist_current_run(
        self,
        *,
        session_id: str | None,
        run_output: WorkflowRunOutput | None,
        session_state: Mapping[str, Any] | None,
    ) -> None:
        """design D12 第 ③ 步（与 D13 第 2 步同一处实现）：把当前 run 行落库。

        为什么需要"自持久化"：

        - 正常结束分支：当前 run 行在 hook 之前已由内层生成器保存，此后本请求不再有
          保存点（background producer 的正常结束路径不写 DB），因此 hook 追加的合成事件
          不会随之落库；
        - 异常失败分支：整轮都没有保存点，外层 error 终态也必须在这里先落库——post-run
          run 从 DB 加载会话时要能看到父 run 的 error 终态（design D13 第 2 步）。

        会话副本语义（design D12 第 3 步 / D13 标注的取舍）：从 DB 新读一份副本，
        upsert 当前 run 后用内存中的 session_state 覆盖其 ``session_data["session_state"]``
        ——新读副本缺少本轮 run 尚未落库的内存增量（执行观察记录、计划态等），直接保存会把
        它们从会话行里抹掉。

        Args:
            session_id: 当前 workflow session_id。
            run_output: 当前 run 的 ``WorkflowRunOutput``。
            session_state: 本轮 run 的内存 session_state。
        """
        if self.db is None or not session_id or run_output is None:
            return
        session = await self.aget_session(session_id=session_id)
        if session is None:
            return
        session_data = session.session_data or {}
        if isinstance(session_state, Mapping) and session_state:
            merged_state = dict(session_data.get("session_state") or {})
            merged_state.update(session_state)
            session_data["session_state"] = merged_state
            session.session_data = session_data
        # per-run 的 token 请求暂存必须复位：外层 run 的 per-request 记录已由算费步骤
        # 落库，残留在会话行里会让 post-run run 按自己的 run_id 再算一遍（重复计费）。
        clear_usage(session_data.get("session_state"))
        session.upsert_run(run=run_output)
        # agno 3.x 起 run 独立成表：会话保存不再携带 runs，必须显式写 run 行。
        await self._apersist_session_and_run(session, run_output)

    @staticmethod
    def _append_step_executor_paused_event_for_storage(
        workflow_run_response: WorkflowRunOutput | None,
        event: StepExecutorPausedEvent,
    ) -> None:
        """将 executor 暂停事件幂等加入 Workflow 数据库持久化事件列表。

        Agno 2.6.20 在 executor-HITL 分支直接 yield 该事件，没有调用
        ``Workflow._handle_event``，因此暂停状态会落库而事件不会进入
        ``WorkflowRunOutput.events``。这里复用框架随后执行的 paused-session
        保存流程，只补齐内存事件列表；Redis event buffer 仍由现有逻辑维护。
        """
        if workflow_run_response is None:
            return
        if workflow_run_response.events is None:
            workflow_run_response.events = []
        if any(stored_event is event for stored_event in workflow_run_response.events):
            return
        workflow_run_response.events.append(event)

    async def _aiter_coalesced_loop_events(
        self,
        stream: AsyncIterator[Any],
        session_id: str | None,
        *,
        run_id: str | None = None,
        **adapter_kwargs: Any,
    ) -> AsyncIterator[Any]:
        """在 loop 事件适配器之外按窗口合并内容增量，再交给消费方发布。

        agno 3.x 的执行循环不做事件传输：``_aexecute_stream`` /
        ``_aiter_continue_events`` 每 yield 一个事件，消费方就发布一次（写事件流，
        并按需推送 SSE 帧）。把合并放在这两个唯一出口之前，写入条数与帧数同时下降，
        而 ``event_index`` 与帧仍然一一对应——合并后的事件就是一条普通内容事件，
        只是文本更长，后续链路无需任何改动。

        备选方案是在执行器流（``step.aexecute_stream``）上逐步骤包装，但 agno 3.x
        的步骤消费在框架执行循环内部，项目侧没有稳定接缝；而本方法所在的两个出口
        是首跑与续跑共用的唯一事件出口，接入点只有两处。

        合并器与包装器都是本次执行体的**局部**对象，随生成器结束销毁：禁止挂到
        ``self`` 上（2026-08-24 事故即"实例属性 + await 窗口"导致跨会话串段）。

        开关关闭时 ``wrap_live_content_events`` 直接返回源流，不建队列、不建任务，
        行为与引入本能力前完全一致。

        Args:
            stream: 框架执行循环产出的事件流。
            session_id: workflow 会话标识，供事件适配器使用。
            run_id: 本轮 run 标识，供适配器使用，并在关闭时定位未送达事件的恢复目标。
            **adapter_kwargs: 原样透传给 :meth:`_adapt_loop_workflow_events`。

        Yields:
            合并后的内容事件，以及原样透传的其它事件（顺序与源流一致）。
        """
        coalescer = create_live_content_coalescer()
        adapted_stream = self._adapt_loop_workflow_events(
            stream, session_id, run_id=run_id, **adapter_kwargs
        )

        async def _recover_pending_event(event: Any) -> None:
            """包装器关闭时的回调：把未送达事件写回事件流。"""
            await self._arecover_unpublished_event(event, run_id)

        coalesced_stream = wrap_live_content_events(
            adapted_stream,
            coalescer,
            on_close=_recover_pending_event,
        )
        try:
            async for event in coalesced_stream:
                yield event
        finally:
            await aclose_live_content_stream(coalesced_stream, coalescer)
            if coalescer is not None:
                log_debug(coalescer.summary_line())

    async def _arecover_unpublished_event(self, event: Any, run_id: str | None) -> None:
        """关闭时未能送达的事件直接发布到事件流（best-effort）。

        关闭中的异步生成器不能再 yield，若不补写，最后一个合并窗口里的内容会从
        重连回放中消失。这里只写事件流、不再推帧：原连接已经不会再消费这一帧。

        只在 run 尚未进入终态时补写：消费方在收尾的 ``finally`` 里写终态哨兵
        （见 ``ContinueBackgroundMixin._drive_background_continue``），哨兵之后到达
        的内容会让 ``/resume`` 回放出现"终态之后还有内容"的错序。

        Args:
            event: 待恢复的事件；非事件对象（如 ``StepOutput``）直接忽略。
            run_id: 发布目标 run 标识。
        """
        if not run_id or not getattr(event, "event", None):
            return
        try:
            status = await get_run_event_stream().get_run_status(run_id)
        except Exception as exc:  # noqa: BLE001 —— 状态探测失败按"未知"处理
            log_warning(
                f"live content coalesce recover status probe failed run_id={run_id}: {exc}"
            )
            status = None
        if status in (
            RunStatus.completed,
            RunStatus.error,
            RunStatus.cancelled,
            RunStatus.paused,
        ):
            log_debug(
                f"live content coalesce drop unpublished event run_id={run_id} "
                f"status={status.value}"
            )
            return
        try:
            await self._apublish_stream_event(event, run_id)
        except Exception as exc:  # noqa: BLE001 —— 恢复失败只告警，不掩盖执行体原始异常
            log_warning(f"live content coalesce recover publish failed run_id={run_id}: {exc}")

    async def _adapt_loop_workflow_events(
        self,
        stream: AsyncIterator[Any],
        session_id: str | None,
        run_id: str | None = None,
        main_agent_continue_tracker: TaskActivityTracker | None = None,
        workflow_run_response: WorkflowRunOutput | None = None,
        registry_run_id: str | None = None,
    ) -> AsyncIterator[Any]:
        """在 Workflow 流式出口统一适配 loop 模式的计划执行事件。"""
        # 优先复用 HITL 暂停前缓存的 bookkeeping：主 Agent 在 /continue 后通常不会
        # 再次 yield PlanUpdated，若新建空实例会导致后续 PlanStepCompleted 触发的
        # build_plan_updated_event 上报空计划。
        #
        # 注意：本方法是 continue 的最外层适配器，但 PlanStep* → PlanExecutorNode*
        # 的转换实际上发生在内层 _adapt_loop_continue_executor_events（由
        # super().acontinue_run() 内部调用 _aroute_executor_requirements_stream
        # 时触发）。两层必须共享同一份 bookkeeping，否则内层取到空实例时已经
        # 把 plan_description 写空、PlanUpdated 也合成成空。
        # 因此这里 get 而不是 pop，并在 session 缓存中保留同一引用让内层取用。
        bookkeeping: PlanStepBookkeeping | None = None
        if session_id:
            bookkeeping = self._loop_bookkeepings_by_session.get(session_id)
        if bookkeeping is None:
            bookkeeping = PlanStepBookkeeping()
        if session_id:
            self._loop_bookkeepings_by_session[session_id] = bookkeeping
        plan_executor_started = False
        plan_executor_completed = False
        cancel_registry = get_cancel_registry()

        async def _is_workflow_cancelled() -> bool:
            """检测顶层工作流是否已被取消。

            ``acancel_run`` 已写入 cancellation manager，但本流是 workflow
            级别的事件流，agno 框架会在 step 边界把 cancelled 状态以
            ``WorkflowCancelled`` / ``RunCancelledException`` 形式传出来。
            然而事件流里前若干轮 ``running`` 状态同步会与 ``acancel_run``
            写入的 ``cancelled`` 状态形成竞争——后写入的 ``running`` 会按
            timestamp 覆盖。本方法用于在每次 ``sync_task_activity`` 之前
            主动确认顶层工作流是否已取消，从而跳过覆盖。
            """
            if not run_id:
                return False
            try:
                return await cancel_registry.is_parent_cancelled(run_id)
            except Exception:  # noqa: BLE001
                return False

        async def _safe_sync(
            tracker: TaskActivityTracker,
            *,
            override_status: str | None = None,
            review: TaskHITLInfo | None = None,
        ) -> None:
            """带取消感知的 ``sync_task_activity`` 包装。

            当顶层工作流已取消，且本次同步**不是** ``cancelled``，则跳过同步，
            避免被晚到的 ``running`` / ``review`` 覆盖 ``acancel_run`` 写入的
            ``cancelled`` 状态。仅 ``cancelled`` 这种"终态收敛"语义的同步会被放行。
            """
            if override_status != "cancelled" and await _is_workflow_cancelled():
                return
            sync_task_activity(
                session_id,
                tracker,
                override_status=override_status,
                review=review,
            )

        def _ensure_continue_step_started(step_id: str) -> None:
            """HITL continue 后可能只收到完成事件，需补齐步骤追踪信息。"""
            if (
                main_agent_continue_tracker is not None
                and step_id
                and not main_agent_continue_tracker.has_step(step_id)
            ):
                main_agent_continue_tracker.on_step_started(
                    step_id,
                    bookkeeping.agent_of(step_id),
                    bookkeeping.description_of(step_id),
                )

        async for event in stream:
            # 活跃信号刷新：本方法是首跑与续跑共用的唯一事件出口，任何流经的事件
            # （含内容增量、数字员工 HITL 心跳 RemoteAgentHITLHeartbeat ~60s 一条）
            # 都算该 run 的存活证据，用于 draining 期间的陈旧条目剔除判据
            # ——按"无活动时长"而非"登记时长"剔除（design D7）。
            # registry_run_id 供续跑在"调用方未传 run_id"时仍能定位排空条目。
            self._touch_workflow_run(registry_run_id or run_id)
            event_name = getattr(event, "event", "")
            step_name = getattr(event, "step_name", None)

            if step_name == STEP_LOOP_EXECUTE and not plan_executor_started:
                plan_executor_started = True
                synthesized_started = await self._prepare_loop_adapter_event(
                    PlanExecutorEvent(
                        run_id=run_id,
                        custom_event="PlanExecutorStarted",
                        created_at=getattr(event, "created_at", None),
                    ),
                    run_id,
                )
                # 外层适配器合成的事件不经过框架的 ``_handle_event``：只 yield
                # 会被发布（拿到 SSE 序号）却不落库；而随后的原始事件会被本层
                # 丢弃。必须先把合成副本补进落库列表，否则 DB 回放只能看到
                # 没有序号的原始副本（PlanExecutorStarted 序号丢失即此）。
                self._handle_event(synthesized_started, workflow_run_response)
                if workflow_run_response is not None and workflow_run_response.events:
                    stored_events = workflow_run_response.events
                    # 父执行体已先存入当前事件，但外层会先发布合成事件；存储也要同序。
                    if any(stored is event for stored in stored_events):
                        stored_events[:] = [
                            stored for stored in stored_events
                            if stored is not synthesized_started
                        ]
                        position = next(
                            i for i, stored in enumerate(stored_events)
                            if stored is event
                        )
                        stored_events.insert(position, synthesized_started)
                yield synthesized_started

            if event_name == RunEvent.custom_event.value:
                custom_event = getattr(event, "custom_event", "")
                if custom_event == "PlanUpdated":
                    bookkeeping.remember(event)
                    yield event
                    continue

                if custom_event == "RemoteAgentHITLRequest":
                    step_id = step_id_of(event)
                    review = self._build_remote_hitl_review(event)
                    await self._persist_remote_hitl_event(event, session_id, run_id)
                    if main_agent_continue_tracker is not None and step_id:
                        _ensure_continue_step_started(step_id)
                        main_agent_continue_tracker.on_step_paused(step_id, review=review)
                        await _safe_sync(
                            main_agent_continue_tracker,
                            override_status="review",
                            review=review,
                        )
                    yield event
                    continue

                if custom_event == "RemoteAgentHITLResumed":
                    step_id = step_id_of(event)
                    await self._persist_remote_hitl_event(event, session_id, run_id)
                    if main_agent_continue_tracker is not None and step_id:
                        _ensure_continue_step_started(step_id)
                        main_agent_continue_tracker.on_step_resumed(step_id)
                        await _safe_sync(
                            main_agent_continue_tracker,
                            override_status="running",
                        )
                    yield event
                    continue

                if custom_event == "PlanExecutorStarted":
                    if not plan_executor_started:
                        plan_executor_started = True
                        yield event
                    elif workflow_run_response is not None and workflow_run_response.events:
                        # 该原始事件已被框架 ``_handle_event`` 追加进落库列表，
                        # 但外层已用合成副本替代它发布；不摘掉就会在 DB 里留下
                        # 一条没有序号的副本（回放时与合成副本的序号混排）。
                        workflow_run_response.events[:] = [
                            stored
                            for stored in workflow_run_response.events
                            if stored is not event
                        ]
                    continue

                if custom_event == "PlanExecutorCompleted":
                    if not plan_executor_completed:
                        plan_executor_completed = True
                        yield event
                    continue

                if custom_event == "PlanExecutorNodeStarted":
                    if main_agent_continue_tracker is not None:
                        step_id = str(getattr(event, "plan_id", "") or "")
                        main_agent_continue_tracker.on_step_started(
                            step_id,
                            bookkeeping.agent_of(step_id),
                            getattr(event, "plan_description", None)
                            or bookkeeping.description_of(step_id),
                        )
                        await _safe_sync(
                            main_agent_continue_tracker,
                            override_status="running",
                        )
                    bookkeeping.set_status(
                        str(getattr(event, "plan_id", "") or ""), "running"
                    )
                    yield event
                    continue

                if custom_event == "PlanExecutorNodeCompleted":
                    if main_agent_continue_tracker is not None:
                        step_id = str(getattr(event, "plan_id", "") or "")
                        step_status = getattr(event, "node_status", "") or ""
                        _ensure_continue_step_started(step_id)
                        main_agent_continue_tracker.on_step_completed(
                            step_id,
                            "completed" if step_status != "failed" else "error",
                        )
                        await _safe_sync(
                            main_agent_continue_tracker,
                            override_status="running",
                        )
                    bookkeeping.set_status(
                        str(getattr(event, "plan_id", "") or ""),
                        "completed"
                        if getattr(event, "node_status", "") != "failed"
                        else "error",
                    )
                    yield event
                    yield await self._prepare_loop_adapter_event(
                        bookkeeping.build_plan_updated_event(run_id=run_id),
                        run_id,
                    )
                    continue

                if custom_event == "PlanStepStarted":
                    step_id = step_id_of(event)
                    if main_agent_continue_tracker is not None:
                        main_agent_continue_tracker.on_step_started(
                            step_id,
                            bookkeeping.agent_of(step_id),
                            bookkeeping.description_of(step_id),
                        )
                        await _safe_sync(
                            main_agent_continue_tracker,
                            override_status="running",
                        )
                    bookkeeping.set_status(step_id, "running")
                    if not plan_executor_started:
                        plan_executor_started = True
                        synthesized_started = await self._prepare_loop_adapter_event(
                            PlanExecutorEvent(
                                run_id=run_id,
                                custom_event="PlanExecutorStarted",
                                created_at=getattr(event, "created_at", None),
                            ),
                            run_id,
                        )
                        # 同步补进落库列表，避免只发布不落库（见上方同分支注释）。
                        self._handle_event(synthesized_started, workflow_run_response)
                        if workflow_run_response is not None and workflow_run_response.events:
                            stored_events = workflow_run_response.events
                            # 父执行体已先存入当前 PlanStepStarted，而外层会先发布
                            # 合成的 PlanExecutorStarted；落库顺序必须与发布顺序一致。
                            if any(stored is event for stored in stored_events):
                                stored_events[:] = [
                                    stored for stored in stored_events
                                    if stored is not synthesized_started
                                ]
                                position = next(
                                    i for i, stored in enumerate(stored_events)
                                    if stored is event
                                )
                                stored_events.insert(position, synthesized_started)
                        yield synthesized_started
                    yield await self._prepare_loop_adapter_event(
                        to_plan_executor_node_started(
                            step_id=step_id,
                            bookkeeping=bookkeeping,
                            created_at=getattr(event, "created_at", None),
                            run_id=run_id,
                        ),
                        run_id,
                    )
                    continue

                if custom_event == "PlanStepCompleted":
                    step_id = step_id_of(event)
                    if main_agent_continue_tracker is not None:
                        step_status = getattr(event, "status", "") or ""
                        _ensure_continue_step_started(step_id)
                        main_agent_continue_tracker.on_step_completed(
                            step_id,
                            "completed" if step_status != "failed" else "error",
                        )
                        await _safe_sync(
                            main_agent_continue_tracker,
                            override_status="running",
                        )
                    bookkeeping.set_status(
                        step_id,
                        "completed"
                        if getattr(event, "status", "") != "failed"
                        else "error",
                    )
                    yield await self._prepare_loop_adapter_event(
                        to_plan_executor_node_completed(
                            step_id=step_id,
                            bookkeeping=bookkeeping,
                            node_status=getattr(event, "status", None),
                            created_at=getattr(event, "created_at", None),
                            run_id=run_id,
                            remote_run_id=getattr(event, "remote_run_id", None),
                        ),
                        run_id,
                    )
                    yield await self._prepare_loop_adapter_event(
                        bookkeeping.build_plan_updated_event(run_id=run_id),
                        run_id,
                    )
                    continue

                if custom_event == "UserResponseRecorded":
                    yield event
                    continue

            if isinstance(event, StepExecutorPausedEvent):
                self._append_step_executor_paused_event_for_storage(
                    workflow_run_response,
                    event,
                )
                review = self._build_main_agent_hitl_review(event, session_id)
                if review is not None:
                    tracker = (
                        main_agent_continue_tracker
                        or self._pop_loop_main_agent_hitl_tracker(session_id)
                        or self._pop_loop_activity_tracker(session_id)
                        or TaskActivityTracker()
                    )
                    if not tracker.has_step("main_agent"):
                        tracker.on_step_started("main_agent", "主Agent", "任务执行主流程")
                    tracker.on_step_paused("main_agent", review=review)
                    self._remember_loop_main_agent_hitl_tracker(session_id, tracker)
                    await _safe_sync(tracker, override_status="review", review=review)
                    if tracker is main_agent_continue_tracker:
                        main_agent_continue_tracker = None
                # 暂停时缓存当前 bookkeeping，供下一次 /continue 时
                # _adapt_loop_workflow_events 入口取出复用，避免计划信息丢失
                if session_id:
                    self._loop_bookkeepings_by_session[session_id] = bookkeeping
                yield event
                # 主Agent HITL 暂停时，事件流 TTL 设为 retention_sec（默认 26h）。
                # 首次启动的 run 由 agno _arun_background_stream finally 调
                # complete_run(paused) 设 TTL；但 /continue 恢复后再次
                # 触发 HITL 时不会进入该 finally（continue 走
                # _acontinue_execute_stream，其 finally 不调 complete_run），
                # 故在此显式补设，确保 paused 态 key 不会过快/过慢过期。
                # 必须在 yield 之后：消费方拿到事件才发布它，先写终态哨兵会让在线
                # tail 在暂停事件到达前就收尾。
                await self._acomplete_run_after_publish(
                    event.run_id,
                    RunStatus.paused,
                    retention=await self._paused_stream_retention(event.run_id),
                )
                continue

            if event_name == "StepCompleted" and step_name == STEP_LOOP_EXECUTE:
                if not plan_executor_completed:
                    plan_executor_completed = True
                    yield await self._prepare_loop_adapter_event(
                        PlanExecutorEvent(
                            run_id=run_id,
                            custom_event="PlanExecutorCompleted",
                            created_at=getattr(event, "created_at", None),
                        ),
                        run_id,
                    )

            if event_name == "WorkflowCompleted" and main_agent_continue_tracker is not None:
                main_agent_continue_tracker.on_step_completed("main_agent", "completed")
                await _safe_sync(
                    main_agent_continue_tracker,
                    override_status="completed",
                )
                main_agent_continue_tracker = None

            # continue 路径的终态 TTL 兜底：agno 的 _acontinue_execute_stream 及
            # workflow_continue_response_streamer 的 finally 都不调 set_run_completed，
            # 导致 /continue 恢复后 run 跑到终态时事件流 TTL 仍停留在 paused 时的
            # retention_sec（26h），不会降到 completed_ttl（60s）。此处按事件语义
            # 显式补设，确保终态 key 在 60s 后由 Redis 自动清理。post-run 嵌套 run 以
            # 前台流驱动、没有生产者 finally，它自己的流也靠这里收尾（含 cancelled）。
            # complete_run 幂等，与 agno background 路径偶发的重复调用无冲突。
            terminal_status: RunStatus | None = None
            if event_name == "WorkflowCompleted":
                terminal_status = (
                    RunStatus.cancelled
                    if getattr(workflow_run_response, "status", None) == RunStatus.cancelled
                    else RunStatus.completed
                )
            elif event_name == "WorkflowCancelled":
                terminal_status = RunStatus.cancelled
            elif event_name == "WorkflowError":
                terminal_status = RunStatus.error
                # 终态 error 上报：agno 把 step 异常转成 WorkflowError 事件（而非外抛）
                # 时，_aexecute_stream 的 except 不会触发；若不在此补报 error，后端会
                # 停留在 continue 启动时写入的 running（acontinue_run :1837），导致
                # “任务已异常但后端卡 running”。首次运行无 continue tracker 时用空
                # tracker 兜底。_safe_sync 在 workflow 已取消时跳过 error（保留 cancelled）。
                if run_id:
                    error_tracker = main_agent_continue_tracker
                    if error_tracker is not None:
                        error_tracker.on_step_completed("main_agent", "error")
                        main_agent_continue_tracker = None
                    else:
                        error_tracker = TaskActivityTracker()
                    await _safe_sync(error_tracker, override_status="error")

            yield event
            # 终态哨兵必须在 yield 之后写：消费方拿到事件才发布它，先写哨兵会让在线
            # tail 在终态事件到达前就收尾。
            if terminal_status is not None:
                await self._acomplete_run_after_publish(run_id, terminal_status)

    @staticmethod
    async def _paused_stream_retention(run_id: str | None) -> int | None:
        """主 Agent HITL 暂停时事件流的保留时长（秒）。

        SSE 流的 paused 态 TTL 需覆盖整个等待窗口：取本 workflow 下所有数字员工 HITL
        的最大 deadline_at（可能被节假日日历顺延），按 deadline - now + 缓冲推导；事件流
        内部会与默认 retention_sec（26h）取 max，避免跨假期等待期间事件回放 key 先过期。

        Returns:
            保留时长；查不到 deadline（如主 Agent 暂停本身无关联数字员工 deadline）或查询
            失败时返回 None，即回退事件流默认的 26h。
        """
        if not run_id:
            return None
        try:
            max_deadline = await get_hitl_registry().max_deadline_for_workflow(run_id)
        except Exception as exc:  # noqa: BLE001 - 查询失败按默认保留时长处理
            log_warning(f"max_deadline_for_workflow_failed, run_id={run_id}, error={exc}")
            return None
        if not max_deadline:
            return None
        return int(max_deadline - time()) + 3600

    @staticmethod
    async def _acomplete_run_after_publish(
        run_id: str | None,
        status: RunStatus,
        *,
        retention: int | None = None,
    ) -> None:
        """在终态事件发布之后写事件流终态（best-effort，失败只告警）。"""
        if not run_id:
            return
        try:
            await acomplete_run(run_id, status, retention=retention)
        except Exception as exc:  # noqa: BLE001
            log_warning(f"set_run_completed_failed, run_id={run_id}, error={exc}")

    @staticmethod
    async def _prepare_loop_adapter_event(event: Any, run_id: str | None) -> Any:
        """为适配器合成事件补齐 run_id。

        不在这里写事件流：合成事件随后被 yield，由外层消费方统一发布。
        """
        if run_id and getattr(event, "run_id", None) is None:
            setattr(event, "run_id", run_id)
        return event

    async def _persist_remote_hitl_event(
        self,
        event: Any,
        session_id: str | None,
        run_id: str | None,
    ) -> None:
        """远程 HITL 事件到达时立即写入当前 workflow run。

        详细说明见 ``workflow.hitl_persistence.persist_remote_hitl_event_to_run``。
        本方法绑定当前工作流的数据访问能力，不参与审计去重规则。
        """
        if self.db is None:
            return
        from workflow.hitl_persistence import persist_remote_hitl_event_to_run

        await persist_remote_hitl_event_to_run(
            event,
            session_id=session_id,
            run_id=run_id,
            aget_session=self.aget_session,
            asave_run=partial(asave_workflow_run, self),
        )

    @staticmethod
    def _event_field(event: Any, name: str, default: Any = None) -> Any:
        """读取事件字段，兼容对象事件与历史持久化后的 dict 事件。"""
        if isinstance(event, dict):
            return event.get(name, default)
        return getattr(event, name, default)

    def _restore_loop_bookkeeping_from_run_response(
        self,
        session_id: str | None,
        run_response: Any | None,
    ) -> None:
        """从 paused run 的历史事件恢复 loop 计划缓存。

        AgentOS 的 workflow 路由会为 ``/runs`` 与 ``/continue`` 分别创建 fresh
        Workflow 实例。HITL 前记录在实例字段中的 ``PlanStepBookkeeping`` 在
        continue 请求的新实例中不可见，因此需要从已持久化的 ``events`` 重建
        计划上下文，保证后续 ``PlanExecutorNode*`` 与合成 ``PlanUpdated`` 不丢
        ``plan_description`` / ``goal`` / ``steps``。
        """
        if not session_id or run_response is None:
            return

        existing = self._loop_bookkeepings_by_session.get(session_id)
        if existing is not None and existing.descriptions:
            return

        bookkeeping = PlanStepBookkeeping()
        for event in self._event_field(run_response, "events", []) or []:
            custom_event = str(self._event_field(event, "custom_event", "") or "")
            if custom_event == "PlanUpdated":
                bookkeeping.remember(event)
                continue

            if custom_event in {"PlanExecutorNodeStarted", "PlanStepStarted"}:
                step_id = (
                    str(self._event_field(event, "plan_id", "") or "")
                    if custom_event == "PlanExecutorNodeStarted"
                    else str(self._event_field(event, "step_id", "") or "")
                )
                bookkeeping.set_status(step_id, "running")
                continue

            if custom_event in {"PlanExecutorNodeCompleted", "PlanStepCompleted"}:
                step_id = (
                    str(self._event_field(event, "plan_id", "") or "")
                    if custom_event == "PlanExecutorNodeCompleted"
                    else str(self._event_field(event, "step_id", "") or "")
                )
                status = (
                    self._event_field(event, "node_status", None)
                    if custom_event == "PlanExecutorNodeCompleted"
                    else self._event_field(event, "status", None)
                )
                bookkeeping.set_status(
                    step_id,
                    "error" if status == "failed" else "completed",
                )

        if bookkeeping.descriptions:
            self._loop_bookkeepings_by_session[session_id] = bookkeeping

    async def _acontinue_execute_stream(self, *args, **kwargs) -> AsyncIterator[Any]:
        """续跑执行体：在其生命周期内按 run_id 登记 workflow 的活 session_state。

        框架续跑循环调 ``_aroute_executor_requirements_stream`` 时不传 session_state，
        而主 Agent 续跑的 per-request token 收集与 ``run_context`` 注入都需要它（见该方法
        docstring）。备选方案是用 ContextVar 传递，但生成器可能在别的任务里被
        ``aclose``，reset token 会抛 ``ValueError``；本实例是请求级 ``deep_copy`` 副本，
        按 run_id 登记、finally 摘除即可，不存在跨请求可见性问题。
        """
        workflow_run_response = kwargs.get("workflow_run_response")
        if workflow_run_response is None and len(args) > 2:
            workflow_run_response = args[2]
        run_context = kwargs.get("run_context")
        if run_context is None and len(args) > 3:
            run_context = args[3]
        run_id = getattr(workflow_run_response, "run_id", None)
        session_state = getattr(run_context, "session_state", None)
        if run_id and isinstance(session_state, dict):
            self._continue_session_states_by_run[run_id] = session_state
        try:
            stream = iter_with_workflow_cancellation(
                super()._acontinue_execute_stream(*args, **kwargs),
                run_id, run=workflow_run_response,
            )
            try:
                async for event in stream:
                    await persist_owner_cancel_event(self, workflow_run_response, event)
                    yield event
            finally:
                await stream.aclose()
        finally:
            if run_id:
                self._continue_session_states_by_run.pop(run_id, None)

    async def _aroute_executor_requirements_stream(
        self,
        step: Any,
        step_req: Any,
        workflow_run_response,
        stream_executor_events: bool = True,
        step_index: int | None = None,
        session_state: dict[str, Any] | None = None,
    ) -> AsyncIterator[Any]:
        """将 loop 主 Agent 的 executor-HITL 恢复路由回真实主 Agent。

        其他 executor-HITL 保持 agno 原生父类逻辑；只有 ``loop_execute`` 中
        session_id 带 ``:loop`` 的主 Agent 暂停 run 会走这里。

        ``session_state``：workflow 的 session_state dict。框架的续跑循环调用本方法时
        不传该参数，此时取 ``_acontinue_execute_stream`` 覆写按 run_id 登记的
        ``run_context.session_state``。两个用途：① 主 Agent 续跑期间把
        ``ModelRequestCompleted`` 事件的 per-request token 数据收集到与首次运行
        相同的 run-scoped billing 账本，保证末尾 ``calculate_token_cost``
        步骤能读到续跑期间的模型请求并落库；② 经 ``run_context`` 注入主 Agent 的续跑
        （见 ``_build_loop_continue_run_context``），使续跑段所有经由
        ``run_context.session_state`` 的写入回流 workflow 共享状态。
        """
        parent_run_id = getattr(workflow_run_response, "run_id", None)
        if session_state is None and parent_run_id:
            session_state = self._continue_session_states_by_run.get(parent_run_id)
        if not self._should_route_loop_main_agent_continue(step, step_req, workflow_run_response):
            # 数字员工直连暂停的续跑走 agno 原生路由，框架不会把自定义 kwargs 传给
            # executor，恢复用的 RunOutput.session_state 只是暂停时落库的副本。这里
            # 用 ContextVar 把**活** session_state 递进链路，使续跑与 follow-up 接跑
            # 期间的 token 记录真正写回 workflow 共享状态（供 calculate_token_cost
            # 读取）；与 loop 主 Agent 分支显式传参是同一目的、不同手段。
            from workflow.continue_context import (
                reset_continue_session_state,
                set_continue_session_state,
            )

            state_token = set_continue_session_state(session_state)
            try:
                async for event in super()._aroute_executor_requirements_stream(
                    step=step,
                    step_req=step_req,
                    workflow_run_response=workflow_run_response,
                    stream_executor_events=stream_executor_events,
                    step_index=step_index,
                ):
                    yield event
            finally:
                reset_continue_session_state(state_token)
            return

        paused_run_response = self._prepare_loop_main_agent_continue(
            step_req=step_req,
            workflow_run_response=workflow_run_response,
        )
        from db.agent_run_checkpoint import get_repository
        from utils.workflow_checkpoint import (
            CheckpointCaptureScope,
            iterate_with_checkpoint_capture_scope,
        )

        capture_scope = CheckpointCaptureScope(
            workflow_id=str(self.id or ""),
            workflow_session_id=str(getattr(workflow_run_response, "session_id", "") or ""),
            workflow_run_id=str(parent_run_id or ""),
            agent_session_id=str(getattr(paused_run_response, "session_id", "") or ""),
            agent_run_id=str(getattr(paused_run_response, "run_id", "") or ""),
            step_name=STEP_LOOP_EXECUTE,
            main_agent=self._loop_orchestration_agent,
            repository=get_repository(),
            finalize_resolved_batch=True,
        )
        # 续跑注入：把 workflow 的**活** session_state 经 ``run_context`` 递给主 Agent，
        # 否则续跑段的写入会落到主 Agent 自己那份 dict 上（丢数据，见
        # ``_build_loop_continue_run_context`` 的说明）；取不到活字典时退回原调用方式。
        continue_run_context = self._build_loop_continue_run_context(
            session_state=session_state,
            paused_run_response=paused_run_response,
        )
        if continue_run_context is None:
            response_stream = self._loop_orchestration_agent.acontinue_run(  # type: ignore[union-attr]
                run_response=paused_run_response,
                stream=True,
                stream_events=stream_executor_events,
                yield_run_output=True,
            )
        else:
            response_stream = self._loop_orchestration_agent.acontinue_run(  # type: ignore[union-attr]
                run_response=paused_run_response,
                stream=True,
                stream_events=stream_executor_events,
                yield_run_output=True,
                run_context=continue_run_context,
            )

        final_output: RunOutput | None = None
        adapted_stream = self._adapt_loop_continue_executor_events(
            response_stream,
            getattr(workflow_run_response, "session_id", None),
            parent_run_id=parent_run_id,
            session_state=session_state,
        )
        async for event in iterate_with_checkpoint_capture_scope(
            adapted_stream,
            capture_scope,
        ):
            if isinstance(event, RunOutput):
                final_output = event
                continue
            if stream_executor_events:
                yield event

        if final_output is None:
            yield StepOutput(content="")
            return

        # 主 Agent 续跑后的 token 落库已集中到 calculate_token_cost 步骤
        # （从 session_state 读 per-request 数据），此处不再单独记账。

        step._store_executor_response(workflow_run_response, final_output)
        step_output = step._process_step_output(final_output)
        if getattr(final_output, "is_paused", False):
            step_output.is_paused = True
        yield step_output

    def _should_route_loop_main_agent_continue(
        self,
        step: Any,
        step_req: Any,
        workflow_run_response,
    ) -> bool:
        """判断当前 executor-HITL 是否来自 loop 主 Agent。"""
        if (
            self._loop_orchestration_agent is None
            or getattr(step, "name", None) != STEP_LOOP_EXECUTE
            or not getattr(step_req, "requires_executor_input", False)
        ):
            return False
        try:
            paused_run_response = find_latest_executor_run(
                workflow_run_response,
                getattr(step_req, "executor_run_id", None),
            )
        except ValueError:
            return False
        session_id = getattr(paused_run_response, "session_id", None)
        return bool(session_id and str(session_id).endswith(":loop"))

    def _prepare_loop_main_agent_continue(self, *, step_req: Any, workflow_run_response) -> RunOutput:
        """取得主 Agent 暂停 run，并应用用户已填写的 RunRequirement。"""
        paused_run_response = find_latest_executor_run(
            workflow_run_response,
            getattr(step_req, "executor_run_id", None),
        )
        # 工作流内嵌结果带有父运行标识；直接续跑会把它写回独立的主智能体会话，
        # 导致 Agno 将已完成轮次当作成员运行，从后续历史中排除。复制后清除该标识，
        # 保留工作流快照的父子关系；续跑结果入工作流时由 Step 重新补齐。
        paused_run_response = deepcopy(paused_run_response)
        paused_run_response.parent_run_id = None
        requirements = self._deserialize_executor_requirements(step_req)
        _apply_requirements_to_run_response(paused_run_response, requirements)
        return paused_run_response

    def _build_loop_continue_run_context(
        self,
        *,
        session_state: dict[str, Any] | None,
        paused_run_response: Any,
    ) -> RunContext | None:
        """构造主 Agent 续跑注入用的 ``RunContext``（携带 workflow 的**活** session_state）。

        背景（bug）：首次执行时 agno ``Step.aexecute`` 把 ``run_context.session_state``
        直传引用给 executor（``agent.arun(session_state=...)``），主 Agent 与 workflow 因此
        共享同一个 dict 对象，工具写入两边都可见；但 executor-HITL 续跑走的是 agno 的
        ``executor.acontinue_run(run_response=...)`` —— 它既不传 ``session_state`` 也没有
        ``run_context``（``agno/workflow/workflow.py`` 的 ``_aroute_executor_requirements*``），
        主 Agent 内部会 ``load_session_state(agent, session=<{ws}:loop 会话行>, session_state={})``
        重新装载**另一份** dict。于是续跑段经由 ``run_context.session_state`` 的写入
        （执行观察记录、上下文交接记录、远程数字员工
        token 记录、计划态更新…）都落在主 Agent 会话那份里，回读方
        （扩展收尾步骤、``calculate_token_cost``）看不到；且下一轮
        ``merge_dictionaries`` 是"传入值优先"，这些写入还会被 workflow 的旧值覆盖，
        属永久丢失。

        修法：``Agent.acontinue_run`` 的公开入参里只有 ``run_context`` 能把活字典递进去
        （它没有 ``session_state`` 形参），而 ``_acontinue_run_stream`` 对
        ``run_context.session_state`` 做的是原地 ``clear()/update()``，因此传入的 dict
        对象会被复用、继续与 workflow 共享（与首跑同口径）。

        字段口径对齐 agno 不传 run_context 时的默认构造（``acontinue_run_dispatch``）：
        ``run_id`` / ``session_id`` 取**主 Agent** 暂停 run 的值（``current_run_id`` 语义与
        首跑一致），``user_id`` 取暂停 run 的 user_id。运行级依赖保存暂停轮员工范围，
        以便在 Agno 合并会话状态之后恢复该范围。

        Args:
            session_state: workflow 的活 session_state（``run_context.session_state``）。
            paused_run_response: 主 Agent 的暂停 RunOutput（``_prepare_loop_main_agent_continue``
                的产物，已应用用户响应）。

        Returns:
            RunContext | None: 注入用的运行上下文；``session_state`` 不是 dict 时返回 None，
                调用方退回原有调用方式（行为与修复前完全一致）。
        """
        if not isinstance(session_state, dict):
            return None
        paused_state = getattr(paused_run_response, "session_state", None) or {}
        worker_dependencies = None
        if WORKER_STATE_KEY in paused_state or WORKER_STATE_KEY in session_state:
            worker_dependencies = {
                WORKER_SNAPSHOT_DEPENDENCY: resume_worker_snapshot(paused_state, session_state)
            }
        # 模型注入器读响应状态；必须与工具所写的活字典同源，不能沿用暂停快照。
        paused_run_response.session_state = session_state
        return RunContext(
            run_id=str(getattr(paused_run_response, "run_id", "") or ""),
            session_id=str(getattr(paused_run_response, "session_id", "") or ""),
            user_id=getattr(paused_run_response, "user_id", None),
            # 复用活字典对象本身：agno 会原地合并 DB 会话态进它，写入因此回流 workflow。
            session_state=session_state,
            dependencies=worker_dependencies,
        )

    async def _adapt_loop_continue_executor_events(
        self,
        stream: AsyncIterator[Any],
        session_id: str | None = None,
        parent_run_id: str | None = None,
        session_state: dict[str, Any] | None = None,
    ) -> AsyncIterator[Any]:
        """在 agno Step 覆盖 step_id 前转换 loop 计划事件。

        ``parent_run_id`` 仅用于历史接口兼容，不在本 generator 内部主动检查
        取消——agno 父类的 step 边界已有检查点，再补一层会重复抛
        ``RunCancelledException``，让 background runner 把工作流状态错误
        覆写为 ``error``（实际应为 ``cancelled``）。

        ``session_state``：workflow 的 session_state dict，由调用方
        （``_aroute_executor_requirements_stream``）透传。主 Agent 续跑期间的
        ``ModelRequestCompleted`` / ``TeamModelRequestCompleted`` 事件在此旁路
        收集到本 run 的 billing 账本（scope=``loop_agent``），与
        首次运行 ``_adapt_plan_events`` 的收集口径一致，供末尾
        ``calculate_token_cost`` 步骤集中算费落库。
        """
        # 复用 HITL 暂停前缓存的 bookkeeping：本方法位于 continue 调用链内层，
        # to_plan_executor_node_* 在这里就会把 plan_description 写死，
        # 因此必须在这里就能拿到暂停前记录的 step 描述/计划元信息，否则后续
        # PlanExecutorNode* 事件的 plan_description 和合成 PlanUpdated 的
        # plan_id/goal/steps 字段都会是空。
        # 注意：外层 _adapt_loop_workflow_events 入口会通过同一 session_id
        # 读取缓存；这里也只 get 不 pop，保证内外两层共享同一对象。
        bookkeeping: PlanStepBookkeeping | None = None
        if session_id:
            # 优先尝试取（不 pop）：若外层尚未消费，本层与外层共享同一实例。
            bookkeeping = self._loop_bookkeepings_by_session.get(session_id)
        if bookkeeping is None:
            bookkeeping = PlanStepBookkeeping()

        def _with_parent_run_id(event: Any) -> Any:
            """补齐父级 workflow run_id，保证 agno 能把 continue 事件写入 buffer。"""
            if parent_run_id and getattr(event, "run_id", None) is None:
                setattr(event, "run_id", parent_run_id)
            return event

        usage = None
        if isinstance(session_state, dict) and parent_run_id:
            usage = begin_run(session_state, run_id=parent_run_id)
        elif session_state is not None:
            log_warning("continuation token 采集跳过：缺少 workflow run id")

        async for event in stream:
            if isinstance(event, RunOutput):
                yield event
                continue

            # 旁路收集主 Agent 续跑期间的模型请求 token（与首次运行
            # _adapt_plan_events 的收集逻辑一致）。续跑流里的
            # ModelRequestCompleted / TeamModelRequestCompleted 事件的 run_id 属于
            # 当前续跑的 run（continue_from="end" 不会重放历史事件），无需像
            # _adapt_plan_events 那样按 RunStarted 集合过滤；事件仍正常透传给前端。
            # 远程数字员工转发来的事件必须跳过：其 token 已由 ``digital_worker.stream_observers``
            # 以 scope="remote_worker" 记过（见 schema.remote_events）。
            if (
                usage is not None
                and getattr(event, "event", "")
                in (
                    RunEvent.model_request_completed.value,
                    TeamRunEvent.model_request_completed.value,
                )
            ):
                usage.collect(
                    event,
                    scope=LOOP_AGENT_SCOPE,
                    agent_id=getattr(self._loop_orchestration_agent, "id", None)
                    or getattr(
                        self._loop_orchestration_agent,
                        "name",
                        "loop_orchestration_agent",
                    ),
                )

            if getattr(event, "event", "") != RunEvent.custom_event.value:
                yield _with_parent_run_id(event)
                continue

            custom_event = getattr(event, "custom_event", "")
            if custom_event == "PlanUpdated":
                bookkeeping.remember(event)
                yield _with_parent_run_id(event)
                continue
            if custom_event == "PlanStepStarted":
                bookkeeping.set_status(step_id_of(event), "running")
                yield _with_parent_run_id(
                    to_plan_executor_node_started(
                        step_id=step_id_of(event),
                        bookkeeping=bookkeeping,
                        created_at=getattr(event, "created_at", None),
                    )
                )
                continue
            if custom_event == "PlanStepCompleted":
                step_id = step_id_of(event)
                step_status = getattr(event, "status", "") or ""
                bookkeeping.set_status(
                    step_id,
                    "completed" if step_status != "failed" else "error",
                )
                yield _with_parent_run_id(
                    to_plan_executor_node_completed(
                        step_id=step_id,
                        bookkeeping=bookkeeping,
                        node_status=getattr(event, "status", None),
                        created_at=getattr(event, "created_at", None),
                        remote_run_id=getattr(event, "remote_run_id", None),
                    )
                )
                yield _with_parent_run_id(bookkeeping.build_plan_updated_event())
                continue
            yield _with_parent_run_id(event)

    @staticmethod
    def _deserialize_executor_requirements(executor_step_requirement) -> list[Any]:
        """反序列化 StepRequirement 中携带的 executor RunRequirement。"""
        requirements: list[Any] = []
        for req_data in getattr(executor_step_requirement, "executor_requirements", None) or []:
            if isinstance(req_data, dict):
                requirements.append(RunRequirement.from_dict(req_data))
            else:
                requirements.append(req_data)
        return requirements

    async def acontinue_run(
        self,
        run_response=None,
        *,
        run_id=None,
        session_id=None,
        step_requirements=None,
        stream=None,
        stream_events=None,
        **kwargs,
    ):
        """重写 acontinue_run，把用户的 HITL 响应作为自定义事件注入事件流。

        设计说明：
        - agno 框架在 continue 路径上不会发布"用户已回答"类的事件，
          用户填写的 ``value`` / ``selected_options`` 仅保留在
          ``WorkflowRunOutput.step_requirements`` 与 Agent 的 message 历史中，
          导致回放或事件流审计场景下无法直观看到用户输入。
        - 本重写从入参 step_requirements 中提取所有已填值，构造一个
          ``UserResponseRecordedEvent`` 实例，先**追加到** run_response.events
          列表（保证 super 内部触发 asave_session 时一并落库），再在 stream
          模式下作为流式输出的首个事件 yield 给客户端，使前端能实时收到
          "用户回答" 信号。
        - 对 step_requirements 为空（理论上 continue 必填）的兜底情况：直接
          透传父类，不引入额外事件。
        - 仅支持流式续跑：显式 ``stream=False`` 直接拒绝（见方法内的说明）。

        Args:
            run_response: 已暂停的 WorkflowRunOutput；若为空则用 run_id +
                session_id 从 DB 拉取。
            run_id: 工作流 run_id。
            session_id: 工作流 session_id。
            step_requirements: 客户端提交的、已填充用户响应的
                StepRequirement 列表（dict 或 dataclass 形态均可）。
            stream: 是否流式返回；仅接受 ``True`` / ``None``（``None`` 按流式处理）。
            stream_events: 是否携带事件流。
            **kwargs: 其他参数透传。

        Returns:
            包装后的异步迭代器（续跑事件流）。

        Raises:
            ValueError: 显式传入 ``stream=False``（非流式续跑已下线）。
        """
        # 非流式续跑已下线：框架的 ``_acontinue_execute`` 既不产出事件，也不会把
        # workflow 的活 session_state / run_context 传给 executor（见
        # ``_aroute_executor_requirements``），续跑期数字员工的写入只能落到暂停快照
        # 副本上——计费口径已改按 run 账本，但执行观察记录、身份补齐等仍有数据丢失。
        # 生产请求方恒用 stream=True + background=True（见 AGENTS.md），因此这里
        # 显式拒绝而非静默降级；省略 stream（None）按 agno 契约本会回落到
        # ``self.stream``（本类未设置 → False），统一按流式处理。
        if stream is False:
            raise ValueError(
                "OrchestrationWorkflow 仅支持流式续跑（stream=True）："
                "非流式续跑无法在续跑期向 executor 传递 workflow 的活 session_state"
            )
        stream = True
        if run_response is None and run_id and session_id:
            run_response = await self.aget_run_output(run_id=run_id, session_id=session_id)

        # 被续跑的 run 若是会话 post-run run，整个续跑期间（含事件流消费）都要
        # 恢复 post-run 运行期上下文：任务状态上报与标题生成守卫都依赖它，而原
        # 请求的上下文已随调用栈消亡。运行期上下文与流式执行的生命周期不同步
        # （stream=True 时本次 await 只返回迭代器），故这里只覆盖同步调用段，
        # 事件流消费段由 ``_aiter_continue_events`` 内的同一上下文覆盖。
        continued_post_run = self._build_continue_post_run_runtime(run_response)

        effective_session_id = session_id or getattr(run_response, "session_id", None)
        self._restore_loop_bookkeeping_from_run_response(
            effective_session_id,
            run_response,
        )

        effective_step_requirements = step_requirements
        if effective_step_requirements is None and run_response is not None:
            effective_step_requirements = getattr(run_response, "step_requirements", None)

        # 1. 从 step_requirements 抽取用户响应
        main_agent_continue_tracker = self._build_main_agent_continue_tracker(
            effective_step_requirements or []
        )
        # post-run run 的续跑不上报"继续运行中"：会话任务状态只由外层 run 决定，
        # 此处上报会用 running 覆盖外层 run 已上报的终态（last-wins）。
        if main_agent_continue_tracker is not None and continued_post_run is None:
            sync_task_activity(
                effective_session_id,
                main_agent_continue_tracker,
                override_status="running",
            )

        # 用 effective_step_requirements（入参为空时已从 run_response 回填），
        # 否则 hitl_resume 端点调 acontinue_run(step_requirements=None) 时
        # 抽不到用户响应，L4 resolve 与 UserResponseRecordedEvent 都会漏写。
        user_responses = self._extract_user_responses_from_requirements(
            effective_step_requirements or []
        )

        # 2. 当存在用户响应时，提前加载 run_response 以便注入事件
        custom_event: UserResponseRecordedEvent | None = None
        if user_responses:
            if run_response is None and run_id and session_id:
                run_response = await self.aget_run_output(
                    run_id=run_id, session_id=session_id
                )
            if run_response is not None:
                custom_event = UserResponseRecordedEvent(
                    run_id=run_response.run_id or run_id or "",
                    workflow_id=self.id,
                    workflow_name=self.name,
                    session_id=run_response.session_id or session_id,
                    user_responses=user_responses,
                )
                # 直接追加到 events 列表，super 内部触发 asave_session
                # 时 EventStorageFilterMixin 会将其一并写入数据库。
                if run_response.events is None:
                    run_response.events = []
                run_response.events.append(custom_event)

        # 3. 委托父类继续执行（注意 super 调用是 async）。本方法只返回惰性异步迭代器，
        # 执行段的 post-run 上下文由 ``_aiter_continue_events`` 负责。
        runtime_context = (
            post_run_runtime(continued_post_run)
            if continued_post_run is not None
            else nullcontext()
        )
        # 续跑执行体登记与注销的配对原则：**登记必须与"执行体确实开始/驻留"同时发生**。
        # 本方法（``acontinue_run``）返回的只是惰性异步生成器——生成器的函数体（含
        # finally）在首次 ``__anext__`` 前不会执行，若在这里登记而把注销留给生成器
        # finally，调用方丢弃/取消未启动的迭代器时条目将无人注销。故登记与注销都交给
        # ``_aiter_continue_events``（它才是执行体，入口登记、finally 注销），此处不登记。
        resume_run_id = run_id or getattr(run_response, "run_id", None)
        try:
            with runtime_context:
                source_stream = await super().acontinue_run(
                    run_response=run_response,
                    run_id=run_id,
                    session_id=session_id,
                    step_requirements=step_requirements,
                    stream=True,
                    stream_events=stream_events,
                    **kwargs,
                )
        except BaseException:
            # 执行体未能启动（父类续跑前置异常）：注销（幂等，未登记时为空操作），
            # 避免条目滞留到超时。
            await self._aunregister_workflow_run(resume_run_id)
            raise

        if custom_event is not None:
            source_stream = self._prepend_event_to_stream(
                custom_event, source_stream, parent_run_id=run_id
            )

        return self._aiter_continue_events(
            source_stream=source_stream,
            session_id=effective_session_id,
            run_id=run_id,
            run_response=run_response,
            main_agent_continue_tracker=main_agent_continue_tracker,
            continued_post_run=continued_post_run,
            registry_run_id=resume_run_id,
        )

    async def _aiter_continue_events(
        self,
        *,
        source_stream: AsyncIterator[Any],
        session_id: str | None,
        run_id: str | None,
        run_response: Any,
        main_agent_continue_tracker: TaskActivityTracker | None,
        continued_post_run: PostRunRuntime | None = None,
        registry_run_id: str | None = None,
    ) -> AsyncIterator[Any]:
        """续跑事件流，并在其结束处理挂载会话 post-run hook。

        与 ``/runs`` 挂载点使用**同一套**触发实现（``_make_post_run_hook`` →
        ``PostRunHook``），差异只在两处：

        - 续跑路径没有 ``run_context.session_state``（agno 的 ``acontinue_run`` 内部
          自建 run_context），故这里不传 session_state；hook 的可见性解析与自持久化
          都会按需回落到会话快照（见 ``_aresolve_post_run_visibility_user_id`` /
          ``_aself_persist_current_run``）。
        - 异常分支的收尾语义不同：续跑的异常由 ``ContinueBackgroundMixin`` 的
          ``_handle_background_continue_error`` 处理，它**重新读取会话快照**后落 error
          终态（不是请求期过期副本），因此不存在 design D13 的"整行覆盖回滚 post-run
          数据"风险，异常照常上抛以保留既有的错误可见性语义（error 事件与 error 终态
          仍由该分支负责）。

        续跑 post-run run 时经 ``continued_post_run`` 恢复运行期上下文（见
        ``_build_continue_post_run_runtime``）：事件流消费期间的任务状态上报、标题
        生成守卫据此生效。agno 续跑从暂停步骤恢复执行，暂停点之前的步骤
        （``_prepare_loop_agent_input`` 等 ContextVar 消费方）不会重跑，本上下文
        不改变执行语义。

        主 run 在本轮暂停的续跑（再次暂停）不会触发：hook 的终态判定直接排除 paused。

        ``registry_run_id`` 是本执行体在排空注册表里的键（默认取 ``run_id``）。登记与注销
        都放在本执行体内（登记在事件流消费之前、注销在 finally），使"条目存在"与
        "执行体驻留"严格等价：`stream=True` 的续跑返回的是惰性异步生成器，若把登记放在
        ``acontinue_run`` 而注销挂在这里的 finally，调用方拿到迭代器却不消费（或未启动
        即被取消）时 `aclose()` 不会执行函数体，条目将无人注销。注销覆盖正常结束、异常、
        取消与消费方提前断开（生成器 close）各条路径（design D2）。
        """
        # 登记先于任何 await：本方法被首次 __anext__ 驱动时即完成登记（幂等）。
        await self._aregister_workflow_run(
            registry_run_id or run_id,
            session_id=session_id,
            register_reason="resume",
        )
        runtime_context = (
            post_run_runtime(continued_post_run)
            if continued_post_run is not None
            else nullcontext()
        )
        try:
            with runtime_context:
                # 内层 try 只包事件流消费：其 except 分支的语义是"异常失败终态才判定
                # post-run"，不含正常收尾的 post-run 块（该块在 try 之外，见下）。
                try:
                    # 与 ``_aexecute_stream`` 同理：显式关闭合并生成器，避免调用方提前
                    # break / 被取消时依赖 asyncgen 终结器，错过未送达事件的补写时机。
                    coalesced_stream = self._aiter_coalesced_loop_events(
                        source_stream,
                        session_id,
                        run_id=run_id,
                        main_agent_continue_tracker=main_agent_continue_tracker,
                        workflow_run_response=run_response,
                        registry_run_id=registry_run_id or run_id,
                    )
                    try:
                        async for event in coalesced_stream:
                            yield event
                    finally:
                        await coalesced_stream.aclose()
                except Exception:
                    # 仅当框架已把本轮 run 标记为 error（异常失败终态）时才判定触发：避免
                    # 适配层/会话读取等非本轮业务失败的异常被误判成"业务失败"而误触发。
                    if getattr(run_response, "status", None) != RunStatus.error:
                        raise
                    # 异常失败（RunCancelledException 已在适配层/框架内收敛为 cancelled 事件，
                    # 不会走到这里）：先判定触发（when 含 on_failed / always），再原样上抛。
                    post_run_hook = self._make_post_run_hook(
                        session_id=session_id,
                        run_id=run_id,
                        run_output=run_response,
                        session_state=None,
                        source="continue",
                    )
                    if post_run_hook is not None:
                        async for event in post_run_hook.aiter_events():
                            yield event
                    raise

                if session_id and getattr(run_response, "status", None) == RunStatus.completed:
                    await self._cleanup_on_completion(session_id=session_id, run_id=run_id)

                # 正常收尾的 post-run 块必须留在内层 try 之外：若置于其中，该块自身抛出的
                # 异常会在 status==error 时被上面的 except 捕获并**第二次**驱动 post-run。
                post_run_hook = self._make_post_run_hook(
                    session_id=session_id,
                    run_id=run_id,
                    run_output=run_response,
                    session_state=None,
                    source="continue",
                )
                if post_run_hook is not None:
                    async for event in post_run_hook.aiter_events():
                        yield event
        finally:
            # 执行体退出即注销：终态（completed / error / cancelled）、客户端断开导致的
            # 生成器 close、以及再次以 paused 归还执行权都注销（design D2 / D6）。
            # 注销后紧接"释放之后的唤醒"（统一收口，顺序不可换）：HITL 续跑是会话的一轮
            # run，其收尾同样要接住期间到达的邮件——此前这条路径缺少唤醒判定，续跑期间
            # 到达的邮件只能等用户下次发消息或下一次投递才被消费。
            await self._aunregister_and_maybe_wakeup(
                run_id=registry_run_id or run_id,
                session_id=session_id,
                run_output=run_response,
            )

    @staticmethod
    async def _prepend_event_to_stream(
        prefix_event, source_stream, parent_run_id: str | None = None
    ):
        """把单个事件作为首个元素插入到现有异步事件流前面。

        ``parent_run_id`` 仅保留用于接口对齐，本 generator 内部不主动检查取消：
        agno 父类的 step 边界已有检查点，纯透传层再补一层会在 cancelled 事件
        yield 之后再次抛 ``RunCancelledException``，导致 background runner
        把工作流状态错误覆写为 ``error``。
        """
        yield prefix_event
        async for event in source_stream:
            yield event

    @staticmethod
    def _build_main_agent_continue_tracker(step_requirements) -> TaskActivityTracker | None:
        """根据 continue 入参构造主 Agent HITL 恢复时的活动快照。"""
        if isinstance(step_requirements, str):
            try:
                step_requirements = json.loads(step_requirements)
            except json.JSONDecodeError:
                step_requirements = []
        if isinstance(step_requirements, dict):
            step_requirements = [step_requirements]

        for step_req in step_requirements or []:
            requires_executor_input = (
                step_req.get("requires_executor_input")
                if isinstance(step_req, dict)
                else getattr(step_req, "requires_executor_input", False)
            )
            step_name = (
                step_req.get("step_name")
                if isinstance(step_req, dict)
                else getattr(step_req, "step_name", None)
            )
            executor_session_id = (
                step_req.get("executor_session_id")
                if isinstance(step_req, dict)
                else getattr(step_req, "executor_session_id", None)
            )
            if not requires_executor_input:
                continue
            if step_name != STEP_LOOP_EXECUTE:
                continue
            if not executor_session_id:
                continue

            if not str(executor_session_id).endswith(":loop"):
                loop_session_id = executor_session_id + ":loop"
                if isinstance(step_req, dict):
                    step_req["executor_session_id"] = loop_session_id
                else:
                    step_req.executor_session_id = loop_session_id

            tracker = TaskActivityTracker()
            tracker.on_step_started("main_agent", "主Agent", "任务执行主流程")
            return tracker
        return None

    @staticmethod
    def _extract_user_responses_from_requirements(step_requirements) -> list[dict]:
        """从 step_requirements 列表中抽取已填值的用户响应，规范化为 dict。

        兼容两种入参形态：
        - dict（HTTP REST continue 端点会把 JSON 解析为 dict 后再
          ``StepRequirement.from_dict``，但项目重写 acontinue_run 时
          step_requirements 已为 ``StepRequirement`` 实例）。
        - dataclass（``StepRequirement`` / ``RunRequirement`` 实例）。
        """
        responses: list[dict] = []
        for step_req in step_requirements or []:
            step_id, executor_requirements = (
                OrchestrationWorkflow._normalize_step_requirement(step_req)
            )
            for req in executor_requirements:
                tool_name, user_inputs, user_selections, requirement_id = (
                    OrchestrationWorkflow._normalize_executor_requirement(req)
                )
                if not user_inputs and not user_selections:
                    continue
                responses.append(
                    {
                        "id": requirement_id,
                        "step_id": step_id,
                        "tool_name": tool_name,
                        "user_inputs": user_inputs or None,
                        "user_selections": user_selections or None,
                    }
                )
        return responses

    @staticmethod
    def _normalize_step_requirement(step_req):
        """统一从 StepRequirement 取 step_id 与 executor_requirements。"""
        if isinstance(step_req, dict):
            return (
                step_req.get("step_id"),
                step_req.get("executor_requirements") or [],
            )
        return (
            getattr(step_req, "step_id", None),
            getattr(step_req, "executor_requirements", None) or [],
        )

    @staticmethod
    def _normalize_executor_requirement(req):
        """从 RunRequirement 中提取 tool_name、用户输入字段值、选项选择以及 id。

        Returns:
            ``(tool_name, user_inputs, user_selections, requirement_id)``：
            - ``user_inputs``: ``[{"name": str, "value": Any}, ...]``，
              对应 get_user_input 工具的字段填值。
            - ``user_selections``: ``[{"question": str, "selected_options": list[str]}, ...]``，
              对应 ask_user 工具的问题选项。
            - ``requirement_id``: RunRequirement 的 id 字段，用于将用户响应与原始请求关联。
        """
        if isinstance(req, dict):
            requirement_id = req.get("id")
            tool_execution = req.get("tool_execution") or {}
            tool_name = tool_execution.get("tool_name")
            user_input_schema = (
                req.get("user_input_schema")
                or tool_execution.get("user_input_schema")
                or []
            )
            user_feedback_schema = (
                req.get("user_feedback_schema")
                or tool_execution.get("user_feedback_schema")
                or []
            )
        else:
            requirement_id = getattr(req, "id", None)
            tool_execution = getattr(req, "tool_execution", None)
            tool_name = (
                getattr(tool_execution, "tool_name", None) if tool_execution else None
            )
            user_input_schema = (
                getattr(req, "user_input_schema", None)
                or (
                    getattr(tool_execution, "user_input_schema", None)
                    if tool_execution
                    else None
                )
                or []
            )
            user_feedback_schema = (
                getattr(req, "user_feedback_schema", None)
                or (
                    getattr(tool_execution, "user_feedback_schema", None)
                    if tool_execution
                    else None
                )
                or []
            )

        user_inputs: list[dict] = []
        for f in user_input_schema:
            name = f.get("name") if isinstance(f, dict) else getattr(f, "name", None)
            value = (
                f.get("value") if isinstance(f, dict) else getattr(f, "value", None)
            )
            if value is not None:
                user_inputs.append({"name": name, "value": value})

        user_selections: list[dict] = []
        for q in user_feedback_schema:
            question = (
                q.get("question") if isinstance(q, dict) else getattr(q, "question", None)
            )
            selected = (
                q.get("selected_options")
                if isinstance(q, dict)
                else getattr(q, "selected_options", None)
            )
            if selected:
                user_selections.append(
                    {"question": question, "selected_options": list(selected)}
                )

        return tool_name, user_inputs, user_selections, requirement_id

    async def _prepare_session_data(
        self,
        step_input: StepInput,
        run_context: RunContext | None = None,
    ) -> StepOutput:
        """准备本轮会话数据（工作流首步）。

        会话额外数据（技能 / 知识库 / 附件 / 数字员工 / 模型等）的来源有两条，优先请求方下发：
        请求方（QA Agent 后端）在 ``session_state`` 中携带 ``session_data`` 键时直接采用（按
        ``/agent/session/data`` 的响应体契约校验）；该键缺失、值为空或形状不可用时回退接口拉取。
        取得的数据写入 ``session_data["extra_data"]``，并把请求方在
        ``session_state`` 派生的扩展元数据一起放进返回值；
        两条来源都拿不到数据时记 error 日志，并返回
        失败形态的步骤结果（判别键 + 结构化错误摘要，形状与读取口径见
        ``workflow.session_data_step``）。Checkpoint 恢复路径改为返回落库的 ``extra_data``
        与恢复血缘；服务正在关闭或输入被安全检查拦截时提前 stop 并返回失败终态（这两条路径
        不附加扩展字段）。

        注意：这两条提前 ``stop=True`` 的路径发生在拉取会话数据**之前**，因此本步骤不会记录
        会话 post-run 配置——这类"业务失败轮"不会触发 post-run（详见 design 落地补充）。

        Args:
            step_input: agno 框架传入的步骤输入。
            run_context: agno 框架注入的运行上下文，其 ``run_id`` 用于给会话 post-run 配置
                缓存取键（按参数名注入，见 ``_prepare_session_agents``）。missing 时回退
                ``runs[-1]``（``current_workflow_run_id``）。

        Returns:
            StepOutput: 会话额外数据 dict（含已注册的扩展字段）、失败形态的
                错误结果（拉取失败）、或提前终止时的失败终态（``stop=True``）。
        """
        task_context = self._get_task_context(step_input)
        from utils.workflow_checkpoint import checkpoint_restore_runtime

        session_data = getattr(step_input.workflow_session, "session_data", None) or {}
        # 扩展只贡献运行元数据，不改写持久会话数据；未注册时不附加字段。
        extension_metadata = collect_metadata(ExecutionContext(
            session_state=session_data.get("session_state") or {},
        ))

        restore_runtime = checkpoint_restore_runtime.get()
        if restore_runtime is not None:
            extra_data = dict(session_data.get("extra_data", {}) or {})
            extra_data.pop("access_token", None)
            descriptor = restore_runtime.descriptor
            extra_data["checkpoint_restore"] = {
                "created_from_checkpoint": True,
                **descriptor.public_lineage(),
                "continuation_input": descriptor.continuation_text,
            }
            # 恢复会话同样是"这个会话"，请求方下发的业务标识照带（同名键以请求方下发的值为准）。
            extra_data.update(extension_metadata)
            return StepOutput(content=extra_data)
        if not self._graceful_shutdown_manager.is_accepting_requests():
            # 提前 stop=True 终止工作流：agno 会把 run 标记为 completed（非异常），
            # 事件适配层只在异常时同步 error，故此处主动上报失败状态，
            # 避免业务任务状态停留在 running（见 _adapt_loop_workflow_events 中
            # WorkflowCompleted 分支首跑跳过、WorkflowError 仅异常触发的限制）。
            sync_task_activity(
                step_input.workflow_session.session_id,
                TaskActivityTracker(),
                override_status="error",
            )
            return StepOutput(
                content=AggregationResult(
                    trace_id=task_context.trace_id,
                    status="FAILED",
                    errors=["SERVICE_DRAINING:服务正在优雅关闭，暂不接收新的任务请求"],
                ).model_dump(),
                stop=True,
            )

        user_text = "\n".join(part.text or str(part.uri or "") for part in task_context.inputs)
        # 会话 post-run run 的输入是系统物化的（外层 run 终稿 + 上游指令，见
        # ``post_run.hook._adrive_post_run``），不是用户输入：外层终稿在外层 run 已
        # 经过用户输入侧的同一扫描并交付给用户，此处再扫会把"合法引用敏感内容"的
        # 终稿（如分析可疑文本的任务）误判为 UNSAFE_INPUT，让 post-run 静默死于
        # 业务失败文案（非异常，无失败提示）。故 post-run run 跳过输入扫描。
        if is_post_run_run():
            scan = {"safe": True, "issues": []}
        else:
            scan = await scan_content(user_text)
        if not scan["safe"]:
            # 同 SERVICE_DRAINING：提前 stop=True 前主动上报失败状态。
            sync_task_activity(
                step_input.workflow_session.session_id,
                TaskActivityTracker(),
                override_status="error",
            )
            return StepOutput(
                content=AggregationResult(
                    trace_id=task_context.trace_id,
                    status="FAILED",
                    errors=[f"UNSAFE_INPUT:{'; '.join(scan['issues'])}"],
                ).model_dump(),
                stop=True,
            )

        # 群聊感知门禁：声明了非 None 的 _awareness 时必须携带合法规则与非空触发消息，
        # 校验失败立即在首步终止，绝不静默降级为普通问答。
        awareness_ctx, awareness_err = validate_awareness_state(
            session_data.get("session_state"), user_text,
        )
        if awareness_err:
            sync_task_activity(
                step_input.workflow_session.session_id,
                TaskActivityTracker(),
                override_status="error",
            )
            return StepOutput(
                content=AggregationResult(
                    trace_id=task_context.trace_id,
                    status="FAILED",
                    errors=[awareness_err],
                ).model_dump(),
                stop=True,
            )
        if awareness_ctx is not None and isinstance(session_data.get("session_state"), dict):
            # 标记该会话起源于感知触发：后续引用回复的补充轮次（_awareness=None）
            # 仍留在主 Agent 编排，不在单数字员工配置下中途切为直连。
            session_data["session_state"][STATE_KEY_AWARENESS_ORIGIN] = True

        # 会话额外数据的来源有两条，优先请求方下发：``session_state["session_data"]`` 与平台接口
        # 响应体同格式，按 ``SesssionExtraDataResponse`` 校验（不经契约校验直接透传被否决：脏形状
        # 会在下游各准备步骤——技能 / 员工 / post-run 配置——里零散爆掉，入口校验才能一次性判定
        # 并回退）。键缺失 / 值为空 / 形状不可用时一律回退平台接口拉取的既有路径。
        session_extra_data: dict[str, Any] | None = None
        session_state = session_data.get("session_state")
        state_session_data = (
            session_state.get("session_data") if isinstance(session_state, Mapping) else None
        )
        if state_session_data:
            if not isinstance(state_session_data, Mapping):
                log_warning(
                    "session_state 下发的会话数据不是对象，回退平台接口拉取：type=%s",
                    type(state_session_data).__name__,
                )
            else:
                try:
                    session_extra_data = SesssionExtraDataResponse.model_validate(
                        dict(state_session_data)
                    ).model_dump()
                except Exception as exc:  # noqa: BLE001 - 形状不可用时回退平台接口
                    # 日志与失败形态同口径：只带类型与字段路径，绝不回显取值（含 access_token）
                    state_failure = describe_api_failure(exc)
                    log_warning(
                        "session_state 下发的会话数据校验失败，回退平台接口拉取：type=%s detail=%s",
                        state_failure["type"],
                        state_failure["detail"],
                    )
        if session_extra_data is not None:
            # 留一条 info：排查"这轮为什么没请求平台接口"时有据可查
            # %-占位符会被 agno log_info 的 center/symbol 位置参数吞掉，改用 f-string。
            log_info(
                "会话额外数据取自 session_state 下发，跳过平台接口："
                f"session_id={task_context.session_id}"
            )
        failure = None
        if session_extra_data is None:
            try:
                client = get_webapi_client()
                session_extra_data = await client.session.get_session_extra_data(task_context.session_id)
                session_extra_data = session_extra_data.model_dump()
            except Exception as exc:  # noqa: BLE001 - 拉取失败降级（既有行为：本轮无额外数据）
                # 失败原因既要进日志（该分支此前完全静默），也要进**步骤结果**：前端"运行数据"
                # 与后续步骤读到的都是步骤结果，只有日志的话，运行数据里只能看到"这一步没有数据"。
                # 日志与结果都只用**结构化摘要**（类型 + 字段路径 / 状态码），绝不回显原始异常：
                # pydantic 的 ``str(ValidationError)`` 会带响应体头尾的取值片段（含 access_token）。
                failure = describe_api_failure(exc)
                log_error(
                    "会话额外数据拉取失败，本轮按无额外数据处理：session_id=%s error=%s detail=%s",
                    task_context.session_id,
                    failure["type"],
                    failure["detail"],
                )
                session_extra_data = None

        if session_extra_data is not None:
            # ``user_input`` 恒以本轮的用户输入为准：请求方下发的那份可能是上一轮的值。
            session_extra_data['user_input'] = user_text
            step_input.workflow_session.session_data['extra_data'] = session_extra_data
            extra_data = session_extra_data.copy()
            extra_data.pop("access_token", None)
        else:
            extra_data = None

        # 并入扩展元数据（只改返回的副本，不回写 ``session_data["extra_data"]``：
        # 会话数据存储只由数据来源（请求方下发的那份或平台接口返回的那份）决定）。失败形态
        # **不并入**扩展字段：与"失败返回空串"时代的既有行为一致（那时并入分支本就跳过），也避免
        # 业务标识与错误信息混在一个判别键之下。
        if extra_data is not None:
            extra_data.update(extension_metadata)

        # 会话 post-run 配置：解析一次并记入 run 级缓存，供本 run 结束处的 hook 使用。
        # 步骤输出本身（extra_data，含 post_hook 字段）随 step_results 落库，是 hook 的首选
        # 来源；该缓存只兜住"异常失败时 step_results 尚未补齐"的场景。失败形态没有配置可解析。
        # 取键优先用框架注入的 run_context.run_id：``current_workflow_run_id`` 依赖
        # "runs[-1] 就是本 run"这一前提，而该前提只在 background 启动路径成立
        # （agno 在 run 开始时就 upsert 占位 run），非 background（含内联驱动的 post-run
        # run）会把配置记到上一个 run 的键位上，导致 when 含 on_failed 的配置取不到、
        # 或旧键位被后续 /continue 误命中。
        self._remember_post_run_config(
            getattr(run_context, "run_id", None)
            or current_workflow_run_id(step_input.workflow_session),
            parse_post_run_config(extra_data),
        )

        return StepOutput(
            content=extra_data if extra_data is not None else build_failure_content(failure)
        )

    def _remember_post_run_config(
        self,
        run_id: str | None,
        config: PostRunConfig | None,
    ) -> None:
        """把本 run 解析出的 post-run 配置记入实例缓存（有界，仅存非空配置）。

        有界：单实例可能连续服务同一会话的多轮 run（内联驱动的 post-run run 也复用同一
        实例），只保留最近若干条以免无界增长；超出时按插入顺序淘汰最旧条目。无配置时
        不记（"未记录"与"无配置"对 hook 是同一语义）。

        Args:
            run_id: 本 run 的 run_id；取不到时不记。
            config: 解析结果；``None`` 表示无 post-run 配置。
        """
        if not run_id or config is None:
            return
        self._post_run_configs_by_run_id[run_id] = config
        while len(self._post_run_configs_by_run_id) > _POST_RUN_CONFIG_CACHE_LIMIT:
            oldest = next(iter(self._post_run_configs_by_run_id))
            self._post_run_configs_by_run_id.pop(oldest, None)

    async def _resolve_digital_workers(self, step_input: StepInput) -> StepOutput:
        """从会话额外数据中解析数字员工列表，决定路由策略。

        处理规则：
        0. 会话 post-run run（运行期上下文存在）→ 返回 run 级覆盖路由（只指向后置员工）。
        1. 当显式员工和专家团均为空时，返回默认路由（不直连、无范围限定）。
        2. 当数字员工列表仅有 1 个且本轮允许直连时，返回直连路由。群聊感知会话与
           ``_force_orchestration`` 开关都使本轮不允许直连。
        3. 专家团非空时强制编排，即使团队没有成员。编排范围由显式员工与专家团共同决定。

        Args:
            step_input: agno 框架传入的步骤输入。

        Returns:
            StepOutput: 当前轮次的数字员工路由结果。
        """
        # 会话 post-run run：run 级覆盖路由（design D2）。会话数据下发的数字员工清单
        # 与会话的直连来源**不被改写**，仅本 run 的路由被覆盖；`from_post_run_hook`
        # 标记随 step_results 持久化，是"该 run 是 post-run run"的持久化判据（跨轮
        # 直连判定的排除依据与防递归的第二重判据）。
        post_run_runtime = current_post_run_runtime()
        if post_run_runtime is not None:
            return StepOutput(content=self._build_post_run_route(post_run_runtime))

        # 经统一门面取本轮额外数据：本轮拉取失败时门面会丢掉上一轮残留的平台字段（含
        # digital_workers 清单），避免本轮误按上一轮会话下发的员工清单路由。
        extra_data = resolve_run_session_extra_data(step_input)
        teams = parse_expert_teams(extra_data.get("expert_teams"))
        digital_workers_data = extra_data.get("digital_workers", [])

        digital_workers = [
            DigitalWorkerModel.model_validate(dw) for dw in digital_workers_data
        ]

        from utils.workflow_checkpoint import checkpoint_restore_runtime

        session_state = self._read_session_state(step_input, None) or {}
        disable_direct_worker_route = (
            is_awareness_enabled(session_state)
            or bool(session_state.get(FORCE_ORCHESTRATION_STATE_KEY))
            or bool(teams)
            or checkpoint_restore_runtime.get() is not None
        )
        is_direct_routing = len(digital_workers) == 1 and not disable_direct_worker_route

        return StepOutput(
            content=DigitalWorkerRoute(
                is_direct_routing=is_direct_routing,
                agent_id=digital_workers[0].agent_id if is_direct_routing else None,
                digital_workers=digital_workers,
                expert_teams=teams,
            )
        )

    @staticmethod
    def _build_post_run_route(runtime: PostRunRuntime) -> DigitalWorkerRoute:
        """构造 post-run run 的 run 级覆盖路由。

        ``digital_workers`` 只放后置员工一个，使 ``_prepare_session_agents`` 只对该员工
        做在线/可见性校验与 need_auth 私钥预解密。后置轮只运行后置员工，不继承专家团。
        ``DigitalWorkerModel`` 只需 agent_id 与
        展示名：会话员工清单以 agent_store 回源的 ``AgentInfo`` 为准（见
        ``_prepare_session_agents``），本对象不承载执行参数。

        Args:
            runtime: post-run 运行期上下文。

        Returns:
            DigitalWorkerRoute: 直连后置员工的覆盖路由（``from_post_run_hook=True``）。
        """
        worker = DigitalWorkerModel(
            name=runtime.agent_id,
            agent_url="",
            display_name=runtime.agent_id,
            agent_id=runtime.agent_id,
        )
        return DigitalWorkerRoute(
            is_direct_routing=True,
            agent_id=runtime.agent_id,
            digital_workers=[worker],
            from_post_run_hook=True,
        )

    def _get_post_run_reference(
        self,
        step_input: StepInput,
        run_context: RunContext | None,
    ) -> str:
        """读取本会话后置员工的**引用**（会话数据 ``post_hook.digital_worker``；无配置时为空串）。

        引用即上游原值，未必等于注册表 ``agent_id``（站点侧裸名，注册表 id 带项目组前缀），
        故下游一律经 ``post_run.prepared`` 的引用消解取注册表条目。来源顺序与 hook 的配置
        读取一致：会话数据的 ``extra_data`` → 本 run 的解析缓存（会话数据拉取失败时只有
        缓存里有配置）。

        Args:
            step_input: agno 框架传入的步骤输入。
            run_context: 运行上下文（取 run_id 用）。

        Returns:
            str: 后置员工引用；本会话无 post-run 配置时为空串。
        """
        # 经统一门面取本轮额外数据：本轮拉取失败时 post_hook 也不能沿用上一轮的残留配置。
        config = parse_post_run_config(resolve_run_session_extra_data(step_input))
        if config is not None:
            return config.digital_worker

        run_id = str(getattr(run_context, "run_id", "") or "") or (
            current_workflow_run_id(step_input.workflow_session) or ""
        )
        if not run_id:
            return ""
        cached = getattr(self, "_post_run_configs_by_run_id", None) or {}
        cached_config = cached.get(run_id)
        return cached_config.digital_worker if cached_config is not None else ""

    @staticmethod
    def _read_session_state(
        step_input: StepInput,
        run_context: RunContext | None,
        *,
        reference: str = "",
    ) -> Mapping[str, Any] | None:
        """读取本会话既有的 session_state（供取"上一轮写入的后置员工快照"）。

        本轮内存增量（``run_context.session_state``）与会话数据副本通常是同一对象，但续跑
        等路径上可能只有其一：给了 ``reference`` 时优先返回**含该引用已准备记录**的那份，
        都没有时返回任意一份（调用方按"无快照"处理）。

        Args:
            step_input: agno 框架传入的步骤输入。
            run_context: 运行上下文（其 session_state 是本轮内存增量）。
            reference: 后置员工引用；非空时用于挑选确实含快照的那份会话态。

        Returns:
            Mapping[str, Any] | None: 会话态映射；两处都没有时返回 None。
        """
        session_data = getattr(step_input.workflow_session, "session_data", None) or {}
        candidates = (
            getattr(run_context, "session_state", None),
            session_data.get("session_state"),
        )
        fallback: Mapping[str, Any] | None = None
        for state in candidates:
            if not isinstance(state, Mapping) or not state:
                continue
            if fallback is None:
                fallback = state
            if reference and read_prepared_worker(state, reference) is not None:
                return state
        return fallback

    async def _prepare_session_agents(
        self,
        step_input: StepInput,
        run_context: RunContext | None = None,
    ) -> AsyncIterator[StepOutput | RunContentEvent]:
        """准备本次会话可用的智能体信息（每轮 run 都重新从 agent_store 读取）。

        根据 agent_store 和数字员工路由结果，构建本次 run 可用的 agent 映射。
        编排和执行步骤从此对象读取可用 agent，不直接访问 agent_store。

        处理规则：
        1. 从 agent_store 获取所有 agent，按可见性过滤。
        2. 仅保留状态为 ENABLED 的 agent（过滤掉 DISABLED / DEPRECATED）。
        3. 若无显式员工和专家团，将过滤后的全部 agent 作为可用智能体输出。
        4. 显式员工必须在过滤后的可用范围内，任一不可用即终止工作流。
           专家团成员作为候选并入范围，不可用的成员只剔除并记日志，并集为空时回退全量。
        5. 对 need_auth=True 的显式员工预解密私钥（Fernet 解密 signing_key
           密文）写入请求级 sidecar，使本轮后续 acquire_signing_key 命中免重复解密；
           任一解密失败 → 上报 FAILED 终态并终止工作流（不降级发出不带 token 的请求）。
           专家团候选在实际派单时按既有出站流程获取签名密钥。
        6. 把会话数据指定的后置员工（``post_hook.digital_worker``）也准备出来，写进
           ``SessionAgents.post_run_worker``（**不进** LLM 可见的 ``agents`` 候选映射）：
           运行结束处的 hook 与 post-run run 的准备步骤据此在注册表瞬时缺条时兜底
           （见 ``post_run/prepared.py``）。该员工解析不到**不阻断**本轮 run——后置处理
           不可用由 hook 按既有降级语义提示。

        数字员工不在线重试（仅规则 4 中"不存在于 agent_store"的场景）：
        agent_store 的远程员工由 AgentSyncScheduler 按 AGENT_SYNC_INTERVAL_SECONDS
        周期从 MultiAgent 站点全量同步（见 registry/sync.py），不在 store 通常是
        掉线/重新部署中的瞬态，下个同步周期会自动回来。故对这类员工最多重试 3 次、
        每次等待一个同步周期；等待前 yield ``RunContentEvent`` 向前端透出等待消息。
        "存在但被可见性/ENABLED 过滤"属权限/禁用问题不会自愈，不等待直接失败。
        规则 6 已准备出完整记录的后置员工（仅 post-run run 的路由员工）不进入该等待。

        Args:
            step_input: agno 框架传入的步骤输入。
            run_context: agno 框架传入的运行上下文，其 run_id 用于等待期间的
                取消检查（本步骤为 async generator executor，agno 按参数名注入）。

        Yields:
            StepOutput: 包含 SessionAgents 的步骤输出；不可用时 stop=True。
            RunContentEvent: 等待不在线数字员工重新上线期间的等待消息。
        """
        task_context = self._get_task_context(step_input)
        dw_route = self._get_digital_worker_route(step_input)
        digital_workers = dw_route.digital_workers

        visibility_user_id = self._get_visibility_user_id(step_input, task_context)
        project_name = extract_project_name(visibility_user_id)
        user_identifier = extract_user_identifier(visibility_user_id)

        # ---- 本会话后置员工（会话数据 post_hook 指定）的准备 ----
        # 上游只下发一个"引用"，且引用未必等于注册表 agent_id（站点侧裸名，注册表 id 带
        # 项目组前缀）、注册表又会每 60 秒全量替换（长 run 期间可能瞬时缺条）。故在本步骤
        # （编排/执行前，此时注册表状态是"这一轮开始时"的）把引用解析成注册表条目并写进
        # 会话态快照：运行结束处的 hook 与 post-run run 的准备都以注册表为权威、以该快照
        # 兜底（两类成因与取舍见 post_run/prepared.py）。
        post_run_reference = self._get_post_run_reference(step_input, run_context)
        previous_state = self._read_session_state(
            step_input, run_context, reference=post_run_reference
        )
        # post-run run 的路由员工若本会话早些时候已准备过（快照命中且判定可执行），它在这
        # 一轮不进入"不在线"重试等待：等待是为了等注册表同步周期把员工带回来，而快照已能
        # 提供同一员工记录；失败文案也不再把它归为"等待重试 N 次后仍不在线"。
        # 取用前核对"快照里的员工就是本 run 路由要用的那个"（路由用解析后的 agent_id）。
        route_fallback = None
        if getattr(dw_route, "from_post_run_hook", False) and post_run_reference:
            route_worker = usable_prepared_worker(
                post_run_reference,
                previous_state=previous_state,
                project=project_name or "",
                user_identifier=user_identifier or "",
            )
            route_agent_id = str(getattr(dw_route, "agent_id", "") or "")
            if route_worker is not None and route_worker.agent_id == route_agent_id:
                route_fallback = route_worker

        # ---- 数字员工不在线重试等待（仅"不存在于 agent_store"的场景）----
        # agent_store 的远程员工由 AgentSyncScheduler 按同步周期全量替换
        # （registry/sync.py），不在 store 通常是掉线/重新部署中的瞬态，等待
        # 一个周期后会自动回来；被可见性/ENABLED 过滤属权限/禁用问题，不会
        # 自愈，不等待（走下方 unavailable 失败路径）。
        max_offline_retries = 3
        # 等待时长与同步周期同源（AGENT_SYNC_INTERVAL_SECONDS）；下限 1s 防
        # 环境变量误配为 0 退化成无间隔热循环。
        offline_retry_interval = max(get_sync_interval_seconds(), 1.0)
        offline_wait_attempt = 0
        # 最后一轮检查时"store 无记录"的员工 id 集合，供失败文案区分原因
        last_offline_ids: set[str] = set()
        run_id = str(getattr(run_context, "run_id", "") or "") or None

        while True:
            all_agents = await self._agent_store.list_all()
            last_offline_ids = {dw.agent_id for dw in digital_workers} - {
                a.agent_id for a in all_agents
            }
            if route_fallback is not None:
                last_offline_ids.discard(route_fallback.agent_id)
            if not last_offline_ids:
                break
            if offline_wait_attempt >= max_offline_retries:
                break
            waiting_names = "、".join(
                f"{dw.display_name}({dw.agent_id})"
                for dw in digital_workers
                if dw.agent_id in last_offline_ids
            )
            # 等待消息经 RunContentEvent 透传给前端，让"等待重试"对用户可见，
            # 避免任务停留在 running 却无任何进展提示。
            yield RunContentEvent(
                content=(
                    f"数字员工 {waiting_names} 暂不在线，"
                    f"{offline_retry_interval:.0f} 秒后重试"
                    f"（第 {offline_wait_attempt + 1}/{max_offline_retries} 次）..."
                ),
            )
            await _cancellation_aware_sleep(offline_retry_interval, run_id)
            offline_wait_attempt += 1

        # ---- 可见性 / 状态过滤，构建 scoped_agents ----
        agents = filter_agents_by_visibility(all_agents, project_name, user_identifier)

        # 仅保留 ENABLED 状态的 agent，每轮 run 均基于 agent_store 最新状态判断
        agents = [a for a in agents if a.status == "ENABLED"]

        # 后置员工：注册表候选优先、会话态已准备快照兜底，且必须过与 hook 同一份的可用性
        # 判定（见 post_run/prepared.py）。解析不到时不阻断本轮 run——post-run 是"会话收尾
        # 的附加动作"，其不可用由 hook 按既有降级语义给出用户可见提示。
        prepared_post_run = prepare_post_run_worker(
            post_run_reference,
            agents=agents,
            previous_state=previous_state,
            project=project_name or "",
            user_identifier=user_identifier or "",
        )
        if post_run_reference and prepared_post_run is None:
            log_info(
                f"会话后置员工本轮未能准备（注册表与会话态均解析不到可执行条目）"
                f"reference={post_run_reference}"
            )

        if not digital_workers and not dw_route.expert_teams:
            yield StepOutput(
                content=SessionAgents(
                    agents={a.agent_id: a for a in agents},
                    post_run_worker=prepared_post_run,
                )
            )
            return

        # 有数字员工时，检查每个数字员工是否在可用 agent 列表中（存在且状态为 ENABLED）
        agent_map = {a.agent_id: a for a in agents}
        unavailable: list[str] = []
        scoped_agents: dict[str, AgentInfo] = {}
        for dw in digital_workers:
            agent = agent_map.get(dw.agent_id)
            if (
                agent is None
                and route_fallback is not None
                and route_fallback.agent_id == dw.agent_id
            ):
                # post-run run 的路由员工在注册表瞬时缺条：回退本会话已准备的快照记录，使
                # "hook 判定可执行"与"该 run 确实跑得起来"保持一致——否则整个 post-run run
                # 会以 DIGITAL_WORKER_UNAVAILABLE 硬失败收尾，比"降级跳过"更糟。
                log_info(
                    f"post-run run 路由员工回退会话态已准备快照 agent_id={dw.agent_id}"
                )
                agent = route_fallback
            if agent is None:
                # 失败文案区分原因，均保留 DIGITAL_WORKER_UNAVAILABLE 前缀
                if dw.agent_id in last_offline_ids:
                    unavailable.append(
                        f"{dw.display_name}({dw.agent_id})"
                        f"（等待重试 {offline_wait_attempt} 次后仍不在线）"
                    )
                else:
                    unavailable.append(f"{dw.display_name}({dw.agent_id})（不可见或未启用）")
            else:
                scoped_agents[dw.agent_id] = agent

        if unavailable:
            # 同 _prepare_session_data：提前 stop=True 前主动上报失败状态，
            # 否则业务任务状态会停留在 running（本次修复的 DIGITAL_WORKER_UNAVAILABLE 场景）。
            sync_task_activity(
                step_input.workflow_session.session_id,
                TaskActivityTracker(),
                override_status="error",
            )
            yield StepOutput(
                content=AggregationResult(
                    trace_id=task_context.trace_id,
                    status="FAILED",
                    errors=[f"DIGITAL_WORKER_UNAVAILABLE:{'; '.join(unavailable)}"],
                ).model_dump(),
                stop=True,
            )
            return

        # 预解密 need_auth=True 的数字员工私钥并写入请求级 sidecar，使本轮后续
        # acquire_signing_key 命中 sidecar 免重复解密。解密失败按失败终止处理
        # （不降级发出不带 token 的请求）：私钥问题应在编排侧显式失败，而非依赖
        # 远端 401。私钥仅存 sidecar ContextVar，不进 SessionAgents / StepOutput。
        decrypt_failed: list[str] = []
        for agent in scoped_agents.values():
            if not agent.need_auth:
                continue
            signing_key = decrypt_private_key(agent.signing_key)
            if signing_key is None:
                decrypt_failed.append(agent.agent_id)
                continue
            cache_signing_key(agent.agent_id, signing_key)

        if decrypt_failed:
            sync_task_activity(
                step_input.workflow_session.session_id,
                TaskActivityTracker(),
                override_status="error",
            )
            yield StepOutput(
                content=AggregationResult(
                    trace_id=task_context.trace_id,
                    status="FAILED",
                    errors=[
                        f"DIGITAL_WORKER_PRIVATE_KEY_DECRYPT_FAILED:"
                        f"{'; '.join(decrypt_failed)}"
                    ],
                ).model_dump(),
                stop=True,
            )
            return

        if dw_route.expert_teams:
            team_scope = resolve_team_agents(
                dw_route.expert_teams,
                all_agents,
                project=project_name,
                user_identifier=user_identifier,
                exclude=scoped_agents.keys(),
            )
            dropped = [
                (item.team_id, item.name, item.reason.value) for item in team_scope.dropped
            ]
            for team_id, name, reason in dropped:
                log_info(f"剔除专家团成员 team_id={team_id} name={name} reason={reason}")
            scope = merge_scope_agents(scoped_agents.values(), team_scope.teams)
            if not scope:
                log_warning(f"专家团合并范围为空，回退全部可见员工 dropped={dropped}")
            scoped_agents = {agent.agent_id: agent for agent in (scope or agents)}

        yield StepOutput(
            content=SessionAgents(agents=scoped_agents, post_run_worker=prepared_post_run)
        )

    async def _prepare_sandbox(self, step_input: StepInput) -> StepOutput:
        """按用户沙箱能力准备环境，禁用或失败时不阻断核心编排。"""
        return await prepare_user_sandbox(step_input, self.sandbox_client)

    async def _download_skills(self, step_input: StepInput) -> StepOutput:
        session_id = step_input.workflow_session.session_id
        session_data = step_input.workflow_session.session_data or {}
        # 经统一门面取本轮额外数据：本轮拉取失败时不会拿上一轮残留的 skills 清单去装技能。
        extra_data = resolve_run_session_extra_data(step_input)
        skills = extra_data.get("skills", [])
        # 只加载 skill 名字为{project}-qaagent-task 的skill
        # task_skill_name = f"{task_context.project}-qaagent-task"
        # skills = [skill for skill in skills if skill["skill_name"] == task_skill_name]
        skills_name = [skill["skill_name"] for skill in skills]

        from utils.workflow_checkpoint import checkpoint_restore_runtime

        if checkpoint_restore_runtime.get() is not None:
            existing = session_data.get("_task_skill", skills_name)
            return StepOutput(content=str(existing) if existing else "")

        if not skills:
            return StepOutput(content="")

        client = get_webapi_client()
        sandbox_id = step_input.workflow_session.session_data.get("sandbox_id", "")
        # 把skill下载到沙箱环境
        if sandbox_id and user_sandbox_enabled(session_data):
            sandbox = await self.sandbox_client.get_sandbox(sandbox_id)
            if sandbox:
                await client.skill_installer.install_into_sandbox(skills, sandbox)
                step_input.workflow_session.session_data["_task_skill"] = skills_name
                return StepOutput(content=str(skills_name))

        skills_dir = local_skill_directory(session_id)
        try:
            await asyncio.to_thread(skills_dir.mkdir, parents=True, exist_ok=True)
            # 走技能包物化资源；此处的 skills 已在外部解析完成，
            # 故用"落盘已解析清单"，而不是会重新拉取清单的 install_to_directory。
            await client.skill_installer.persist_downloaded_skills(
                session_id, skills, skills_dir
            )
            step_input.workflow_session.session_data["_task_skill"] = skills_name
            return StepOutput(content=str(skills_dir))
        except Exception as e:
            log_warning(f"下载 skills 失败: {e}")
            return StepOutput(content="")

    async def _generate_temporary_title(self, step_input: StepInput) -> StepOutput:
        """在首轮对话中后台生成并保存临时标题，不阻塞后续步骤。

        使用 asyncio.create_task 将标题生成和保存操作派发到后台执行，
        本步骤立即返回，后续执行步骤无需等待标题生成完成。
        """
        import asyncio

        workflow_session = step_input.workflow_session
        session_id = getattr(workflow_session, "session_id", None)
        if not self._should_generate_temporary_title(step_input):
            return StepOutput(content={"skipped": True, "reason": "not_first_round"})

        task_context = self._get_effective_task_context(step_input)
        user_input = self._extract_session_title_user_input(task_context)
        if not session_id or not user_input:
            return StepOutput(content={"skipped": True, "reason": "missing_context"})

        session_data = getattr(workflow_session, "session_data", None) or {}
        session_data[SESSION_TITLE_ROUND1_STARTED_KEY] = True
        workflow_session.session_data = session_data

        # 在派发后台任务前先抓住当前 workflow run_id，避免在 task 实际执行时
        # workflow_session.runs 已经被新 run 改写。
        workflow_run_id = current_workflow_run_id(workflow_session)
        # 直连数字员工时，提取其名称与功能描述供标题生成参考；
        # 非直连场景返回 None，标题生成逻辑保持原行为。
        direct_worker_info = self._get_direct_worker_info(step_input)

        async def _save_title_background():
            """后台任务：生成临时标题并保存。"""
            try:
                title = await generate_temporary_session_title(
                    user_input,
                    session_id=session_id,
                    workflow_run_id=workflow_run_id,
                    real_user_id=task_context.user_id,
                    direct_worker_info=direct_worker_info,
                )
                if not title:
                    log_info(
                        f"temporary_session_title_empty, session_id={session_id}"
                    )
                    return
                saved = await get_webapi_client().session.save_session_title(
                    session_id, title
                )
                if not saved:
                    # 403：标题已被第三方指定，预期结果而非失败，本服务无需再创建
                    log_info(
                        f"temporary_session_title_already_set, session_id={session_id}"
                    )
                    return
                log_info(
                    f"temporary_session_title_saved, session_id={session_id}, title={title}"
                )
            except Exception as exc:
                log_warning(
                    f"temporary_session_title_save_failed, session_id={session_id}, error={exc}"
                )

        if len(user_input) > 10:
            asyncio.create_task(_save_title_background())

        return StepOutput(content={"background": True, "session_id": session_id})

    async def _generate_final_title(self, step_input: StepInput) -> StepOutput:
        """在首轮成功执行后后台生成并保存正式标题。

        从 loop_execute 步骤获取最终输出，并通过内容是否为空判断执行是否失败。

        标题生成与保存通过 ``asyncio.create_task`` 以 fire-and-forget
        方式执行，不阻塞最终结果返回。
        """
        import asyncio

        final_content = self._resolve_final_content(step_input)

        workflow_session = step_input.workflow_session
        session_id = getattr(workflow_session, "session_id", None)
        if not self._should_generate_final_title(step_input):
            return StepOutput(content=final_content)

        if final_content is None:
            return StepOutput(content=None)

        # 执行失败时不生成标题，避免基于错误信息生成误导性标题。
        if self._is_execution_failed(step_input):
            return StepOutput(content=final_content)

        task_context = self._get_effective_task_context(step_input)
        user_input = self._extract_session_title_user_input(task_context)
        assistant_response = extract_text_content(final_content)
        if not session_id or not user_input or not assistant_response:
            return StepOutput(content=final_content)

        session_data = getattr(workflow_session, "session_data", None) or {}
        session_data[SESSION_TITLE_ROUND1_FINALIZED_KEY] = True
        workflow_session.session_data = session_data

        # 在派发后台任务前先抓住当前 workflow run_id，避免在 task 实际执行时
        # workflow_session.runs 已经被新 run 改写。
        workflow_run_id = current_workflow_run_id(workflow_session)
        # 直连数字员工时，提取其名称与功能描述供标题生成参考；
        # 非直连场景返回 None，标题生成逻辑保持原行为。
        direct_worker_info = self._get_direct_worker_info(step_input)

        async def _save_title_background() -> None:
            """后台任务：生成正式标题并保存。"""
            try:
                title = await generate_session_title(
                    user_input,
                    assistant_response,
                    session_id=session_id,
                    workflow_run_id=workflow_run_id,
                    real_user_id=task_context.user_id,
                    direct_worker_info=direct_worker_info,
                )
                if not title:
                    log_info(f"final_session_title_empty, session_id={session_id}")
                    return

                saved = await get_webapi_client().session.save_session_title(
                    session_id, title
                )
                if not saved:
                    # 403：标题已被第三方指定，预期结果而非失败，本服务无需再创建
                    log_info(f"final_session_title_already_set, session_id={session_id}")
                    return
                log_info(
                    f"final_session_title_saved, session_id={session_id}, title={title}"
                )
            except Exception as exc:
                log_warning(
                    f"final_session_title_save_failed, session_id={session_id}, error={exc}"
                )

        asyncio.create_task(_save_title_background())
        return StepOutput(content=final_content)

    def _resolve_final_content(self, step_input: StepInput) -> Any | None:
        """从 loop_execute 步骤获取最终输出内容。

        Args:
            step_input: agno 框架传入的步骤输入。

        Returns:
            最终输出内容；步骤不存在或无输出时返回 None。
        """
        loop_output = step_input.get_step_output(STEP_LOOP_EXECUTE)
        return getattr(loop_output, "content", None)

    def _is_execution_failed(self, step_input: StepInput) -> bool:
        """判断当前轮次的执行是否失败。

        Loop 模式的最终输出是纯文本，通过内容是否为空来判断。判定规则委托
        ``post_run.is_failed_final_text``（会话 post-run 的触发判定用同一实现，
        保证"业务失败"只有一个口径）。

        Args:
            step_input: agno 框架传入的步骤输入。

        Returns:
            True 表示执行失败，应跳过标题生成。
        """
        loop_output = step_input.get_step_output(STEP_LOOP_EXECUTE)
        content = getattr(loop_output, "content", None)
        if content is None:
            return True
        text = content.strip() if isinstance(content, str) else str(content)
        return is_failed_final_text(text)

    @staticmethod
    def _parse_session_read_timeout_seconds(
        session_state: dict[str, Any] | None,
    ) -> float | None:
        """从请求方 ``session_state`` 解析会话级数字员工读超时（秒）。

        请求方在 ``/runs`` 请求体的 ``session_state`` 中以 ``session_timeout``
        （**单位：分钟**）指定本次会话的数字员工 read timeout。这里做合法性校验
        与分钟→秒换算，供编排路径与直连路径共用，避免两处重复解析导致行为漂移。

        校验规则：
        - 缺失 / None → ``None``（回退默认 1800 秒）；
        - 无法转 float → 记 warning，``None``；
        - ≤ 0 → 记 warning，``None``；
        - 合法正数 → ``float(value) * 60``。

        Args:
            session_state: 请求方 session_state（即 ``run_context.session_state``）。

        Returns:
            换算后的读超时秒数；``None`` 表示回退默认。
        """
        if not session_state:
            return None
        raw = session_state.get("session_timeout")
        if raw is None:
            return None
        try:
            minutes = float(raw)
        except (TypeError, ValueError):
            log_warning(
                f"invalid session_timeout (expect minutes, got {raw!r}), "
                "fallback to default digital worker read timeout"
            )
            return None
        if minutes <= 0:
            log_warning(
                f"non-positive session_timeout={minutes}, "
                "fallback to default digital worker read timeout"
            )
            return None
        return minutes * 60

    async def _prepare_loop_agent_input(
        self,
        step_input: StepInput,
        run_context: RunContext,
    ) -> StepOutput:
        """准备 loop 代理 Agent 的输入和运行态。"""
        task_context = self._get_effective_task_context(step_input)
        user_text = "\n".join(part.text or str(part.uri or "") for part in task_context.inputs)
        dw_route = self._get_digital_worker_route(step_input)
        session_agents = self._get_session_agents(step_input)
        run_id = run_context.run_id

        usage = begin_run(
            run_context.session_state,
            run_id=run_id,
            session_id=task_context.session_id,
            real_user_id=run_context.session_state.get("real_user_id"),
        )
        log_debug(f"token 计费上下文已就绪 run_id={usage.run_id}")

        child_session_state = self._build_loopagent_session_state(
            step_input=step_input,
            task_context=task_context,
            session_agents=session_agents,
            run_id=run_id,
        )

        # 多轮会话：预加载上一轮遗留计划到 session_state，供本轮 prompt 注入最新计划状态。
        # 首轮无遗留计划时 load_persisted_plan_state 返回 None，不注入。
        base_session_id = task_context.session_id or ""
        loop_session_id = (
            f"{base_session_id}:loop"
            if base_session_id and not base_session_id.endswith(":loop")
            else base_session_id
        )
        persisted_plan = await load_persisted_plan_state(
            self._loop_orchestration_agent, loop_session_id
        )
        if persisted_plan:
            child_session_state["task_toolkit_state"] = persisted_plan

        extra_data = resolve_run_session_extra_data(step_input)
        child_session_state["_user_memories"] = self._get_user_memories(task_context.user_id)
        child_session_state["_session_extra_data"] = extra_data
        # 透传顶层工作流 run_id，供下游 task_execute_tool / handle_remote_hitl 在
        # HitlRegistry 中按工作流 run_id 反查并唤醒被阻塞的 HITL future。
        child_session_state["_workflow_run_id"] = run_id
        if run_context.session_state:
            for key in ('real_user_id', 'user_name', 'trigger'):
                if key in run_context.session_state:
                    val = run_context.session_state[key]
                    child_session_state[key] = val
                    child_session_state["_session_extra_data"][key] = val

        # 会话级数字员工读超时（请求方 session_state.session_timeout，分钟→秒）。
        # 编排路径（task_execute_tool）与直连路径（DigitalWorkerProxyAgent）均从该
        # session_state 读取，统一在此解析，None 表示回退默认 1800 秒。
        child_session_state["_digital_worker_read_timeout_seconds"] = (
            self._parse_session_read_timeout_seconds(run_context.session_state)
        )

        # 传递连接器信息
        if run_context.session_state and "connectors" in run_context.session_state:
            child_session_state["_session_extra_data"]["connectors"] = run_context.session_state["connectors"]

        # 标记当前运行模式，随 _session_extra_data 透传给主Agent与远程数字员工，
        # - "direct"：直连数字员工，主Agent不参与编排
        # - "orchestrated"：主Agent编排模式
        run_mode = "direct" if dw_route.is_direct_routing else "orchestrated"
        child_session_state["_session_extra_data"]["run_mode"] = run_mode

        # 渠道语义不落库：入口是否启用渠道语义由 ``trigger`` / ``run_mode`` 等原始字段
        # 运行时推导（见 channel.context.is_channel_entry_enabled）；本轮原话复用
        # ``_session_extra_data["user_input"]``（prepare_session_data 步骤每轮以本轮
        # 输入覆盖），不另设会话态键。历史轮次由主 Agent 的对话上下文承担，不在这里累积。
        source_state = run_context.session_state or {}
        # 意图判定只对本轮有效：新 run 清掉上一轮结论，避免下游读到旧判断。
        child_session_state[INTENT_STATE_KEY] = None
        # 来源标识只供主 Agent 本地工具读取，不写入 ``_session_extra_data``（会外发远程
        # 数字员工）；每个 run 都覆盖（含 None），避免会话切换来源后沿用旧值。
        child_session_state["trigger_source"] = source_state.get("trigger_source")
        # 群聊感知上下文只对本轮主 Agent 有效：每轮显式覆盖（普通请求为 None）。
        child_session_state[STATE_KEY_AWARENESS] = source_state.get(STATE_KEY_AWARENESS)
        if is_awareness_enabled(source_state):
            child_session_state[STATE_KEY_AWARENESS_ORIGIN] = True

        # 本轮路由事实交给订阅者自行记录：只给路由点名且已解析的员工，开放编排为空清单。
        await lifecycle.notify_route_resolved(
            child_session_state,
            targets=tuple(
                lifecycle.RouteTarget(worker.agent_id, agent.platform_agent_key)
                for worker in dw_route.digital_workers or []
                if session_agents is not None
                and (agent := session_agents.get_agent(worker.agent_id)) is not None
            ),
            direct=dw_route.is_direct_routing,
        )

        # 跨员工历史的带外投递载荷：本轮 run 先整份覆盖为空载荷（无交接）。直连交接
        # 判定命中时由 ``_build_direct_instruction`` 在同一处整份覆盖为上一轮终稿正文。
        #
        # 必须**每个 run 都写**（含编排模式与无交接的直连轮）：键省略时远端会保留上一
        # 轮的值（session_state 是递归合并），同一会话里本不相关的员工就会读到别的轮次
        # 的上游正文。
        child_session_state[UPSTREAM_CONTEXT_SESSION_KEY] = build_upstream_context()

        if dw_route.is_direct_routing and dw_route.agent_id:
            agent_info = session_agents.get_agent(dw_route.agent_id)
            if agent_info is not None:
                # 会话 post-run run：输入由系统物化（会话终稿 + 上游指令，见 design D5），
                # 不参与跨员工交接判定、也不发布交接通知——它是"会话后置处理"，
                # 不是员工之间的交接。若走常规注入，会把上一轮直连员工的终稿再拼一遍，
                # 覆盖掉本轮已物化好的输入。
                post_run_runtime = current_post_run_runtime()
                if post_run_runtime is not None:
                    instruction = post_run_runtime.instruction
                else:
                    # 当直连数字员工发生变化时，将上一个数字员工的最终输出直接作为当前数字员工
                    # 的历史上下文，不经过摘要 Agent 总结（判定与取证同在
                    # ``_build_direct_instruction`` 里，保证"投递了"与"记了交接"永远同源）。
                    instruction, handoff_producer = self._build_direct_instruction(
                        step_input,
                        consumer_agent=dw_route.agent_id,
                        user_text=user_text,
                        # 消费方声明了输入契约时不拼接文本：历史改走 ``upstream_context``
                        # 带外投递，input 保持合法（见 digital_worker.context_injection）。
                        consumer_input_schema=resolve_consumer_input_schema(agent_info),
                        child_session_state=child_session_state,
                    )
                    if handoff_producer is not None:
                        # 只在实际交付上一轮终稿时通知扩展，不影响正文与带外交付。
                        await notify_context_handoff(
                            child_session_state,
                            producer_agent=handoff_producer,
                            consumer_agent=dw_route.agent_id,
                            run_id=run_id,
                        )
                set_direct_route_state(
                    child_session_state,
                    agent_info=agent_info,
                    instruction=instruction,
                )
                # 计划展示内容使用用户原始输入，而非富化后的提示词；post-run run 只用
                # 上游指令（为空时回退固定文案），避免把整段会话终稿塞进计划视图。
                child_session_state[LOOP_DIRECT_PLAN_DISPLAY_KEY] = (
                    post_run_runtime.plan_display
                    if post_run_runtime is not None
                    else user_text
                )

        from utils.workflow_checkpoint import (
            checkpoint_restore_runtime,
            overlay_checkpoint_state,
        )

        restore_runtime = checkpoint_restore_runtime.get()
        model_key = extra_data.get("model", "")
        resolved_model = resolve_model(model_key)
        if restore_runtime is not None:
            branch_model = resolved_model or get_active_config().models.llm_model
            checkpoint_restore_runtime.set(
                replace(restore_runtime, resolved_model=deepcopy(branch_model))
            )
        elif resolved_model is not None and self._loop_orchestration_agent is not None:
            self._loop_orchestration_agent.model = deepcopy(resolved_model)

        run_context.session_state = run_context.session_state or {}
        run_context.session_state.update(child_session_state)
        if restore_runtime is not None:
            # 清洗最终活状态：只清 child 再 update 删不掉 live 独有的旧载体。
            overlay_checkpoint_state(
                run_context.session_state,
                restore_runtime.semantic_state,
                restore_runtime.descriptor.target_workflow_run_id,
            )
        # 将 run_id 持久化到 session_data，供后续步骤使用
        session_data = getattr(step_input.workflow_session, "session_data", None) or {}
        session_data["_workflow_run_id"] = run_id
        step_input.workflow_session.session_data = session_data
        return StepOutput(content=task_context)

    def _build_loopagent_session_state(
        self,
        *,
        step_input: StepInput,
        task_context: TaskContext,
        session_agents: SessionAgents,
        run_id: str = "",
    ) -> dict[str, Any]:
        """构造传给 loop agent 与子 Agent 的统一运行态。"""
        workflow_session = step_input.workflow_session
        session_data = getattr(workflow_session, "session_data", None) or {}
        # 与 ``_prepare_loop_agent_input`` 同一口径：本轮拉取失败时平台字段不可用
        # （本 run 写入的 sandbox_id / group_sandbox_id 仍保留，沙箱工具依赖它）。
        extra_data = resolve_run_session_extra_data(step_input)

        # 提取可见性判断所需的项目名和用户邮箱，注入 session_state，
        # 避免 task_update_plan_tool 的 agent 自动选择逻辑缺少项目信息
        visibility_user_id = self._get_visibility_user_id(step_input, task_context)
        session_state: dict[str, Any] = {
            "trace_id": run_id or task_context.trace_id,
            # 会话级稳定请求标识（= task_context.trace_id，缓存于 session_data["task_context"]，
            # 多轮会话内保持不变）。供 TaskToolkit._reset_plan_if_new_request 判断"新请求"，
            # 使第二轮不会因 run_id 变化而误重置第一轮遗留的执行计划与步骤结果。
            "request_trace_id": task_context.trace_id,
            "_session_agents": session_agents.to_internal_state(),
            "_project": extract_project_name(visibility_user_id) or "",
            "_user_email": extract_user_identifier(visibility_user_id) or "",
        }
        if session_data.get("_sandbox_disabled_reason"):
            session_state["_sandbox_disabled_reason"] = session_data[
                "_sandbox_disabled_reason"
            ]

        if "_task_skill" in session_data:
            session_state["_task_skill"] = session_data["_task_skill"]
            session_state["_task_skill_dir"] = step_input.get_step_output(STEP_DOWNLOAD_SKILLS).content

        session_extra_data = {
            key: extra_data[key]
            for key in ('skills', 'bm_docsets', 'attachments', 'test_agent', 'model', 'user_input', 'access_token', 'sandbox_id', 'group_sandbox_id')
            if key in extra_data and (key == "model" or key == "knowledge" or extra_data[key])
        }
        session_state["_session_extra_data"] = session_extra_data

        # 后置员工的准备结果：写进会话态（本 run 的内存增量随 run 落库，post-run run 与
        # HITL 续跑都从 DB 读回）。放进会话态而不是只留在本轮对象上，是因为运行结束处的
        # hook 与 post-run run 的准备步骤都可能在"注册表已缺条"的时刻运行（见 post_run/prepared.py）。
        store_prepared_worker(session_state, session_agents.post_run_worker)

        return session_state

    def _sync_task_activity(
        self,
        session_id: str | None,
        tracker: TaskActivityTracker,
        *,
        override_status: Literal["running", "review", "completed", "cancelled", "error"] | None = None,
        reason: str = "",
    ) -> None:
        """兼容旧调用入口，委托公共工具同步任务状态。"""
        sync_task_activity(
            session_id, tracker, override_status=override_status, reason=reason
        )

    @staticmethod
    def _build_remote_hitl_review(event: RemoteAgentHITLRequestEvent) -> TaskHITLInfo:
        """根据远程 HITL 请求事件构造任务人工介入详情。"""
        return build_remote_hitl_review(event)

    @staticmethod
    def _build_step_executor_paused_hitl_review(
        event: StepExecutorPausedEvent,
    ) -> TaskHITLInfo | None:
        """根据 StepExecutorPausedEvent 构造任务人工介入详情。

        task_activity.review 的表单 schema 需要展示当前暂停点的所有未应答
        HITL 请求（含输入、确认、输出审核）。
        """
        aggregated = extract_all_unanswered_hitl_payload(event)
        if (
            not aggregated.user_input_schema
            and not aggregated.user_feedback_schema
            and not aggregated.confirmation_requests
            and not aggregated.output_review_requests
        ):
            return None
        return TaskHITLInfo(
            user_input_schema=aggregated.user_input_schema,
            user_feedback_schema=aggregated.user_feedback_schema,
            confirmation_requests=aggregated.confirmation_requests,
            output_review_requests=aggregated.output_review_requests,
        )

    def _pop_loop_activity_tracker(self, session_id: str | None) -> TaskActivityTracker | None:
        """取出 loop 代理在暂停前维护的任务活动快照。"""
        if self._digital_worker_proxy_agent is None:
            return None
        return self._digital_worker_proxy_agent.pop_activity_tracker(session_id)

    def _remember_loop_main_agent_hitl_tracker(
        self,
        session_id: str | None,
        tracker: TaskActivityTracker,
    ) -> None:
        """缓存主 Agent HITL 暂停时的活动快照，供 continue 后恢复同步。"""
        if not session_id:
            return
        self._loop_main_agent_hitl_trackers_by_session[session_id] = tracker

    def _pop_loop_main_agent_hitl_tracker(self, session_id: str | None) -> TaskActivityTracker | None:
        """取出主 Agent HITL 暂停时缓存的活动快照。"""
        if not session_id:
            return None
        return self._loop_main_agent_hitl_trackers_by_session.pop(session_id, None)

    async def _return_final_output(self, step_input: StepInput) -> StepOutput:
        """将 loop_execute 的业务结果作为 workflow 最终输出。

        OrchestrationWorkflow 末尾新增了 ``calculate_token_cost`` 步骤，该步骤
        会返回 ``TokenCostSummary``，导致 workflow 最终输出被费用摘要覆盖。
        本步骤放在 cost 步骤之后，唯一作用就是把业务结果重新输出为最终输出。

        Args:
            step_input: agno 框架传入的步骤输入。

        Returns:
            StepOutput: 包含业务结果内容的步骤输出。
        """
        final_content = self._resolve_final_content(step_input)

        return StepOutput(content=final_content)

    async def _check_mailbox_wakeup(self, step_input: StepInput) -> StepOutput:
        """最后一步之前的只读探测：本会话此刻是否有"可唤醒"邮件（**纯观测**）。

        判定与入站触发共用 ``agent_mailbox.wakeup.probe_wakeup``（同一口径：``message`` 信封 +
        ``trigger_new_run`` + 当前可被认领 + 会话已存在），**只读**——不消费邮件、不启动 run。
        结论写进 ``StepOutput``（随 ``step_results`` 落库，可在运行数据里看到）。

        注意它不是唤醒的判据：本步骤的探测时刻比 run 真正结束早得多（其后还有 cleanup 与
        整轮内联 post-run run），拿它当判据就会漏掉"探测之后、占用释放之前"到达的邮件。
        真正的判据是收尾链上的**现场探测**（见 ``_amaybe_wakeup_in_run_tail`` 与
        ``_amaybe_wakeup_after_release``）。

        本轮自身即 post-run run 时直接返回未命中：post-run 嵌套 run 与外层 run 同会话，
        外层收尾的现场探测已覆盖同一时刻，重复探测只会多一次无用的只读查询。

        Args:
            step_input: agno 框架传入的步骤输入。

        Returns:
            StepOutput: ``content`` 形如 ``{"trigger": bool, "reason": str,
            "message_id": str | None}``。
        """
        session_id = mailbox_session_id(
            getattr(step_input.workflow_session, "session_id", None)
        )
        if is_post_run_run():
            return StepOutput(
                content={"trigger": False, "reason": "post_run_run", "message_id": None}
            )
        decision = await probe_wakeup(session_id)
        return StepOutput(
            content={
                "trigger": decision.triggered,
                "reason": decision.reason,
                "message_id": decision.message_id,
            }
        )

    async def _amaybe_wakeup_in_run_tail(
        self,
        *,
        session_id: str | None,
        run_output: WorkflowRunOutput | None,
    ) -> None:
        """收尾第一段（占用释放**之前**）：现场探测并强制占位起新一轮。

        两个守卫：

        - **终态必须是 ``completed``**：``paused``（等待人工介入）/ ``cancelled`` /
          ``error`` 的语义都是"不要再往前推"，不在此启动新一轮；
        - **本轮自身不是 post-run run**（``is_post_run_run``）：post-run 嵌套 run 与外层
          run 同会话，外层收尾会覆盖同一时刻；且本段用的是强制占位
          （``only_if_idle=False``），它**无法**识别"外层 run 还占着会话"，在此启动会与
          外层 run 的剩余写会话动作并发（post-run 注释里反复警告的"整行覆盖"形态）。

        判定是**现场探测**（``agent_mailbox.wakeup`` 内部 ``probe_triggerable``），不读任何
        早先算出的结论——这正是"检查步骤只作观测、不作判据"的原因（见 ``_check_mailbox_wakeup``）。

        为什么启动放在收尾链而不是检查步骤里（本设计的关键顺序约束）：检查步骤运行时本 run
        仍占用会话，此刻启动新 run 会与本体并发写同一 ``WorkflowSession``——本体还有算费、
        扩展收尾、结果回填与终态整行保存，后写的一方会覆盖对方。收尾链上有两条已核实的安全
        依据：会话的终态保存发生在**事件处理内部**（早于本覆写层的收尾代码），且 background
        producer 在流结束后**不再**保存会话（仅异常分支才用过期副本覆盖）。本段用
        ``only_if_idle=False`` 直接占位，保证"本 run 注销 → 新 run 存活"之间没有空档。

        本段只覆盖"调用本段之前到达"的邮件；其后到达（含 post-run run 期间到达）的由第二段
        ``_amaybe_wakeup_after_release`` 与入站触发接力，两者缺一即留下缝。

        本方法 MUST NOT 外抛：外层 producer 的异常分支会用过期会话副本整行覆盖已落库数据。
        """
        try:
            if run_output is None or not session_id:
                return
            if getattr(run_output, "status", None) != RunStatus.completed:
                return
            if is_post_run_run():
                return
            decision = await trigger_before_session_release(self, session_id)
            if decision.triggered:
                log_info(
                    f"mailbox 空闲会话唤醒：run 尾部现场探测命中并已启动新一轮 "
                    f"session_id={session_id} run_id={decision.run_id} "
                    f"message_id={decision.message_id}"
                )
            else:
                log_debug(
                    f"mailbox 空闲会话唤醒：run 尾部未启动 session_id={session_id} "
                    f"reason={decision.reason}"
                )
        except Exception as exc:  # noqa: BLE001 - 收尾启动绝不能让本轮 run 收尾失败
            log_warning(
                f"mailbox 空闲会话唤醒：run 尾部启动失败（已跳过）"
                f"session_id={session_id} error={exc}"
            )

    async def _amaybe_wakeup_after_release(
        self,
        *,
        session_id: str | None,
        run_output: Any,
    ) -> None:
        """收尾第二段（占用**已释放**之后）:空闲原子占位起新一轮，与第一段接力。

        唯一守卫是**终态必须 ``completed``**（理由同第一段）。本段刻意**不做** post-run 判断、
        也不用任何"步骤结论"：

        - post-run 嵌套 run 退出时会话仍被外层 run 占着，本段的
          ``only_if_idle=True`` 原子占位自然失败（``session_active``）；而被续跑的 post-run
          run（外层 run 早已结束、没人再持占用）则需要本段把判定补上。用占位语义而不是
          "是不是 post-run"来判，两种情况都对；
        - 判定是现场探测，因此"探测之后到达"的邮件由"此时已空闲"的入站触发接住——这正是
          本段存在的意义（见 ``agent_mailbox.wakeup`` 模块 docstring 的两段式说明）。

        本段的调用点统一在 :meth:`_aunregister_and_maybe_wakeup`（先释放再调用，顺序不可换）。

        有界且不外抛：超时/异常只告警——邮件留在 mailbox，由该会话的后续路径消费；收尾路径
        绝不能因为唤醒判定被拖住或打断。
        """
        try:
            if run_output is None or not session_id:
                return
            if getattr(run_output, "status", None) != RunStatus.completed:
                return
            decision = await asyncio.wait_for(
                trigger_after_session_release(self, session_id),
                timeout=_WAKEUP_AFTER_RELEASE_TIMEOUT_SECONDS,
            )
            if decision.triggered:
                log_info(
                    f"mailbox 空闲会话唤醒：占用释放后现场探测命中并已启动新一轮 "
                    f"session_id={session_id} run_id={decision.run_id} "
                    f"message_id={decision.message_id}"
                )
            else:
                log_debug(
                    f"mailbox 空闲会话唤醒：占用释放后未启动 session_id={session_id} "
                    f"reason={decision.reason}"
                )
        except asyncio.TimeoutError:
            log_warning(
                f"mailbox 空闲会话唤醒：占用释放后的判定超时（已放弃，邮件留在收件箱）"
                f"session_id={session_id}"
            )
        except Exception as exc:  # noqa: BLE001 - 收尾路径绝不能被唤醒判定打断
            log_warning(
                f"mailbox 空闲会话唤醒：占用释放后启动失败（已跳过）"
                f"session_id={session_id} error={exc}"
            )

    @staticmethod
    def _build_main_agent_hitl_review(
        event: StepExecutorPausedEvent,
        workflow_session_id: str | None,
    ) -> TaskHITLInfo | None:
        """根据主Agent的 StepExecutorPausedEvent 构造 TaskHITLInfo。

        从事件的 executor_requirements 中提取 RunRequirement 并转换为
        StepRequirement，填充 requires_executor_input 和 executor_session_id。

        Args:
            event: 主Agent触发的 StepExecutorPaused 事件。
            workflow_session_id: 当前工作流会话ID，用于构造loop agent会话ID。

        Returns:
            TaskHITLInfo 或 None（当 executor_requirements 为空时）。
        """
        step_requirement = build_step_requirement_from_event(event)
        if step_requirement is None:
            return None

        loop_session_id = f"{workflow_session_id}:loop" if workflow_session_id else None
        step_requirement.executor_session_id = loop_session_id

        aggregated = extract_all_unanswered_hitl_payload(event)

        step_requirement_data = step_requirement.to_dict()
        # 后端需要当前的run_id以请求workflow continue接口，将run_id添加到step_requirement字典中
        step_requirement_data["run_id"] = event.run_id

        return TaskHITLInfo(
            step_requirements=[step_requirement_data],
            user_input_schema=aggregated.user_input_schema,
            user_feedback_schema=aggregated.user_feedback_schema,
            confirmation_requests=aggregated.confirmation_requests,
            output_review_requests=aggregated.output_review_requests,
        )

    @staticmethod
    def _extract_latest_executor_requirement_schemas(
        event: StepExecutorPausedEvent,
    ) -> tuple[list[dict] | None, list[dict] | None]:
        """从暂停事件中聚合所有未应答 executor_requirement 的 HITL 表单 schema。

        多个并行 HITL 工具调用可能同时挂起，需要把所有仍处于未应答状态的
        requirement 都纳入返回，每个 schema 条目带上对应 ToolExecution 的
        ``tool_call_id`` 作为 ``id``，前端据此区分字段所属请求。
        """
        executor_requirements = getattr(event, "executor_requirements", None) or []
        if not executor_requirements:
            return None, None

        normalized_requirements: list[Any] = []
        dict_only_payload: list[dict] = []
        for requirement in executor_requirements:
            if isinstance(requirement, dict):
                try:
                    normalized_requirements.append(
                        RunRequirement.from_dict(requirement)
                    )
                except Exception:
                    dict_only_payload.append(requirement)
            else:
                normalized_requirements.append(requirement)

        if normalized_requirements:
            schemas = extract_hitl_schemas(normalized_requirements)
            if schemas[0] or schemas[1]:
                return schemas

        if dict_only_payload:
            return OrchestrationWorkflow._extract_schema_from_requirement_dict(
                dict_only_payload[-1]
            )

        return None, None

    @staticmethod
    def _extract_schema_from_requirement_dict(
        requirement: dict[str, Any],
    ) -> tuple[list[dict] | None, list[dict] | None]:
        """从 dict 形态的 RunRequirement 中提取 HITL 表单 schema。"""
        tool_execution = requirement.get("tool_execution") or {}
        user_input_schema = (
            requirement.get("user_input_schema")
            or tool_execution.get("user_input_schema")
            or None
        )
        user_feedback_schema = (
            requirement.get("user_feedback_schema")
            or tool_execution.get("user_feedback_schema")
            or None
        )
        return user_input_schema, user_feedback_schema

    # =========== 生成会话标题相关的函数 ===========
    @classmethod
    def _should_generate_temporary_title(cls, step_input: StepInput) -> bool:
        """判断当前 run 是否应生成临时标题。"""
        # 会话 post-run run 不生成任何标题（spec"不产生重复标题"）：它到来时会话通常已有
        # completed run，但外层 run 异常失败时会被落库为 error，_has_completed_runs 随之
        # 为假，若不显式拦截就会为 post-run run 生成临时标题。
        if is_post_run_run():
            return False
        workflow_session = step_input.workflow_session
        if workflow_session is None or not getattr(workflow_session, "session_id", None):
            return False

        session_data = getattr(workflow_session, "session_data", None) or {}
        if session_data.get(SESSION_TITLE_ROUND1_STARTED_KEY):
            return False
        return not cls._has_completed_runs(workflow_session)

    @classmethod
    def _should_generate_final_title(cls, step_input: StepInput) -> bool:
        """判断当前 run 是否应生成正式标题。"""
        if is_post_run_run():
            return False
        workflow_session = step_input.workflow_session
        if workflow_session is None or not getattr(workflow_session, "session_id", None):
            return False

        session_data = getattr(workflow_session, "session_data", None) or {}
        if not session_data.get(SESSION_TITLE_ROUND1_STARTED_KEY):
            return False
        if session_data.get(SESSION_TITLE_ROUND1_FINALIZED_KEY):
            return False
        return not cls._has_completed_runs(workflow_session)

    @staticmethod
    def _has_completed_runs(workflow_session: Any) -> bool:
        """判断当前会话是否已有已完成 run（会话 post-run run 不计入）。

        post-run run 同样以 completed 落库且排在会话 runs 末尾，若计入，"外层
        首跑异常失败 + post-run 完成"的会话会被误判为已有完成轮，临时/正式标题
        都被跳过，会话永久无标题。与 ``_last_non_post_run_completed_run`` 使用
        同一持久化判据。
        """
        runs = getattr(workflow_session, "runs", None) or []
        return any(
            getattr(run, "status", None) == RunStatus.completed
            and not OrchestrationWorkflow._is_post_run_run_output(run)
            for run in runs
        )

    @classmethod
    def _extract_session_title_user_input(cls, workflow_input: Any) -> str:
        """提取适用于标题生成的用户输入文本。"""
        user_input = extract_user_input(workflow_input)
        if not user_input:
            return ""
        return user_input.strip()

    # ── 用户记忆辅助方法 ──

    def _get_user_memories(self, user_id: str | None) -> list[str]:
        """获取指定用户的历史错误分配记忆列表。

        从 Loop 主 Agent 的 memory_manager 中读取该用户存储的所有记忆，
        返回记忆内容字符串列表，用于注入 prompt 引导 LLM 规避已知错误分配模式。

        Args:
            user_id: 用户 ID。为 None 时返回空列表（匿名用户不查询记忆）。

        Returns:
            记忆内容字符串列表；无记忆或未配置 memory_manager 时返回空列表。
        """
        if user_id is None:
            return []

        memory_manager = getattr(self._loop_orchestration_agent, "memory_manager", None)
        if memory_manager is None:
            return []

        try:
            memories = memory_manager.get_user_memories(user_id=user_id)
            if not memories:
                return []
            return [m.memory for m in memories if m.memory]
        except Exception as e:
            log_warning(f"[user_memory] failed to read memories for user={user_id}: {e}")
            return []

    def deep_copy(self, *, update: dict[str, Any] | None = None) -> "OrchestrationWorkflow":
        copied_loop_agent = self._loop_orchestration_agent
        if copied_loop_agent is not None and hasattr(copied_loop_agent, "deep_copy"):
            copied_loop_agent = copied_loop_agent.deep_copy()

        copied_workflow = self.__class__(
            agent_store=self._agent_store,
            loop_orchestration_agent=copied_loop_agent,
            workflow_name=self.name,
        )
        copied_workflow.id = self.id
        copied_workflow.db = self.db
        # 固定 store_events=True 而非继承 self.store_events：store_events 决定 workflow
        # 事件是否落库。AgentOS 注册时会强制置 True（agno/os/app.py `_initialize_workflows`），
        # 但直接构造的 OrchestrationWorkflow 默认是 False（agno Workflow 构造参数缺省）。
        # 若副本继承了未初始化（或运行期被误改）的原对象 False 值，副本将以
        # store_events=False 运行：所有非内容事件（RunStarted / ToolCall / 终态等）在
        # _handle_event 的 `if self.store_events` 门槛处被丢弃，DB events 只剩一条合并
        # 后的 RunContent。事件落库是 OrchestrationWorkflow 的固定行为，故副本无条件
        # 置 True，从源头杜绝该隐患。调用方若确有覆盖需求，可经 update 参数显式传入。
        copied_workflow.store_events = True
        if update:
            for key, value in update.items():
                setattr(copied_workflow, key, value)
        return copied_workflow

    @staticmethod
    def _build_direct_instruction(
        step_input: StepInput,
        *,
        consumer_agent: str,
        user_text: str,
        consumer_input_schema: dict[str, Any] | None = None,
        child_session_state: dict[str, Any] | None = None,
    ) -> tuple[str, str | None]:
        """直连模式的投递判定：返回 (本轮 instruction, 被投递的上游数字员工 id 或 None)。

        门禁就是"项目代码确实把上一轮终稿投给了本轮员工"的充要条件：上一轮 run 已完成且为
        直连路由（``_get_previous_direct_agent_id``）、员工与本轮不同、且上一轮终稿非空
        （``_get_last_direct_worker_output``）。返回的上游员工 id 同时用作上下文交接通知的
        生产方——判定与取证同源，避免把同一口径写两遍（见 design D57）。

        **投递形式按消费方契约分叉**（见 ``digital_worker.context_injection``）：

        - 消费方 ``input_schema is None``（未声明契约）：历史拼接进 input（既有行为，逐字不变）；
        - 消费方声明了契约：input **原样**返回，历史改经 ``child_session_state`` 的
          ``upstream_context`` 带外交付，由数字员工自己决定是否使用。

        分叉只换投递通道，门禁不变——因此两种形式下返回的生产方 id 相同，调用方的
        上下文交接通知（``notify_context_handoff``）不受影响。

        Args:
            step_input: 当前步骤的输入，包含 workflow_session。
            consumer_agent: 本轮直连路由到的数字员工 id。
            user_text: 用户本轮原始输入（无投递时即作为 instruction）。
            consumer_input_schema: 消费方声明的输入契约；None 表示未声明（fail-open 口径见
                ``resolve_consumer_input_schema``）。
            child_session_state: 本轮 run 的会话状态字典；给定时在**本判定同一处**整份覆盖写入
                带外载荷。不给定时只做判定、不写任何状态（供纯判定调用方使用）。

        Returns:
            tuple[str, str | None]: instruction 与生产方员工 id；不满足投递条件时生产方为 None，
            instruction 即 ``user_text``。
        """
        previous_agent_id = OrchestrationWorkflow._get_previous_direct_agent_id(step_input)
        if previous_agent_id is None or previous_agent_id == consumer_agent:
            return user_text, None
        last_worker_output = OrchestrationWorkflow._get_last_direct_worker_output(step_input)
        if not last_worker_output:
            return user_text, None
        if consumer_input_schema is not None:
            # 契约员工：input 必须是合法载荷，历史只能带外交付。整份覆盖写（含 content 键），
            # 保证远端不残留上一轮内容。
            if child_session_state is not None:
                child_session_state[UPSTREAM_CONTEXT_SESSION_KEY] = build_upstream_context(
                    last_worker_output
                )
            return user_text, previous_agent_id
        # 注入格式与 follow-up 串跑、会话 post-run 共用同一份实现
        # （digital_worker.context_injection），避免三处格式漂移。
        return build_context_injection(last_worker_output, user_text), previous_agent_id

    @staticmethod
    def _persisted_route(run: Any) -> DigitalWorkerRoute | None:
        """解析 run 自身 ``resolve_digital_workers`` 步骤输出中持久化的路由。

        判据随 ``step_results`` 落库，与"跨轮直连判定读同一份 step 输出"同源，
        不依赖任何运行期状态。解析失败（脏数据 / 形状漂移）按"无路由"处理。

        Args:
            run: ``WorkflowRunOutput``（或其替身）。

        Returns:
            DigitalWorkerRoute | None: 持久化路由；不存在或不可解析时返回 None。
        """
        for sr in getattr(run, "step_results", None) or []:
            if getattr(sr, "step_name", None) != STEP_RESOLVE_DIGITAL_WORKERS:
                continue
            try:
                return DigitalWorkerRoute.model_validate(sr.content)
            except Exception:  # noqa: BLE001 - 脏数据按"非 post-run"处理
                return None
        return None

    @staticmethod
    def _is_post_run_run_output(run: Any) -> bool:
        """判断一条 run 是否由会话 post-run hook 驱动（design D2/D7 判据）。

        两个判据取"或"，缺一不可：

        ① **持久化路由标记**：``resolve_digital_workers`` 步骤输出的 ``from_post_run_hook``
           （随 ``step_results`` 落库）——post-run 的嵌套 run 自己保存的行带它；
        ② **``metadata["post_run"]``**：预置的 RUNNING 行带它，而由**收口**
           （``utils.run_row.finalize_run_row``）改写出的终态行**只有**这个标记——
           它不是嵌套 run 保存的行，因此没有 ``step_results``。

        缺 ② 的后果：当"收到完成态终态事件、但嵌套 run 自身的保存点未落库"时，收口会把
        该行写成 ``completed``，只认 ① 的读者（``_has_completed_runs`` 的标题门禁、
        ``_last_non_post_run_completed_run`` 的跨轮直连判定）就会把它当成"真实完成轮"。
        """
        route = OrchestrationWorkflow._persisted_route(run)
        if route is not None and route.from_post_run_hook:
            return True
        metadata = getattr(run, "metadata", None)
        return isinstance(metadata, Mapping) and bool(metadata.get(POST_RUN_MARKER_KEY))

    @staticmethod
    def _build_continue_post_run_runtime(run_response: Any) -> PostRunRuntime | None:
        """为"续跑 post-run run"构造运行期上下文（HITL 暂停后续跑时恢复守卫用）。

        post-run 的守卫（任务状态上报、标题生成、防递归）依赖 task-local 的
        ``post_run_runtime`` 上下文，而它随原请求的调用栈消亡——HITL 暂停的
        post-run run 被用户 ``/continue`` 时上下文已不存在，守卫会整体失效（把
        post-run 的 running/error 上报成会话任务状态、为其生成标题）。本函数从
        持久化路由标记重建一份上下文，供续跑路径在驱动事件流期间进入。

        ``instruction`` / ``plan_display`` 留空是安全的：agno 续跑从暂停步骤恢复
        执行（暂停点之前的 ``_prepare_loop_agent_input`` / ``_resolve_digital_workers``
        不会重跑），这两个字段在续跑期间没有消费方。

        Args:
            run_response: 被续跑的 ``WorkflowRunOutput``（或其替身）。

        Returns:
            PostRunRuntime | None: 被续跑 run 是 post-run run 时返回重建的上下文，
            否则返回 None。
        """
        route = OrchestrationWorkflow._persisted_route(run_response)
        if route is None or not route.from_post_run_hook:
            return None
        return PostRunRuntime(
            agent_id=route.agent_id or "",
            session_id=getattr(run_response, "session_id", "") or "",
            source="continue",
        )

    @staticmethod
    def _last_non_post_run_completed_run(workflow_session: Any) -> Any | None:
        """取最近的"非 post-run"已完成 run（从后向前跳过 post-run run）。

        post-run run 也是 completed run，且会排在会话 runs 列表末尾。若不跳过，下一轮
        用户消息会把后置员工当成"上一轮直连员工"、把它的终稿当"上一轮终稿"注入
        ``[历史上下文]``——正是"post-run 不影响会话已指定数字员工"所禁止的。

        Args:
            workflow_session: 当前 workflow session。

        Returns:
            最近的、非 post-run 的已完成 run；不存在时返回 None。
        """
        if workflow_session is None:
            return None
        runs = getattr(workflow_session, "runs", None) or []
        for run in reversed(runs):
            if getattr(run, "status", None) != RunStatus.completed:
                continue
            if OrchestrationWorkflow._is_post_run_run_output(run):
                continue
            return run
        return None

    @staticmethod
    def _get_previous_direct_agent_id(
        step_input: StepInput,
    ) -> str | None:
        """从上一轮已完成 run 中提取直连数字员工的 agent_id。

        仅在上一轮为直连路由时返回其 agent_id；无历史、上轮非直连或
        解析失败时返回 None。会话 post-run 驱动的 run 不计入"上一轮"
        （见 ``_last_non_post_run_completed_run``）。

        Args:
            step_input: 当前步骤的输入，包含 workflow_session。

        Returns:
            上一轮直连数字员工的 agent_id，不可用时返回 None。
        """
        workflow_session = step_input.workflow_session
        if workflow_session is None:
            return None

        last_run = OrchestrationWorkflow._last_non_post_run_completed_run(workflow_session)
        if last_run is None:
            return None
        step_results = getattr(last_run, "step_results", None) or []

        # step_results 是 StepOutput 对象列表，按 step_name 查找
        resolve_output = None
        for sr in step_results:
            if hasattr(sr, "step_name") and sr.step_name == STEP_RESOLVE_DIGITAL_WORKERS:
                resolve_output = sr.content
                break

        if resolve_output is None:
            return None

        try:
            dw_route = DigitalWorkerRoute.model_validate(resolve_output)
        except Exception:
            log_warning(
                "[previous_direct_agent_id] failed to parse DigitalWorkerRoute "
                "from previous run step_results"
            )
            return None

        if dw_route.is_direct_routing and dw_route.agent_id:
            return dw_route.agent_id
        return None

    @staticmethod
    def _get_last_direct_worker_output(
        step_input: StepInput,
    ) -> str | None:
        """从上一次已完成 run 中提取直连数字员工的最终输出文本。

        仅在上一轮为已完成且其 loop_execute 步骤有非空文本内容时返回；
        无历史、上轮非直连或解析失败时返回 None。会话 post-run 驱动的 run
        不计入"上一轮"（与 ``_get_previous_direct_agent_id`` 同源同判据）。

        Args:
            step_input: 当前步骤的输入，包含 workflow_session。

        Returns:
            上一个数字员工的输出文本，不可用时返回 None。
        """
        workflow_session = step_input.workflow_session
        if workflow_session is None:
            return None

        last_run = OrchestrationWorkflow._last_non_post_run_completed_run(workflow_session)
        if last_run is None:
            return None
        step_results = getattr(last_run, "step_results", None) or []

        # 从 step_results 中查找 loop_execute 步骤的输出
        loop_output = None
        for sr in step_results:
            if hasattr(sr, "step_name") and sr.step_name == STEP_LOOP_EXECUTE:
                loop_output = sr.content
                break

        if loop_output is None:
            return None

        if isinstance(loop_output, str) and loop_output.strip():
            return loop_output.strip()
        return None

    @staticmethod
    def _get_task_context(step_input: StepInput) -> TaskContext:
        """规范化 workflow 输入为 TaskContext（实现见 ``workflow_helper.get_task_context``）。

        保留为类方法是为了维持测试对 ``workflow._get_task_context`` 的实例级替换接缝。
        """
        return get_task_context(step_input)

    @classmethod
    def _get_effective_task_context(cls, step_input: StepInput) -> TaskContext:
        """获取当前轮次对后续执行生效的任务上下文。"""
        return cls._get_task_context(step_input)

    @staticmethod
    def _get_visibility_user_id(
        step_input: StepInput,
        task_context: TaskContext,
    ) -> str | None:
        """优先使用上游透传的真实用户 ID 做智能体可见性判断。

        实现见 ``workflow_helper.get_visibility_user_id``；保留为类方法是为了
        维持测试的实例级替换接缝。
        """
        return get_visibility_user_id(step_input, task_context)

    @classmethod
    def _get_digital_worker_route(cls, step_input: StepInput) -> DigitalWorkerRoute:
        """读取数字员工路由步骤输出；当步骤未执行时返回默认值。"""
        try:
            return read_step_model(
                step_input,
                STEP_RESOLVE_DIGITAL_WORKERS,
                DigitalWorkerRoute,
            )
        except Exception:
            return DigitalWorkerRoute()

    @classmethod
    def _get_direct_worker_info(
        cls, step_input: StepInput
    ) -> dict | None:
        """提取直连数字员工的名称与功能描述，供会话标题生成参考。

        仅在当前轮次为直连数字员工路由（``is_direct_routing`` 为真且存在
        数字员工）时返回信息字典；非直连或解析失败时返回 None。

        Args:
            step_input: agno 框架传入的步骤输入。

        Returns:
            ``{"name": ..., "description": ...}``；非直连场景返回 None。
        """
        dw_route = cls._get_digital_worker_route(step_input)
        if not dw_route.is_direct_routing or not dw_route.digital_workers:
            return None
        worker = dw_route.digital_workers[0]
        # 名称优先用展示名（display_name，对用户更友好），缺失时回落到 name。
        name = (worker.display_name or worker.name or "").strip()
        description = (worker.description or "").strip()
        if not name and not description:
            return None
        return {"name": name, "description": description}

    @classmethod
    def _get_session_agents(cls, step_input: StepInput) -> SessionAgents:
        """读取本次会话可用智能体信息；当步骤未执行时返回空值。"""
        try:
            return read_step_model(
                step_input,
                STEP_PREPARE_SESSION_AGENTS,
                SessionAgents,
            )
        except Exception:
            return SessionAgents()
