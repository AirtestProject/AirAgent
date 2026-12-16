# coding=utf-8
"""会话 post-run hook：run 终态处的触发判定与"同一会话新一轮 run"的内联驱动。

需求（openspec change ``session-post-run-hook``）：一轮会话运行完成后，自动运行会话
数据指定的后置数字员工，并把本轮会话终稿注入其输入；编排模式与直连模式语义统一，
post-run run MUST NOT 影响会话已指定的数字员工、MUST NOT 递归触发。

本模块只负责**判定与编排**（终态分类、触发判定、可用性降级、输入物化、取消级联、
内联驱动新一轮 run、异常遏制）；"事件怎么写进缓冲/事件列表/数据库"由宿主
（``OrchestrationWorkflow``）经 ``PostRunHost`` 注入，避免 hook 直接依赖本项目的内部
结构与 agno 的事件处理细节。

两条挂载点（首次运行 / HITL 续跑）共用本实现，调用方式一致::

    hook = workflow 侧构造的 PostRunHook(...)
    async for event in hook.aiter_events():
        yield event
    if hook.triggered:   # 异常失败分支：已由 hook 接管收尾，MUST NOT 再上抛
        ...
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any, AsyncIterator, Awaitable, Callable, Mapping, Optional
from uuid import uuid4

from agno.exceptions import RunCancelledException
from agno.run.agent import RunContentEvent
from agno.run.base import RunStatus
from agno.utils.log import log_error, log_info, log_warning

from digital_worker.availability import (
    WorkerAvailability,
    check_worker_availability,
    normalize_worker_agent,
)
from digital_worker.context_injection import build_context_injection
from post_run.config import PostRunConfig, PostRunTrigger, parse_post_run_config
from post_run.prepared import (
    PreparedPostRunWorker,
    match_prepared_worker,
)
from post_run.runtime import (
    POST_RUN_PLAN_DISPLAY_FALLBACK,
    PostRunRuntime,
    is_post_run_run,
    post_run_runtime,
)
from schema.agent_info import AgentInfo
from schema.workflow_events import PostRunNotificationEvent
from utils.cancel_registry import get_cancel_registry
from workflow.agent_filter import extract_project_name, extract_user_identifier
from workflow.session_data_step import parse_session_data_step_result

# 线索事件文案前缀：前端据此识别"本轮 run 之后还会续推一轮 post-run run"，
# 并从文案中的 ``run_id=`` 取得 post-run run_id 以续订其事件（design D12）。
POST_RUN_CLUE_PREFIX = "[会话后置处理]"
# 降级/失败提示的统一前缀（与 follow-up 降级提示同风格，spec 要求含"[提示]"）。
POST_RUN_NOTICE_PREFIX = "[提示]"

# 业务失败终稿的既有文案前缀（与 ``OrchestrationWorkflow._is_execution_failed``
# 同口径：这里是对该口径的单一实现，该方法委托本函数）。
_FAILED_TEXT_PREFIXES = ("任务执行失败", "执行失败")


class PostRunOutcome(StrEnum):
    """本轮 run 的终态分类（触发判定的输入）。"""

    # completed 且业务成功
    COMPLETED_SUCCESS = "completed_success"
    # completed 但业务失败（提前 stop=True 的 AggregationResult.status=FAILED、
    # 终稿为空、终稿以失败文案开头）
    COMPLETED_FAILED = "completed_failed"
    # 异常失败（WorkflowRunOutput.status=error）
    ERROR = "error"
    # 被取消（永不触发）
    CANCELLED = "cancelled"
    # HITL 暂停（永不触发，续跑结束时再判定）
    PAUSED = "paused"


# ── 终态与业务失败口径 ──


def is_failed_final_text(text: str) -> bool:
    """判断终稿文本是否表示业务失败（空值 / 失败文案前缀）。

    这是"业务失败"的单一实现口径：``OrchestrationWorkflow._is_execution_failed``
    （标题生成准入）与本模块（post-run 触发判定）都委托它，避免两处规则漂移。

    Args:
        text: 终稿文本（调用方已完成类型归一）。

    Returns:
        bool: 空终稿或以"任务执行失败"/"执行失败"开头时为 True。
    """
    stripped = text.strip() if isinstance(text, str) else ""
    if not stripped:
        return True
    return stripped.startswith(_FAILED_TEXT_PREFIXES)


def final_output_text(run_output: Any) -> str:
    """取本轮 run 的最终输出文本（会话终稿）。

    编排模式即主 Agent 终答，直连模式即直连员工（含其后置串跑）的终态输出，业务失败轮
    即其失败输出文本。结构化终稿（如 ``AggregationResult`` 字典）序列化为可读文本，
    不经 LLM 改写。

    Args:
        run_output: 本轮 ``WorkflowRunOutput``（或其替身）。

    Returns:
        str: 终稿文本；无输出时返回空字符串。
    """
    content = getattr(run_output, "content", None)
    if content is None:
        return ""
    if isinstance(content, str):
        return content.strip()
    if isinstance(content, dict):
        try:
            return json.dumps(content, ensure_ascii=False)
        except (TypeError, ValueError):  # 非 JSON 可序列化的脏值：退化为 str
            return str(content)
    return str(content)


def _is_failed_aggregation(run_output: Any) -> bool:
    """终稿是否为"提前 stop=True 产出的失败聚合结果"（``AggregationResult.status=FAILED``）。"""
    content = getattr(run_output, "content", None)
    if not isinstance(content, dict):
        return False
    return str(content.get("status", "")).strip().upper() == "FAILED"


def classify_run_outcome(run_output: Any) -> PostRunOutcome:
    """按本轮 run 的终态分类（design D4 的判定口径）。

    终态取 ``WorkflowRunOutput.status``：框架在 HITL 暂停时置 ``paused``、取消时置
    ``cancelled``、异常时置 ``error``、正常收尾置 ``completed``。``completed`` 之下
    再按业务结果细分成功 / 失败（空终稿、失败文案、失败聚合结果三种口径）。

    Args:
        run_output: 本轮 ``WorkflowRunOutput``（或其替身）。

    Returns:
        PostRunOutcome: 终态分类。
    """
    status = getattr(run_output, "status", None)
    if status == RunStatus.paused:
        return PostRunOutcome.PAUSED
    if status == RunStatus.cancelled:
        return PostRunOutcome.CANCELLED
    if status == RunStatus.error:
        return PostRunOutcome.ERROR
    # completed，或框架未回写状态（异常分支外的极端情况）：按业务结果判定
    if _is_failed_aggregation(run_output) or is_failed_final_text(
        final_output_text(run_output)
    ):
        return PostRunOutcome.COMPLETED_FAILED
    return PostRunOutcome.COMPLETED_SUCCESS


def should_trigger(when: frozenset[PostRunTrigger], outcome: PostRunOutcome) -> bool:
    """按配置的触发条件集合与终态判定是否启动 post-run run（design D4 矩阵）。

    ``when`` 的成员是"或"关系：任一命中即触发。``always`` 命中除取消/暂停外的全部终态；
    ``on_success`` 命中业务成功；``on_failed`` 命中两类失败（业务失败与异常失败）。
    ``cancelled`` 与 ``paused`` 永不触发（前者与 follow-up 取消语义一致：顶层已取消
    不得再传播出第二个远程 run；后者在续跑结束处再判定）。

    Args:
        when: 配置的触发条件集合（缺省/非法已在解析期回落 ``{always}``）。
        outcome: 本轮 run 的终态分类。

    Returns:
        bool: 应触发时为 True。
    """
    if outcome in (PostRunOutcome.CANCELLED, PostRunOutcome.PAUSED):
        return False
    if PostRunTrigger.ALWAYS in when:
        return True
    if outcome == PostRunOutcome.COMPLETED_SUCCESS:
        return PostRunTrigger.ON_SUCCESS in when
    if outcome in (PostRunOutcome.COMPLETED_FAILED, PostRunOutcome.ERROR):
        return PostRunTrigger.ON_FAILED in when
    return False


# ── 事件文案 ──


def build_clue_text(worker_id: str, post_run_run_id: str) -> str:
    """构造线索事件文案（含 post-run run_id 与后置员工标识，供前端续订）。"""
    return (
        f"{POST_RUN_CLUE_PREFIX} 已启动数字员工 {worker_id}，"
        f"run_id={post_run_run_id}"
    )


def build_unavailable_notice_text(worker_id: str, detail: str) -> str:
    """构造后置员工不可用时的用户可见提示文案（含"[提示]"与原因）。"""
    return (
        f"{POST_RUN_NOTICE_PREFIX} 会话后置数字员工 {worker_id} 不可用（{detail}），"
        "已跳过会话后置处理，当前会话结果不受影响。"
    )


def build_failure_notice_text(
    worker_id: str,
    post_run_run_id: str,
    error: Any,
) -> str:
    """构造 post-run run 自身失败时的用户可见提示文案（含"[提示]"与原因）。"""
    return (
        f"{POST_RUN_NOTICE_PREFIX} 会话后置处理（数字员工 {worker_id}，"
        f"run_id={post_run_run_id}）执行失败：{error}，"
        "已跳过，当前会话结果不受影响。"
    )


# post-run run 的**收尾线索**文案里结果摘要的长度上限：外层 run 的事件会整条落库，
# 摘要只为"在外层记录里能看出结论"，完整结果始终在 post-run run 自己的行里。
_RESULT_SUMMARY_LIMIT = 500

# 判定 post-run run 终态的框架事件名（workflow 级）；用于通知事件的 status 与"未收到终态"诊断。
_TERMINAL_EVENT_TYPES = frozenset(
    {"WorkflowCompleted", "WorkflowError", "WorkflowCancelled", "WorkflowPaused"}
)

# 非完成态终态事件名 → 通知事件的 status 取值；完成态另按**业务**结果判定（见 _completed_status）。
_NOTIFICATION_STATUS_BY_TERMINAL_EVENT = {
    "WorkflowError": "failed",
    "RunError": "failed",
    "WorkflowCancelled": "cancelled",
    "WorkflowPaused": "paused",
}

# 终态事件名 → 收口时使用的 run 状态：正常结束时嵌套 run 的保存点已写入真实终态，
# 收口因"仅当该行仍为 running/pending 才改写"而成为幂等无操作；这里的状态只在
# "收到终态事件但行没落库"时兜底使用（键与 ``_TERMINAL_EVENT_TYPES`` 对齐）。
_FINALIZE_STATUS_BY_TERMINAL_EVENT = {
    "WorkflowCompleted": RunStatus.completed,
    "WorkflowCancelled": RunStatus.cancelled,
    "WorkflowPaused": RunStatus.paused,
    "WorkflowError": RunStatus.error,
}

# 驱动被提前中断（未收到终态事件）时收口写入的原因：两种成因共用同一文案——
# 流正常耗尽但一个终态事件都没看到，或消费方停止消费导致生成器被 close。
_INTERRUPTED_REASON = "驱动被提前中断，未收到终态事件"


def _summarize_result(text: str, limit: int = _RESULT_SUMMARY_LIMIT) -> str:
    """把结果文本压成单行摘要（去换行、超长截断并标注省略）。"""
    collapsed = " ".join((text or "").split())
    if len(collapsed) <= limit:
        return collapsed
    return f"{collapsed[:limit]}…（已截断，完整结果见 run_id 对应的运行记录）"


def completed_event_status(event: Any) -> str:
    """``WorkflowCompleted`` 事件对应的**业务**状态（``completed`` / ``failed``）。

    框架的 ``completed`` 只说明"这轮 run 走完了"：提前 ``stop=True`` 的失败聚合结果、
    空终稿、以"任务执行失败/执行失败"开头的终稿都属于**业务失败**（与触发判定同一口径，
    见 ``classify_run_outcome``）。通知面向请求方，必须给业务口径——否则"后置员工不可用"
    这类失败会被报成 completed，请求方据此更新状态就会错。

    Args:
        event: 该轮 post-run run 的 ``WorkflowCompleted`` 事件。

    Returns:
        str: ``failed``（业务失败）或 ``completed``。
    """
    if _is_failed_aggregation(event) or is_failed_final_text(final_output_text(event)):
        return "failed"
    return "completed"


def build_completion_text(
    worker_id: str,
    post_run_run_id: str,
    *,
    status: str,
    result_text: str = "",
) -> str:
    """构造 post-run run 结束时的可读文案（作为通知事件的 ``message`` 字段）。

    为什么需要这条：启动线索只告诉前端"有一轮后置处理在跑"，而 post-run run 的事件不落进
    外层 run 的**落库事件列表**（只经外层 run 的事件流透传，见 ``PostRunHook._amirror_event``）。
    超过缓冲 TTL（终态后 60s）的重连只能从 DB 回放，届时若无结束通知，外层记录里就只剩
    "已启动"、看不出这次后置处理是否跑完、结论是什么。

    结构化字段由 ``PostRunNotificationEvent`` 承载，本函数只负责**可读文案**（供只做文本
    展示的消费方平滑迁移）。

    Args:
        worker_id: 后置员工标识（执行身份，即解析后的 agent_id）。
        post_run_run_id: post-run run 的 run_id。
        status: 业务状态（completed / failed / cancelled / paused / unknown）。
        result_text: 成功终态的终稿文本或失败原因（会被截断成摘要）。

    Returns:
        str: 可读文案。
    """
    summary = _summarize_result(result_text)
    if status == "completed":
        tail = f"已完成：{summary}" if summary else "已完成"
    elif status == "failed":
        tail = f"运行失败：{summary}" if summary else "运行失败"
    elif status == "cancelled":
        tail = "已取消"
    elif status == "paused":
        tail = "已暂停，等待人工介入"
    else:
        tail = "运行结束（未收到终态事件）"
    return f"{POST_RUN_CLUE_PREFIX} 数字员工 {worker_id} {tail}，run_id={post_run_run_id}"


def build_completion_event(
    *,
    agent_id: str,
    reference: str,
    post_run_run_id: str,
    parent_run_id: str | None,
    session_id: str | None,
    source: str,
    status: str,
    result_text: str = "",
) -> PostRunNotificationEvent:
    """构造 post-run run 结束时的专用通知事件（自定义事件，替代纯文本线索）。

    请求方按 ``post_run_id`` 重连/续订或读取该 run 的完整记录；``status`` / ``result_summary``
    供 UI 直接使用；``message`` 保留可读文案（与旧文本线索同构，便于平滑迁移）。

    Args:
        agent_id: 后置员工标识（解析后的 agent_id）。
        reference: 上游下发的原始引用（``post_hook.digital_worker``）。
        post_run_run_id: post-run run 的 run_id。
        parent_run_id: 外层 run 的 run_id。
        session_id: 当前会话 id。
        source: 触发挂载点（``runs`` / ``continue``）。
        status: 业务状态；驱动异常时由调用方直接给 ``failed``。
        result_text: 终稿文本（成功/业务失败）或错误原因（驱动异常），会被截断成摘要。

    Returns:
        PostRunNotificationEvent: 供事件流透传与三写持久化的通知事件。
    """
    summary = (
        _summarize_result(result_text)
        if status in ("completed", "failed")
        else ""
    )
    return PostRunNotificationEvent(
        # 事件归属**外层 run**：它写进外层 run 的事件缓冲与持久化事件列表，
        # 重连该 run_id 的客户端要能收到它（post-run run 自己的 id 放在 post_run_id 字段里）。
        run_id=parent_run_id,
        session_id=session_id,
        phase="finished",
        post_run_id=post_run_run_id,
        worker_id=agent_id,
        reference=reference,
        status=status,
        result_summary=summary,
        message=build_completion_text(
            agent_id, post_run_run_id, status=status, result_text=result_text
        ),
        source=source,
        parent_run_id=parent_run_id or "",
    )


# ── 后置员工解析 ──


@dataclass(frozen=True)
class PostRunWorkerResolution:
    """一次"上游引用 → 可执行员工"的解析结果。

    Attributes:
        worker: 解析到的员工完整记录（``agent_id`` 是后续路由与执行的权威形态）；
            不可执行时为 ``None``。
        availability: 统一可执行性判定结果（不可执行时携带原因码与原因描述）。
        source: 员工来源（``registry`` / ``prepared``），供日志与排障区分。
    """

    worker: AgentInfo | None = None
    availability: WorkerAvailability = field(default_factory=WorkerAvailability)
    source: str = "registry"


@dataclass(frozen=True)
class PostRunHost:
    """宿主注入给 hook 的能力集合（含"事件如何持久化"的单一入口）。

    Attributes:
        run: 驱动新一轮 workflow run 的入口（``OrchestrationWorkflow.arun``）；
            返回异步事件流，MUST NOT ``await``。
        persist_event: 合成事件的持久化入口（design D12 第 ② 步：追加进当前 run 的
            持久化事件列表）。第 ① 步写事件流由外层消费方完成：hook yield 的每个事件
            都会被后台生产者 / 续跑发布方按外层 run_id 发布。
        persist_run_row: 当前 run 行的自持久化入口（design D12 第 ③ 步：读会话副本
            → upsert 当前 run → 保存）。
        worker_lookup: 后置员工**引用** → 注册表条目的异步解析器。引用即会话数据下发的
            原值，未必等于注册表 ``agent_id``（站点侧裸名，注册表 id 带项目组前缀），故宿主
            侧需在精确回源之外做唯一后缀消解（见 ``post_run.prepared.resolve_worker_reference``）。
        mirror_event: 把 post-run run 的透传事件**镜像进 post-run run 自己的事件流**的
            入口。透传事件已由外层消费方按外层 run_id 发布（重连外层 run 可见，design
            D19），但 post-run run 以前台流驱动、框架不为它发布，线索事件交给前端续订的
            post-run run_id 自己的流只能靠这一写。
            可选（``None`` = 宿主未提供，退化为"post-run run_id 的流里没有实时事件"）。
        prepared_worker: 后置员工**引用** → 本轮 ``prepare_session_agents`` 已准备记录的
            异步解析器（``PreparedPostRunWorker`` 或其序列化形态；无快照时返回 ``None``）。
            只在注册表路径判不可用时作为兜底被调用。
        visibility_user_id: 异步解析可见性判定用的用户标识（``{项目名}_{邮箱}``）。
            做成回调而非现成字符串：HITL 续跑路径外层拿不到 ``run_context.session_state``
            （agno 的 ``acontinue_run`` 内部自建），需要按需读一次会话快照；该读取只在
            确有 post-run 配置时发生。
        config_cache: 按 run_id 键控的 post-run 配置缓存（步骤输出不可读时的回退）。
        persist_running_run: 预置 post-run run 行的入口（读会话副本 → upsert 一条
            ``status=running`` 的 run 行 → 保存），必须在驱动嵌套 run **之前**调用；
            由宿主实现为 ``utils.run_row.precreate_run_row`` 的偏函数。可选
            （``None`` = 宿主未提供，退化为"运行期间 DB 里没有该 run 的行"）。
        finalize_run: 收口 post-run run 行的入口（**仅当该行仍为 running/pending 时**
            改写为给定终态并保存；已是终态时不改写、不保存）。可选（``None`` 同上）。
    """

    run: Callable[..., AsyncIterator[Any]]
    persist_event: Callable[[Any], Awaitable[None]]
    persist_run_row: Callable[[], Awaitable[None]]
    worker_lookup: Callable[[str], Awaitable[Any]]
    visibility_user_id: Callable[[], Awaitable[str | None]]
    mirror_event: Callable[[Any], Awaitable[None]] | None = None
    prepared_worker: Callable[[str], Awaitable[Any]] | None = None
    config_cache: Mapping[str, PostRunConfig] = field(default_factory=dict)
    persist_running_run: Callable[..., Awaitable[Any]] | None = None
    finalize_run: Callable[..., Awaitable[Any]] | None = None


class PostRunHook:
    """一次 run 终态处的 post-run 驱动。

    产出（供挂载点判定）：
        triggered: 是否**已提交启动** post-run run。异常失败分支据此决定"吞掉原异常"
            （已由本 hook 完成收尾落库）还是"逐字保留现状 re-raise"。
        notice_emitted: 是否输出过用户可见的"[提示]"（降级 / 失败 / 判定异常）。
    """

    def __init__(
        self,
        host: PostRunHost,
        *,
        session_id: str | None,
        run_id: str | None,
        run_output: Any,
        config_step_name: str,
        session_state: Mapping[str, Any] | None = None,
        source: str = "runs",
        is_post_run_run: bool = False,
    ) -> None:
        """初始化。

        Args:
            host: 宿主能力集合。
            session_id: 当前 workflow session_id（post-run run 同会话）。
            run_id: 本轮（外层）run_id。
            run_output: 本轮 ``WorkflowRunOutput``。
            config_step_name: 承载会话额外数据的步骤名（其输出含 post_hook 字段）。
            session_state: 本轮 run 的 session_state（内存增量，用于自持久化时覆盖
                新读副本，避免丢失尚未落库的会话级数据）。
            source: 触发挂载点标识（``runs`` / ``continue``），仅用于日志。
            is_post_run_run: 本轮 run 是否本身就是 post-run run（防递归的第二重判据，
                由调用方按 ``resolve_digital_workers`` 步骤输出的 ``from_post_run_hook``
                标记预先判定）。
        """
        self._host = host
        self._session_id = session_id
        self._run_id = run_id
        self._run_output = run_output
        self._config_step_name = config_step_name
        self._session_state = dict(session_state) if session_state else {}
        self._source = source
        self._is_post_run_run = is_post_run_run
        self.triggered = False
        self.notice_emitted = False

    # ── 对外入口 ──

    async def aiter_events(self) -> AsyncIterator[Any]:
        """判定并驱动 post-run，产出需要向外推送的事件。

        无配置时**零产出**（不产生任何事件、新 run 与远程调用），调用点行为与引入本
        能力前逐字一致。任何未预期异常都被遏制在本方法内（降级为提示事件 + error 日志），
        绝不向调用方的生成器传播——外层 background producer 会把外抛异常改写成
        ``error`` 终态并落库，覆盖当前 run 已持久化的终态（design D12）。
        """
        try:
            async for event in self._aiter_events():
                yield event
        except Exception as exc:  # noqa: BLE001 - 边界遏制：任何异常只降级，不外抛
            log_error(
                f"会话 post-run hook 判定异常（已降级跳过）source={self._source} "
                f"run_id={self._run_id} error={exc}"
            )
            async for event in self._aemit_notice(
                f"{POST_RUN_NOTICE_PREFIX} 会话后置处理判定失败：{exc}，"
                "已跳过，当前会话结果不受影响。"
            ):
                yield event

    # ── 判定与驱动 ──

    async def _aiter_events(self) -> AsyncIterator[Any]:
        """判定链路主体：配置 → 防递归 → 触发 → 可用性 → 物化 → 线索 → 驱动。"""
        # 缺少运行对象、外层 run_id 或会话 id 时不做任何事：没有外层 run_id 就没有可归属
        # 的线索事件（前端无从续订）、也没有取消级联的父节点；没有 session_id 则 post-run
        # 会被框架落到**新会话**，破坏"同会话新一轮 run"的语义。此时启动 post-run 会破坏
        # "事件可见性 + 取消级联 + 同会话"三条契约，故保守跳过（正常请求路径不会走到这里）。
        if self._run_output is None or not self._run_id or not self._session_id:
            log_warning(
                f"会话 post-run hook 缺少运行对象/外层 run_id/会话 id（已跳过）"
                f"source={self._source} run_id={self._run_id} session_id={self._session_id}"
            )
            return

        # 防递归：判据 ① 运行期上下文（post-run run 正在跑）；判据 ② 本轮 run 自身
        # 的持久化路由标记（覆盖 post-run run 暂停后经 /continue 续跑的场景——那时
        # 运行期上下文已不存在）。
        if is_post_run_run() or self._is_post_run_run:
            log_info(
                f"会话 post-run hook 跳过：本轮 run 自身即 post-run run "
                f"source={self._source} run_id={self._run_id}"
            )
            return

        config = self._resolve_config()
        if config is None:
            return

        outcome = classify_run_outcome(self._run_output)
        if not should_trigger(config.when, outcome):
            log_info(
                f"会话 post-run hook 不满足触发条件 source={self._source} "
                f"run_id={self._run_id} outcome={outcome} "
                f"when={sorted(t.value for t in config.when)}"
            )
            return

        # 可见性标识只解析一次（续跑路径的惰性会话读取代价不小）
        visibility_user_id = await self._host.visibility_user_id()
        project = extract_project_name(visibility_user_id) or ""
        user_identifier = extract_user_identifier(visibility_user_id) or ""
        resolution = await self._aresolve_worker(
            config.digital_worker,
            project=project,
            user_identifier=user_identifier,
        )
        if not resolution.availability.available:
            log_warning(
                f"会话 post-run 后置员工不可用（已跳过）worker={config.digital_worker} "
                f"reason={resolution.availability.reason} run_id={self._run_id}"
            )
            async for event in self._aemit_notice(
                build_unavailable_notice_text(
                    config.digital_worker, resolution.availability.detail
                )
            ):
                yield event
            return

        async for event in self._adrive_post_run(config, resolution, outcome=outcome):
            yield event

    async def _aresolve_worker(
        self,
        reference: str,
        *,
        project: str,
        user_identifier: str,
    ) -> PostRunWorkerResolution:
        """按引用解析后置员工并判定可执行性：注册表优先，已准备快照兜底。

        为什么注册表优先：它是权威来源——员工下线、被禁用、可见范围被回收这些**状态变化**
        只反映在注册表里，注册表判定可用即直接采用。只在其判定不可用时才回退到本轮
        ``prepare_session_agents`` 已准备的快照，它兜的是两类"注册表本身给不出答案"的情形
        （见 ``post_run/prepared.py``）：上游引用不含项目组前缀、长 run 期间同步全量替换
        造成的瞬时缺条。两处都用同一份判定实现（``check_worker_availability``），口径一致。

        两处都不可用时按**注册表**的原因降级：沿用既有日志与用户提示文案口径（``not_found``
        的语义仍是"解析不到该员工"），不因兜底机制引入新的降级措辞。

        Args:
            reference: 上游下发的员工引用（``post_hook.digital_worker``）。
            project: 当前用户项目名（可见性判定用）。
            user_identifier: 当前用户邮箱标识（可见性判定用）。

        Returns:
            PostRunWorkerResolution: 解析结果（可执行员工或不可用原因 + 来源）。
        """
        registry_agent = normalize_worker_agent(await self._host.worker_lookup(reference))
        registry_availability = check_worker_availability(
            registry_agent, project=project, user_identifier=user_identifier
        )
        if registry_availability.available:
            return PostRunWorkerResolution(
                worker=registry_agent,
                availability=registry_availability,
                source="registry",
            )

        prepared = await self._aget_prepared_worker(reference)
        if prepared is not None:
            prepared_availability = check_worker_availability(
                prepared.worker, project=project, user_identifier=user_identifier
            )
            if prepared_availability.available:
                log_info(
                    f"会话 post-run 后置员工回退已准备快照 worker={reference} "
                    f"agent_id={prepared.worker.agent_id} "
                    f"registry_reason={registry_availability.reason} run_id={self._run_id}"
                )
                return PostRunWorkerResolution(
                    worker=prepared.worker,
                    availability=prepared_availability,
                    source="prepared",
                )
        return PostRunWorkerResolution(
            availability=registry_availability, source="registry"
        )

    async def _aget_prepared_worker(self, reference: str) -> PreparedPostRunWorker | None:
        """取本轮已准备的后置员工记录（宿主未提供该能力、或读取异常时返回 None）。

        兜底能力本身不可用 MUST NOT 影响降级语义：解析不到就按"无快照"继续走注册表结论，
        不把异常传播出去（``aiter_events`` 的边界遏制会把任何外抛降级成提示事件，但那会
        丢掉本可给出的精确不可用原因）。
        """
        lookup = self._host.prepared_worker
        if lookup is None:
            return None
        try:
            raw = await lookup(reference)
        except Exception as exc:  # noqa: BLE001 - 兜底读取失败按无快照处理
            log_warning(
                f"会话 post-run 读取已准备员工失败（按无快照处理）"
                f"worker={reference} run_id={self._run_id} error={exc}"
            )
            return None
        return match_prepared_worker(raw, reference)

    async def _adrive_post_run(
        self,
        config: PostRunConfig,
        resolution: PostRunWorkerResolution,
        *,
        outcome: PostRunOutcome,
    ) -> AsyncIterator[Any]:
        """物化输入 → 三写线索事件 → 登记取消级联 → 内联驱动新一轮 run。"""
        final_text = final_output_text(self._run_output)
        instruction = build_context_injection(final_text, config.prompt)
        # 计划展示只用上游提示词（避免把整段终稿塞进计划视图）；空提示词回落固定文案。
        plan_display = config.prompt or POST_RUN_PLAN_DISPLAY_FALLBACK
        post_run_run_id = str(uuid4())
        # 执行身份用解析后的 agent_id（上游引用可能是站点侧裸名，路由与执行都必须用注册表
        # 形态，否则 post-run run 的准备步骤会以 DIGITAL_WORKER_UNAVAILABLE 硬失败）。
        agent_id = (
            resolution.worker.agent_id
            if resolution.worker is not None
            else config.digital_worker
        )

        registry = get_cancel_registry()
        await registry.register_child(self._run_id, post_run_run_id)
        # 已提交启动：此后无论成功、失败还是异常中断，调用方都不得再上抛异常
        # （外抛会让 background producer 用过期会话副本整行覆盖已落库的数据）。
        self.triggered = True
        forwarded_events = 0
        # 终态收口的输入（在 finally 里统一落库，故必须在 try 之前就绑定）：
        # 默认值即"驱动被提前中断、未收到终态事件"，覆盖 GeneratorExit / 取消 /
        # 其它 BaseException 等一切不经过正常与异常分支的出口。
        # precreate_attempted 的语义是"已尝试预置"（宿主未提供该能力或落库失败时同样为真）：
        # 收口只在尝试过预置的驱动里执行，避免"还没走到预置就被 close"时白跑一次读库。
        precreate_attempted = False
        finalize_status = RunStatus.error
        finalize_reason = _INTERRUPTED_REASON
        log_info(
            f"会话 post-run 触发 source={self._source} run_id={self._run_id} "
            f"post_run_run_id={post_run_run_id} worker={config.digital_worker} "
            f"agent_id={agent_id} worker_source={resolution.source} "
            f"outcome={outcome} prompt_len={len(config.prompt)}"
        )

        try:
            # 线索事件三写（事件流由外层发布 + 当前 run 持久化事件列表 + 当前 run 行落库）后
            # 才启动 post-run run：post-run run 运行期间 DB 里还没有它的 run 行，
            # 该线索是此时唯一可回放的凭据（design D12）。
            async for event in self._aemit_event(
                self._build_content_event(
                    build_clue_text(agent_id, post_run_run_id)
                )
            ):
                yield event

            # 预置 RUNNING 行：必须在启动嵌套 run **之前**完成——嵌套 ``arun`` 首步即以
            # ``_aload_or_create_session`` 新读一份会话副本，晚写对它不可见，且它随后
            # 的整行保存会把这行覆盖掉。失败只 warn，不阻断启动（design D1/D2）。
            precreate_attempted = True
            await self._aprepersist_post_run_run(post_run_run_id, instruction)

            runtime = PostRunRuntime(
                agent_id=agent_id,
                instruction=instruction,
                plan_display=plan_display,
                parent_run_id=self._run_id or "",
                session_id=self._session_id or "",
                source=self._source,
            )
            terminal_event: str | None = None
            terminal_event_obj: Any = None
            result_text = ""
            try:
                # 运行期上下文只描述"当前正在跑的这轮 run"，随调用栈存在与消亡；
                # 不写 session_state（会被 agno 跨 run 合并回来，等于跨轮泄漏）。
                with post_run_runtime(runtime):
                    stream = self._host.run(
                        input=instruction,
                        session_id=self._session_id,
                        user_id=self._get_user_id(),
                        run_id=post_run_run_id,
                    )
                    async for event in stream:
                        forwarded_events += 1
                        event_type = getattr(event, "event", None)
                        if event_type in _TERMINAL_EVENT_TYPES:
                            terminal_event = event_type
                            terminal_event_obj = event
                            if event_type == "WorkflowCompleted":
                                result_text = final_output_text(event)
                        async for out in self._amirror_event(event):
                            yield out

                # 诊断：整轮一个事件都没透传、或没看到终态事件，是"驱动被提前中断"的强信号
                # （生成器被消费方停止拉取时既不报错也不落库，只有这条日志能看出来）。
                if forwarded_events == 0 or terminal_event is None:
                    log_warning(
                        f"会话 post-run run 未透传终态事件（可能被提前中断）"
                        f"post_run_run_id={post_run_run_id} worker={config.digital_worker} "
                        f"forwarded_events={forwarded_events} terminal={terminal_event}"
                    )
                else:
                    log_info(
                        f"会话 post-run run 结束 post_run_run_id={post_run_run_id} "
                        f"terminal={terminal_event} forwarded_events={forwarded_events}"
                    )

                # 收口目标：正常结束时嵌套 run 自己的保存点已写入真实终态，宿主侧守卫
                # （"仅当该行仍为 running/pending 才改写"）会把它变成幂等无操作；收到终态
                # 事件但行未落库、或整轮流耗尽却没看到任何终态事件（驱动被提前中断）时，
                # 由它兜底写入终态，避免残留永久 RUNNING 的僵行（design D3）。
                if terminal_event is None:
                    finalize_status = RunStatus.error
                    finalize_reason = _INTERRUPTED_REASON
                else:
                    finalize_status = _FINALIZE_STATUS_BY_TERMINAL_EVENT.get(
                        terminal_event, RunStatus.error
                    )
                    finalize_reason = (
                        ""
                        if finalize_status in (RunStatus.completed, RunStatus.paused)
                        else f"post-run 嵌套 run 终态事件：{terminal_event}"
                    )

                # 结束通知（专用自定义事件 + 三写）：外层 run 的落库记录里因此有"后置处理
                # 跑完了、状态与结论是什么"，并带上 post_run_id 供请求方重连/续订或读取该
                # run 的完整结果（超出事件缓冲 TTL 的重连由 DB 回放也能读到它）。
                status = (
                    completed_event_status(terminal_event_obj)
                    if terminal_event == "WorkflowCompleted"
                    else _NOTIFICATION_STATUS_BY_TERMINAL_EVENT.get(
                        terminal_event or "", "unknown"
                    )
                )
                async for event in self._aemit_event(
                    build_completion_event(
                        agent_id=agent_id,
                        reference=config.digital_worker,
                        post_run_run_id=post_run_run_id,
                        parent_run_id=self._run_id,
                        session_id=self._session_id,
                        source=self._source,
                        status=status,
                        result_text=result_text,
                    )
                ):
                    yield event
            except Exception as exc:  # noqa: BLE001 - post-run 自身异常只降级
                log_error(
                    f"会话 post-run run 执行失败（已降级）post_run_run_id={post_run_run_id} "
                    f"worker={config.digital_worker} error={exc}"
                )
                # 收口目标先定下来（异常分支的嵌套 run 只把状态置在内存后 re-raise，
                # DB 里可能既没有行、也没有终态），再由 finally 统一落库：本分支后续的
                # yield 在"生成器正在关闭"时可能直接失败，故不能把落库放在分支末尾。
                finalize_status = (
                    RunStatus.cancelled
                    if isinstance(exc, RunCancelledException)
                    else RunStatus.error
                )
                finalize_reason = (
                    "" if finalize_status == RunStatus.cancelled else str(exc)
                )
                async for event in self._aemit_notice(
                    build_failure_notice_text(
                        config.digital_worker, post_run_run_id, exc
                    )
                ):
                    yield event
                # 异常同样要给出结构化结束通知：请求方据此把后置处理标记为失败并拿到原因
                # （否则 status="failed" 只在嵌套 run 主动 yield WorkflowError 时可达，
                # 而真实失败是 raise 出来的，会走到本分支——那样请求方永远收不到失败状态）。
                # 被取消是"用户主动终止"，与失败区分开来报 cancelled。
                cancelled = finalize_status == RunStatus.cancelled
                async for event in self._aemit_event(
                    build_completion_event(
                        agent_id=agent_id,
                        reference=config.digital_worker,
                        post_run_run_id=post_run_run_id,
                        parent_run_id=self._run_id,
                        session_id=self._session_id,
                        source=self._source,
                        status="cancelled" if cancelled else "failed",
                        result_text="" if cancelled else str(exc),
                    )
                ):
                    yield event
            except GeneratorExit:
                # 消费方（外层事件流的读取方）停止拉取 → 本生成器被 close：驱动被提前中断，
                # 嵌套 run 既不报错也不落库。这正是"只看到线索、看不到进度与结果"的一种成因，
                # 而它在代码路径上完全静默，故必须留日志；MUST NOT 吞掉（继续抛以完成关闭语义）。
                log_warning(
                    f"会话 post-run 驱动被提前中断（消费方停止消费，嵌套 run 未跑到终态）"
                    f"post_run_run_id={post_run_run_id} worker={config.digital_worker} "
                    f"forwarded_events={forwarded_events}"
                )
                raise
        finally:
            # 收口是**所有出口**共用的唯一落点（正常结束 / 异常 / GeneratorExit /
            # CancelledError 都经过这里）：放在各分支里都会漏——异常分支在"生成器正在
            # 关闭"时可能连 yield 都失败，取消不经过任何 except 分支。落库失败只记
            # warning，MUST NOT 影响随后的级联注销（design D3/D4）。
            if precreate_attempted:
                try:
                    await self._afinalize_post_run_run(
                        post_run_run_id, finalize_status, finalize_reason
                    )
                except BaseException as exc:  # noqa: BLE001 - 有意含取消信号
                    # 这里的 BaseException 是刻意的：本 finally 还要执行级联注销，收口
                    # （含取消信号）绝不能把它跳过。
                    log_warning(
                        f"post-run 收口未完成（不影响级联注销与关闭语义）"
                        f"run_id={post_run_run_id} error={exc}"
                    )
            # 注销级联关系：此后父 run 被取消不再传播到本子 run。注意 post-run run 若在此
            # 处以 paused（HITL 暂停）收尾，它并非终态——其后续取消沿用既有 HITL/回收路径
            # （父 run 已结束，本就不再有级联来源）。
            await registry.unregister_child(self._run_id, post_run_run_id)

    # ── run 行预置与终态收口 ──

    async def _aprepersist_post_run_run(self, run_id: str, instruction: str) -> None:
        """预置 post-run run 的 RUNNING 行（宿主能力；失败只 warn）。

        只做"调用 + 兜底日志"：写库细节（会话副本、行字段、upsert 语义）由宿主经
        ``utils.run_row`` 实现。预置失败 MUST NOT 阻断 post-run——缺这行只退化为
        "运行期间按 run_id 查不到"，与引入本能力前一致。

        Args:
            run_id: post-run 的嵌套 run_id（必须与随后传给嵌套 run 的 run_id 相同）。
            instruction: 本轮物化后的执行输入。
        """
        persist = self._host.persist_running_run
        if persist is None:
            return
        try:
            await persist(run_id=run_id, instruction=instruction)
        except Exception as exc:  # noqa: BLE001 - 预置失败不阻断启动
            log_warning(
                f"post-run 预置 RUNNING 行调用失败（不阻断启动）run_id={run_id} error={exc}"
            )

    async def _afinalize_post_run_run(
        self, run_id: str, status: RunStatus, reason: str = ""
    ) -> None:
        """收口 post-run run 的行状态（宿主能力；失败只 warn）。

        "仅当该行仍为 running/pending 才改写"的守卫在宿主侧实现，故本方法对正常结束、
        已由嵌套 run 保存终态的场景是幂等无操作。

        Args:
            run_id: post-run 的嵌套 run_id。
            status: 目标终态（``error`` / ``cancelled`` / 兜底用的完成态）。
            reason: 可读原因（仅在该行确实需要改写时才写入行内）。
        """
        finalize = self._host.finalize_run
        if finalize is None:
            return
        try:
            await finalize(run_id=run_id, status=status, reason=reason)
        except Exception as exc:  # noqa: BLE001 - 收口失败不上抛（外层收尾必须继续）
            log_warning(
                f"post-run 收口落库调用失败 run_id={run_id} "
                f"status={getattr(status, 'value', status)} error={exc}"
            )

    # ── 事件合成与持久化 ──

    async def _amirror_event(self, event: Any) -> AsyncIterator[Any]:
        """把 post-run 事件镜像进 **post-run run 自己的事件流**后再透传。

        透传出去的事件由外层消费方按**外层 run_id** 发布：断线重连外层 run 的客户端
        （``/resume`` PATH 1 订阅 + PATH 2 回放）据此可见。但 post-run run 由宿主以前台流
        驱动，agno 3.x 不为前台流发布事件，而线索事件把 post-run run_id 交给前端续订——
        该 run_id 自己的流只能靠这一写。

        外层 run 的**落库事件列表**不收这些事件：否则外层 run 行里会再存一份 post-run run
        的整份事件（含 step_results 与 step_executor_runs，体积近似翻倍）；后置处理的结果与
        完整进度本就在 post-run run 自己的行里，外层只留"已启动 / 已结束"两条线索（design D19）。

        镜像失败不影响透传（宁可少一条可续订的事件，也不能打断正在跑的 run）。
        """
        mirror = self._host.mirror_event
        if mirror is not None:
            try:
                await mirror(event)
            except Exception as exc:  # noqa: BLE001 - 镜像失败不阻断透传
                log_warning(
                    f"会话 post-run 事件镜像失败（不影响透传）run_id={self._run_id} "
                    f"error={exc}"
                )
        yield event

    async def _aemit_notice(self, text: str) -> AsyncIterator[Any]:
        """输出一条用户可见提示事件（按线索事件同一规则三写）。"""
        self.notice_emitted = True
        async for event in self._aemit_event(self._build_content_event(text)):
            yield event

    async def _aemit_event(self, event: Any) -> AsyncIterator[Any]:
        """三写合成事件（文本线索 / 结束通知等）后再 yield 出去。

        hook 位于当前 run 生成器的尾部，内层生成器已结束：只 ``yield`` 的事件不经过
        执行循环的事件处理，不进当前 run 的持久化事件列表，DB 回放拿不到（design D12）。
        三写分工：① 事件流——由外层消费方对 yield 出去的事件统一发布，这里不写；
        ② 当前 run 的持久化事件列表（``persist_event``）；③ 当前 run 行落库。

        自定义事件（``PostRunNotificationEvent``）同样走这条路径；其 ``custom_event``
        子类型需在 ``EventStorageFilterMixin._restore_custom_event_for_storage`` 有恢复分支，
        否则 DB 二次写库会把结构化字段丢掉。
        """
        try:
            await self._host.persist_event(event)
        except Exception as exc:  # noqa: BLE001 - 持久化失败不阻断事件透传
            log_warning(
                f"会话 post-run 合成事件写入事件列表失败 run_id={self._run_id} "
                f"error={exc}"
            )
        try:
            await self._host.persist_run_row()
        except Exception as exc:  # noqa: BLE001 - 落库失败不阻断事件透传
            log_warning(
                f"会话 post-run 当前 run 行自持久化失败 run_id={self._run_id} error={exc}"
            )
        yield event

    def _build_content_event(self, text: str) -> RunContentEvent:
        """构造归属**当前 run** 的用户可见文本事件。

        ``run_id`` 必须是当前（外层）run_id：事件要写进当前 run 的事件缓冲与持久化
        事件列表，前端对外层 run_id 的断线重连回放才能读到它（design D12）。
        """
        return RunContentEvent(
            content=text,
            content_type="str",
            run_id=self._run_id,
            session_id=self._session_id,
        )

    # ── 辅助 ──

    def _get_user_id(self) -> Any:
        """post-run run 的 user_id（与当前 run 一致）。

        取不到时返回 ``None``：agno 会按 session 行的 user_id 解析（会话级稳定），
        post-run run 与本轮 run 同会话，因此两种取值等价。
        """
        return getattr(self._run_output, "user_id", None)

    def _resolve_config(self) -> Optional[PostRunConfig]:
        """读取 post-run 配置：优先当前 run 的步骤输出，回退实例按 run_id 键控缓存。

        步骤输出（``prepare_session_data`` 的 extra_data 副本）随 ``step_results`` 落库，
        HITL 续跑也能读到；实例缓存在异常失败、步骤输出尚未补齐时兜底（design D6）。
        两条来源都不构成"两套解析"：缓存里的值同样由 ``parse_post_run_config`` 产出。

        步骤结果按 ``workflow.session_data_step`` 的契约归一：只有**成功形态**才含
        ``post_hook``；失败形态（判别键 + 错误摘要）与旧格式空串都不含配置，直接走缓存兜底，
        绝不把错误信息当平台字段去解析。
        """
        step_results = getattr(self._run_output, "step_results", None) or []
        for step_output in step_results:
            if getattr(step_output, "step_name", None) != self._config_step_name:
                continue
            result = parse_session_data_step_result(getattr(step_output, "content", None))
            if result.ok:
                return parse_post_run_config(result.extra_data)
        if self._run_id:
            return self._host.config_cache.get(self._run_id)
        return None
