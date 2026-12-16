# coding=utf-8
"""mailbox 的来源适配与消费门禁。

本模块回答两个问题：

1. **谁可以消费**（scope 解析与门禁）：从 ``run_response``（模型层插入点）解析出
   ``session_id`` / ``run_id`` / ``agent_id`` / ``run_mode``，再按信封类型判定该 run
   是否有权消费：

   - ``steer`` 沿用既有门禁：``orchestrated`` 仅主 Agent（``agent_id == "main-agent"``）
     消费，``direct``/缺少标记仅数字员工消费（向后兼容）。
   - ``message`` 注入**仅对主 Agent 生效**，数字员工不消费。

2. **内容从哪来**（来源适配）：``message`` 的内容在投递时已定稿，直接取库里载荷；
   ``steer`` 的正文事实源在 QA 后端，由本模块在 drain 时按既有流程拉取
   （``GET /agent/context-messages/consume``，consume-once）。拉取经
   ``webapi`` 的 ``context_messages`` 资源发出（传输层唯一出网入口），本模块不读地址 /
   token 环境变量，也不自建 HTTP 客户端。拉取由**认领到的 ``steer`` 信封**触发（信号
   驱动）：投递方在用户提交干预时先让正文对 ``consume`` 可见、再投递通知信封，漏投通知即
   干预静默失效（契约见 ``docs/agent-mailbox-api-guide.md`` 第 4 节）。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from time import monotonic
from typing import Any, Sequence

from agno.run.agent import RunOutput
from agno.utils.log import log_warning

from agent_mailbox import store
from agent_mailbox.async_job_confirm import confirm_processed_async_jobs
from agent_mailbox.schema import (
    EnvelopeType,
    MailboxEnvelope,
    MailboxState,
    mailbox_session_id,
    stale_claim_seconds,
)
from webapi import get_webapi_client

MAIN_AGENT_ID = "main-agent"


@dataclass(frozen=True)
class MailboxScope:
    """一次 drain 的消费主体与权限。

    Attributes:
        session_id: 投递目标会话（邮件按会话组织；主 Agent 场景已去掉 ``:loop`` 后缀）。
        run_id: 发起本次 drain 的 run 标识（只作认领与处理确认的归属标记）。
        agent_id: 消费方标识（主 Agent 为 ``main-agent``，数字员工为各自 agent_id）。
        run_mode: 会话运行模式（``orchestrated`` / ``direct`` / 缺失）。
    """

    session_id: str
    run_id: str
    agent_id: str
    run_mode: str | None = None

    @property
    def consumes_steer(self) -> bool:
        """是否允许消费 ``steer`` 信封（沿用既有 ``run_mode`` 门禁）。"""
        return (self.run_mode == "orchestrated" and self.agent_id == MAIN_AGENT_ID) or (
            self.run_mode != "orchestrated" and self.agent_id != MAIN_AGENT_ID
        )

    @property
    def consumes_message(self) -> bool:
        """是否允许消费 ``message`` 信封（仅主 Agent）。"""
        return self.agent_id == MAIN_AGENT_ID

    def envelope_types(self) -> list[EnvelopeType]:
        """本 scope 允许认领的信封类型；为空表示该 run 与 mailbox 无关。"""
        types: list[EnvelopeType] = []
        if self.consumes_steer:
            types.append(EnvelopeType.steer)
        if self.consumes_message:
            types.append(EnvelopeType.message)
        return types


@dataclass(frozen=True)
class SteerFetch:
    """``steer`` 正文拉取结果。

    Attributes:
        texts: 后端返回的用户干预原文列表（consume-once，每条只返回一次）。
        ok: 调用是否成功。失败与"成功但无内容"必须区分——失败时要归还租约让后续安全点
            重试，成功但无内容则说明后端已无待处理干预。
    """

    texts: list[str] = field(default_factory=list)
    ok: bool = True


@dataclass(frozen=True)
class CollectedMail:
    """一次 drain 从各来源汇聚到的结果。

    Attributes:
        scope: 消费主体。
        envelopes: 已认领、且本轮**可以注入**的邮件（``message`` 带定稿内容；
            ``steer`` 的信封只代表"存在待处理干预"，正文见 ``steer_texts``）。
        steer_texts: ``steer`` 正文（用户原始干预文本，未经语义包装）。
    """

    scope: MailboxScope
    envelopes: list[MailboxEnvelope] = field(default_factory=list)
    steer_texts: list[str] = field(default_factory=list)


def resolve_scope(run_response: Any) -> MailboxScope | None:
    """从模型层的 ``run_response`` 解析消费 scope。

    会话标识：agentic loop 下 Agent 的 session_id 形如 ``{workflow_session_id}:loop``，
    查询与投递都用 ``{workflow_session_id}``，故取第一个冒号之前的部分（归一规则集中在
    :func:`agent_mailbox.schema.mailbox_session_id`，与 ``wait`` 工具的探测口径共用）。
    ``run_id``：取 ``session_state["_workflow_run_id"]``（QA 任务 workflow 的 run 标识，
    不是本 Agent 的运行 run_id）。
    ``run_mode``：由 OrchestrationWorkflow 写入
    ``session_state["_session_extra_data"]["run_mode"]`` 并随 session_state 透传。

    Args:
        run_response: 当前 ``RunOutput`` / ``TeamRunOutput``；None 时返回 None。

    Returns:
        MailboxScope；任一必需标识缺失（无法解析）时返回 None，调用方据此**不发起任何
        查询**，也不会因此抛异常中断响应流。
    """
    if run_response is None:
        return None
    session_id = mailbox_session_id(getattr(run_response, "session_id", None))
    if not session_id:
        return None
    # session_state 容错为空 dict：部分场景（如单测构造的 RunOutput）可能未设置。
    session_state = getattr(run_response, "session_state", None) or {}
    run_id = session_state.get("_workflow_run_id")
    agent_id = (
        getattr(run_response, "agent_id", None)
        if isinstance(run_response, RunOutput)
        else getattr(run_response, "team_id", None)
    )
    run_mode = (session_state.get("_session_extra_data") or {}).get("run_mode")
    return build_scope(
        session_id=session_id,
        run_id=run_id,
        agent_id=agent_id,
        run_mode=run_mode,
    )


def build_scope(
    *,
    session_id: Any,
    run_id: Any,
    agent_id: Any,
    run_mode: Any = None,
) -> MailboxScope | None:
    """构造 scope；任一必需标识缺失时返回 None。

    Args:
        session_id: 会话标识。
        run_id: run 标识。
        agent_id: 消费方标识。
        run_mode: 会话运行模式（可为 None，按 ``direct`` 语义处理）。

    Returns:
        MailboxScope 或 None。
    """
    if not session_id or not run_id or not agent_id:
        return None
    return MailboxScope(
        session_id=str(session_id),
        run_id=str(run_id),
        agent_id=str(agent_id),
        run_mode=str(run_mode) if run_mode else None,
    )


async def fetch_steer_messages(scope: MailboxScope) -> SteerFetch:
    """拉取该会话待处理的用户干预（steer）正文。

    请求经 :class:`webapi.WebApiClient` 的 ``context_messages`` 资源发出：地址、鉴权头、
    超时与失败日志全部由 ``webapi.transport`` 统一负责（本模块不读环境变量、不拼 URL、
    不直接用 httpx，否则会绕开传输层的重试与日志脱敏）。成功调用即视为消费当前全部干预
    （consume-once 由后端保证）；``run_id`` 使用**发起本次 drain 的 run 自身**的 workflow
    run 标识，投递方无需知道它。

    调用时机：drain 在**认领到该会话的 ``steer`` 信封**时调用一次（信号驱动）。

    失败只记告警并返回 ``ok=False``，绝不抛出到模型循环；成功但无正文（``ok=True`` 且
    ``texts`` 为空）说明后端已无待处理干预。响应形状不符时的告警在资源层（消费已经发生，
    正文却取不到的情形必须留痕），本函数只负责把"拉没拉到"的结论交给调用方决定是否归还
    租约。

    Args:
        scope: 消费主体（须已通过门禁）。

    Returns:
        SteerFetch: 拉取到的原文与调用是否成功。
    """
    try:
        texts = await get_webapi_client().context_messages.consume(
            session_id=scope.session_id,
            run_id=scope.run_id,
            agent_id=scope.agent_id,
        )
    except Exception as exc:  # noqa: BLE001
        # 记录异常避免 steer 静默失效无从排查（如 qa-agent API 网络错误等）。
        log_warning(
            f"agent mailbox: failed to pull steer messages for run {scope.run_id}: {exc}"
        )
        return SteerFetch(texts=[], ok=False)
    return SteerFetch(texts=list(texts), ok=True)


def is_claimable_now(envelope: MailboxEnvelope) -> bool:
    """这封邮件当前是否能被认领（判定口径与 :func:`agent_mailbox.store.claim` 的认领条件一致）。

    ``peek`` 返回 ``pending`` 与 ``claimed`` 两类邮件，但 ``claim`` 只认领 ``pending``
    和**租约已过期**的 ``claimed``。处于 ``claimed`` 且租约未过期的邮件在租约存续期内
    不可能被其它 run 拿到：它已被某个 run 认领（可能已注入待确认，也可能正在被注入）。

    调用方分两类，共用这一处判定：
    - ``wait`` 的只读探测：这类邮件不算"新消息"，否则模型会在"工具说有新消息、
      上下文里却没有"之间空转；
    - ``agent_mailbox.wakeup`` 的唤醒判定：这类邮件不得被抢作新一轮 run 的输入，否则同一
      内容会在会话历史里出现两份。

    Args:
        envelope: 待判定的邮件（``peek`` 结果）。

    Returns:
        bool: 当前可被认领时为 True。
    """
    if envelope.state is not MailboxState.claimed:
        return True
    # 租约为 NULL 的 claimed 行与 SQL 侧 ``lease_until < now`` 的判定结果一样不可认领，
    # 保守跳过。
    return (
        envelope.lease_until is not None
        and envelope.lease_until < datetime.now(timezone.utc)
    )


async def claim_pending(
    scope: MailboxScope,
    *,
    limit: int,
    lease_seconds_value: int,
) -> CollectedMail:
    """认领阶段：观测扫描 + 原子认领（**不拉取 steer 正文**）。

    与正文拉取拆开是超时设计的一部分：认领有独立预算、被取消是安全的
    （consume-once 动作尚未发生）；steer 正文拉取不设外部超时（拉取成功后
    到注入完成之间没有 await 点，设外部预算会引入"消费成功却被取消"的窗口）。
    两阶段的取消语义完全不同，不能合在一个预算里。

    Args:
        scope: 消费主体（须已有可消费的信封类型）。
        limit: 单次认领的条数上限（同时是注入条数预算）。
        lease_seconds_value: 认领租约时长（秒）。

    Returns:
        CollectedMail: 已认领的邮件（``steer`` 正文为空，由调用方在拉取阶段补齐）。

    Raises:
        agent_mailbox.store.MailboxUnavailableError: 存储不可用。调用方（drain）必须
            捕获并跳过本轮，绝不让 mailbox 故障挂住 run。
    """
    envelope_types = scope.envelope_types()
    if not envelope_types:
        return CollectedMail(scope=scope)

    # 观测（节流，默认 5 分钟一次）：发现"认领后长期未确认"的异常邮件并告警。
    # 读侧观测失败不影响本轮 drain。
    await warn_stale_claims()

    claimed = await store.claim(
        session_id=scope.session_id,
        run_id=scope.run_id,
        limit=limit,
        lease_seconds_value=lease_seconds_value,
        envelope_types=envelope_types,
    )
    return CollectedMail(scope=scope, envelopes=claimed)


async def release_envelopes(message_ids: Sequence[str], run_id: str | None = None) -> int:
    """归还认领了但本轮未注入的邮件租约（best-effort，失败只记告警）。

    用于"超出注入预算"与"``steer`` 正文拉取失败"两类场景：邮件必须回到可认领状态，
    否则会一直占着租约直到过期。

    Args:
        message_ids: 待归还的邮件幂等键。
        run_id: 只归还属于该 run 认领的邮件；None 表示不校验归属。

    Returns:
        int: 实际归还的条数；不可用或失败时返回 0（已记告警，绝不抛出）。
    """
    ids = [str(item) for item in message_ids if item]
    if not ids:
        return 0
    try:
        return await store.release(message_ids=ids, run_id=run_id)
    except Exception as exc:  # noqa: BLE001
        log_warning(f"agent mailbox: failed to release envelopes {ids}: {exc}")
        return 0


async def confirm_delivery(
    message_ids: Sequence[str], run_id: str, *, group_name: str = ""
) -> None:
    """确认邮件已消费（标记 ``processed``），失败重试后抛出。

    **调用时机是持久化屏障**（"延迟确认"）：工具批次 checkpoint 成功之后（屏障 B1），
    或下一轮 run 的 T0 对账
    证实"注入内容已随历史持久化"之时（屏障 B2）。注入点本身不确认——那会在"已确认"
    与"已持久化"之间留下崩溃丢信窗口。

    语义边界：

    - 确认**独立于回复生成**：确认失败只影响确认本身（调用方保留待确认清单重试或
      交给下一轮对账），绝不因此重新生成回复；
    - 重试耗尽后**抛出最后一次异常**而非静默放弃：调用方（B1 包装 / B2 对账）必须
      能区分"确认成功"与"确认未生效"，否则会把未确认的邮件从待确认清单里误清掉。
      邮件停留在 ``claimed``，租约到期后会被重新认领并再次注入（"宁重不丢"）；
    - 确认产生的**唯一对外副作用**是异步任务通知的处理回报：``source=async_task_callback``
      且带 ``job_id`` 的邮件首次确认时会 fire-and-forget 地回报平台"该通知已处理"
      （见 :mod:`agent_mailbox.async_job_confirm`）。回报不影响本函数的成败与耗时。

    Args:
        message_ids: 待确认的邮件幂等键。
        run_id: 确认归属的 run 标识。
        group_name: 会话所属项目组（``session_state["_project"]``）。只用于异步任务通知的
            处理回报；取不到时传空串——回报会被跳过并告警，确认本身照常生效。

    Raises:
        Exception: 两次尝试均失败时抛出最后一次的异常（调用方捕获后告警即可）。
    """
    ids = [str(item) for item in message_ids if item]
    if not ids:
        return
    last_error: Exception | None = None
    for _attempt in range(2):
        try:
            confirmed = await store.mark_processed(message_ids=ids, run_id=run_id)
            confirm_processed_async_jobs(confirmed, group_name=group_name)
            return
        except Exception as exc:  # noqa: BLE001
            last_error = exc
    log_warning(
        f"agent mailbox: failed to confirm delivery for run {run_id} "
        f"(envelopes={ids}): {last_error}"
    )
    assert last_error is not None
    raise last_error


# 观测：长期停留在 claimed 状态的邮件扫描节流（**模块级**状态，不写 Agent/Workflow 实例
# 字段——AgentOS 下每请求都 deep_copy 重建副本、续跑复用单例，实例字段会跨会话串扰）。
_STALE_SCAN_MIN_INTERVAL_SECONDS = 300.0
_last_stale_scan_at: float | None = None


async def warn_stale_claims(
    *,
    stale_after_seconds: int | None = None,
    min_interval_seconds: float = _STALE_SCAN_MIN_INTERVAL_SECONDS,
) -> int:
    """扫描并告警"已认领但长期未确认处理"的邮件。

    这是**替代原先过期兜底**的观测手段：租约过期回收本身由 :func:`claim_pending`
    （最终落在 ``store.claim``）覆盖，属于正常回收路径；真正异常的是"某 run 认领后一直
    续租却永不确认"，此时邮件会长期停在 ``claimed``（未处理计数不下降、``lease_until``
    被反复延长）。本函数按 ``created_at`` 越过阈值的 ``claimed`` 记录告警，供运维定位。

    调用被节流（默认 5 分钟一次），失败只记告警不影响主流程。

    Args:
        stale_after_seconds: 自创建时间起超过该秒数仍未确认即视为异常；None 取配置值。
        min_interval_seconds: 两次真实扫描之间的最小间隔；<=0 表示不节流。

    Returns:
        int: 本次告警的异常邮件条数（被节流跳过或扫描失败时为 0）。
    """
    global _last_stale_scan_at
    now = monotonic()
    if (
        min_interval_seconds > 0
        and _last_stale_scan_at is not None
        and now - _last_stale_scan_at < min_interval_seconds
    ):
        return 0
    _last_stale_scan_at = now

    threshold = (
        stale_after_seconds if stale_after_seconds is not None else stale_claim_seconds()
    )
    try:
        stale = await store.find_stale_claims(
            stale_after_seconds=threshold, limit=50
        )
    except Exception as exc:  # noqa: BLE001
        log_warning(f"agent mailbox: stale claim scan failed: {exc}")
        return 0
    if not stale:
        return 0

    per_session: dict[str, int] = {}
    for item in stale:
        per_session[item.session_id] = per_session.get(item.session_id, 0) + 1
    log_warning(
        f"agent mailbox: {len(stale)} envelope(s) claimed but never confirmed for over "
        f"{threshold}s; per_session={per_session}"
    )
    return len(stale)
