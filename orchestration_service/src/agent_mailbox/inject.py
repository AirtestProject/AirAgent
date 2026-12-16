# coding=utf-8
"""mailbox 的注入策略：按信封类型与来源渲染、排序、预算、去重与投递事件构造。

两条硬约束决定了本模块的形态：

- **不同来源的邮件以不同语义进入上下文**：信封类型 + 来源（``source``）+ 正文
  （``content``）共同决定注入文本——同一批邮件里既有"用户中途干预"，也有"外部系统
  推送的消息"，若统一按一种模板注入，模型会误判前者是新一轮请求、或把后者当用户
  指令执行。取值规则见下方模板表；其中**干预模板只用于 ``envelope_type=steer``
  的注入条目**（见 :func:`build_injection`）。异步任务类邮件的 ``payload.job_id``
  另作为标注段进入注入文本：模型据此把结果与任务对上，无需回查库中 ``payload``
  （``get_async_job_result`` 需要 ``job_id`` 作为入参）。
- **注入会进 ``messages`` 并随 session 历史持久化**，因此单次 drain 必须有条数与字符
  双向上限；超出预算的邮件留在 mailbox 供后续安全点消费，绝不丢弃。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from agent_mailbox.schema import (
    DEFAULT_MAILBOX_SOURCE,
    AgentMailboxDeliveredEvent,
    EnvelopeType,
    MailboxEnvelope,
    MailboxUrgency,
    UserSteerMessageEvent,
    envelope_job_id,
)
from agent_mailbox.sources import CollectedMail, MailboxScope

# ``steer`` 注入 LLM 时的语义包装前缀（与收敛前的实现逐字一致，属既有行为面）。
# 作用：明确告知模型这是任务执行过程中的中途干预，需优先考虑并在当前任务基础上调整，
# 而非新一轮对话或重新开始任务。steer 与普通 user turn 语义不同（前者是任务修正/补充，
# 后者是任务定义），若原样插入 messages，模型可能将其误判为对 tool_result 的回应或新的
# 独立请求，导致丢失原任务上下文。
# 仅作用于传给 LLM 的 messages；UserSteerMessageEvent 事件仍记录用户原始输入（保真）。
STEER_LLM_PREFIX = (
    "[用户在任务执行过程中插入的中途干预指令，请优先考虑，"
    "并在当前任务的基础上调整后续执行，不要重新开始任务]\n"
)

# 注入模板 = 语义包装 + 正文占位符，按信封类型与来源（``source``）分派。
#
# 三条模板对应三类正文来源，正文的**事实源**各不相同（见 build_injection）：
# - ``steer``：正文是 drain 时从 QA 后端拉回的用户干预原文（consume-once），
#   用用户干预语义前缀包装。该模板只用于 **``envelope_type=steer`` 的注入条目**
#   （见 render_injection_text 的判定），来源取值 ``steer`` 在 ``message`` 信封上
#   既不合法也不生效；
# - ``async_task_callback``：正文是异步任务回调投递的库中 ``content``，
#   语义即"任务执行结果"；
# - 其余来源（自由字符串，含不合法的 ``steer``）：正文同样是库中 ``content``，
#   用通用模板，不猜测其业务语义。
#
# 模板由 ``content`` 与 ``job_segment`` 两个占位符填充；``job_segment`` 是异步任务标识
# 的标注段，只在信封 ``payload`` 带 ``job_id`` 时非空（见 render_injection_text）。
STEER_LLM_TEMPLATE = f"{STEER_LLM_PREFIX}{{content}}"
ASYNC_TASK_CALLBACK_TEMPLATE = "收到异步任务的执行结果{job_segment}：{content}"
DEFAULT_INJECTION_TEMPLATE = "收到消息{job_segment}：{content}"

# 异步任务标识标注段（插在语义前缀与正文之间）。``payload`` 不带 ``job_id`` 时渲染为
# 空串，模板逐字退化回原文案——绝不出现"job_id：未知"这类占位噪声。
_JOB_ID_SEGMENT_TEMPLATE = "（job_id：{job_id}）"

# ``message`` 信封可用的来源 → 模板表：**不含** ``steer``（该来源保留给 steer 信封，
# 入站端点会拒绝 ``message`` 声明它；这里不入表即为消费侧兜底）。
_SOURCE_TEMPLATES: dict[str, str] = {
    DEFAULT_MAILBOX_SOURCE: ASYNC_TASK_CALLBACK_TEMPLATE,
}


@dataclass(frozen=True)
class InjectionItem:
    """一条待追加到 ``messages`` 的注入内容。

    Attributes:
        message_id: 来源邮件的幂等键（``steer`` 的多条原文共用其信封的 message_id）。
        envelope_type: 信封类型。
        source: 来源标注。
        urgency: 紧急度。
        content: 渲染后的注入文本（含语义包装）。
    """

    message_id: str
    envelope_type: EnvelopeType
    source: str
    urgency: MailboxUrgency
    content: str


@dataclass(frozen=True)
class InjectionPlan:
    """单次 drain 的注入计划。

    Attributes:
        scope: 消费主体。
        items: 按注入顺序排列的注入内容。
        steer_texts: 本次注入的 steer 原文（不含语义包装，供事件保真记录）。
        injected_message_ids: 已注入到 ``messages`` 的邮件（含"信封已消费但正文为空"的
            steer 信号）。**注入 ≠ 确认**：``processed`` 的确认被延迟到持久化屏障之后，
            在此之前这些邮件停在
            ``claimed``，崩溃由租约回收重投（至少一次）。
        skipped_message_ids: 因预算未注入、需要归还租约的邮件。
    """

    scope: MailboxScope
    items: tuple[InjectionItem, ...] = ()
    steer_texts: tuple[str, ...] = ()
    injected_message_ids: tuple[str, ...] = ()
    skipped_message_ids: tuple[str, ...] = ()

    @property
    def has_items(self) -> bool:
        """本次 drain 是否有内容注入。"""
        return bool(self.items)


def render_injection_text(*, envelope: MailboxEnvelope, content: str) -> str:
    """按信封把邮件正文渲染为注入文本（注入、对账、唤醒共用这一处实现）。

    两条判定共用同一处实现，避免调用方各自拼模板：

    - ``envelope_type=steer`` ⇒ 用户干预模板（与来源取值无关：steer 信封的来源恒为
      ``steer``，见 :mod:`agent_mailbox.schema` 的信封模型校验）；
    - ``message`` ⇒ 按来源查表（``async_task_callback`` → 结果模板，其余 → 通用模板）。
      **干预模板为 steer 信封专属**：``message`` 即使携带来源 ``steer`` 也不会套用它
      （入站端点已拒绝这种报文，这里是消费侧对历史数据/进程内投递的兜底）。

    渲染只消费信封与 ``content``（模板里的 ``{content}`` / ``{job_segment}`` 占位符由此
    填充）。之所以收**整个信封**而不是拆开传 ``envelope_type`` / ``source`` / ``payload``：
    渲染口径必须与信封一一对应——跨 run 对账（``agent_mailbox.reconcile``）靠"渲染文本
    是否已出现在持久化上下文里"确认邮件，空闲唤醒（``agent_mailbox.wakeup``）又以同一文本
    作为新 run 的输入；任一处漏传某个渲染字段，对账就会匹配不上同一封邮件，表现为邮件被
    反复重投（同一内容在会话历史里出现多份）。

    Args:
        envelope: 邮件信封（提供信封类型、来源与 ``payload``）。
        content: 邮件正文：``message`` 取库中 ``content``；``steer`` 取拉回的用户干预原文。

    Returns:
        str: 带语义包装的注入文本；未登记来源回退通用模板。
    """
    job_segment = ""
    if envelope.envelope_type is EnvelopeType.steer:
        template = STEER_LLM_TEMPLATE
    else:
        template = _SOURCE_TEMPLATES.get(envelope.source, DEFAULT_INJECTION_TEMPLATE)
        job_id = envelope_job_id(envelope)
        if job_id:
            job_segment = _JOB_ID_SEGMENT_TEMPLATE.format(job_id=job_id)
    # 占位符替换用 ``format``：模板是内置常量，正文里的花括号不会被再次解析。
    # 未被模板引用的关键字参数（如干预模板下的 ``job_segment``）被 ``format`` 忽略。
    return template.format(content=content, job_segment=job_segment)


def _order_envelopes(envelopes: list[MailboxEnvelope]) -> list[MailboxEnvelope]:
    """按注入顺序排列信封：``steer`` 优先，同类型内 ``created_at`` 升序。

    认领查询本身已按该顺序返回；这里再排一次，使注入契约不依赖存储层的实现细节。
    同时按 ``message_id`` 去重（同一封邮件在一个批次里只注入一次）。
    """
    ordered = sorted(
        envelopes,
        key=lambda item: (
            0 if item.envelope_type is EnvelopeType.steer else 1,
            item.created_at,
            item.message_id,
        ),
    )
    seen: set[str] = set()
    unique: list[MailboxEnvelope] = []
    for envelope in ordered:
        if envelope.message_id in seen:
            continue
        seen.add(envelope.message_id)
        unique.append(envelope)
    return unique


def build_injection(
    collected: CollectedMail,
    *,
    max_chars: int,
) -> InjectionPlan:
    """构造注入计划：渲染、排序、预算与去重。

    正文的事实源按信封类型分派（来源只决定用哪个模板，不决定正文取哪里）：

    - ``steer``：正文取 drain 时拉回的用户干预原文（``collected.steer_texts``，
      consume-once），信封自身的 ``content`` 恒为 None；
    - ``message``：正文取信封的 ``content``（入队即定稿）；其 ``payload.job_id``
      （异步任务标识）另作为标注段进入注入文本，其余 ``payload`` 内容不参与渲染。

    预算语义：

    - 条数预算在认领阶段生效（``claim_pending(limit=...)``），因此这里只处理
      **字符总量预算**；
    - ``steer`` 正文是 consume-once 拉取到的（后端每条只返回一次），一旦拉到就无法
      再取，因此**一律注入**，且排序在最前（用户干预优先，实际不会被预算挤掉）；
    - ``message`` 超出预算时**不注入、归还租约**，留待后续安全点，绝不丢弃。
      例外：批次中第一条邮件无论多长都会注入——否则单条超预算的邮件会永久滞留，
      既不进上下文也不被消费；此时"超额"仅限这一条不可再让的邮件。

    steer 正文与信封**不是一一对应**关系（同会话在未处理状态下至多一条 steer 记录，
    而一次 ``consume`` 会带回该会话全部待处理干预），因此每条正文只渲染一次：多条
    steer 信封不会让同一批正文重复注入，信封只贡献 ``message_id`` / ``source`` /
    ``urgency``，并作为"信号已消费"被确认。

    Args:
        collected: 认领与拉取的汇聚结果（``CollectedMail``）。
        max_chars: 单次 drain 的字符总量预算。

    Returns:
        InjectionPlan: 注入计划。
    """
    items: list[InjectionItem] = []
    injected: list[str] = []
    skipped: list[str] = []
    chars = 0

    envelopes = _order_envelopes(collected.envelopes)
    steer_envelopes = [
        envelope for envelope in envelopes if envelope.envelope_type is EnvelopeType.steer
    ]
    # 正文拉取由 steer 信封触发（信号驱动），因此 ``steer_texts`` 非空时必然至少有一条
    # steer 信封；此时借用其字段渲染（正文与信封不是一一对应，故只渲染一次）。
    anchor = steer_envelopes[0] if steer_envelopes else None
    if anchor is not None:
        for text in collected.steer_texts:
            rendered = render_injection_text(envelope=anchor, content=text)
            items.append(
                InjectionItem(
                    message_id=anchor.message_id,
                    envelope_type=EnvelopeType.steer,
                    source=anchor.source,
                    urgency=anchor.urgency,
                    content=rendered,
                )
            )
            chars += len(rendered)

    # 信号类记录：后端已确认无待处理干预（本次拉取成功）时同样算已消费——
    # 即使这批没有正文（信封只代表"存在待处理干预"，拉取为空说明已被别处消费）。
    injected.extend(envelope.message_id for envelope in steer_envelopes)

    for envelope in envelopes:
        if envelope.envelope_type is EnvelopeType.steer:
            # steer 条目已在上方统一渲染（正文与信封不是一一对应，故不在此逐条处理）。
            continue

        rendered = render_injection_text(
            envelope=envelope, content=envelope.content or ""
        )
        if items and chars + len(rendered) > max_chars:
            skipped.append(envelope.message_id)
            continue
        items.append(
            InjectionItem(
                message_id=envelope.message_id,
                envelope_type=envelope.envelope_type,
                source=envelope.source,
                urgency=envelope.urgency,
                content=rendered,
            )
        )
        chars += len(rendered)
        injected.append(envelope.message_id)

    return InjectionPlan(
        scope=collected.scope,
        items=tuple(items),
        steer_texts=tuple(collected.steer_texts),
        injected_message_ids=tuple(injected),
        skipped_message_ids=tuple(skipped),
    )


def build_steer_event(plan: InjectionPlan) -> UserSteerMessageEvent | None:
    """构造 steer 通知事件；本次没有 steer 原文时返回 None。

    事件契约与收敛前完全一致：``custom_event="UserSteerMessage"``、
    ``payload={"steer_messages": list[str]}``（用户原文，不含语义包装）。

    Args:
        plan: 注入计划。

    Returns:
        UserSteerMessageEvent 或 None。
    """
    if not plan.steer_texts:
        return None
    return UserSteerMessageEvent(
        session_id=plan.scope.session_id,
        run_id=plan.scope.run_id,
        payload={"steer_messages": list(plan.steer_texts)},
    )


def build_delivered_event(plan: InjectionPlan) -> AgentMailboxDeliveredEvent | None:
    """构造投递事件（只放摘要，不含邮件正文）；本次没有注入内容时返回 None。

    ``CustomEvent`` 在 event_buffer 中永不截断，故事件载荷必须在**写侧**限体积：
    这里只放条数、字符数与每条的 ``message_id`` / 类型 / 来源 / 紧急度 / 字符数。

    Args:
        plan: 注入计划。

    Returns:
        AgentMailboxDeliveredEvent 或 None。
    """
    if not plan.has_items:
        return None
    summary: dict[str, Any] = {
        "count": len(plan.items),
        "chars": sum(len(item.content) for item in plan.items),
        "steer_count": len(plan.steer_texts),
        "items": [
            {
                "message_id": item.message_id,
                "envelope_type": item.envelope_type.value,
                "source": item.source,
                "urgency": item.urgency.value,
                "chars": len(item.content),
            }
            for item in plan.items
        ],
    }
    return AgentMailboxDeliveredEvent(
        session_id=plan.scope.session_id,
        run_id=plan.scope.run_id,
        payload=summary,
    )
