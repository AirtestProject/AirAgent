# coding=utf-8
"""mailbox 对外的契约：信封模型、枚举、事件与可配置参数。

本模块是**纯 schema**：只定义项目其他部分（模型层 mixin、workflow、入站端点、事件落库）
需要的类型与常量，**不依赖 SQLAlchemy、不做任何 IO**。数据库结构与"DB 行 → 信封"的映射
在 :mod:`agent_mailbox.tables`，事务化读写状态机在 :mod:`agent_mailbox.store`。

信封类型固定为两类，实现与注释中只用 ``steer`` / ``message`` 指称：

- ``steer``：只承载"该会话存在待处理用户干预消息"这一事实，自身**不携带正文**；
  正文的事实源始终在 QA 后端，drain 时按既有流程拉取（consume-once）。
- ``message``：投递时内容即完整内容，入队后不可变，drain 时直接注入、不回源。

信封中**不包含、也不要求投递方声明任何信任级别字段**（本改动刻意移除了 ``trust``）。

来源标注（``source``）是**自由字符串、不设取值白名单**：缺省为
:data:`DEFAULT_MAILBOX_SOURCE`，不参与任何入队/消费/排序判定，只在注入阶段决定
**正文以什么语义包装进入上下文**（见 :mod:`agent_mailbox.inject` 的模板表），
另有一个取值被**唤醒门禁**读取：:data:`QA_AGENT_MAILBOX_SOURCE`（见
``agent_mailbox.wakeup``）。

唯一例外是 :data:`STEER_MAILBOX_SOURCE`（``steer``）：该取值与信封类型绑定，二者
互为条件——``envelope_type=steer`` 的信封来源恒被强制为 ``steer``（见
:class:`MailboxEnvelope` 的模型校验），而 ``message`` 信封**不允许**声明它（入站端点
直接 ``4xx`` 拒绝），因此"用户干预模板"只对 steer 信封可用。

``trigger_new_run`` 与信封类型的绑定关系同构：它只对 ``message`` 信封有意义，
``steer`` 信封恒被强制为 ``False``（同样在模型校验里），因此"空闲会话以邮件为输入
自动起新一轮 run"只可能由 ``message`` 信封触发（见 ``agent_mailbox.wakeup``）。
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from settings import get_settings
from settings.schema import MailboxSettings
from typing import Any

from agno.run.agent import CustomEvent, RunEvent
from pydantic import BaseModel, ConfigDict, Field, model_validator


# ---------------------------------------------------------------------------
# 可配置参数（契约的一部分：额度、长度、超时、租约、预算）
# ---------------------------------------------------------------------------

# 单条内容上限：262144 字节（256KiB，按 UTF-8 字节计）。入站超限直接拒绝，不截断。
# 该值同时是 DB 侧 CHECK 约束的兜底上限（见 agent_mailbox.tables）。
DEFAULT_MAX_CONTENT_BYTES = MailboxSettings().max_content_bytes
# 每会话未处理（pending + claimed）邮件上限。
DEFAULT_SESSION_QUOTA = MailboxSettings().session_quota
# 单次 drain 的整体兜底超时（秒）。超时视作本轮无邮件，不阻塞 run。
# 正常超时控制由分阶段预算承担（认领/收尾各设独立预算，steer 拉取由 httpx
# 客户端内部 2s 超时约束）；本值只兜底"未来新增未设界的 await"，默认值必须
# 大于"认领预算 + httpx 2s"，否则兜底定时器可能替代拉取的内部约束。
DEFAULT_DRAIN_TIMEOUT_SECONDS = MailboxSettings().drain_timeout_seconds
# drain 认领阶段（观测扫描 + 原子认领，DB 往返）的独立超时（秒）。
# 该阶段被取消是安全的：任何 consume-once 动作尚未发生，邮件停在 claimed
# 由租约回收（to_thread 内的同步事务仍会完成）。
DEFAULT_CLAIM_STAGE_TIMEOUT_SECONDS = MailboxSettings().claim_stage_timeout_seconds
# drain 收尾阶段（归还 + 确认，DB 往返）的独立超时（秒）。
# 该阶段被取消是安全的：注入已完成；最坏情况邮件停在 claimed 由租约回收。
DEFAULT_FINALIZE_STAGE_TIMEOUT_SECONDS = MailboxSettings().finalize_stage_timeout_seconds
# 认领租约时长（秒）。认领方崩溃后租约到期即可被重新认领（至少一次语义）。
DEFAULT_LEASE_SECONDS = MailboxSettings().lease_seconds
# 单次 drain 的条数预算与字符总量预算（超出部分留待后续安全点）。
DEFAULT_DRAIN_MAX_MESSAGES = MailboxSettings().drain_max_messages
DEFAULT_DRAIN_MAX_CHARS = MailboxSettings().drain_max_chars

# 观测：已认领但长时间未确认处理的邮件（租约被反复延长的异常信号）扫描阈值。
DEFAULT_STALE_CLAIM_SECONDS = MailboxSettings().stale_claim_seconds


def max_content_bytes() -> int:
    """单条内容上限（字节，UTF-8 计）。"""
    return get_settings().agent_mailbox.max_content_bytes


def session_quota() -> int:
    """每会话未处理邮件额度。"""
    return get_settings().agent_mailbox.session_quota


def drain_timeout_seconds() -> float:
    """单次 drain 的整体兜底超时（秒）。"""
    return get_settings().agent_mailbox.drain_timeout_seconds


def claim_stage_timeout_seconds() -> float:
    """drain 认领阶段（观测扫描 + 原子认领）的独立超时（秒）。"""
    return get_settings().agent_mailbox.claim_stage_timeout_seconds


def finalize_stage_timeout_seconds() -> float:
    """drain 收尾阶段（归还 + 确认）的独立超时（秒）。"""
    return get_settings().agent_mailbox.finalize_stage_timeout_seconds


def lease_seconds() -> int:
    """认领租约时长（秒）。"""
    return get_settings().agent_mailbox.lease_seconds


def drain_max_messages() -> int:
    """单次 drain 的条数预算。"""
    return get_settings().agent_mailbox.drain_max_messages


def drain_max_chars() -> int:
    """单次 drain 的字符总量预算。"""
    return get_settings().agent_mailbox.drain_max_chars


def stale_claim_seconds() -> int:
    """长时间停留在 claimed 状态的告警阈值（秒）。"""
    return get_settings().agent_mailbox.stale_claim_seconds


# ---------------------------------------------------------------------------
# 枚举
# ---------------------------------------------------------------------------


class EnvelopeType(str, Enum):
    """投递信封类型（仅两类，命名固定）。"""

    steer = "steer"
    message = "message"


class MailboxState(str, Enum):
    """邮件状态机：``pending → claimed(run_id, lease) → processed``。"""

    pending = "pending"
    claimed = "claimed"
    processed = "processed"


class MailboxUrgency(str, Enum):
    """紧急度，仅影响注入排序的次要维度（``steer`` 恒优先于 ``message``）。"""

    normal = "normal"
    high = "high"


class EnvelopeNotCreatedReason(str, Enum):
    """入站投递**未新建记录**的原因（仅在 ``created=false`` 时出现）。

    取值只描述"为什么没有新建"，不描述已有记录的生命周期——后者由响应中的 ``state``
    等事实字段表达，避免枚举随存储状态扩展而膨胀。
    """

    duplicate_key = "duplicate_key"
    """``message_id`` 已存在（键级幂等命中）：本次载荷未写入，已有记录保留首次载荷。"""

    session_merged = "session_merged"
    """``message_id`` 是新的，但该会话已有未处理的 ``steer`` 记录，被合并进它。"""


class IngestAction(str, Enum):
    """投递方收到 ``202`` 后应执行的下一步动作（``created`` 只表事实，成功与否看本字段）。

    取值语义见 :func:`resolve_ingest_action` 的映射表。
    """

    accepted = "accepted"
    """本次投递已被 mailbox 接管：投递方**视为成功**，不需要任何后续动作。"""

    retry = "retry"
    """本次投递未生效：退避后重投（当前键尚未落库，复用同一键或换新键都安全）。"""

    resend_new_key = "resend_new_key"
    """本次投递未生效且当前键已被占用：必须换新的 ``message_id`` 重投。"""

    key_conflict = "key_conflict"
    """``message_id`` 被别的会话或别的信封类型占用：换新键重投**并告警**。"""


# ---------------------------------------------------------------------------
# 入站响应契约：事实 → 投递方动作
# ---------------------------------------------------------------------------

# 入站响应的契约是"**事实**（created/reason/state/payload_matches/归属）+ **动作**（action）"：
# 事实由存储层给出且永远为真，动作只是事实的**标准映射**，便于投递方不必自行判断。
# 两者冲突时以事实为准（将来新增存储状态时，事实仍然是完整真相）。


def resolve_ingest_action(
    *,
    created: bool,
    envelope_type: EnvelopeType,
    reason: EnvelopeNotCreatedReason | None = None,
    state: MailboxState,
    payload_matches: bool = True,
    key_conflict: bool = False,
) -> IngestAction:
    """把入队事实映射为投递方的下一步动作（纯函数，无 IO）。

    映射表（每一行都只依赖服务端自己可知的事实）：

    ================================================  ==========================
    事实                                              动作
    ================================================  ==========================
    新建记录                                          ``accepted``
    命中键，记录属于别的会话/别的信封类型                ``key_conflict``
    被会话级合并（键未落库），记录仍 ``pending``         ``accepted``
    被会话级合并，记录已 ``claimed``                    ``retry``
    命中键，``steer``，记录 ``pending``                ``accepted``
    命中键，``steer``，记录 ``claimed``                ``retry``
    命中键，``steer``，记录 ``processed``              ``resend_new_key``
    命中键，``message``，载荷不等价                     ``resend_new_key``
    命中键，``message``，载荷等价                       ``accepted``
    ================================================  ==========================

    其中两处判定的理由必须保留在实现里：

    - ``steer`` 只承载"存在待处理干预"这一事实、**不存正文**，因此无法比较载荷，
      只能按记录的生命周期判定：``claimed`` 可能"已拉取过正文、尚未确认"，
      此时换新键重投是安全的（正文 consume-once，不会重复注入），而留在旧键上重投
      可能永远不带回新干预——故取保守的 ``retry``。
    - ``message`` 的内容入队后不可变，因此载荷是否等价决定"我的内容是否已在库中"：
      等价 ⇒ 内容已投递过（含"已 ``processed``"的重试）⇒ ``accepted``；
      不等价 ⇒ 旧内容会/已被注入而我的内容不会 ⇒ 必须换新键。

    Args:
        created: 本次是否新建了记录。
        envelope_type: 本次投递的信封类型。
        reason: ``created=false`` 时的原因。
        state: 结果所指向记录的状态（新建时为 ``pending``）。
        payload_matches: 本次载荷与已有记录是否等价（``steer`` 恒为 True）。
        key_conflict: 键命中但已有记录属于别的会话或别的信封类型。

    Returns:
        IngestAction: 投递方应执行的动作。
    """
    if created:
        return IngestAction.accepted
    if key_conflict:
        return IngestAction.key_conflict

    if reason is EnvelopeNotCreatedReason.session_merged:
        # 被合并说明本次键**没有落库**，故重投既不会覆盖也不会重复；
        # 记录仍 pending 时未来的 pull 会带走本次内容，已 claimed 则须退避重投。
        return (
            IngestAction.accepted
            if state is MailboxState.pending
            else IngestAction.retry
        )

    if envelope_type is EnvelopeType.steer:
        if state is MailboxState.processed:
            # 记录已消费完且不会再被认领：新干预可能已无信号承载，必须换新键。
            return IngestAction.resend_new_key
        return (
            IngestAction.accepted
            if state is MailboxState.pending
            else IngestAction.retry
        )

    if not payload_matches:
        return IngestAction.resend_new_key
    return IngestAction.accepted


# ---------------------------------------------------------------------------
# 来源标注
# ---------------------------------------------------------------------------

# 邮件来源标注（缺省值）：本能力最主要的投递方是**异步任务完成回调**。
# 来源是**自由字符串**：不设取值白名单，投递方可以标注任意来源（如 ``qa_backend``），
# 系统只负责记录、注入时按来源选择模板与审计，绝不依据它改变入队/消费语义——
# 消费门禁与排序只看 ``envelope_type`` 与 scope（见 agent_mailbox.sources）。
DEFAULT_MAILBOX_SOURCE = "async_task_callback"

# 平台（QA Agent 后端）自身消息的来源标注：``qa_agent``。与其它来源一样只是来源取值，
# 不参与入队 / 消费 / 排序判定；系统唯一读取它的语义是**唤醒门禁**：数字员工直连会话中，
# 这类消息不得被用作新一轮 run 的输入（见 ``agent_mailbox.wakeup``）。
QA_AGENT_MAILBOX_SOURCE = "qa_agent"

# ``steer`` 信封的来源保留取值：它不是"投递方是谁"，而是标记"这条邮件的正文是用户
# 中途干预消息"（正文由 drain 从 QA 后端拉回），注入时据此选用用户干预模板。
# 该取值与信封类型**互为条件**：
# - ``envelope_type=steer`` 的信封来源恒为该值（见 :class:`MailboxEnvelope` 的模型校验），
#   投递方在报文中声明的 source 一律被忽略；
# - ``message`` 信封不允许声明该值，入站端点直接 ``4xx`` 拒绝（否则外部内容可借它套上
#   "用户干预"语义）；消费侧另有兜底：``message`` 信封永不套用干预模板。
STEER_MAILBOX_SOURCE = "steer"


# ---------------------------------------------------------------------------
# 会话标识口径
# ---------------------------------------------------------------------------


def mailbox_session_id(raw_session_id: str | None) -> str | None:
    """把 Agent 侧的 session 标识归一为 mailbox 的目标会话标识（纯函数）。

    归一规则是**投递契约的一部分**：投递方按"启动 ``/runs`` 时的会话标识"投递，而消费侧
    拿到的是带后缀的 agent session（主 Agent 的 agentic loop 用
    ``{workflow_session_id}:loop``；数字员工直连会话沿用自身会话标识、不带员工后缀），
    因此一律取第一个冒号之前的部分。模型层 drain 与主 Agent 的 ``wait`` 工具必须共用
    这一处实现，否则会出现"工具探测到邮件、drain 却查另一个会话"的偏差。

    Args:
        raw_session_id: Agent 侧的原始 session 标识。

    Returns:
        str | None: 归一后的 mailbox 会话标识；缺失或解析为空时返回 ``None``，
        调用方据此不发起任何查询。
    """
    if not raw_session_id:
        return None
    normalized = str(raw_session_id).split(":")[0].strip()
    return normalized or None


# ---------------------------------------------------------------------------
# 信封模型
# ---------------------------------------------------------------------------


def _utcnow_default() -> datetime:
    """当前 UTC 时间（信封默认 ``created_at``）。"""
    return datetime.now(timezone.utc)


class MailboxEnvelope(BaseModel):
    """一条 mailbox 邮件（信封 + 状态机字段）。

    该模型同时用于入队写侧与读取出侧：``state`` / ``claimed_run_id`` / ``lease_until``
    / ``processed_run_id`` / ``processed_at`` 由存储层维护，调用方只关心其余字段。
    由 DB 行反序列化请用 :func:`agent_mailbox.tables.row_to_envelope`。
    """

    model_config = ConfigDict(extra="forbid")

    message_id: str
    """幂等键（唯一键名）：入队以它去重，重复投递不覆盖首次载荷。"""

    envelope_type: EnvelopeType
    session_id: str
    source: str = DEFAULT_MAILBOX_SOURCE
    """来源标注（自由字符串，缺省 ``async_task_callback``）；取值不受限制。

    决定注入时选用哪个语义模板。``envelope_type=steer`` 时恒被强制为
    :data:`STEER_MAILBOX_SOURCE`（见下方模型校验）；反之该取值不允许出现在
    ``message`` 信封上（入站端点拒绝，消费侧也不会因此套用干预模板）。
    """

    urgency: MailboxUrgency = MailboxUrgency.normal
    content: str | None = None
    """``message`` 必填且不可变；``steer`` 恒为 None（正文事实源在 QA 后端）。"""

    trigger_new_run: bool = True
    """该邮件在目标会话**当前轮次已结束**时，是否以自己为输入自动触发新一轮 run。

    只对 ``envelope_type=message`` 有意义：``steer`` 信封在下方模型校验里被强制为
    ``False``（唤醒的语义是"会话空闲时把外部通知作为新一轮输入"，而 steer 的语义是
    "修正正在跑的 run"，空闲会话没有可修正的对象）。入站端点对 ``steer`` 报文中声明的
    该字段**忽略并记日志**（该字段不改变任何已声明语义，无需像保留来源那样 4xx 拒绝）。

    该字段随邮件持久化（库表列）：判定可能发生在入队之后很久（到达时会话忙碌、run
    收尾时才检查、或由后续投递再次触发检查），届时唯一的可信来源是库中记录。

    该字段**不参与**入站幂等载荷的比较（见 ``agent_mailbox.store._envelope_fingerprint``）：
    它不改变邮件内容，同一 ``message_id`` 的重投中它的差异不算"载荷不等价"，避免投递方
    只想补一个开关却被要求换新键重投。
    """

    payload: dict[str, Any] | None = None
    created_at: datetime = Field(default_factory=_utcnow_default)

    state: MailboxState = MailboxState.pending
    claimed_run_id: str | None = None
    lease_until: datetime | None = None
    processed_run_id: str | None = None
    processed_at: datetime | None = None

    @model_validator(mode="after")
    def _normalize_steer_envelope(self) -> "MailboxEnvelope":
        """归一 ``steer`` 信封的两个不变量：来源恒为 :data:`STEER_MAILBOX_SOURCE`、不参与唤醒。

        来源强制点放在契约模型的构造校验里（而不是只放在入站端点），原因是
        "steer 信封的来源是 steer" 是**信封自身的不变量**：端点、单测脚手架、
        未来任何进程内投递路径构造出的 steer 信封都必须满足它，否则注入模板会按
        投递方声明的来源走通用模板，把用户干预消息当作普通外部消息注入。

        ``trigger_new_run`` 同理为 steer 信封的不变量：唤醒（空闲会话以邮件为输入起一轮
        run）只对 ``message`` 有意义，steer 信封在任何构造路径下都不允许具备唤醒资格，
        否则 steer 正文会以"新一轮对话输入"的形态绕过 consume-once 的拉取语义。

        反向情形（``message`` 信封声明 ``steer`` 来源）**不在此处报错**：该模型也用于
        从库中行反序列化（``tables.row_to_envelope``），若在此抛错，历史数据会让读取与
        drain 直接失败。该情形由入站端点拒绝（4xx），消费侧再由
        :func:`agent_mailbox.inject.render_injection_text` 兜底（``message`` 永不套用干预模板）。

        Returns:
            MailboxEnvelope: 归一后的信封（原地返回 self）。
        """
        if self.envelope_type is EnvelopeType.steer:
            self.source = STEER_MAILBOX_SOURCE
            self.trigger_new_run = False
        return self


# ---------------------------------------------------------------------------
# 信封字段的读取口径
# ---------------------------------------------------------------------------

# ``payload`` 中异步任务标识的键名（投递契约的一部分，见 docs/agent-mailbox-api-guide.md）。
ENVELOPE_JOB_ID_KEY = "job_id"


def envelope_job_id(envelope: MailboxEnvelope) -> str | None:
    """取信封 ``payload`` 里的异步任务标识（``job_id``）。

    判定**只看 payload 是否带 ``job_id``，不绑定来源**：投递方标注的来源是自由字符串，
    异步任务通知既可能用缺省来源 ``async_task_callback``，也可能用别的来源（如
    ``qa_backend``，见 API 指南示例）；绑定来源会漏掉后者。

    本函数是"``payload.job_id`` 怎么读"的**唯一**实现：注入渲染
    （``agent_mailbox.inject``）与"通知已处理"回报（``agent_mailbox.async_job_confirm``）
    共用它，避免两处对"什么算有效标识"的判定漂移（例如一处去空白、另一处不去）。

    Args:
        envelope: 邮件信封。

    Returns:
        str | None: 去空白后的任务标识；``payload`` 缺失、不是字典、无该键、值为空或
        纯空白时返回 None（调用方据此省略标注段 / 跳过回报）。
    """
    payload = envelope.payload
    if not isinstance(payload, dict):
        return None
    raw = payload.get(ENVELOPE_JOB_ID_KEY)
    if raw is None:
        return None
    job_id = str(raw).strip()
    return job_id or None


# ---------------------------------------------------------------------------
# 事件契约
# ---------------------------------------------------------------------------


@dataclass
class UserSteerMessageEvent(CustomEvent):
    """用户中途干预（steer）消息事件。

    用于在模型响应流中通知前端"已注入用户 steer 消息"，并携带本次注入的每条 steer 文本。
    steer 对模型决策的实际影响来自已追加到 messages 的 user 消息，
    本事件仅作 UI 反馈与审计记录，**不应**写入 run_response.content。

    迁移说明：本类随 steer 收敛迁址至此。
    **迁址不改契约**：``custom_event`` 取值与 ``payload`` 形状一律不变。

    设计要点：
    - 继承 agno 的 ``CustomEvent``（属于 ``RunOutputEvent`` 联合类型），
      使其在 agent / team 的事件处理 ``isinstance`` 检查中被识别为可透传事件，
      从而正确 bubble up、写入 event_buffer 并持久化。
    - 显式声明 ``custom_event`` 与 ``payload`` 为 dataclass 字段，
      确保 ``to_dict()``（基于 ``dataclasses.asdict``）能完整序列化，
      避免 agno 通用 ``CustomEvent`` 动态 ``setattr`` 字段在序列化时丢失。
    - steer 文本放在 ``payload`` 字段（``{"steer_messages": list[str]}``）而非继承的
      ``content`` 字段：team 事件处理（``team/_response.py``）会对非终端且 ``content``
      为 str 的事件执行 ``run_response.content += event.content``，若用 ``content`` 承载
      steer 文本会污染 team 最终回答；改用 ``payload`` 并保持 ``content=None``
      可绕过该拼接逻辑。
    - ``payload["steer_messages"]`` 保留每条 steer 的原始文本（list[str]），不做 ``\\n``
      拼接，便于前端逐条渲染与审计按条追溯。

    Attributes:
        custom_event: 自定义事件子类型标识，固定为 ``"UserSteerMessage"``。
        payload: 本次注入的 steer 信息，结构为 ``{"steer_messages": list[str]}``，
            其中每个元素为一条用户中途干预消息。
    """

    event: str = RunEvent.custom_event.value
    custom_event: str = "UserSteerMessage"
    payload: dict[str, str] | None = None


AGENT_MAILBOX_DELIVERED_CUSTOM_EVENT = "AgentMailboxDelivered"


@dataclass
class AgentMailboxDeliveredEvent(CustomEvent):
    """mailbox 邮件投递（注入上下文）事件。

    每次模型层 drain 成功把邮件注入上下文后产出，用于前端展示与落库审计。
    事件只在模型层的 drain 内产出，**不得**出现在工具 yield 路径上
    （否则会被 ``str(item)`` 拼进工具输出内容）。

    设计要点：
    - 与 :class:`UserSteerMessageEvent` 同理，``custom_event`` 与 ``payload`` 必须显式
      声明为 dataclass 字段，否则 ``to_dict()`` 会丢失动态属性、DB 二次落库后字段消失；
    - ``content`` 保持 ``None``：``CustomEvent`` 在 event_buffer 中永不截断，
      把邮件正文塞进事件会让单条事件随邮件体积无界增长；因此 ``payload`` 只放摘要
      （条数、各条 ``message_id`` / 类型 / 来源、字符数），正文只进 ``messages``；
    - ``__str__`` 返回空串，避免事件被字符串化时把摘要带进无关的输出拼接。

    Attributes:
        custom_event: 自定义事件子类型标识，固定为 ``"AgentMailboxDelivered"``。
        payload: 本次投递摘要，形如
            ``{"count": int, "chars": int, "items": [{"message_id", "envelope_type",
            "source", "urgency", "chars"}]}``。不含邮件正文。
    """

    event: str = RunEvent.custom_event.value
    custom_event: str = AGENT_MAILBOX_DELIVERED_CUSTOM_EVENT
    payload: dict[str, Any] | None = None

    def __str__(self) -> str:
        # 摘要只进 payload；字符串化一律返回空串，避免被任何下游拼接逻辑带出。
        return ""
