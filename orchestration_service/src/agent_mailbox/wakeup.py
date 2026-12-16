# coding=utf-8
"""mailbox 空闲会话唤醒：判定、原子占位、先落库再消费，以及脱离请求驱动新一轮 run。

## 为什么这个模块在 ``agent_mailbox`` 包内

唤醒的**触发源**是 mailbox 邮件（读 ``trigger_new_run``、认领资格、渲染文本），因此它天然
是包内最上层的一个模块（依赖方向与 ``inject`` / ``reconcile`` 同向：只依赖 ``schema`` /
``store`` / ``sources`` / ``inject``）。它与包内其它模块的唯一差别是**需要宿主注入执行入口**
（:class:`WakeupHost.runner`）：驱动一轮 workflow run 必须由 workflow 层提供，MUST NOT 在此
import ``workflow.orchestration_workflow``——否则会形成
``orchestration_workflow → agent_mailbox.wakeup → orchestration_workflow`` 的环形导入。
「谁提供 run 实例」由调用方（``full_app`` 注入的 ``orchestrator``、workflow 收尾处的
``self``）决定，本模块只负责判定、占位与收口。

## 需求与语义

`message` 信封带 ``trigger_new_run``（默认 True，见 ``agent_mailbox.schema``）：当目标会话
**当前轮次已结束**时，把该邮件的**渲染文本**（与运行中注入同一套模板，见
``agent_mailbox.inject.render_injection_text``）作为新一轮对话的输入自动起一轮 run。
需要旧行为（排队等下一次 run）的投递方显式传 ``trigger_new_run=false``。

## 唤醒门禁：数字员工直连会话中的平台消息不唤醒

来源为 :data:`agent_mailbox.schema.QA_AGENT_MAILBOX_SOURCE`（``qa_agent``）的邮件在
**数字员工直连会话**中 MUST NOT 被用作唤醒输入：唤醒 run 走常规路由，会按会话数据重新解析
为直连路由并以该邮件内容为指令调起数字员工——即"凭空通知数字员工跑一轮"，无业务意义且产生
费用（用户明确的业务要求）。这类邮件在直连会话里也没有别的消费者（直连 run 不过主 Agent 的
模型层 drain），故命中时**就地标记 ``processed`` 视为已忽略**（不重复探测、不占用会话未处理
额度），并继续寻找下一封可唤醒邮件（忽略一封不得挡住其后真实需要唤醒的异步任务结果）。

"该会话是否直连"直接读**路由步骤 ``resolve_digital_workers`` 的结果**（会话最近一轮常规 run
的 ``is_direct_routing``，见 :func:`_session_direct_route`）：路由规则（几个员工算直连、检查点
恢复与后置处理轮的覆盖）在 workflow 层只有一份实现，本模块只消费其结果，MUST NOT 自行推断。

三个入口共用同一实现（差异只在"会话占用"的取得方式与调用位置）：

- :func:`trigger_from_ingest`：入站投递触发。会话必须**当前空闲**，靠
  ``session_activity.mark_active(..., only_if_idle=True)`` 的**原子占位**与并发触发互斥；
  触发的 run 用 ``orchestrator.deep_copy()`` 的执行入口（副本隔离，与 ``/runs`` 每请求
  ``deep_copy`` 同一取向）。
- :func:`trigger_before_session_release`：run 尾部触发，调用点在执行体注销会话占用
  （``release_active``）**之前**。此时"本 run 仍占着会话"是**已知事实**而非竞态，故用
  ``only_if_idle=False`` 直接占位——必须在自身注销之前写入新 run 的占用，否则两者之间会
  出现"谁都不占用"的空档。
- :func:`trigger_after_session_release`：占用释放**之后**触发，调用点是执行体的统一退出
  钩子（``OrchestrationWorkflow._aunregister_and_maybe_wakeup``）。此时会话已重新交给
  其它触发者竞争，故只能用 ``only_if_idle=True`` 的原子占位；**抢输（``session_active``）
  是正常结果而非失败**——赢家（通常是同一瞬间的入站触发）会在它那轮 run 的安全点把这封
  邮件一并消费掉。

### 为什么收尾必须"两段式"（改动本模块前必读）

收尾期间到达的邮件有两种时刻，必须由两段判定接力覆盖，缺一段就漏：

- **释放之前到达**：入站触发因"会话仍被占用"必然失败（``only_if_idle=True`` 占位不成功），
  只能由 run 尾部那段（强制占位）接住；
- **释放之后到达**：此时入站触发的原子占位能成功（会话已空闲），它自己会起一轮——这正是
  第二段存在的意义：把判定时点推到占用释放**之后**，使任何到达时刻都至少落进两段之一，
  而不是落进"本 run 已结束、新 run 又起不来"的缝里。

由此得到三条**禁止回退**的约束：

1. 两段都必须做**现场探测**（:func:`probe_triggerable`）。沿用"更早时刻算出的结论"
   （例如读某个只读步骤落库的判定快照）会把缝重新引回来——快照只代表**探测那一刻**的
   事实，而探测到释放之间还夹着最后几步、cleanup 与整轮内联 post-run run，可达分钟级。
2. 第二段的判定必须**晚于** ``session_activity.release_active``。早于它则
   ``only_if_idle`` 必然失败，该段退化成恒不触发（等于没有第二段）。
3. 第二段用的 ``session_id`` 必须与登记占用时（``mark_active``）**同一取值**，否则空闲
   判定读的是另一个 key，闸门整体失效。

## 不丢与不重（改动本模块前必读）

1. **"先落库再消费"**：先把渲染文本写进**预置的 run 行**（``input``）并落库，成功后才把
   邮件标记 ``processed``。``processed`` 的语义是"内容已随某轮 run 上下文持久化"，而唤醒
   run 的正文不是经 drain 注入的（框架要到 run 结束/暂停/取消才保存 run 行，异常失败甚至
   永不落库），因此只有预置成功才能兑现该语义。预置失败 ⇒ **既不标记也不启动**（邮件留在
   mailbox 由后续路径消费），绝不制造"标记了却没有任何痕迹"的丢信窗口。该语义唯一的例外是
   唤醒门禁的**主动忽略**（见上，正文有意丢弃、并写可识别的归属标记）。
2. **不重（尽力而为，不是硬保证）**：邮件被标记 ``processed`` 后不会再被 drain 认领，因此
   通常不会与"运行中注入"重复；同一封邮件只可能成为一个新 run 的输入（占位串行化 + 唤醒
   输入只取一封，见下）。**例外**：确认（``mark_processed``）排在提交驱动任务**之后**（理由
   见第 4 条），故"该 run 的 T0 drain 抢在确认落地之前认领到同一封邮件"以及"确认失败"两种
   情形会让内容出现两次（一次作为该 run 的 ``input``、一次作为注入消息）。这两条都是刻意
   保留的容忍路径——失效方向是"宁重不丢"。
3. **一次唤醒只取一封邮件**：取**最早创建**的一封作为输入，其余待处理邮件交给该新 run 的
   安全点 drain 按既有预算/合并语义消费——唤醒只负责"让会话醒过来"，不重新实现 drain。
4. **提交驱动任务先于确认邮件**（顺序不可换）：预置 run 行（第 1 条）已经兑现了"内容已持久
   化"，确认只是记账。而**取消只会落在 ``await`` 上**：若确认排在提交之前，外部给它设的超时
   或调用方取消恰好落在确认那一步，就会出现"邮件已 ``processed``、却没有任何 run 会消费
   它"——内容只留在没人驱动的预置行里，probe 也不再返回它（丢信，违反第 1 条的本意）。提交
   在前则最坏落在确认上时驱动任务已在跑，内容随该 run 的 ``input`` 交付，行也由 ``_adrive``
   收口。代价就是第 2 条列出的重复窗口，方向正确（宁重不丢）。

## 失败即降级

判定与驱动的任何失败都只记日志：入站 202 语义与响应时延不变，run 收尾不受影响（调用方
获取异常一律由本模块内部遏制）。触发成功后另行**通知平台**"该会话已开始新一轮 run"
（``utils.run_notification.notify_new_run``，fire-and-forget）：唤醒 run 不是请求方发起的，
不通知平台它就不知道这一轮在跑；通知失败不影响驱动。驱动过程中的异常与提前中断通过
``finalize_run_row`` 把仍为 ``running`` 的 run 行收口为终态并落库，
``session_activity.release_active`` 在 ``finally`` 中执行（占用靠 TTL 兜底，不依赖本模块
一定被执行）。

**占位所有权**：占位成功之后、``create_task`` 成功之前若发生异常或取消（调用方被取消、
外部给这一段设了超时等），本模块**就地释放占位**（见 ``_atrigger_inner`` 的
``drive_submitted`` 逻辑）。不释放的话，这条标记会一直占着会话直到 TTL 到期，最坏表现是
"该会话在一小时内不再被唤醒"——沉默且难以定位。所有权在 ``create_task`` 成功后交给
驱动任务（由 ``_adrive`` 的 ``finally`` 释放）。

**暂停语义**：唤醒 run 以 ``paused`` 归还执行权（HITL）时会话仍在等待人工介入，驱动收尾
必须保留占用成员（``release_active(..., paused=True)``），不能按默认路径移除——否则暂停
会话会被后续入站触发判成空闲，起新一轮 run 与待续跑任务并发写同一会话。agno 3.1.2 的
前台执行循环在暂停点只 yield step 级暂停事件（``StepPaused`` / ``StepExecutorPaused`` 等），
不合成 ``WorkflowPaused``，故 ``_adrive`` 把这些事件也作为"本轮已暂停"的判据。

**终态归属**：``_adrive`` 消费的流里混有内联 post-run 子工作流的事件，终态/暂停事件必须
按 ``event.run_id == run_id`` 过滤后才能影响本轮收口，否则子工作流的终态会覆盖父 run 的
事件流状态（DB 行因父 run 已终态而不改写，形成 DB 与 ``/resume`` 不一致）。

**孤儿行**：同一条取消路径上，预置行可能已经落库（取消恰好落在它的保存上）而没有驱动任务
会去收口它，该行会永久停在 ``running``。预置的**写后校验失败**也有同样风险（写成功、
校验读失败时行已落库但没有驱动任务），两者都按"未提交"处理。故释放占位之前紧跟一次
best-effort ``finalize_run_row(error)``——行不存在时它本身是空操作（"不改写就绝不保存"），
因此无需也**无法**可靠判断那一次预置是否真的写进去了。

预置的线程卸载不会扩大这个窗口：``workflow.run_persistence.asave_workflow_run`` 在同步
DB 下用 shield 保护工作线程写入，调用方被取消时先等写入提交再把取消传出（见该模块
docstring）。因此这里的收口读取保证发生在预置写入之后，不会出现"收口时行还不存在、
随后线程才写入"的孤儿行；只有进程收尾的二次取消例外。
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from functools import partial
from typing import Any, AsyncIterator, Awaitable, Callable, Mapping
from uuid import uuid4

from agno.run.base import RunStatus
from agno.utils.log import log_info, log_warning

from agent_mailbox import store
from agent_mailbox.inject import render_injection_text
from agent_mailbox.schema import (
    DEFAULT_MAILBOX_SOURCE,
    QA_AGENT_MAILBOX_SOURCE,
    EnvelopeType,
    MailboxEnvelope,
    envelope_job_id,
    session_quota,
)
from agent_mailbox.sources import confirm_delivery, is_claimable_now
from schema.workflow_events import TRIGGER_SOURCE_MAILBOX
from utils import session_activity
from utils.event_stream import acomplete_run, get_run_event_stream
from utils.run_notification import notify_new_run
from utils.run_row import finalize_run_row, precreate_run_row
from utils.session_run_trigger import (
    discard_session_run_trigger,
    register_session_run_trigger,
)
from utils.session_state import resolve_project_from_session
from workflow.run_persistence import afinalize_workflow_run, asave_workflow_run

# 预置 run 行 metadata 里的唤醒标记键：使"这轮 run 由信箱邮件触发"在运行期间即可按
# run_id 识别（不新增自定义事件，避免再引入一条事件三写与落库恢复链路）。
MAILBOX_WAKEUP_MARKER_KEY = "mailbox_wakeup"

# 数字员工直连会话中**不参与唤醒**的来源：平台自身消息（``qa_agent``）。
# 命中时邮件被就地标记 ``processed`` 视为已忽略（理由与语义见模块 docstring）。
_IGNORED_SOURCES_IN_DIRECT_SESSION = frozenset({QA_AGENT_MAILBOX_SOURCE})

# 平台通知的触发来源标注（当前只进日志，不进请求体）：邮箱来源名面向投递方（异步任务结果用
# ``async_task_callback``，平台自身消息用 ``qa_agent``），日志里统一记为 ``async_task``——
# 这两类来源在业务上是同一件事（平台侧的异步任务驱动了一轮新会话）。其余来源原样透传。
_NOTIFY_TRIGGER_SOURCE_ALIASES = {
    DEFAULT_MAILBOX_SOURCE: "async_task",
    QA_AGENT_MAILBOX_SOURCE: "async_task",
}

# 数字员工路由步骤名（与 workflow 层的 ``STEP_RESOLVE_DIGITAL_WORKERS`` 同名）与路由结果里
# 被读取的两个键。**唤醒门禁只看路由结果**，不按会话数据里的员工清单自行推断"几个员工算
# 直连"——那会是路由规则的第二份实现。本模块 MUST NOT 依赖 workflow 层（见模块 docstring），
# 故此处以字面值声明步骤名与键名；路由结果的形状由
# ``workflow.orchestration_workflow.DigitalWorkerRoute`` 定义。
_ROUTE_STEP_NAME = "resolve_digital_workers"
_ROUTE_DIRECT_KEY = "is_direct_routing"
_ROUTE_POST_RUN_KEY = "from_post_run_hook"

# "已被忽略"写入 ``processed_run_id`` 的前缀。该列的语义是"确认归属的 run 标识"，而忽略
# 不是任何 run 的行为，故写入 ``ignored:{source}`` 这种可识别的合成值：排查时无需反查 run
# 即可区分"被主动忽略"与"被某轮 run 消费"。
_IGNORED_RUN_ID_PREFIX = "ignored:"

# 框架 workflow 终态事件 → 收口写入的 run 状态（口径与 ``post_run.hook`` 的同名映射一致：
# 那里收口 post-run 嵌套 run，这里收口唤醒 run）。正常结束时 run 自己已落真实终态，收口
# 因"仅当该行仍为 running/pending 才改写"而成为幂等无操作。
_TERMINAL_EVENT_TYPES = frozenset(
    {"WorkflowCompleted", "WorkflowError", "WorkflowCancelled", "WorkflowPaused"}
)
_FINALIZE_STATUS_BY_TERMINAL_EVENT = {
    "WorkflowCompleted": RunStatus.completed,
    "WorkflowCancelled": RunStatus.cancelled,
    "WorkflowPaused": RunStatus.paused,
    "WorkflowError": RunStatus.error,
}

# 前台执行循环里的暂停事件：它们代表**本轮 run 已以 paused 归还执行权**。
# agno 3.1.2 只在 background 生产者里合成 ``WorkflowPaused``（见框架
# ``Workflow._arun_background_stream``），前台 ``_aexecute_stream`` 在 HITL 暂停点
# 直接 yield step 级暂停事件后 return，没有 WorkflowPaused。唤醒 run 走前台流，
# 若只认 Workflow* 终态，HITL 暂停会被误收口成 error 并在 finally 释放掉暂停占用
# （见 ``_adrive``）。这些事件只在 ``run_id`` 归属本 run 时才作为暂停判据。
_PAUSED_EVENT_TYPES = frozenset(
    {
        "StepPaused",
        "StepExecutorPaused",
        "StepOutputReview",
        "RouterPaused",
        "ConditionPaused",
    }
)

# 驱动被提前中断（未收到终态事件）时收口写入的原因。
_INTERRUPTED_REASON = "唤醒 run 驱动被提前中断，未收到终态事件"

# 占位/预置之后、驱动任务提交之前就被中断（取消 / 异常）时收口写入的原因：该 run 从未被
# 驱动，若预置行已落库则必须写终态，否则它会永久停在 ``running``。
_NOT_SUBMITTED_REASON = "唤醒未提交驱动任务即被中断，预置 run 行收口"

# 预置未通过写后校验时收口写入的原因。校验失败不等于"没写进去"：写成功但校验读失败
# 也会走到这里，行可能已落库却没有驱动任务会收口它，故按未提交处理。
_PRECREATE_FAILED_REASON = "唤醒预置 run 行未通过校验，收口可能已写入的孤儿行"

# 探测扫描余量：未处理邮件数受会话额度约束，这里在额度之上再放一点余量，覆盖
# "额度配置被调小后历史存量仍偏大"的情形（探测只读，多扫无害）。
_SCAN_SLACK = 10

# 脱离请求驱动的任务强引用集合：避免任务被 GC 提前回收（与 agno background producer 的
# ``_workflow_background_tasks`` 同一取向）。
_wakeup_tasks: set[asyncio.Task[Any]] = set()


@dataclass(frozen=True)
class WakeupDecision:
    """一次唤醒判定的结果（供日志、单测与调用方断言）。

    Attributes:
        triggered: 是否**已提交启动**新一轮 run。
        reason: 判定结果的原因码（``triggered`` / ``no_triggerable_mail`` /
            ``session_active`` / ``session_missing`` / ``precreate_failed`` 等）；
            唤醒门禁相关的原因码为 ``direct_worker_platform_message_ignored``
            （直连会话中的平台消息已按忽略处理）与 ``ignore_failed``（忽略写库失败）。
        message_id: 作为唤醒输入的邮件幂等键；未触发时为 None。
        run_id: 新 run 的标识；未触发时为 None。
        input_text: 该 run 的输入（渲染文本）；未触发时为空串。
    """

    triggered: bool
    reason: str
    message_id: str | None = None
    run_id: str | None = None
    input_text: str = ""
    metadata: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class _WakeupProbe:
    """一次"取唤醒输入"的探测结果（含门禁忽略的记账）。

    Attributes:
        envelope: 可作为唤醒输入的邮件；无可用邮件时为 None。
        session: 为判定唤醒门禁而读取的会话（未读取时为 None）；调用方复用它，
            避免同一次触发里重复读会话。
        ignored_message_ids: 本次因唤醒门禁被**忽略**（标记 ``processed``）的邮件幂等键，
            按忽略顺序排列；供日志、原因码与单测断言。
        ignore_failed: 忽略写库是否失败（True 表示本次唤醒因"忽略未生效"而放弃）。
    """

    envelope: MailboxEnvelope | None = None
    session: Any = None
    ignored_message_ids: tuple[str, ...] = ()
    ignore_failed: bool = False


@dataclass(frozen=True)
class WakeupHost:
    """宿主注入给唤醒模块的能力集合。

    Attributes:
        aget_session: 异步读取 workflow 会话的入口（``(session_id=...)``）；既用于判定
            "会话是否存在"（不存在则不触发），也用于 run 行预置与收口。
        asave_run: 异步保存**单个 run 行**的入口（``(run, *, session_id, user_id=None)``），
            生产路径注入 ``workflow.run_persistence.asave_workflow_run`` 的偏函数
            （同步 DB 下把写库移入线程，避免阻塞事件循环）。agno 3.x 起 run 独立落
            runs 表，只保存 session 行会静默丢掉预置行与收口结果。注意框架
            ``Workflow.asave_run`` 会捕获底层写库异常（只记 warning），预置是否成功由
            ``utils.run_row.precreate_run_row`` 的写后校验判定，不能只看该调用是否抛异常。
        runner: **无参工厂**，返回驱动新一轮 run 的可调用（签名与
            ``OrchestrationWorkflow.arun`` 一致）；做成工厂是为了在真正驱动时才取/建执行
            实例（``deep_copy`` 有成本，判定失败时不应付出）。
        mirror_event: 发布唤醒 run 的事件（``(run_id, event)``，可选）。agno 3.x 的执行
            循环不做传输，前台 ``arun`` 的每个事件都必须由消费方逐个发布，否则该 run
            的事件流为空、重连客户端读不到任何事件。
        workflow_id: 预置 run 行写入的 workflow id（缺省取宿主实例的 id）。
        workflow_name: 预置 run 行写入的 workflow name。
        accepts_new_run: 是否允许此刻启动新一轮（可选）。默认实现查优雅关闭闸门：
            draining 期间不起新 run（与"准入层保持拒绝新 run"的既有语义一致），
            否则唤醒 run 会被闸门拒成 FAILED，只留下噪声。
        afinalize_run: 数据库原子条件收口入口；未提供时跳过收口，绝不无条件保存。
    """

    aget_session: Callable[..., Awaitable[Any]]
    asave_run: Callable[..., Awaitable[None]]
    runner: Callable[[], Callable[..., AsyncIterator[Any]]]
    mirror_event: Callable[[str, Any], Awaitable[None]] | None = None
    workflow_id: str | None = None
    workflow_name: str | None = None
    accepts_new_run: Callable[[], bool] | None = None
    afinalize_run: Callable[..., Awaitable[bool]] | None = None


async def probe_triggerable(session_id: str | None) -> MailboxEnvelope | None:
    """只读探测：本会话当前是否有一封"可唤醒"邮件（不消费、不改变任何状态）。

    判定口径（与触发判定、run 收尾的检查步骤共用，避免两处漂移）：

    1. 是 ``message`` 信封（``steer`` 在契约层已被强制关闭，这里再兜一层）；
    2. ``trigger_new_run`` 为真；
    3. 当前**可被认领**（``pending``，或 ``claimed`` 且租约已过期）——租约仍有效的
       ``claimed`` 正被某个 run 处理，抢作唤醒输入会让同一内容在会话历史里出现两份。

    命中多封时返回**最早创建**的一封（``peek`` 已按 ``created_at`` 升序返回）。

    Args:
        session_id: 目标会话标识。

    Returns:
        MailboxEnvelope | None: 可作为唤醒输入的邮件；无（或探测失败）时返回 None。
    """
    if not session_id:
        return None
    try:
        pending = await store.peek(
            session_id=session_id,
            limit=session_quota() + _SCAN_SLACK,
            envelope_types=[EnvelopeType.message],
        )
    except Exception as exc:  # noqa: BLE001 - 探测失败按"无可唤醒邮件"降级
        log_warning(f"mailbox 唤醒探测失败 session_id={session_id}: {exc}")
        return None
    for envelope in pending:
        if envelope.envelope_type is not EnvelopeType.message:
            continue
        if not envelope.trigger_new_run:
            continue
        if not is_claimable_now(envelope):
            continue
        return envelope
    return None


def _run_direct_route(run: Any) -> bool | None:
    """该 run 的路由结果是否为直连（``True`` / ``False``；无路由结果时 ``None``）。

    只读 ``resolve_digital_workers`` 步骤的输出，不推断路由规则本身。结果有两种形态：
    运行期对象里是 ``DigitalWorkerRoute`` 模型实例，落库/回放后是 dict（agno 的
    ``StepOutput.to_dict`` 对 BaseModel 内容做 ``model_dump(mode="json")``），故两种都读。

    后置处理（post-run）轮的 ``is_direct_routing`` 是 **run 级覆盖**（恒为直连其所跑员工），
    不代表会话路由，按"无路由结果"处理（由调用方继续看更早一轮）。

    形状不符（缺键 / 脏值 / 步骤未执行）同样按"无路由结果"处理：宁可照旧唤醒，也不误判成直连。
    """
    for step_result in getattr(run, "step_results", None) or []:
        if getattr(step_result, "step_name", None) != _ROUTE_STEP_NAME:
            continue
        content = getattr(step_result, "content", None)
        if isinstance(content, Mapping):
            direct = content.get(_ROUTE_DIRECT_KEY)
            post_run = content.get(_ROUTE_POST_RUN_KEY)
        else:
            direct = getattr(content, _ROUTE_DIRECT_KEY, None)
            post_run = getattr(content, _ROUTE_POST_RUN_KEY, None)
        if post_run:
            return None
        return direct if isinstance(direct, bool) else None
    return None


def _session_direct_route(session: Any) -> bool:
    """会话最近一轮**带路由结果**的常规 run 是否为"数字员工直连"。

    判定读 ``resolve_digital_workers`` 的**结果**（唤醒触发的新 run 走同一份路由解析），
    因此不存在"几个员工算直连"的第二份实现。

    取最近一轮：``runs`` 按时间升序，故从后向前取第一个带路由结果的 run。读不出任何路由结果
    （会话数据缺失、历史 run 未落该步骤输出、形状脏）时一律按"非直连"处理——失效方向是
    fail-open（照旧唤醒），绝不因判定失败把邮件标记忽略。
    """
    for run in reversed(getattr(session, "runs", None) or []):
        direct = _run_direct_route(run)
        if direct is not None:
            return direct
    return False


async def _aprobe_wakeup_input(host: WakeupHost, session_id: str) -> _WakeupProbe:
    """取本次唤醒的输入邮件：直连会话中的平台消息就地忽略后继续探测。

    为什么在这里逐封判定（而不是只判定探测到的第一封）：一次唤醒只把**最早的一封**邮件作为
    新 run 的输入，若最早那封正是"直连会话中的平台消息"，只放弃它会把它后面的可唤醒邮件
    （例如异步任务结果）一直挡在后面等不到触发。因此循环探测：命中忽略规则的邮件标记
    ``processed``（视为已忽略，其后的探测不会再返回它），随后继续找下一封。

    终止性：每轮只可能让一封邮件离开待处理集合（标记成功）或直接结束循环（标记失败、
    或该来源不参与唤醒门禁），不存在同一封邮件被反复判定的空转。

    Args:
        host: 唤醒宿主（提供会话读取）。
        session_id: 目标会话标识。

    Returns:
        _WakeupProbe: 唤醒输入邮件、为门禁判定读取的会话（未读取时为 None）与已忽略邮件键。
    """
    session: Any = None
    ignored: list[str] = []
    while True:
        envelope = await probe_triggerable(session_id)
        if envelope is None or envelope.source not in _IGNORED_SOURCES_IN_DIRECT_SESSION:
            return _WakeupProbe(
                envelope=envelope,
                session=session,
                ignored_message_ids=tuple(ignored),
            )
        if session is None:
            session = await host.aget_session(session_id=session_id)
        if not _session_direct_route(session):
            # 编排会话：该来源照旧可唤醒（本门禁只针对直连数字员工会话）。
            return _WakeupProbe(
                envelope=envelope,
                session=session,
                ignored_message_ids=tuple(ignored),
            )
        if not await _aignore_platform_message(envelope):
            # 忽略写库失败：邮件仍待处理且仍是探测到的第一封，本次放弃唤醒（不空转，
            # 也绝不把"忽略失败"降级成"照常唤醒"）。
            return _WakeupProbe(
                envelope=None,
                session=session,
                ignored_message_ids=tuple(ignored),
                ignore_failed=True,
            )
        ignored.append(envelope.message_id)


async def _aignore_platform_message(envelope: MailboxEnvelope) -> bool:
    """把"直连会话中的平台消息"标记 ``processed``（视为已忽略）。

    这是 ``processed`` 语义的**有意例外**：既有语义是"内容已随某轮 run 的上下文持久化"，而
    这类邮件不进入任何上下文，标记只为"不再被反复探测、不占用会话未处理额度"。因此归属标记
    写入可识别的合成值（``ignored:{source}``，见 :data:`_IGNORED_RUN_ID_PREFIX`）。

    Args:
        envelope: 待忽略的邮件。

    Returns:
        bool: 标记是否生效。失败时只告警并返回 False——调用方据此放弃本次唤醒（邮件停在
            ``pending``，后续触发会再次探测到它：宁可重复忽略，也不因忽略失败而误唤醒数字员工）。
    """
    try:
        await store.mark_processed(
            message_ids=[envelope.message_id],
            run_id=f"{_IGNORED_RUN_ID_PREFIX}{envelope.source}",
        )
    except Exception as exc:  # noqa: BLE001 - 忽略失败不影响唤醒判定
        log_warning(
            f"mailbox 唤醒忽略平台消息失败 message_id={envelope.message_id}: {exc}"
        )
        return False
    log_info(
        f"mailbox 唤醒跳过：直连数字员工会话忽略平台消息 "
        f"message_id={envelope.message_id} source={envelope.source}"
    )
    return True


async def probe_wakeup(session_id: str | None) -> WakeupDecision:
    """只读探测（供 run 收尾的检查步骤使用）：本会话此刻是否有可唤醒邮件。

    只做判定、不消费、不启动任何 run，因此可以安全地挂在 workflow 步骤里。

    Args:
        session_id: 目标会话标识。

    Returns:
        WakeupDecision: ``triggered`` 表示"有可唤醒邮件"；``reason`` 为
            ``triggerable_mail`` / ``no_triggerable_mail`` / ``store_unavailable`` /
            ``missing_session_id``；``message_id`` 为命中的邮件键。
    """
    if not session_id:
        return WakeupDecision(False, "missing_session_id")
    if not store.is_available():
        return WakeupDecision(False, "store_unavailable")
    envelope = await probe_triggerable(session_id)
    if envelope is None:
        return WakeupDecision(False, "no_triggerable_mail")
    return WakeupDecision(
        True, "triggerable_mail", message_id=envelope.message_id
    )


async def trigger_from_ingest(
    orchestrator: Any,
    session_id: str | None,
) -> WakeupDecision:
    """入站投递触发的唤醒（会话需当前空闲）。

    调用方（``agent_mailbox.api`` 的入站端点）以 fire-and-forget 方式调用：本函数**不**
    等待新 run 执行完成，只完成"判定 + 占位 + 预置 + 标记 + 提交驱动"。任何异常都被遏制
    在本模块内，绝不影响投递响应。

    Args:
        orchestrator: 编排 workflow 实例（只用于取会话读写入口与构造 run 执行入口；
            真正驱动时用 ``deep_copy()`` 副本，避免与共享单例的运行期状态互相影响）。
        session_id: 目标会话标识。

    Returns:
        WakeupDecision: 判定与启动结果。
    """
    host = WakeupHost(
        aget_session=orchestrator.aget_session,
        asave_run=partial(asave_workflow_run, orchestrator),
        afinalize_run=partial(afinalize_workflow_run, orchestrator),
        runner=lambda: orchestrator.deep_copy().arun,
        mirror_event=_default_mirror_event,
        workflow_id=getattr(orchestrator, "id", None),
        workflow_name=getattr(orchestrator, "name", None),
    )
    return await _atrigger(host, session_id, only_if_idle=True, source="ingest")


async def trigger_before_session_release(
    orchestrator: Any,
    session_id: str | None,
) -> WakeupDecision:
    """run 尾部触发：执行体**尚未**注销会话占用，本 run 天然独占会话。

    调用点是执行体的收尾链、``release_active`` 之前（``OrchestrationWorkflow`` 的
    ``_amaybe_wakeup_in_run_tail``）。与另两个入口的差异：这里用
    ``only_if_idle=False`` 直接占位——"本 run 还占着会话"是已知事实，若改用空闲判定则
    必然失败。

    必须与 :func:`trigger_after_session_release` 配套使用：本段只覆盖"调用本段之前到达"
    的邮件，其后到达的由第二段（以及占用释放后的入站触发）接住，两者缺一即留下缝（见模块
    docstring 的"为什么收尾必须两段式"）。

    Args:
        orchestrator: 编排 workflow 实例（收尾中；同时作为新 run 的执行宿主）。
        session_id: 目标会话标识，**必须与登记会话占用时的取值一致**。

    Returns:
        WakeupDecision: 判定与启动结果。
    """
    host = WakeupHost(
        aget_session=orchestrator.aget_session,
        asave_run=partial(asave_workflow_run, orchestrator),
        afinalize_run=partial(afinalize_workflow_run, orchestrator),
        runner=lambda: orchestrator.arun,
        mirror_event=_default_mirror_event,
        workflow_id=getattr(orchestrator, "id", None),
        workflow_name=getattr(orchestrator, "name", None),
    )
    return await _atrigger(host, session_id, only_if_idle=False, source="run_tail")


async def trigger_after_session_release(
    orchestrator: Any,
    session_id: str | None,
) -> WakeupDecision:
    """占用释放**之后**的触发：会话已重新可被任何触发者竞争，故只能用空闲原子占位。

    调用点是执行体的统一退出钩子（``OrchestrationWorkflow._aunregister_and_maybe_wakeup``，
    在 ``release_active`` 之后），它同时服务首跑与 HITL 续跑的退出路径。

    抢输（``session_active``）是**正常结果**：同一瞬间的入站触发先占位成功时，它起的那轮
    run 会在安全点消费本封邮件；此时本段什么都不做，绝不强制占位（强制会与赢家并发写同一
    会话）。

    Args:
        orchestrator: 编排 workflow 实例（执行体已退出；同时作为新 run 的执行宿主）。
        session_id: 目标会话标识，**必须与登记会话占用时的取值一致**。

    Returns:
        WakeupDecision: 判定与启动结果；未触发时 ``reason`` 为 ``session_active`` /
            ``no_triggerable_mail`` 等（见 :class:`WakeupDecision`）。
    """
    host = WakeupHost(
        aget_session=orchestrator.aget_session,
        asave_run=partial(asave_workflow_run, orchestrator),
        afinalize_run=partial(afinalize_workflow_run, orchestrator),
        runner=lambda: orchestrator.arun,
        mirror_event=_default_mirror_event,
        workflow_id=getattr(orchestrator, "id", None),
        workflow_name=getattr(orchestrator, "name", None),
    )
    return await _atrigger(host, session_id, only_if_idle=True, source="after_release")


def _build_trigger_origin(
    envelope: MailboxEnvelope,
    *,
    wakeup_source: str,
) -> dict[str, Any]:
    """构造 ``SessionRunTriggered`` 事件的 ``origin``（来源细节）。

    只放**可 JSON 序列化**的值：事件会进入 Redis 事件缓冲与数据库。``created_at`` 转 ISO
    字符串；``job_id`` 只在 ``payload`` 带该键时出现，避免出现"未知"占位。

    Args:
        envelope: 作为新一轮输入的邮件。
        wakeup_source: 唤醒入口（``ingest`` / ``run_tail`` / ``after_release``）。

    Returns:
        dict[str, Any]: 供 workflow 侧事件使用的来源细节。
    """
    origin: dict[str, Any] = {
        "wakeup_source": wakeup_source,
        "message_id": envelope.message_id,
        "source": envelope.source,
        "envelope_type": envelope.envelope_type.value,
        "urgency": envelope.urgency.value,
    }
    job_id = envelope_job_id(envelope)
    if job_id:
        origin["job_id"] = job_id
    created_at = getattr(envelope, "created_at", None)
    if created_at is not None:
        try:
            origin["created_at"] = created_at.isoformat()
        except AttributeError:
            origin["created_at"] = str(created_at)
    return origin


async def _atrigger(
    host: WakeupHost,
    session_id: str | None,
    *,
    only_if_idle: bool,
    source: str,
) -> WakeupDecision:
    """判定 → 原子占位 → 预置 run 行 → 标记 processed → 提交驱动（全套异常遏制）。"""
    try:
        return await _atrigger_inner(
            host, session_id, only_if_idle=only_if_idle, source=source
        )
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001 - 唤醒失败绝不影响投递与 run 收尾
        log_warning(f"mailbox 唤醒失败 source={source} session_id={session_id}: {exc}")
        return WakeupDecision(False, "trigger_failed", metadata={"error": str(exc)})


async def _atrigger_inner(
    host: WakeupHost,
    session_id: str | None,
    *,
    only_if_idle: bool,
    source: str,
) -> WakeupDecision:
    """唤醒判定的主体（不含异常遏制，便于单测直接观察原因码）。"""
    if not session_id:
        return WakeupDecision(False, "missing_session_id")
    if not store.is_available():
        return WakeupDecision(False, "store_unavailable")
    if not _accepts_new_run(host):
        # 优雅关闭（draining）期间不起新 run：闸门会把它拒成 FAILED，只留噪声。
        return WakeupDecision(False, "not_accepting_requests")

    probe = await _aprobe_wakeup_input(host, session_id)
    if probe.envelope is None:
        if probe.ignore_failed:
            # 忽略写库失败：不唤醒（也绝不改写成"照常唤醒"），邮件留在库里等后续触发。
            return WakeupDecision(False, "ignore_failed")
        if probe.ignored_message_ids:
            # 唯一的可唤醒邮件都是"直连会话中的平台消息"：已按忽略处理，本次不启动 run。
            return WakeupDecision(
                False,
                "direct_worker_platform_message_ignored",
                metadata={"ignored_message_ids": list(probe.ignored_message_ids)},
            )
        return WakeupDecision(False, "no_triggerable_mail")
    envelope = probe.envelope

    session = probe.session
    if session is None:
        session = await host.aget_session(session_id=session_id)
    if session is None:
        # 会话不存在 ⇒ 该标识从未启动过 run，不为其凭空建会话（也没有可信的 user_id）。
        return WakeupDecision(False, "session_missing", message_id=envelope.message_id)

    run_id = str(uuid4())
    if not session_activity.mark_active(session_id, run_id, only_if_idle=only_if_idle):
        # 会话仍有活跃/暂停的 run：邮件留给该 run 的安全点消费（本函数不消费任何东西）。
        return WakeupDecision(False, "session_active", message_id=envelope.message_id)

    # 占位之后、驱动任务提交之前的每一步都可能被取消（调用方被取消、外部给收尾段设了
    # 超时），而占位一旦泄漏就会让该会话被这条标记占满整个 TTL（表现为"该会话长期不再被
    # 唤醒"，沉默且难查）。故这一整段包在 try 里，未交出所有权就异常/取消时**就地释放**。
    drive_submitted = False
    try:
        input_text = render_injection_text(
            envelope=envelope, content=envelope.content or ""
        )
        markers: dict[str, Any] = {
            MAILBOX_WAKEUP_MARKER_KEY: True,
            "mailbox_message_id": envelope.message_id,
            "mailbox_source": envelope.source,
            "mailbox_envelope_type": envelope.envelope_type.value,
            "mailbox_trigger_source": source,
        }
        created = await precreate_run_row(
            aget_session=host.aget_session,
            asave_run=host.asave_run,
            session_id=session_id,
            run_id=run_id,
            instruction=input_text,
            user_id=getattr(session, "user_id", None),
            workflow_id=host.workflow_id,
            workflow_name=host.workflow_name,
            markers=markers,
        )
        if not created:
            # 预置失败 ⇒ 正文尚无可靠持久化痕迹，绝不能标记 processed；放弃本次唤醒。
            # 但"校验失败"不等同于"没写进去"：写成功而写后校验读失败时，行可能已落库
            # 却没有驱动任务会收口它。best-effort 写终态，避免留下永久 running 的孤儿行；
            # 行确实不存在时 finalize 是空操作（"不改写就绝不保存"）。
            await _afinalize(
                host, session_id, run_id, RunStatus.error, _PRECREATE_FAILED_REASON
            )
            session_activity.release_active(run_id)
            log_warning(
                f"mailbox 唤醒放弃：预置 run 行失败 session_id={session_id} "
                f"message_id={envelope.message_id}"
            )
            return WakeupDecision(False, "precreate_failed", message_id=envelope.message_id)

        # 触发来源信息经进程内一次性注册表（utils.session_run_trigger，run_id 键控）
        # 交给 workflow 在事件流最前面产出 SessionRunTriggered（前端展示与审计）。
        # 不走 run metadata：/runs 的 metadata 可被调用方注入同名键，普通请求就能
        # 伪造触发来源。放在预置成功之后——没有 run 行就没有可归属的 run，也不应有
        # 触发事件。构建失败只降级为"不带事件"，绝不因此放弃已经持久化的唤醒。
        try:
            trigger_origin = _build_trigger_origin(envelope, wakeup_source=source)
        except Exception as exc:  # noqa: BLE001 - 来源细节失败不得阻断唤醒
            log_warning(
                f"mailbox 唤醒构建触发来源失败（继续驱动）session_id={session_id}: {exc}"
            )
            trigger_origin = None

        # 顺序（不可与下面那段互换，理由见模块 docstring 第 4 条）：**先把驱动任务提交出去，
        # 再确认邮件**。两者都不可丢，但取消只会落在 await 上——确认若排在提交之前，取消恰好
        # 落在确认那一步就会出现"邮件已 processed、却没有 run 会消费它"（内容只留在没人驱动的
        # 预置行里，probe 也不再返回它），同时该行永久停在 running。提交在前则最坏落在确认上
        # 时驱动任务已在跑：内容随 run 的 input 交付、行由 _adrive 收口；代价只是"该 run 的 T0
        # drain 可能抢在确认落地前再注入一次"，方向是宁重不丢。
        # 先建协程对象再提交：提交失败时必须 close() 它，否则运行时报
        # "coroutine '_adrive' was never awaited"（协程体一次都没执行）。
        drive_coro = _adrive(
            host,
            session_id=session_id,
            run_id=run_id,
            input_text=input_text,
            user_id=getattr(session, "user_id", None),
            source=source,
            trigger_origin=trigger_origin,
        )
        try:
            task = asyncio.create_task(drive_coro, name=f"mailbox-wakeup-{run_id}")
        except RuntimeError as exc:
            # 没有运行中的事件循环（理论上不会发生：三个入口都在协程内）：收口为错误终态。
            drive_coro.close()
            log_warning(f"mailbox 唤醒无法提交驱动任务 run_id={run_id}: {exc}")
            await _afinalize(host, session_id, run_id, RunStatus.error, str(exc))
            session_activity.release_active(run_id)
            return WakeupDecision(False, "no_running_loop", message_id=envelope.message_id)
        # 所有权移交：此后的释放由 ``_adrive`` 的 finally 负责（本函数不再碰占位）。
        drive_submitted = True
        _wakeup_tasks.add(task)
        task.add_done_callback(_wakeup_tasks.discard)

        # 触发已完成（内容随 run 的 input 落库并已提交驱动）：先记日志，使确认那一步即使被
        # 取消也有"这一轮唤醒确实起了 run"的证据。
        log_info(
            f"mailbox 唤醒已触发 source={source} session_id={session_id} "
            f"message_id={envelope.message_id} run_id={run_id} input_chars={len(input_text)}"
        )

        # 通知平台"该会话已开始新一轮 run"：唤醒 run 不是请求方发起的，不通知它就不在请求方
        # 视野里（见 utils.run_notification）。位置固定在**驱动任务已提交之后**——更早的通知
        # 可能是"通知了却没有 run"的假通知；本调用同步且绝不抛出，不影响下面确认投递的语义。
        # 触发来源取邮件的来源标注（异步任务结果的邮箱来源按平台侧口径改写为 async_task）。
        notify_new_run(
            session_id,
            run_id,
            _NOTIFY_TRIGGER_SOURCE_ALIASES.get(envelope.source, envelope.source),
        )

        # 正文已随预置 run 行的 input 落库，此时标记 processed 才满足"确认即已持久化"。
        # 标记失败只告警：最坏结果是该邮件被后续 run 再注入一次（宁重不丢）。
        # 项目组名从会话状态推导（``session_data["session_state"]["_project"]``）：本路径
        # 没有 ``run_response``，手上只有会话对象；取不到时回报被跳过，不影响确认。
        try:
            await confirm_delivery(
                [envelope.message_id],
                run_id,
                group_name=resolve_project_from_session(session),
            )
        except Exception as exc:  # noqa: BLE001 - 确认失败不放弃已持久化的唤醒
            log_warning(
                f"mailbox 唤醒确认失败（继续驱动）message_id={envelope.message_id} "
                f"run_id={run_id}: {exc}"
            )

        return WakeupDecision(
            True,
            "triggered",
            message_id=envelope.message_id,
            run_id=run_id,
            input_text=input_text,
            metadata=markers,
        )
    except BaseException:
        if not drive_submitted:
            session_activity.release_active(run_id)
            # 预置行可能已经落库（取消恰好落在它的保存上）而没有任何驱动任务会收口它：best-effort
            # 写终态，避免永久 running 的孤儿行。行不存在时 finalize 本身是空操作（"不改写就
            # 绝不保存"）。注入的 asave_run 是 run_persistence 门面：同步 DB 下它保证取消先等
            # 工作线程提交完成再上抛，故这里的读取不会早于预置写入（二次取消除外）。
            await _afinalize(host, session_id, run_id, RunStatus.error, _NOT_SUBMITTED_REASON)
        raise


async def _adrive(
    host: WakeupHost,
    *,
    session_id: str,
    run_id: str,
    input_text: str,
    user_id: str | None,
    source: str,
    trigger_origin: Mapping[str, Any] | None = None,
) -> None:
    """脱离请求驱动新一轮 run，并在收尾时发布终态、收口 run 行、释放会话占用。

    agno 3.x 的执行循环不做传输：本循环是这轮前台 ``arun`` 流的**唯一消费方**，
    除逐个发布事件外，还必须在收尾写事件流终态（状态 + 唤醒所有 tail 的哨兵）。
    否则前端按 ``run_id`` 重连（``/resume``）时既没有事件可回放，也等不到结束信号。

    Args:
        host: 唤醒宿主。
        session_id: 目标会话标识。
        run_id: 新 run 的标识。
        input_text: 本轮 run 的输入（渲染文本）。
        user_id: 会话的 user_id。
        source: 唤醒入口（``ingest`` / ``run_tail`` / ``after_release``）。
        trigger_origin: 触发来源细节。非 None 时登记到进程内一次性注册表，供 workflow
            在事件流最前面产出 ``SessionRunTriggered``；为 None 时不登记（保持既有直接
            调用 ``_adrive`` 的测试与路径行为不变）。
    """
    terminal_event: str | None = None
    paused_event_seen = False
    finalize_status = RunStatus.error
    finalize_reason = _INTERRUPTED_REASON
    forwarded_events = 0
    if trigger_origin is not None:
        # 不用 run_context.metadata：/runs 的 metadata 可被调用方注入同名键，普通请求
        # 就能伪造触发事件。注册表只有本进程的唤醒驱动能写，workflow 在流首 pop 一次。
        register_session_run_trigger(
            run_id,
            {
                "trigger_source": TRIGGER_SOURCE_MAILBOX,
                "origin": dict(trigger_origin),
            },
        )
    try:
        stream = host.runner()(
            input=input_text,
            session_id=session_id,
            user_id=user_id,
            run_id=run_id,
        )
        async for event in stream:
            forwarded_events += 1
            event_type = getattr(event, "event", None)
            # 事件流里混有内联 post-run 子工作流的终态/暂停事件。只有归属本 run 的事件
            # 才能决定本 run 的收口状态：子工作流（典型是 post-run run）已经终态时，
            # 父 run 的 DB 行不会被改写，但事件流会被这份终态覆盖，造成 DB 与
            # ``/resume`` 看到的状态不一致。故所有终态/暂停识别都先校验 run_id。
            if getattr(event, "run_id", None) == run_id:
                if event_type in _TERMINAL_EVENT_TYPES:
                    terminal_event = event_type
                elif event_type in _PAUSED_EVENT_TYPES:
                    paused_event_seen = True
            await _amirror(host, run_id, event)

        if terminal_event is None and paused_event_seen:
            # 前台流以 step 级暂停事件收尾（没有 WorkflowPaused）：本轮 run 实际已暂停
            # 归还执行权，必须按 paused 收口并保留会话占用，绝不能降级成 error。
            finalize_status = RunStatus.paused
            finalize_reason = ""
            log_info(
                f"mailbox 唤醒 run 暂停 run_id={run_id} source={source} "
                f"forwarded_events={forwarded_events}"
            )
        elif terminal_event is None:
            log_warning(
                f"mailbox 唤醒 run 未透传终态事件（可能被提前中断）run_id={run_id} "
                f"source={source} forwarded_events={forwarded_events}"
            )
        else:
            finalize_status = _FINALIZE_STATUS_BY_TERMINAL_EVENT.get(
                terminal_event, RunStatus.error
            )
            finalize_reason = (
                ""
                if finalize_status in (RunStatus.completed, RunStatus.paused)
                else f"唤醒 run 终态事件：{terminal_event}"
            )
            log_info(
                f"mailbox 唤醒 run 结束 run_id={run_id} terminal={terminal_event} "
                f"forwarded_events={forwarded_events}"
            )
    except asyncio.CancelledError:
        # 进程收尾 / 任务被取消：如实收口为 cancelled 并继续传播取消。
        finalize_status = RunStatus.cancelled
        finalize_reason = ""
        raise
    except Exception as exc:  # noqa: BLE001 - 唤醒 run 失败只降级
        finalize_status = RunStatus.error
        finalize_reason = str(exc)
        log_warning(f"mailbox 唤醒 run 执行失败 run_id={run_id}: {exc}")
    finally:
        # 兜底清理未消费的触发登记（run 在首事件前失败/被取消时 _aexecute_stream 不会 pop）；
        # 已消费时是空操作，不会影响正常路径。
        discard_session_run_trigger(run_id)
        # 先收口 run 行（DB 可查真实终态），再写事件流终态（唤醒所有 tail），最后释放
        # 会话占用：重连客户端读到哨兵后立即查库，保证能读到已落库的终态。
        await _afinalize(host, session_id, run_id, finalize_status, finalize_reason)
        try:
            await acomplete_run(run_id, finalize_status)
        except Exception as exc:  # noqa: BLE001 - 事件流终态失败不能阻断占用释放
            log_warning(f"mailbox 唤醒 run 写事件流终态失败 run_id={run_id}: {exc}")
        # paused 归还执行权时会话仍在等待人工介入，必须保留占用成员；工作流退出钩子
        # 已按 paused 写过一次，这里再写一次是幂等的（不能改回默认的"移除成员"，
        # 否则暂停会话会被判成空闲，后续邮件可启动新一轮 run 与待续跑任务并发写会话）。
        session_activity.release_active(
            run_id, paused=finalize_status == RunStatus.paused
        )


async def _afinalize(
    host: WakeupHost,
    session_id: str,
    run_id: str,
    status: RunStatus,
    reason: str,
) -> None:
    """收口 run 行（失败只告警；本函数绝不外抛，含取消信号）。"""
    try:
        if host.afinalize_run is None:
            log_warning(f"mailbox 唤醒缺少原子收口入口 run_id={run_id}")
            return
        await finalize_run_row(
            aget_session=host.aget_session,
            afinalize_run=host.afinalize_run,
            session_id=session_id,
            run_id=run_id,
            status=status,
            reason=reason,
            markers={MAILBOX_WAKEUP_MARKER_KEY: True},
        )
    except BaseException as exc:  # noqa: BLE001 - 含取消信号：占用释放不能被跳过
        log_warning(f"mailbox 唤醒 run 收口失败 run_id={run_id}: {exc}")


def _accepts_new_run(host: WakeupHost) -> bool:
    """此刻是否允许启动新一轮 run（优雅关闭闸门；无法判定时按"允许"处理）。"""
    checker = host.accepts_new_run
    if checker is None:
        try:
            from utils.graceful_shutdown import get_graceful_shutdown_manager

            return bool(get_graceful_shutdown_manager().is_accepting_requests())
        except Exception as exc:  # noqa: BLE001 - 闸门读取失败不阻断唤醒
            log_warning(f"mailbox 唤醒读取优雅关闭闸门失败（按允许处理）: {exc}")
            return True
    try:
        return bool(checker())
    except Exception as exc:  # noqa: BLE001 - 同上
        log_warning(f"mailbox 唤醒闸门判定失败（按允许处理）: {exc}")
        return True


async def _amirror(host: WakeupHost, run_id: str, event: Any) -> None:
    """发布唤醒 run 的一个事件（失败不影响驱动）。"""
    mirror = host.mirror_event
    if mirror is None or not hasattr(event, "event"):
        return
    try:
        await mirror(run_id, event)
    except Exception as exc:  # noqa: BLE001 - 发布失败不阻断 run
        log_warning(f"mailbox 唤醒事件发布失败 run_id={run_id}: {exc}")


async def _default_mirror_event(run_id: str, event: Any) -> None:
    """把唤醒 run 的每个事件写入事件流（agno 3.x 前台流没有生产者代劳）。

    2.x 时代执行循环自己写事件缓冲，故旧实现只补写"执行器直接产出、尚未入缓冲"的
    少量事件；agno 3.x 起执行循环不做传输，前台 ``arun`` 的事件**只有消费方会写**，
    因此这里必须逐个发布，漏写即等于该事件不存在（前端与重连回放都看不到）。

    与框架后台生产者同一口径：统一按**外层 run_id** 发布，子 Agent / 子 workflow 的
    事件也归到这一条流，客户端只订阅一个 run_id。事件对象不是事件（如
    ``WorkflowRunOutput``）时跳过；失败由调用方遏制，不影响 run 本身。

    Args:
        run_id: 当前唤醒运行标识（事件流的归属 run）。
        event: 执行器产出的事件。
    """
    await get_run_event_stream().add_event(run_id, event)
