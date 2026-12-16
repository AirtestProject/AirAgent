# coding=utf-8
"""主 Agent 的 mailbox 等待门面：在给定时长内为外部异步结果留一个有界收集窗口。

## 用途与边界（与 HITL 工具的区别，改动本模块前必读）

- **有界等待**：在给定时长（1 秒 ~ 24 小时）内保持当前 run 存活，给"已知会异步到来"的结果
  留一个收集窗口（最典型：数字员工异步任务受理即返回，结果稍后由第三方回调投递到 mailbox）。
  时长到点**必定返回**；结果在窗口内到达则提前返回。它不是"阻塞直到收到邮件"的收割/轮询
  原语（那要求模型长期空转，本项目刻意不做），也不消费邮件（见下节）；
- 需要**人工回答**的场景一律走 HITL（``get_user_input`` / ``ask_user``）：那类工具由 agno
  把 run 置为 paused 并把 run_response 落库，用户回答经恢复流程（``/continue`` /
  ``/api/hitl/resume``）带回。**用户对 HITL 提问的回答永远不会出现在 mailbox 里**，
  因此用本模块等待用户输入只会白等到超时——这是本模块与 HITL 工具最本质的区别。

## 只读探测：本模块不消费邮件

探测只用 ``store.peek``（只读、不改状态、不加锁的批量 SELECT），**绝不认领或确认**邮件：
消费权唯一属于模型层的 drain，它在本轮工具批次
结束后把邮件注入上下文并标记 ``processed``。因此本模块只负责"把等待提前结束"，
"邮件进入模型上下文"仍由 drain 完成——"恰好一次"的记账语义不因等待路径而改变。

配合这一分工，调用方应把自己"已因它提前返回过"的邮件键通过 ``ignore_message_ids`` 传进来：
某封邮件若因单次注入预算或消费门禁原因迟迟没被 drain 消费，再探测到它不算"新消息"，
否则等待会反复立即返回，模型在"工具说有新消息、上下文里却没有"之间空转。
同理，探测只把**当前可被 drain 认领**的邮件（``pending`` 或租约已过期的 ``claimed``）当作
新消息：处于 ``claimed`` 且租约未过期的邮件在租约存续期内不可能进入上下文（见
:func:`agent_mailbox.sources.is_claimable_now`），等待不应因它提前返回。

## 可中断性（为什么必须自己轮询取消状态）

等待期间模型循环被这次工具调用阻塞，而 agno 的取消是协作式的、只在事件边界检查
（``araise_if_cancelled``）。若不在等待循环内轮询取消状态，``/cancel`` 之后 run 会一直
挂到等待自然结束（最长 24 小时）才终止。故每轮探测都顺带检查关注的 run 是否已被取消，
命中即立刻返回：**取消不在这里终止 run**，而是像 ``task_execute_tool`` 的既有做法一样以
普通结果返回，真正的终止仍由主循环下一轮的取消检查完成（避免在 step 边界把取消误判成
error）。
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from enum import Enum
from math import isfinite
from settings import get_settings
from settings.schema import MailboxSettings
from time import monotonic
from typing import Collection, Sequence

from agno.utils.log import log_warning

from agent_mailbox import store
from agent_mailbox.schema import (
    EnvelopeType,
    session_quota,
)
from agent_mailbox.sources import is_claimable_now
from utils import session_activity
from utils.cancel_registry import get_cancel_registry

# 等待时长契约（产品要求）：最短 1 秒、最长 24 小时。
MIN_WAIT_SECONDS = 1.0
MAX_WAIT_SECONDS = 86400.0

# 探测间隔（秒）：等待期间按该间隔检查"是否有可消费的新邮件"与"run 是否被取消"。
# 一次探测 = 一次 ``store.peek``（上限为会话额度条数的只读查询，走 to_thread）+ 至多两个
# Redis GET（取消状态），是"邮件被发现的最大延迟"与"空等待会话的 DB 负载"之间的折中
# （默认 2s ⇒ 单个等待会话约 0.5 QPS 的轻量只读查询）。运维可用
# ``AGENT_MAILBOX_WAIT_POLL_SECONDS`` 调大以降低长等待会话的查询频率，代价是邮件被提前
# 唤醒的延迟变大。
DEFAULT_POLL_INTERVAL_SECONDS = MailboxSettings().wait_poll_seconds
_MIN_POLL_INTERVAL_SECONDS = 0.2
_MAX_POLL_INTERVAL_SECONDS = 60.0


class WaitReason(str, Enum):
    """等待结束的原因（调用方据此决定返回给模型的话术）。"""

    mailbox_has_mail = "mailbox_has_mail"
    """探测到本会话存在待处理邮件，等待提前结束。"""

    timeout = "timeout"
    """等待时长用尽，期间没有新邮件（或 mailbox 不可用，无法探测）。"""

    cancelled = "cancelled"
    """等待期间本 run（或顶层 workflow run）已被取消。"""


@dataclass(frozen=True)
class WaitOutcome:
    """一次等待的结果。

    Attributes:
        session_id: 本次等待的 mailbox 会话标识（已归一为工作流会话标识）。
        reason: 等待结束原因。
        requested_seconds: 调用方请求的等待时长（未截断的原值）。
        timeout_seconds: 实际采用的上界（被 ``MIN_WAIT_SECONDS`` / ``MAX_WAIT_SECONDS``
            截断后的值）。
        waited_seconds: 实际等待时长（``mailbox_has_mail`` 时通常远小于上界）。
        mailbox_available: 等待期间 mailbox 存储是否可用。以**最近一次**探测的结果为准
            （从未探测时取进入等待时的存储注册状态）：探测中途故障会置 False，随后探测
            恢复则置回 True。False 表示超时**不保证**是"窗口内确实没有新邮件"——可能
            只是探测不到（存储故障/未配置），仍会按上界等待。
        matched_message_id: 触发 ``mailbox_has_mail`` 的那封邮件的幂等键；其他原因为
            None。调用方据此记账"已就哪封邮件提前返回过"（见 ``ignore_message_ids``）。
    """

    session_id: str
    reason: WaitReason
    requested_seconds: float
    timeout_seconds: float
    waited_seconds: float
    mailbox_available: bool
    matched_message_id: str | None = None


def resolve_poll_interval_seconds() -> float:
    """探测间隔（秒）。

    默认 :data:`DEFAULT_POLL_INTERVAL_SECONDS`，可用 ``AGENT_MAILBOX_WAIT_POLL_SECONDS``
    覆盖；非法取值回退默认值。

    Returns:
        float: 夹取后的探测间隔（秒，见 :func:`_clamp_poll_interval_seconds`）。
    """
    return _clamp_poll_interval_seconds(get_settings().agent_mailbox.wait_poll_seconds)


def _clamp_poll_interval_seconds(value: float) -> float:
    """把探测间隔夹在 [0.2, 60] 秒内。

    下限防"紧密循环"：``asyncio.sleep`` 收到 0/负数会立即返回，探测循环会退化成对 mailbox
    存储的忙等（打 DB/Redis）；上限防"过度迟钝"。环境变量与显式入参走同一处夹取——显式
    入参不受约束就等于给调用方留了一条绕过下限的后门（测试曾经就传 0.05 绕过）。
    """
    try:
        number = float(value)
    except (TypeError, ValueError):
        number = DEFAULT_POLL_INTERVAL_SECONDS
    if not isfinite(number):
        number = DEFAULT_POLL_INTERVAL_SECONDS
    return min(max(number, _MIN_POLL_INTERVAL_SECONDS), _MAX_POLL_INTERVAL_SECONDS)


async def wait_for_mailbox(
    *,
    session_id: str,
    seconds: float,
    cancel_run_ids: Sequence[str] = (),
    envelope_types: Sequence[EnvelopeType] | None = None,
    ignore_message_ids: Collection[str] = (),
    poll_interval_seconds: float | None = None,
    heartbeat_run_ids: Sequence[str] = (),
) -> WaitOutcome:
    """等待至多 ``seconds`` 秒，检测到本会话 mailbox 有待处理邮件即提前返回。

    等待循环每轮依次做三件事（首轮不睡眠，因此"mailbox 已非空"时立即返回）：

    1. **探测邮件**（仅当 mailbox 存储可用）：``store.peek`` 只读查询本会话的
       ``pending`` / ``claimed`` 邮件，命中（且不在 ``ignore_message_ids`` 中、且当前
       **可被 drain 认领**——租约未过期的 ``claimed`` 不算，见
       :func:`agent_mailbox.sources.is_claimable_now`）即结束等待；
    2. **探测取消**：``cancel_run_ids`` 中任一 run 已被取消即结束等待；
    3. **睡眠**：睡 ``min(探测间隔, 剩余时长)`` 后进入下一轮，剩余时长耗尽即超时结束。

    判定顺序是"先邮件、后取消"：两者同时命中时返回"有新消息"而不是"已取消"——邮件是对
    模型更有用的事实，取消的终止由主循环的取消检查负责，不会因为这里的顺序而被漏掉。

    任何一次探测失败（DB 抖动）只记一次告警并当作"本轮没有邮件"，绝不让等待失败中断
    run；当 mailbox 存储不可用、或调用方未放开任何可消费的信封类型时不探测，等待退化为
    纯睡眠（结果中的 ``mailbox_available`` 以最近一次探测的结果为准，如实反映存储可用性
    ——中途故障会置 False、探测恢复则置回 True，超时结论的可信度据此判断）。

    本函数不捕获 ``asyncio.CancelledError`` / ``GeneratorExit``：调用方任务被取消
    （进程优雅退出、生成器链被关闭）时应如实向上传播，让 run 走正常的取消路径。

    Args:
        session_id: mailbox 会话标识（工作流会话标识，不含 ``:loop`` 等后缀）。
        seconds: 请求的等待时长（秒）。超出 [1, 86400] 时被截断，原值记录在
            :attr:`WaitOutcome.requested_seconds`。
        cancel_run_ids: 等待期间需要轮询取消状态的 run 标识（本 Agent run 与顶层
            workflow run；缺省不检查取消）。
        envelope_types: 只把这几类信封视为"有新消息"。传入本 run 按消费门禁**真正
            可消费**的类型，避免"本 run 永远不会消费的邮件"让等待反复立即返回；
            None 表示不限制。**空序列表示没有任何可消费的类型**：此时不会探测（永远等
            不到有效邮件），只按上界等待——注意这与 ``store.peek`` 对空序列"不限制"的
            语义不同，故在此显式判空。
        ignore_message_ids: 已因它提前返回过、但尚未被消费的邮件幂等键。这类邮件再被
            探测到不算"新消息"：否则一旦它因预算/门禁原因迟迟没被模型层 drain 消费，
            后续每次等待都会立即返回，模型只能在"工具说有新消息、上下文里却没有"之间
            反复空转。
        poll_interval_seconds: 探测间隔（秒）；None 时取 :func:`resolve_poll_interval_seconds`。
            显式传入的值同样被夹在 [0.2, 60] 秒内（过小的值会让探测退化成紧密循环）。
        heartbeat_run_ids: 需要在等待期间保持"会话占用"心跳的 run 标识（本 run 的 workflow
            run id）。长等待期间没有 workflow 事件，若不同步刷新，会话占用标记可能先于
            等待结束而过期，使空闲唤醒误判该会话已结束并另起一轮 run。刷新按模块内节流，
            失败不影响等待。

    Returns:
        WaitOutcome: 等待结果（原因、实际等待时长、探测可用性、命中的邮件键）。

    Raises:
        ValueError: ``session_id`` 为空，或 ``seconds`` 不是有限数（NaN/±inf 会让
            超时判定永不成立、等待无法收敛，故按编程错误拒绝；工具层已先校验）。
    """
    normalized_session_id = str(session_id or "").strip()
    if not normalized_session_id:
        raise ValueError("session_id is required")

    requested = float(seconds)
    if not isfinite(requested):
        # NaN/±inf 会让 min/max 与 remaining<=0 的判定永不成立 → 无界循环。
        # 这里做 facade 级兜底（工具层已拒绝），保证"有界等待"不被任何调用方绕过。
        raise ValueError(f"seconds must be a finite number, got {seconds!r}")
    timeout = min(max(requested, MIN_WAIT_SECONDS), MAX_WAIT_SECONDS)
    interval = _clamp_poll_interval_seconds(
        poll_interval_seconds
        if poll_interval_seconds is not None
        else resolve_poll_interval_seconds()
    )
    ignored = {str(item) for item in ignore_message_ids if item}
    mailbox_available = store.is_available()
    can_probe = mailbox_available and (
        envelope_types is None or bool(envelope_types)
    )
    probe_failure_logged = False
    started = monotonic()
    deadline = started + timeout
    reason = WaitReason.timeout
    matched_message_id: str | None = None

    while True:
        # 会话占用心跳：等待期间模型循环被本次工具调用阻塞，没有 workflow 事件可供
        # ``_touch_workflow_run`` 刷新；这里用等待循环自身作为心跳源（模块内已节流）。
        for run_id in heartbeat_run_ids:
            session_activity.touch_active(run_id)

        if can_probe:
            try:
                # 只读探测：不认领、不确认，消费权归模型层 drain。
                # 查询窗口 = 会话额度 + 被忽略的条数：未处理邮件数本身受额度约束，多取的
                # 这部分用于覆盖"同批里被忽略的旧邮件"，避免它们把新邮件挡在窗口之外。
                pending = await store.peek(
                    session_id=normalized_session_id,
                    limit=session_quota() + len(ignored),
                    envelope_types=envelope_types,
                )
                # 探测成功：mailbox_available 以最近一次探测结果为准（故障置 False 后
                # 恢复探测即置回 True，见 WaitOutcome.mailbox_available）。
                mailbox_available = True
                matched = next(
                    (
                        item
                        for item in pending
                        if item.message_id not in ignored and is_claimable_now(item)
                    ),
                    None,
                )
                if matched is not None:
                    reason = WaitReason.mailbox_has_mail
                    matched_message_id = matched.message_id
                    break
            except Exception as exc:  # noqa: BLE001
                # 探测失败只降级为"本轮无邮件"：等待本身不该因存储抖动而失败。
                # 只在首次失败时告警，避免长等待期内刷屏。
                # mailbox_available 如实置 False：超时不能被误读成"窗口内确实没有新邮件"。
                mailbox_available = False
                if not probe_failure_logged:
                    probe_failure_logged = True
                    log_warning(
                        "agent mailbox: wait probe failed for session "
                        f"{normalized_session_id}: {exc}"
                    )

        if cancel_run_ids and await _any_cancelled(cancel_run_ids):
            reason = WaitReason.cancelled
            break

        remaining = deadline - monotonic()
        if remaining <= 0:
            break
        await asyncio.sleep(min(interval, remaining))

    return WaitOutcome(
        session_id=normalized_session_id,
        reason=reason,
        requested_seconds=requested,
        timeout_seconds=timeout,
        waited_seconds=monotonic() - started,
        mailbox_available=mailbox_available,
        matched_message_id=matched_message_id,
    )


async def _any_cancelled(run_ids: Sequence[str]) -> bool:
    """关注的 run 中是否有任意一个已被取消（检查失败按"未取消"处理并告警）。

    异常面刻意比 ``agno_monkey_patch`` 的取消读方法（只吞 ``RedisError``）更宽：这里调用的
    ``cancel_registry.is_parent_cancelled`` 除 RedisError 外还可能抛出非 Redis 类异常
    （例如取消后端未初始化时的 ``RuntimeError``）。按仓库既有语义，取消后端故障必须
    **fail-open 按"未取消"**——误判成"已取消"会让 run 提前结束等待、模型误以为任务被取消
    而停止工作（比多等一轮的代价大得多）。告警里带上异常类型，便于区分"真的是 Redis 抖动"
    与"配置/代码缺陷"。
    """
    registry = get_cancel_registry()
    for run_id in run_ids:
        if not run_id:
            continue
        try:
            if await registry.is_parent_cancelled(str(run_id)):
                return True
        except Exception as exc:  # noqa: BLE001
            log_warning(
                "agent mailbox: wait cancellation check failed for run "
                f"{run_id} ({type(exc).__name__}): {exc}"
            )
    return False
