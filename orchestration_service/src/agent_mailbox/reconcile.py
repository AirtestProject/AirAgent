# coding=utf-8
"""mailbox 的跨 run 对账：以"注入内容已出现在持久化上下文"为证据确认历史认领。

延迟确认把 ``processed`` 的写入
从注入点移到了持久化屏障之后。run 内屏障是工具批次 checkpoint（包装
``after_tool_results``）；run 终点没有模型层屏障可挂，注入但未确认的邮件停在
``claimed``，由本模块在**下一轮 run 的 T0**（含 HITL 续跑流起点）对账收口：

- T0 的 ``messages`` 由会话历史重建（``add_history_to_context``），其中出现某封
  ``message`` 信封的**渲染文本**，即证明该邮件已随某个历史 run 持久化——此时确认
  ``processed`` 是安全的（内容不会因崩溃丢失）；
- 渲染文本不在场（历史 run 在持久化前崩溃/保存失败）则**不确认**：邮件停在
  ``claimed``，租约到期后由认领路径重新认领并重投（至少一次，"宁重不丢"）；
- ``steer`` 信封不落正文、正文事实源在 QA 后端（consume-once），没有可匹配的
  渲染文本，不参与对账：其信号由"下一轮拉取为空（正文已被消费过）"路径自行确认。

对账必须发生在 T0 的**认领之前**：先对账可以把"上一轮已注入且已持久化、只是没等到
屏障"的邮件确认掉，认领查询自然不会再看到它们；反之先认领会把它们当作可重投邮件
再次注入，造成同一封邮件在会话历史里出现两份。
"""

from __future__ import annotations

from typing import Any

from agno.utils.log import log_debug

from agent_mailbox import store
from agent_mailbox.inject import render_injection_text
from agent_mailbox.schema import (
    EnvelopeType,
    MailboxState,
    session_quota,
)
from agent_mailbox.sources import MailboxScope, confirm_delivery

# 对账扫描窗口：正常情况下 claimed 条数受会话额度约束，这里在额度之上再放一点
# 余量，覆盖"额度配置被调小后历史存量仍偏大"的情形（对账只读，多扫无害）。
_RECONCILE_SCAN_SLACK = 10


def _rendered_user_contents(messages: Any) -> set[str]:
    """收集当前 ``messages`` 里全部 user 消息的文本（对账匹配的目标集合）。

    Args:
        messages: agno ``Message`` 列表（T0 时由会话历史重建）。

    Returns:
        set[str]: user 角色消息的 ``content`` 文本集合；非字符串内容按 ``str()`` 归一。
    """
    contents: set[str] = set()
    for message in messages:
        if getattr(message, "role", None) != "user":
            continue
        content = getattr(message, "content", None)
        if content is None:
            continue
        contents.add(content if isinstance(content, str) else str(content))
    return contents


async def reconcile_persisted(
    scope: MailboxScope, messages: Any, *, group_name: str = ""
) -> int:
    """T0 对账：确认"已由历史 run 注入、且渲染文本已出现在持久化上下文"的邮件。

    只读扫描本会话 ``claimed`` 的 ``message`` 信封，渲染文本命中当前 user 消息集合
    即确认（``confirm_delivery`` 失败会抛出，由调用方的对账阶段兜底捕获告警）。
    确认的是**事实**（内容已持久化），因此不校验认领归属——邮件可能是被历史 run
    认领的，这正是对账要收口的对象。

    Args:
        scope: 消费主体（须与 drain 同一解析口径；仅 ``consumes_message`` 的 scope
            参与对账，与消费门禁统一）。
        messages: T0 的消息列表（由会话历史重建，是"已持久化"的证据来源）。
        group_name: 会话所属项目组（``session_state["_project"]``）；只用于异步任务通知
            的处理回报，取不到时空串即可（回报跳过并告警，不影响对账）。

    Returns:
        int: 本次确认的邮件条数（无可对账邮件或存储不可用时为 0）。
    """
    if not scope.consumes_message or not store.is_available():
        return 0
    claimed = await store.peek(
        session_id=scope.session_id, limit=session_quota() + _RECONCILE_SCAN_SLACK
    )
    candidates = [
        envelope
        for envelope in claimed
        if envelope.state is MailboxState.claimed
        and envelope.envelope_type is EnvelopeType.message
    ]
    if not candidates:
        return 0

    user_contents = _rendered_user_contents(messages)
    matched = [
        envelope.message_id
        for envelope in candidates
        if render_injection_text(envelope=envelope, content=envelope.content or "")
        in user_contents
    ]
    if not matched:
        return 0

    await confirm_delivery(matched, scope.run_id, group_name=group_name)
    log_debug(
        f"agent mailbox: reconciled {len(matched)} persisted envelope(s) "
        f"for run {scope.run_id}"
    )
    return len(matched)
