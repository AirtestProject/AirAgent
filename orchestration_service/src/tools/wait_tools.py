# coding=utf-8
"""等待工具集（``wait``）：给"已知会异步到来"的结果留一个**有界**收集窗口。

## 用途（本工具的语义目标）

主 Agent 派发异步任务后（最典型：数字员工/远程系统受理任务即返回，真正的结果稍后由第三方
回调投递到本会话 mailbox），若就此收尾，结果只能等下一轮对话才会被消费。本工具让主 Agent 在
一个**显式的、有限的**时间窗口内保持本次运行存活：结果落到 mailbox 就继续处理它，窗口用尽
仍没有结果就如实返回"超时"，由模型决定下一步。

因此有三条必须写清的边界：

- **有界等待**：``seconds`` 到点必定返回，不会无限期挂着；
- **提前返回只是优化路径**：结果在窗口内到达即提前结束等待，但这不是它的语义目标——它
  **不是**"阻塞直到收到邮件"的收割/轮询原语（那种形态要求模型长期空转，本项目刻意不做）；
- **不消费邮件**：探测是只读的，邮件仍由模型层 drain 在安全点注入上下文。

## 典型用法

1. 用 ``task_execute_tool`` / 数字员工派发异步任务——任务受理后立即返回，这一步拿不到最终结果；
2. 调用 ``wait(timeout_seconds=<预期完成窗口>, reason=<在等什么>)``，例如预期 10 分钟出结果
   就传 600；
3. 结果在窗口内到达 → 返回"收到新邮件，等待中断"，邮件正文紧随本次工具结果注入上下文，
   据此继续（汇总结果、推进下游步骤）；窗口用尽 → 返回"等待超时…"，据此决定再等一轮、
   换手段取证，还是先向用户说明现状。

## 与 HITL 工具（``get_user_input`` / ``ask_user``）的区别（使用场所必须分清）

===============  ================================  ================================
维度             ``wait``（本工具）                 ``get_user_input`` / ``ask_user``
===============  ================================  ================================
等谁             外部系统 / 外部进程（异步结果）    **真实用户**
run 状态         保持运行（同一个 run 内有界等待）  暂停（paused，落库后由恢复流程继续）
返回来源         mailbox（第三方投递 / 异步回调）  用户答复经 HITL 恢复流程带回
能否拿到用户答复 **不能**（只有 mailbox 的邮件能   能（用户答复就是它的返回）
                 提前结束等待）
何时用           已知"结果会异步到来"，需要留窗口   缺信息必须问用户，或用户在若干方向
                 把它收进本轮对话                  中做选择
===============  ================================  ================================

最关键的边界：**用户答复不会出现在 mailbox 里**。需要用户输入时必须调用 HITL 工具
（那会让 run 暂停并在用户响应后恢复），用 ``wait`` 等用户答复只会白等到超时。

## 等待期间的语义

- 邮件探测是**只读**的（``store.peek``），本工具不认领、不消费邮件：邮件仍由模型层的
  drain 在本轮工具批次结束后注入上下文。因此返回"有新消息"只表示**收件箱里出现了待处理
  邮件**，不等于"本回合已经注入"——若本轮因 HITL 暂停而跳过 drain，邮件会在恢复后的安全点
  才进入上下文；
- **同一封邮件只提前结束一次**：本工具把"已就哪封邮件提前返回过"记在 ``session_state``
  （键 ``_mailbox_wait_signaled_ids``）。若那封邮件因单次注入预算或消费门禁原因没有被
  drain 消费，后续 ``wait`` 不会再因它立即返回（否则模型会在"工具说有新消息、上下文里
  却没有"之间反复空转），而是继续等其它新邮件或等到窗口用尽；
- 等待可被三件事打断：结果被投递到 mailbox、等待时长用尽、本次 run 被取消（``/cancel``）。
  取消只结束等待并如实告知模型，真正的终止仍由主循环的取消检查完成（与
  ``task_execute_tool`` 的既有做法一致）。
"""

from __future__ import annotations

from math import isfinite
from textwrap import dedent
from typing import Any, Optional

from agno.run import RunContext
from agno.tools.toolkit import Toolkit

from agent_mailbox.schema import mailbox_session_id
from agent_mailbox.sources import MAIN_AGENT_ID, MailboxScope, build_scope
from agent_mailbox.wait import (
    MIN_WAIT_SECONDS,
    WaitOutcome,
    WaitReason,
    wait_for_mailbox,
)

# 已因哪些邮件提前返回过（session_state 键，值为 message_id 列表）。
# 用途见 `wait` 的 `ignore_message_ids` 参数：mailbox 的消费权属于模型层 drain，
# 若某封邮件因预算/门禁原因迟迟没被消费，不做这个记账就会让后续每次 `wait` 都立即
# 返回，模型在"工具说有新消息、上下文里却没有"之间反复空转（每次都付一轮 token）。
_SIGNALED_IDS_KEY = "_mailbox_wait_signaled_ids"
# 记账只保留最近若干条（FIFO 淘汰）：邮件被消费后其 message_id 不会再出现，超出的历史项
# 无意义。代价是极端情况下（同一会话长期累积 20 封以上"已唤醒但仍未被消费"的邮件）最早那
# 封可能被挤出记账、导致它再次唤醒一次等待——属可接受的浪费，换取记账有界。
_MAX_SIGNALED_IDS = 20


class WaitToolkit(Toolkit):
    """主 Agent 的等待工具集（仅挂载在主 Agent 上）。

    工具通过 ``RunContext`` 解析本会话的 mailbox 归属与消费门禁（与模型层 drain 同一套
    口径），不使用任何 Agent 实例状态——AgentOS 下每次请求都会 ``deep_copy`` 重建 Agent
    副本、HITL 续跑复用单例，实例字段会跨会话串扰。
    """

    DEFAULT_INSTRUCTIONS = dedent(
        """\
        `wait` 用于"已知结果会异步到来"的场景（最典型：数字员工/远程系统**异步**受理了任务、
        结果稍后由回调投递到本会话收件箱）：它在一个有界窗口内保持本次运行存活，把结果收进
        本轮对话再继续。

        ## 使用规则
        1. `timeout_seconds` 写预期的完成窗口（最长 24 小时），例如预期 10 分钟出结果就传 600；
           不要用多次极短等待去轮询。`reason` 用简短的一句话说明为什么等待、在等哪个
           异步任务的结果，这段文字会展示给用户。
        2. 按返回原因继续：收到新邮件 → 正文紧随本次工具结果注入上下文，直接处理它（不要再等
           同一件事）；等待超时 → 窗口内没有结果（异步任务可能仍在执行），可再等一轮或改用
           其它手段；等待被取消 → 停止当前任务。
        3. `wait` 到点会返回，不能向用户提问或接收用户回复，严禁用 `wait` 等用户回答。
        4. 没有可等的异步结果时不要调用 `wait`：任务结果已经由流式返回拿到时不需要。
           仅凭任务超时、失败或远端执行状态不确定不能等待，
           只有已收到对应任务的平台异步任务注册通知，或数字员工在返回内容中明确写明结果会另行
           投递到本会话收件箱时，才可等待；否则不要调用 `wait` 等待该步骤，没有其它可执行步骤时
           直接向用户说明现状。"""
    )

    def __init__(self, instructions: Optional[str] = None) -> None:
        """初始化等待工具集。

        Args:
            instructions: 自定义工具说明；为 None 时使用 :attr:`DEFAULT_INSTRUCTIONS`。
        """
        super().__init__(
            name="wait_tools",
            instructions=instructions or self.DEFAULT_INSTRUCTIONS,
            add_instructions=True,
            tools=[self.wait],
        )

    async def wait(self, timeout_seconds: int, reason: str, run_context: RunContext) -> str:
        """等待收件箱更新任何来自外部的消息，包括数字员工的异步任务执行结果，或者用户输入的干预消息等。

        不要用它等待用户回答，用户答复不会进入收件箱。
        也不要仅凭任务超时、失败或远端执行状态不确定就等待；只有已收到对应任务的
        平台异步任务注册通知，或数字员工在返回内容中明确写明结果会另行投递到本会话收件箱时，才可等待。

        Args:
            timeout_seconds: 等待时长（整数秒，1..86400），写预期的完成窗口（如预期 10 分钟传 600）；
                超出上限由等待门面按 24 小时执行，并在返回文本中说明。
            reason: 用简短的一句话说明为什么等待、在等哪个异步任务的结果；这段文字会展示给用户。
            run_context: agno 运行上下文（框架自动注入，LLM 不可见）。

        Returns:
            str: 结束等待的原因
        """
        # ``reason`` 只用于向用户说明在等什么，不参与等待逻辑；但空白说明对用户等于没说明，
        # 与 ``timeout_seconds`` 一样由工具自行校验（agno 不校验入参）。
        if not isinstance(reason, str) or not reason.strip():
            return "[参数校验失败] `reason` 需为简短的一句话，说明为什么等待、在等什么。"
        requested = _parse_seconds(timeout_seconds)
        if isinstance(requested, str):
            return requested
        if requested < MIN_WAIT_SECONDS:
            # 低于下限属输入错误（让它自纠）；高于上限是"等更久"的合法诉求，交给门面按上限
            # 执行——**不在此处截断**，否则 outcome.requested_seconds 会丢掉原值，返回文本
            # 里"超过上限已按 N 秒执行"永远不会出现。
            return (
                f"[参数校验失败] `timeout_seconds` 不能小于 {int(MIN_WAIT_SECONDS)} 秒"
                f"（收到 {timeout_seconds!r}）。"
            )

        session_id = mailbox_session_id(getattr(run_context, "session_id", None))
        scope = _resolve_scope(run_context, session_id)
        if scope is None:
            return (
                "[等待失败] 无法解析本会话的 mailbox 标识（缺少 session_id 或本次运行的"
                " workflow run 标识），无法等待外部消息。"
            )

        session_state = _session_state(run_context)
        outcome = await wait_for_mailbox(
            session_id=scope.session_id,
            seconds=requested,
            cancel_run_ids=_cancel_watch_run_ids(run_context),
            # 只把"本 run 按消费门禁真正能消费的信封类型"当作新消息：否则本 run 永远不会
            # 消费的邮件（例如非编排会话里的 steer 信号）会让等待反复立即返回。
            envelope_types=scope.envelope_types(),
            # 已经提前返回过、且尚未被 drain 消费的邮件不再重复唤醒（避免空转）。
            ignore_message_ids=_signaled_message_ids(session_state),
            # 长等待期间没有 workflow 事件，用等待循环给"会话占用标记"续期：否则空闲
            # 会话唤醒可能在等待期间误判本会话已结束，另起一轮 run 与本次运行并发。
            heartbeat_run_ids=_heartbeat_run_ids(scope),
        )
        if outcome.matched_message_id:
            _remember_signaled(session_state, outcome.matched_message_id)
        return _render_outcome(outcome)


def _parse_seconds(raw_value: Any) -> float | str:
    """把工具入参解析为秒数；无法解析时返回给模型看的错误说明。

    agno 不会校验工具入参（直接把 JSON 解出的值透传给入口函数），故这里必须自己兜住
    ``"abc"`` / ``None`` / ``""`` / ``bool`` 这类脏值，而不是抛异常。错误说明里必须写
    **模型看到的参数名**（``timeout_seconds``），否则它会照着错误提示去改一个不存在的参数。

    **必须拒绝非有限数**：``float("nan")`` 能通过类型转换，且 NaN 与任何数比较都返回
    False，会让"剩余时长 <= 0"的判定永不成立 → 等待循环无法收敛（"有界等待"被打破）。
    ``inf`` 虽能被上限截断，但同样不是合法入参，一并拒绝。

    Args:
        raw_value: LLM 传入的原始值。

    Returns:
        float | str: 解析成功的秒数（可能非整数，由 facade 按上限截断），或错误说明文本。
    """
    if isinstance(raw_value, bool):
        # bool 是 int 的子类，float(True) == 1.0：语义上显然不是"等待 1 秒"，直接拒绝。
        return (
            "[参数校验失败] `timeout_seconds` 必须是 1..86400 之间的整数秒"
            f"（收到 {raw_value!r}）。"
        )
    try:
        value = float(raw_value)
    except (TypeError, ValueError):
        return (
            "[参数校验失败] `timeout_seconds` 必须是 1..86400 之间的整数秒"
            f"（收到 {raw_value!r}）。"
        )
    if not isfinite(value):
        return (
            "[参数校验失败] `timeout_seconds` 必须是有限数（收到 "
            f"{raw_value!r}）。"
        )
    return value


def _resolve_scope(run_context: RunContext, session_id: str | None) -> MailboxScope | None:
    """解析本 run 的 mailbox 消费 scope（与模型层 drain 共用同一门禁判定）。

    本工具只挂载在主 Agent 上，故消费方标识固定取
    :data:`agent_mailbox.sources.MAIN_AGENT_ID`；可消费的信封类型由 ``run_mode`` 决定
    （与 drain 的判定完全一致）。

    Args:
        run_context: agno 运行上下文。
        session_id: 已归一的 mailbox 会话标识；为 None 时直接返回 None。

    Returns:
        MailboxScope: 已解析的消费主体；会话标识或 workflow run 标识缺失时返回 None
            （此时 drain 同样不会消费，等待没有意义，调用方据此快速失败）。
    """
    if not session_id:
        return None
    extra_data = _session_state(run_context).get("_session_extra_data")
    run_mode = extra_data.get("run_mode") if isinstance(extra_data, dict) else None
    return build_scope(
        session_id=session_id,
        run_id=_workflow_run_id(run_context),
        agent_id=MAIN_AGENT_ID,
        run_mode=run_mode,
    )


def _render_outcome(outcome: WaitOutcome) -> str:
    """把等待结果渲染为**一行**简短原因。

      **只回"为什么返回"**：next-step 指引统一在 instructions 里讲一次；邮件内容本身自带
      语义模板（``agent_mailbox.inject``，如"收到异步任务的执行结果：{content}"），不需要
      这里重复。因此正文只陈述事实——注意"收件箱有待处理邮件"不等于"本回合已注入"：
      若本轮因 HITL 暂停而跳过 drain，邮件会在恢复后的安全点才进上下文。
    """
    waited = _format_seconds(outcome.waited_seconds)
    window = f"{outcome.requested_seconds:.0f}"

    if outcome.reason is WaitReason.mailbox_has_mail:
        return "收到新邮件，等待中断"

    if outcome.reason is WaitReason.cancelled:
        return f"等待被运行取消打断（已等待 {waited} 秒）"

    head = f"等待超时，已等待 {waited} 秒（窗口 {window} 秒"
    if outcome.requested_seconds > outcome.timeout_seconds:
        head += f"，超过上限已按 {outcome.timeout_seconds:.0f} 秒执行"
    if not outcome.mailbox_available:
        head += "，mailbox 不可用"
    return f"{head}）"


def _format_seconds(value: float) -> str:
    """秒数格式化：≥10 秒取整（避免"600.0 秒"这种噪声），不足 10 秒保留一位小数。"""
    return f"{value:.0f}" if value >= 10 else f"{value:.1f}"


def _session_state(run_context: RunContext) -> dict:
    """读取运行期 session_state（缺失或类型异常时返回空 dict）。"""
    session_state = getattr(run_context, "session_state", None)
    return session_state if isinstance(session_state, dict) else {}


def _signaled_message_ids(session_state: dict) -> tuple[str, ...]:
    """读取"已就哪些邮件提前返回过"的记账（缺失/脏值时返回空元组）。

    记账落在 ``session_state``（跨轮次持久、按会话隔离），不放在 Agent 实例上：
    AgentOS 下每次请求都会 ``deep_copy`` 重建实例、HITL 续跑复用单例。
    """
    raw = session_state.get(_SIGNALED_IDS_KEY)
    if not isinstance(raw, list):
        return ()
    return tuple(str(item) for item in raw if item)


def _remember_signaled(session_state: dict, message_id: str) -> None:
    """记录一封"已提前返回过"的邮件（超出上限时丢弃最旧的条目）。"""
    kept = [item for item in _signaled_message_ids(session_state) if item != message_id]
    kept.append(str(message_id))
    session_state[_SIGNALED_IDS_KEY] = kept[-_MAX_SIGNALED_IDS:]


def _workflow_run_id(run_context: RunContext) -> str | None:
    """解析顶层 workflow run 标识（mailbox 的认领归属与取消检查都用它）。

    取值来自 ``session_state["_workflow_run_id"]``（含续跑路径的 ``_parent_run_id`` 兜底）；
    对 ``run_context`` 上同名属性的探测只是**面向未来 agno 版本的兼容分支**——agno 2.6.20
    的 ``RunContext`` 没有 ``workflow_run_id`` 字段，请勿据此认为框架会注入它。
    """
    workflow_run_id = getattr(run_context, "workflow_run_id", None)
    if workflow_run_id:
        return str(workflow_run_id)
    session_state = _session_state(run_context)
    return session_state.get("_workflow_run_id") or session_state.get("_parent_run_id")


def _heartbeat_run_ids(scope: MailboxScope) -> tuple[str, ...]:
    """返回等待期间需要刷新"会话占用"心跳的 run 标识。

    只取 mailbox 的 workflow run 标识（``scope.run_id``）：会话占用标记由
    ``OrchestrationWorkflow`` 以 workflow run_id 登记，Agent 自身的 run_id 不在其中。

    Args:
        scope: 本 run 的 mailbox 消费主体。

    Returns:
        tuple[str, ...]: 单个元素（workflow run 标识）或空元组。
    """
    return (str(scope.run_id),) if scope.run_id else ()


def _cancel_watch_run_ids(run_context: RunContext) -> tuple[str, ...]:
    """收集等待期间需要轮询取消状态的 run 标识。

    两个层级都要看：本次 Agent run（``run_context.run_id``）与顶层 workflow run
    （``session_state["_workflow_run_id"]``）。``/cancel`` 取消的是顶层 workflow run，
    而 cancel_registry 目前并未把 loop 主 Agent 的 run 登记为其子 run（见
    ``src/config/architecture-refactor-design.md`` 记录的已知缺口），只轮询其中一个都会
    漏掉"用户在等待期间取消会话"的场景。

    Args:
        run_context: agno 运行上下文。

    Returns:
        tuple[str, ...]: 去重后的 run 标识（保序）；无可用标识时为空元组。
    """
    candidates = [getattr(run_context, "run_id", None), _workflow_run_id(run_context)]
    return tuple(dict.fromkeys(str(item) for item in candidates if item))
