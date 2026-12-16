# coding=utf-8
"""为模型响应流注入 mailbox 邮件（含用户中途干预 steer）的独立钩子。

mailbox 是**按会话组织、可被第三方写入**的持久化收件箱；本钩子是模型层的消费方：
在 agno 模型响应流的三个安全点排空（drain）mailbox，把邮件作为 user 消息追加到
``messages``，使模型在下一轮调用中据此调整决策；同时产出事件通知前端并持久化。

三个插入点（``Model.aresponse_stream`` 基类实现）：

- **MAILBOX-INSERT-0**（首次模型调用之前）：会话空闲期间投递、或上一轮 run 未消费完
  的邮件，在本轮**首轮规划前**注入。若推迟到 INSERT-1，steer 要晚一个 tool batch
  生效（期间可能已发出方向错误的调用）；若模型首轮直接给出最终回答，则 INSERT-2
  要白付一轮重生成。位置必须在缓存键计算之前——邮件先入 ``messages``，缓存键自然
  含邮件，不会把含邮件的响应存进无邮件键的缓存条目。HITL 续跑同样经此入口：
  重建的 ``messages`` 已含 tool results，邮件追加其后，注入顺序与"恢复后的安全点
  位于 ``tool(result)`` 之后"的设计一致。
- **MAILBOX-INSERT-1**（tool calls 处理完成后）：邮件追加到 messages，随 ``continue``
  进入下一轮，模型自然带上邮件。这是与现状一致的"最近安全点"，``messages`` 末尾已是
  ``tool(result)``，配对完整。
- **MAILBOX-INSERT-2**（无 tool calls，模型已给出最终回答）：检测到邮件时 ``continue``
  让模型带着邮件重新生成，而非 ``break`` 丢弃——这正是最想干预的时刻。

steer 拉取的触发条件（信号驱动）：
    steer 正文的拉取由**认领到的 ``steer`` 信封**触发：投递方在用户提交干预时先让正文
    对 ``consume`` 可见、再投递通知信封；没有信封就不回源，因此投递方的通知是干预生效
    的**硬前提**（契约见 ``docs/agent-mailbox-api-guide.md`` 第 4 节）。信封同时承担
    "拉取失败归还租约重试"与"信号已消费"的记账。

延迟确认与持久化屏障（改动 drain 收尾逻辑前必须读懂）：
    邮件注入的是**内存中的** ``messages``，而框架要到工具批次 checkpoint 或 run 结束
    才把它落库。若在注入点立即 ``mark_processed``，"已确认"与"已持久化"之间存在崩溃
    窗口：进程崩溃后邮件已 ``processed``、内容却不在任何持久化上下文里，业务上永久
    丢失。因此确认被延迟到**持久化屏障**之后，只有两处屏障：

    - **屏障 B1（run 内）**：工具批次 checkpoint。本钩子包装传入的
      ``after_tool_results`` 回调——原回调（同步 messages 进 run_response 并落
      checkpoint）成功返回、**且重新读取 runs 表确认本次 checkpoint 的 run 行确实
      落库**后，才确认"已注入待确认"的邮件；回调抛异常或 run 行写后校验失败都绝不
      确认。不能只看回调是否抛异常：agno 3.1.2 的 ``asave_run`` 会吞掉底层写库异常，
      session 行保存成功而 run 行保存失败时回调仍会正常返回。注入点 T0/T1 的邮件都在
      其后的第一个工具批次屏障上收口。
    - **屏障 B2（跨 run）**：下一轮 run 的 T0（含 HITL 续跑流起点）。此时 ``messages``
      由会话历史重建，``message`` 信封的渲染文本在场即证明"已随历史 run 持久化"，
      据此对账确认（``agent_mailbox.reconcile``）；不在场则不确认，邮件停在
      ``claimed`` 由租约回收重投（至少一次，宁可重复注入也不丢）。

    推论：run 以"无工具批次的最终回答"收尾时（T0/T2 注入后没有再经过 checkpoint），
    邮件保持 ``claimed`` 直到下一轮 run 对账，这是刻意的——对账证据成立前不确认，
    才能兑现"确认即已持久化"。

HITL 配对守卫：
    当本轮将因 HITL（``requires_confirmation`` / ``external_execution`` /
    ``requires_user_input`` / 未解决 requirements）暂停等待用户时，HITL 工具在
    ``arun_function_calls`` 中被跳过、不产生 tool result，``messages`` 末尾是
    ``assistant(tool_call)``。此时若消费 mailbox，会写出
    ``[assistant(tool_call), user(...)]``，暂停落库后恢复时 ``tool(result)`` 再追加到
    邮件之后，破坏 OpenAI 兼容协议的 ``tool_call ↔ tool_result`` 配对。故暂停分支
    **不消费**，邮件留在 mailbox，待恢复后的安全点消费，注入顺序自然位于
    ``tool(result)`` 之后。判定集合与下方 break 条件一致，且被 T1/T2 共用同一函数。
    注意：``stop_after_tool_call`` 不属于 HITL（不暂停等用户，``messages`` 末尾已是
    tool result），不走此守卫，维持原有消费行为。

死循环守卫：
    流级钩子的计数器限制邮件驱动的额外循环次数
    （:attr:`MailboxStreamHook.max_extra_iterations`），防止后端异常持续产出邮件导致模型在
    "无 tool calls 最终回答"路径上无限重生成。达到上限后**不再消费**（而不是先消费
    再丢弃），邮件留在 mailbox 供后续安全点消费。

故障隔离：
    drain 按阶段设界超时（认领/收尾各设独立预算；steer 正文拉取不设外部超时、由
    httpx 内部 2s 约束，保证 consume-once 拉取成功后不存在可取消点——详见
    ``_drain_mailbox_inner`` 的阶段说明）；drain 内部任何异常（网络错误、存储不可用等）
    只记告警并跳过本轮，绝不中断模型循环、工具执行或整轮 run。

=== 重要：框架升级兼容性警告 ===

响应循环由 :mod:`mixin.response_stream_mixin` 统一维护，本模块独立注册邮件钩子。
框架升级时在通用 Mixin 中核对 ``Model.aresponse_stream``；
本模块只维护邮件消费、持久化确认及邮件驱动的循环决定。

另有两条与 ``checkpoint="tool-batch"`` 相关的行为面在搬迁时**不得丢失**：
``after_tool_results`` 回调透传（异常只记日志、不中断 run）与 ``stop_after_tool_call``
提前结束分支。
"""

from dataclasses import dataclass, field
from typing import (
    Any,
    Awaitable,
    Callable,
    Iterable,
    Optional,
    Union,
)

import asyncio
import inspect

from agno.models.message import Message
from agno.models.response import ModelResponse
from agno.utils.log import log_debug, log_warning
from agno.run.agent import RunOutput
from agno.run.team import TeamRunOutput

from agent_mailbox.inject import (
    InjectionPlan,
    build_delivered_event,
    build_injection,
    build_steer_event,
)
from agent_mailbox.reconcile import reconcile_persisted
from agent_mailbox.schema import (
    claim_stage_timeout_seconds,
    drain_max_chars,
    drain_max_messages,
    drain_timeout_seconds,
    finalize_stage_timeout_seconds,
    EnvelopeType,
    lease_seconds,
)
from agent_mailbox.sources import (
    CollectedMail,
    MailboxScope,
    claim_pending,
    confirm_delivery,
    fetch_steer_messages,
    release_envelopes,
    resolve_scope,
)
from mixin.response_stream_mixin import (
    ResponseStreamBoundary,
    ResponseStreamContext,
    ResponseStreamHook,
    ResponseStreamHookResult,
    ResponseStreamMixin,
)
from utils.session_state import resolve_project


@dataclass
class _MailboxDrainOutcome:
    """一次 drain 的结果：待 yield 的事件与本次注入计划。

    Attributes:
        events: 需要按顺序 yield 给调用方的自定义事件。
        plan: 注入计划；None 表示本轮没有可注入的邮件。
    """

    events: list[Any]
    plan: InjectionPlan | None = None


@dataclass
class _MailboxConfirmTracker:
    """单次 ``aresponse_stream`` 生命周期的注入记账（局部对象，不落模型/Agent 实例字段）。

    延迟确认的流级状态（AgentOS 每请求 ``deep_copy`` 重建实例，实例字段会跨请求丢失，
    这里跟随一次模型响应流存在与消亡）：

    - ``injected_ids``：本流已注入过的邮件幂等键。租约意外过期会让认领查询重新拿到
      同一封邮件，据此去重避免**同一 run 内**重复注入；被重新认领的旧邮件只重新进入
      待确认清单（下一个屏障收口），不归还（它们确实已被注入）。
    - ``pending_confirm_ids``：已注入、等待持久化屏障确认的邮件。B1（checkpoint 回调
      包装）触发确认；确认失败保留到下一个屏障重试，跨 run 由 B2 对账兜底。
    """

    injected_ids: set[str] = field(default_factory=set)
    pending_confirm_ids: list[str] = field(default_factory=list)

    def note_injected(self, message_ids: Iterable[str]) -> None:
        """记录一批"已注入"的邮件（幂等，进入待确认清单）。"""
        for message_id in message_ids:
            self.injected_ids.add(message_id)
            if message_id not in self.pending_confirm_ids:
                self.pending_confirm_ids.append(message_id)

    def take_pending(self) -> list[str]:
        """快照当前待确认清单（确认成功后调用 :meth:`mark_confirmed` 移除）。"""
        return list(self.pending_confirm_ids)

    def mark_confirmed(self, message_ids: Iterable[str]) -> None:
        """把成功确认的邮件移出待确认清单。"""
        confirmed = set(message_ids)
        self.pending_confirm_ids = [
            item for item in self.pending_confirm_ids if item not in confirmed
        ]


def _checkpoint_persistence_agent(callback: Any) -> Any | None:
    """从 agno tool-batch checkpoint 回调中取出持有 ``db`` 的 Agent。

    agno 3.1.2 的 ``abuild_after_tool_results_callback()`` 返回的闭包固定捕获
    ``agent`` / ``run_response`` / ``session`` / ``run_messages`` / ``run_context``
    （见 ``agno/agent/_run.py``）。持久化屏障需要按回调里真实的 Agent 与 DB 重读
    runs 表，因此这里按闭包 freevar 名取 ``agent``；取不到说明调用方传入的是自定义
    ``after_tool_results`` 回调（没有可校验的持久化上下文），调用方退回旧语义。

    Args:
        callback: 传入模型 ``aresponse_stream`` 的 ``after_tool_results`` 回调。

    Returns:
        闭包捕获的 Agent；不是 agno checkpoint 回调时返回 None。
    """
    code = getattr(callback, "__code__", None)
    closure = getattr(callback, "__closure__", None)
    if code is None or not closure:
        return None
    for name, cell in zip(getattr(code, "co_freevars", ()), closure):
        if name != "agent":
            continue
        try:
            return cell.cell_contents
        except ValueError:  # 空 cell（理论上不会出现在已构建的回调里）
            return None
    return None


def _persisted_run_field(run: Any, name: str) -> Any:
    """读取 run 行字段，兼容反序列化对象与 adapter 返回的 dict。"""
    if isinstance(run, dict):
        return run.get(name)
    return getattr(run, name, None)


class MailboxStreamHook(ResponseStreamHook):
    """独立消费邮件并维护确认屏障，所有活动状态仅属于本条响应流。"""

    max_extra_iterations = 10

    def __init__(self, context: ResponseStreamContext) -> None:
        """创建独立的确认清单和邮件驱动循环计数器。"""
        super().__init__(context)
        self._tracker = _MailboxConfirmTracker()
        self._iteration_count = 0

    async def on_boundary(
        self, boundary: ResponseStreamBoundary
    ) -> ResponseStreamHookResult:
        """按原有门禁消费邮件；只有结束候选点可以要求重新生成。"""
        context = self.context
        at_start = boundary == ResponseStreamBoundary.BEFORE_CACHE
        if at_start:
            scope = resolve_scope(context.run_response)
            if context.after_tool_results is not None and scope is not None:
                context.after_tool_results = self._awrap_after_tool_results(
                    context.after_tool_results,
                    self._tracker,
                    scope.run_id,
                    resolve_project(
                        getattr(context.run_response, "session_state", None)
                    ),
                    run_response=context.run_response,
                )
        elif boundary == ResponseStreamBoundary.AFTER_TOOL_BATCH:
            if context.will_pause_for_hitl:
                return ResponseStreamHookResult()
        elif boundary == ResponseStreamBoundary.BEFORE_FINISH:
            if self._iteration_count >= self.max_extra_iterations:
                return ResponseStreamHookResult()
        else:
            return ResponseStreamHookResult()

        outcome = await self._drain_mailbox(
            context.run_response,
            context.messages,
            tracker=self._tracker,
            at_run_start=at_start,
        )
        if outcome.events and not at_start:
            self._iteration_count += 1
        return ResponseStreamHookResult(
            events=tuple(outcome.events),
            continue_response=(
                boundary == ResponseStreamBoundary.BEFORE_FINISH
                and bool(outcome.events)
            ),
        )

    async def _drain_mailbox(
        self,
        run_response: Optional[Union[RunOutput, TeamRunOutput]],
        messages: list[Message],
        *,
        tracker: Optional[_MailboxConfirmTracker] = None,
        at_run_start: bool = False,
    ) -> _MailboxDrainOutcome:
        """排空本会话 mailbox 并把邮件注入 ``messages``（分阶段超时 + 整体兜底）。

        故障隔离：每个阶段的 await 都有界（见 :meth:`_drain_mailbox_inner` 的阶段说明），
        异常只记告警，任何失败都返回"本轮无邮件"，绝不把异常抛进模型循环。

        Args:
            run_response: 当前运行响应，提供会话标识与 run 标识；为 None 时跳过。
            messages: 当前消息列表；邮件将追加到其中（user 角色，逐条独立成条）。
            tracker: 流级注入记账（延迟确认）；None 时不做同流去重与待确认记录。
            at_run_start: 是否处于流起点（T0）。为 True 时先执行跨 run 对账（屏障 B2，
                ``messages`` 此时由历史重建，"渲染文本在场"即持久化证据）。

        Returns:
            _MailboxDrainOutcome: 待 yield 的事件与注入计划。
        """
        scope = resolve_scope(run_response)
        if scope is None or not scope.envelope_types():
            # 标识解析失败或该 run 按门禁无权消费任何信封类型：不发起任何查询。
            return _MailboxDrainOutcome(events=[])

        # 项目组名（``session_state["_project"]``）在这里解析一次并下传：它只服务
        # "异步任务通知已处理"的回报（见 agent_mailbox.async_job_confirm），与
        # scope 一样是 per-run 数据，不能放 Agent 实例字段（AGENTS.md 硬约束）。
        group_name = resolve_project(getattr(run_response, "session_state", None))

        try:
            return await asyncio.wait_for(
                self._drain_mailbox_inner(
                    scope,
                    messages,
                    tracker=tracker,
                    at_run_start=at_run_start,
                    group_name=group_name,
                ),
                timeout=drain_timeout_seconds(),
            )
        except asyncio.TimeoutError:
            log_warning(f"agent mailbox: drain timed out for run {scope.run_id}")
            return _MailboxDrainOutcome(events=[])
        except Exception as exc:  # noqa: BLE001
            log_warning(f"agent mailbox: drain skipped for run {scope.run_id}: {exc}")
            return _MailboxDrainOutcome(events=[])

    async def _drain_mailbox_inner(
        self,
        scope: MailboxScope,
        messages: list[Message],
        *,
        tracker: Optional[_MailboxConfirmTracker] = None,
        at_run_start: bool = False,
        group_name: str = "",
    ) -> _MailboxDrainOutcome:
        """drain 的实际流程：对账（仅 T0）→ 认领 → 拉取 → 注入 → 归还（不再确认）。

        超时按阶段拆分，各阶段取消语义不同：

        - **对账**（仅流起点，独立预算同认领）：被取消是安全的——未确认的邮件停在
          ``claimed``，下一轮 run 的 T0 会再次对账；
        - **认领**（独立预算，默认 5s）：被取消是安全的——consume-once 动作尚未发生，
          邮件停在 ``claimed`` 由租约回收（to_thread 内的同步事务仍会完成）；
        - **steer 正文拉取**：**不设外部超时**，仅由 httpx 客户端内部 2s 超时约束。
          这是关键：拉取成功（consume-once，正文已被后端消费）到注入完成之间没有
          await 点，外部预算的定时器若在此窗口触发，干预正文会被永久丢失（重新
          认领后拉取为空，信封被确认 processed）。不给该阶段设外部预算即可使
          取消窗口结构性为零；
        - **注入**：纯内存操作，无 await，不可被取消；
        - **收尾（归还）**（独立预算，默认 5s）：被取消是安全的——注入已完成，
          to_thread 内的事务照常跑完，最坏情况邮件停在 ``claimed`` 由租约回收。

        **确认不在本流程内**：注入的邮件记入 ``tracker`` 待确认清单，由持久化屏障
        （B1 checkpoint 回调包装 / B2 下一轮 T0 对账）确认。收尾超时/失败因此不会
        造成"已确认未持久化"，只会让邮件多停留一段 ``claimed``（租约兜底）。

        外层另有整体兜底（``drain_timeout_seconds``，默认 10s），仅覆盖未来可能
        新增的未设界 await；其默认值必须大于"认领预算 + httpx 2s"，否则兜底
        定时器可能替代拉取的内部约束。
        """
        # 阶段 0（仅流起点）：跨 run 对账（屏障 B2）。必须在认领之前：先把"上一轮
        # 已注入且已持久化"的邮件确认掉，认领查询才不会把它们当新邮件重投。
        if at_run_start:
            try:
                await asyncio.wait_for(
                    reconcile_persisted(scope, messages, group_name=group_name),
                    timeout=claim_stage_timeout_seconds(),
                )
            except asyncio.TimeoutError:
                log_warning(
                    f"agent mailbox: reconcile stage timed out for run {scope.run_id}"
                )
            except Exception as exc:  # noqa: BLE001
                log_warning(
                    f"agent mailbox: reconcile skipped for run {scope.run_id}: {exc}"
                )

        # 阶段 1：认领。
        try:
            collected = await asyncio.wait_for(
                claim_pending(
                    scope,
                    limit=self._mailbox_drain_limit(),
                    lease_seconds_value=lease_seconds(),
                ),
                timeout=claim_stage_timeout_seconds(),
            )
        except asyncio.TimeoutError:
            log_warning(f"agent mailbox: claim stage timed out for run {scope.run_id}")
            return _MailboxDrainOutcome(events=[])

        # 租约意外过期会让认领查询重新拿到本流已注入过的邮件：从注入批次中剔除
        # （同一 run 内不重复注入），只把它们的幂等键重新记入待确认清单，由下一个
        # 屏障收口；不归还——它们确实已被注入，归还会让后续安全点再注一次。
        if tracker is not None:
            reclaimed = [
                envelope
                for envelope in collected.envelopes
                if envelope.message_id in tracker.injected_ids
            ]
            if reclaimed:
                collected = CollectedMail(
                    scope=scope,
                    envelopes=[
                        envelope
                        for envelope in collected.envelopes
                        if envelope.message_id not in tracker.injected_ids
                    ],
                )
                tracker.note_injected(
                    envelope.message_id for envelope in reclaimed
                )

        # 阶段 2：steer 正文拉取（无外部超时，理由见 docstring）。
        #
        # 触发条件只看"是否认领到 steer 信封"（信号驱动）：投递方在用户提交干预时投递
        # 通知信封，正文的事实源仍在 QA 后端，由本阶段回源拉取（consume-once）。没有
        # 信封即不回源，因此**投递方漏投通知 = 干预端到端静默失效**，两端必须成对
        # （见 docs/agent-mailbox-api-guide.md 第 4 节）。
        steer_texts: list[str] = []
        extra_release_ids: list[str] = []
        steer_envelopes = [
            item for item in collected.envelopes
            if item.envelope_type is EnvelopeType.steer
        ]
        if steer_envelopes:
            fetched = await fetch_steer_messages(scope)
            if fetched.ok:
                if fetched.texts:
                    log_debug(
                        f"agent mailbox: pulled {len(fetched.texts)} steer message(s) "
                        f"for run {scope.run_id}"
                    )
                else:
                    # 成功但无正文 = 后端已无待处理干预（响应形状不符的情形由
                    # ``fetch_steer_messages`` 自己告警）。
                    log_debug(
                        f"agent mailbox: no pending steer message for run {scope.run_id}"
                    )
                steer_texts = list(fetched.texts)
            else:
                # 正文没拉到：归还 steer 记录（进收尾阶段），让后续安全点重试；
                # 同批认领到的 message 信封内容已定稿，不受影响，照常注入。
                extra_release_ids = [item.message_id for item in steer_envelopes]
                collected = CollectedMail(
                    scope=scope,
                    envelopes=[
                        item for item in collected.envelopes
                        if item.envelope_type is not EnvelopeType.steer
                    ],
                )

        # 阶段 3：渲染与注入（纯 CPU/内存，无 await —— 拉取成功后到注入完成之间
        # 不存在可取消点，这是"干预不丢"的结构保证）。
        collected = CollectedMail(
            scope=scope,
            envelopes=collected.envelopes,
            steer_texts=steer_texts,
        )
        plan = build_injection(collected, max_chars=drain_max_chars())
        for item in plan.items:
            messages.append(Message(role="user", content=item.content))
        # 注入记账必须在收尾之前（收尾超时/失败也不能丢掉待确认清单）。
        if tracker is not None:
            tracker.note_injected(plan.injected_message_ids)

        events = [
            event
            for event in (build_steer_event(plan), build_delivered_event(plan))
            if event is not None
        ]

        # 阶段 4：收尾（仅归还超预算/拉取失败的租约）。已注入邮件的确认不在本流程：
        # 见类 docstring 的"延迟确认与持久化屏障"——由 checkpoint 回调包装（B1）或
        # 下一轮 T0 对账（B2）在持久化证据成立后确认。
        try:
            await asyncio.wait_for(
                self._finalize_drain(plan, extra_release_ids=extra_release_ids),
                timeout=finalize_stage_timeout_seconds(),
            )
        except asyncio.TimeoutError:
            log_warning(
                f"agent mailbox: finalize stage timed out for run {scope.run_id} "
                f"(injection already applied; envelopes stay claimed until lease expiry)"
            )
        except Exception as exc:  # noqa: BLE001
            log_warning(
                f"agent mailbox: finalize stage failed for run {scope.run_id}: {exc}"
            )
        return _MailboxDrainOutcome(events=events, plan=plan)

    async def _finalize_drain(
        self,
        plan: InjectionPlan,
        *,
        extra_release_ids: list[str],
    ) -> None:
        """收尾：归还（拉取失败/超预算）已认领但未注入的邮件租约。

        确认（``mark_processed``）不在此处：注入的邮件由持久化屏障确认（B1/B2），
        收尾失败的最坏结果只是邮件多停留 ``claimed``（租约回收），不再存在
        "已确认但未持久化"的窗口。
        """
        await release_envelopes(
            list(plan.skipped_message_ids) + list(extra_release_ids), plan.scope.run_id
        )

    async def _aconfirm_pending_after_checkpoint(
        self,
        tracker: _MailboxConfirmTracker,
        run_id: str,
        group_name: str,
    ) -> None:
        """屏障 B1 达成后的确认：checkpoint 持久化成功，把待确认邮件标记 ``processed``。

        有界且自带遏制：确认失败（含超时与重试耗尽）只告警并**保留**待确认清单——
        本 run 的下一个屏障会重试，run 结束后由下一轮 T0 对账（B2）兜底；绝不让
        确认问题打断模型循环。

        Args:
            tracker: 流级注入记账（待确认清单）。
            run_id: 确认归属的 workflow run 标识。
            group_name: 会话所属项目组；只用于异步任务通知的处理回报，取不到时空串。
        """
        ids = tracker.take_pending()
        if not ids:
            return
        try:
            await asyncio.wait_for(
                confirm_delivery(ids, run_id, group_name=group_name),
                timeout=finalize_stage_timeout_seconds(),
            )
            tracker.mark_confirmed(ids)
        except Exception as exc:  # noqa: BLE001
            log_warning(
                f"agent mailbox: post-checkpoint confirm failed for run {run_id} "
                f"(kept pending for next barrier): {exc}"
            )

    async def _ais_checkpoint_persisted(
        self, callback: Any, run_response: Any
    ) -> bool:
        """校验 checkpoint 回调之后本次 run 行确实落库。

        agno 3.1.2 的 checkpoint 写库由 ``apersist_run_in_session`` 完成：先保存
        session 行，再保存 run 行；两步都会吞掉底层异常（只记 warning）。因此
        "回调正常返回"不等于"run 行已持久化"，必须按回调闭包里的 Agent 与 DB
        重读 runs 表，并核对该行的 ``last_checkpoint_at_message_index`` 与当前
        run_response 一致（防止读到更早 checkpoint 留下的旧行）。

        自定义 ``after_tool_results`` 回调不是 agno checkpoint（闭包里没有 Agent），
        没有可校验的持久化上下文，返回 True 保持旧的"回调成功即屏障达成"语义；
        项目生产路径的 checkpoint 回调由 agno 构造，必然可校验。

        Args:
            callback: 本次调用的 ``after_tool_results`` 回调。
            run_response: 当前 run 状态（提供 run_id 与 checkpoint 消息下标）。

        Returns:
            bool: 是否确认本次 checkpoint 的 run 行已落库。无法判定（DB 不可用、
                回调不是 checkpoint）时按保守方向处理：真实 checkpoint 返回 False，
                自定义回调返回 True。
        """
        agent = _checkpoint_persistence_agent(callback)
        if agent is None:
            log_debug(
                "agent mailbox: after_tool_results 非 agno checkpoint 回调，"
                "跳过 run 行写后校验"
            )
            return True
        db = getattr(agent, "db", None)
        run_id = getattr(run_response, "run_id", None)
        if db is None or not run_id:
            return False
        get_run = getattr(db, "get_run", None)
        if not callable(get_run):
            log_warning(
                f"agent mailbox: checkpoint run 行校验失败（db 不支持 get_run）"
                f" run_id={run_id} db={type(db).__name__}"
            )
            return False
        try:
            # 同步 DB（生产 PostgresDb）的 get_run 是阻塞调用，必须离开事件循环；
            # 异步 DB 的 get_run 本身就是协程。
            if inspect.iscoroutinefunction(get_run):
                persisted = await get_run(run_id)
            else:
                persisted = await asyncio.to_thread(get_run, run_id)
        except Exception as exc:  # noqa: BLE001 - 校验失败不打断模型循环
            log_warning(
                f"agent mailbox: checkpoint run 行读取失败 run_id={run_id}: {exc}"
            )
            return False
        if persisted is None:
            log_warning(
                f"agent mailbox: checkpoint run 行未落库（session 行已保存也可能走到这里）"
                f" run_id={run_id}"
            )
            return False
        expected_index = getattr(run_response, "last_checkpoint_at_message_index", None)
        if expected_index is None:
            return True
        actual_index = _persisted_run_field(
            persisted, "last_checkpoint_at_message_index"
        )
        if actual_index != expected_index:
            log_warning(
                f"agent mailbox: checkpoint run 行不是最新版本 run_id={run_id} "
                f"expected_index={expected_index} actual_index={actual_index}"
            )
            return False
        return True

    def _awrap_after_tool_results(
        self,
        callback: Callable[["ModelResponse"], Awaitable[None]],
        tracker: _MailboxConfirmTracker,
        run_id: str,
        group_name: str,
        *,
        run_response: Any,
    ) -> Callable[["ModelResponse"], Awaitable[None]]:
        """包装 checkpoint 回调，构成屏障 B1：原回调与 run 行校验都成功后才确认。

        原回调的异常原样上抛（由 ``aresponse_stream`` 调用点的 try/except 记日志），
        抛异常即"屏障未达成"，绝不确认——这是"确认即已持久化"的第一层判定。回调
        正常返回后还要重读 runs 表（``_ais_checkpoint_persisted``）：框架会吞掉 run
        行写库异常，只有写后校验才能防止"session 行保存成功、run 行保存失败"时误确认。
        """

        async def _wrapped(model_response: "ModelResponse") -> None:
            await callback(model_response)
            # checkpoint 本身仍须执行；无待确认邮件时无需额外重读 run 行。
            if not tracker.pending_confirm_ids:
                return
            if not await self._ais_checkpoint_persisted(callback, run_response):
                log_warning(
                    f"agent mailbox: checkpoint 屏障未达成（run 行未确认落库），"
                    f"保留待确认邮件等待下一屏障 run_id={run_id}"
                )
                return
            await self._aconfirm_pending_after_checkpoint(tracker, run_id, group_name)

        return _wrapped

    def _mailbox_drain_limit(self) -> int:
        """单次 drain 的认领条数上限（= 注入条数预算）。

        独立成方法便于子类按业务量覆盖，无需触碰 drain 主流程。
        """
        return drain_max_messages()


def register_mailbox_hook() -> None:
    """将邮件钩子独立注册到通用响应流，由应用装配入口调用。"""
    ResponseStreamMixin.register_hook(MailboxStreamHook)
