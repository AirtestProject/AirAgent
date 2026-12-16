# coding=utf-8
"""Workflow 持久化事件过滤 Mixin。

提供 ``save_session`` / ``asave_session`` 的重写，在持久化到数据库之前
对 ``WorkflowRunOutput.events`` 中的内容增量事件（RunContent / RunIntermediateContent / TeamRunContent）
做连续合并，并剔除无需落库的事件（TeamRunIntermediateContent / 心跳等），
避免流式输出产生的大量内容增量事件占用数据库存储空间。

设计考量：
- 不使用 ``events_to_skip`` 机制：agno 框架的 ``events_to_skip`` 在
  ``_handle_event`` 中生效时会直接 return，跳过事件流写入和 WebSocket
  广播，导致前端无法收到事件。该方案不可行。
- 两阶段处理（节省运行时内存 + 确保 DB 洁净）：
  阶段一（``_handle_event`` 重写）：在事件写入 ``workflow_run_response.events``
  内存列表时合并内容增量事件的落库副本、剔除无需持久化的事件，但不影响事件流写入
  和通过 WebSocket 推送。通过**临时关闭 ``store_events`` 再调用父类**实现，
  不复制 agno 逻辑，避免版本升级维护成本。
  阶段二（``save_run`` / ``asave_run`` 与 ``save_session`` / ``asave_session``
  重写）：对需要持久化到 DB 的事件做恢复（CustomEvent 子类还原）和二次过滤
  （以防某些不应落库的事件类型逃过了阶段一），保存后恢复原始引用。对运行时
  事件流转（yield、事件流、WebSocket 推送）完全无影响。
- 使用 Mixin 而非直接在各 Workflow 中重复实现，保持 DRY 原则。
- 同步 DB 卸载：异步写入口 ``asave_run`` 把整条落库链（过滤 / 瘦身 / 序列化 / 写库）
  交给工作线程（见 ``workflow.run_persistence``），避免框架内部
  ``_apersist_session_and_run`` 在事件循环里同步写 run 阻塞 SSE。

合并策略（针对 RunContent / RunIntermediateContent / TeamRunContent）：
  流式输出会为同一段回答产生大量内容增量事件（每 token 一条）。为节约运行时
  内存与 DB 存储空间，对**连续的、相同 run_id 且相同事件类型**的增量事件就地
  合并为一条：``content`` 与 ``reasoning_content`` 分别按顺序拼接，``created_at``
  取段内最新。Team 模式下不同 member agent 的 RunContent 事件携带各自的 run_id，
  天然按 run_id 分组互不干扰，即使交替出现也能各自合并。

  合并判定维度刻意只用 ``(事件类型, run_id)``：不引入 agent_id / step_id /
  载荷形状等额外约束。同一 run_id 下若 agent_id 或载荷形状发生切换（例如先纯
  reasoning 后纯 content），仍按需求合并为同一条，避免被错误切断。

原因分析：
  AgentOS 在注册 workflow 时会强制设置 ``store_events=True``
  （``agno/os/app.py``），导致流式输出产生的所有事件（包括大量
  RunContent 内容增量）被写入 ``workflow_run_response.events`` 内存列表，
  并最终持久化到 DB。通过在入口处过滤，同时节约运行时内存和 DB 存储空间。
"""

from __future__ import annotations

import contextlib
from copy import copy
from dataclasses import fields as dataclass_fields, replace as dataclass_replace
from typing import TYPE_CHECKING, Any, Optional, Set

from agno.run.agent import RunEvent
from agno.run.team import TeamRunEvent

from agent_mailbox.schema import AGENT_MAILBOX_DELIVERED_CUSTOM_EVENT
from extensions.events import can_restore, restore_event
from workflow.event_content_truncation import truncate_event_content
from workflow.run_persistence import asave_run_offloading
from workflow.run_storage_slim import slim_executor_runs_for_storage
from workflow.session_event_truncation import truncate_tool_call_results_for_storage

if TYPE_CHECKING:
    from agno.run.workflow import WorkflowRunOutput, WorkflowRunOutputEvent
    from agno.session.workflow import WorkflowSession


# 可合并的内容增量事件类型值集合（按 event 字段匹配）
# 这些事件流式产生、数量极大，按 run_id 连续合并后落库，可显著节约 DB 存储空间
_DEFAULT_MERGEABLE_CONTENT_EVENT_VALUES: Set[str] = {
    RunEvent.run_content.value,
    RunEvent.run_intermediate_content.value,
    TeamRunEvent.run_content.value,
}

# 默认过滤（直接丢弃、不合并）的事件类型值集合（按 event 字段匹配）
# TeamRunIntermediateContent 是 team member 的中间内容增量，仅用于实时展示，无需落库
_DEFAULT_SKIP_EVENT_VALUES: Set[str] = {
    TeamRunEvent.run_intermediate_content.value,
}

# 默认过滤的 custom_event 子类型值集合（按 custom_event 字段匹配）
# 这些事件仅用于实时 SSE 推送（保活/瞬时状态展示），无需持久化到数据库
_DEFAULT_SKIP_CUSTOM_EVENT_VALUES: Set[str] = {
    "RemoteAgentHITLHeartbeat",
}


def _carry_event_index(source: Any, target: Any) -> Any:
    """把源事件上的真实流序号复制到重建事件上。

    ``event_index`` 声明在 ``_EventIndexCarrier`` 上，**不是 dataclass 字段**：
    无论是 ``dataclasses.replace`` 还是项目按字段重建 CustomEvent 子类，
    都不会自动复制它。落库/回放副本一旦丢掉该字段，DB 回放就只能按列表位置
    重新编号，与真实序号混排后出现回退（如 23 -> 16）。
    合并段从首个发布事件读取序号，因为 Redis 可能在合并之后才回填。

    Args:
        source: 原始事件（可能带 ``event_index``）。
        target: 重建后的事件；与 ``source`` 相同则直接返回。

    Returns:
        带真实序号的重建事件；源事件无序号或目标已有序号时不做覆盖。
    """
    if target is source:
        return target
    index_source = getattr(source, "_storage_index_source", source)
    source_index = getattr(index_source, "event_index", None)
    if source_index is None or getattr(target, "event_index", None) is not None:
        return target
    with contextlib.suppress(Exception):
        target.event_index = source_index
    return target


def _replace_event_fields(event: Any, **changes: Any) -> Any:
    """对 dataclass 事件做字段替换，仅替换事件类实际声明的字段。

    agno 的 ``IntermediateRunContentEvent`` 没有 ``reasoning_content`` 字段，
    若无条件传 ``reasoning_content=`` 会让 ``dataclasses.replace`` 抛 TypeError，
    导致 ``_normalize_content_event_for_storage`` 走兜底分支返回原对象、无法将
    ``content`` 规范化为字符串。本函数先过滤未声明字段再替换；非 dataclass 原样返回。
    """
    try:
        valid_names = {f.name for f in dataclass_fields(event)}
    except TypeError:
        return event
    replaced = dataclass_replace(
        event, **{k: v for k, v in changes.items() if k in valid_names}
    )
    # ``event_index`` 不是 dataclass 字段，replace 生成的新对象会退回类默认值
    # None；这里显式带过去，保证落库副本仍能按真实序号回放。
    return _carry_event_index(event, replaced)


class EventStorageFilterMixin:
    """在持久化 run / session 前过滤掉指定类型的事件。

    需要与 ``agno.workflow.Workflow`` 配合使用（MRO 中需要有 Workflow 提供的
    ``save_run`` / ``asave_run`` / ``save_session`` / ``asave_session`` 父类方法）。

    两阶段处理设计：

    - **阶段一（运行时内存合并/过滤）**：重写 ``_handle_event``，在事件进入
      ``workflow_run_response.events`` 内存列表时就地合并内容增量事件、剔除
      无需持久化的事件，节约运行时内存。通过临时关闭 ``store_events`` 再调用
      ``super()._handle_event()`` 实现，不影响事件流写入和 WebSocket 广播。
    - **阶段二（持久化二次过滤）**：重写 ``save_run`` / ``asave_run`` 与
      ``save_session`` / ``asave_session``，在写入 DB 前对已保留的事件做恢复
      （CustomEvent 子类还原）和二次过滤，确保不会有意外的冗余事件落库；
      run 写入口同时截断超长工具调用结果（见 ``session_event_truncation``）。

    Attributes:
        _mergeable_content_event_values: 需要**合并**的内容增量事件类型值集合
            （按 ``event`` 字段匹配），默认为 ``{"RunContent", "RunIntermediateContent", "TeamRunContent"}``。
            连续的、相同 run_id 且相同事件类型的事件会被合并为一条后落库。
        _skip_event_values_for_storage: 需要**直接丢弃**的事件类型值集合
            （按 ``event`` 字段匹配），默认为 ``{"TeamRunIntermediateContent"}``。
            子类可覆盖以自定义过滤规则。
        _skip_custom_event_values_for_storage: 需要在存储时过滤的 custom_event 子类型值集合
            （按 ``custom_event`` 字段匹配），默认为 ``{"RemoteAgentHITLHeartbeat"}``。
            这些事件仅用于实时 SSE 推送（保活/瞬时状态展示），无需占用数据库存储空间。
    """

    _mergeable_content_event_values: Set[str] = _DEFAULT_MERGEABLE_CONTENT_EVENT_VALUES
    _skip_event_values_for_storage: Set[str] = _DEFAULT_SKIP_EVENT_VALUES
    _skip_custom_event_values_for_storage: Set[str] = _DEFAULT_SKIP_CUSTOM_EVENT_VALUES

    # ═══════════════════════════════════════════════════════════════════
    #  阶段一：运行时内存合并/过滤（_handle_event）
    # ═══════════════════════════════════════════════════════════════════

    @classmethod
    def _should_skip_memory_store(cls, event: Any) -> bool:
        """判断事件是否应跳过写入 ``workflow_run_response.events`` 内存列表。

        命中 ``_skip_event_values_for_storage``（直接丢弃）或
        ``_skip_custom_event_values_for_storage``（心跳等）的事件返回 True。

        注意：可合并的内容增量事件（RunContent / TeamRunContent）不在此列——
        它们由 ``_handle_event`` 走就地合并路径写入内存，而非被丢弃。

        Args:
            event: 待判断的事件对象。

        Returns:
            True 表示该事件不需要写入内存事件列表。
        """
        event_type = getattr(event, "event", None)
        if event_type in cls._skip_event_values_for_storage:
            return True
        custom_event = getattr(event, "custom_event", None)
        if custom_event in cls._skip_custom_event_values_for_storage:
            return True
        return False

    @classmethod
    def _is_mergeable_content_event(cls, event: Any) -> bool:
        """判断事件是否为可合并的内容增量事件（RunContent / TeamRunContent）。

        Args:
            event: 待判断的事件对象。

        Returns:
            True 表示该事件参与就地合并。
        """
        return getattr(event, "event", None) in cls._mergeable_content_event_values

    @staticmethod
    def _content_event_group_key(event: Any) -> Optional[tuple]:
        """提取内容增量事件的分组键 ``(事件类型, run_id, agent_id, team_id)``。

        Agent 流 RunContent 携带 ``agent_id``（``team_id`` 为 None），
        Team 流 TeamRunContent 携带 ``team_id``（``agent_id`` 为 None），
        二者天然互斥，可统一用一个元组表达。

        Args:
            event: 待提取的事件对象。

        Returns:
            分组键元组；若事件缺少 ``event`` / ``run_id`` 字段则返回 None。
        """
        event_type = getattr(event, "event", None)
        run_id = getattr(event, "run_id", None)
        if event_type is None or run_id is None:
            return None
        return (
            event_type,
            run_id,
            getattr(event, "agent_id", None),
            getattr(event, "team_id", None),
        )

    @staticmethod
    def _append_content_parts(tail: Any, event: Any) -> None:
        """把 ``event`` 的 content / reasoning_content 追加到 ``tail`` 上。

        就地 mutate ``tail``（dataclass 可变）。``content`` 与
        ``reasoning_content`` 各自按序拼接；调用方需保证 ``tail`` 的这两个
        字段已是字符串（落库前由阶段二开段时规范化为 ``""``），None / 空串
        视作无内容不参与拼接。``created_at`` 取较大值。

        Args:
            tail: 内存列表中的合并事件对象（将被就地修改）。
            event: 当前到达的内容增量事件。
        """
        tail_content = getattr(tail, "content", None)
        event_content = getattr(event, "content", None)
        if event_content:
            setattr(
                tail,
                "content",
                (tail_content if tail_content else "")
                + (event_content if isinstance(event_content, str) else str(event_content)),
            )

        tail_reasoning = getattr(tail, "reasoning_content", None)
        event_reasoning = getattr(event, "reasoning_content", None)
        if event_reasoning:
            setattr(
                tail,
                "reasoning_content",
                (tail_reasoning if tail_reasoning else "") + event_reasoning,
            )

        tail_created_at = getattr(tail, "created_at", None)
        event_created_at = getattr(event, "created_at", None)
        if event_created_at is not None and (
            tail_created_at is None or event_created_at > tail_created_at
        ):
            setattr(tail, "created_at", event_created_at)

    @staticmethod
    def _merge_content_into_tail(
        events: list[Any],
        event: Any,
    ) -> None:
        """阶段一合并：将内容增量追加到队列末尾的同组落库副本。

        仅处理最简单的连续场景：若 ``events`` 末尾事件与 ``event`` 同组
        （相同事件类型 + 相同 run_id + 相同 agent_id/team_id），则把
        ``event`` 的 ``content`` / ``reasoning_content`` 追加到末尾事件，
        不引入新条目；否则把 ``event`` 追加为新的一条。首次拼接时浅拷贝
        段首事件，避免改写已进入发布队列的内容，保留段首引用供落库时读取序号。

        设计动机：
          同一个 agent / team 的一段流式输出通常产生大量**连续**的同组
          RunContent 增量，本方法在运行时就把它们收敛成一条，显著节约
          ``workflow_run_response.events`` 内存占用。Team 模式下不同
          member agent 的增量会交替出现，此处因末尾不同组而各自 append，
          交替合并留待阶段二（落库前）的 ``_merge_content_events_for_storage``
          统一处理。

        Args:
            events: ``workflow_run_response.events`` 内存列表（可能为 None）。
            event: 待合并的内容增量事件。
        """
        if events is None:
            return
        tail = events[-1] if events else None
        if tail is None or EventStorageFilterMixin._content_event_group_key(
            tail
        ) != EventStorageFilterMixin._content_event_group_key(event):
            # 不同组或列表为空：直接追加。
            events.append(event)
            return
        if getattr(tail, "_storage_index_source", None) is None:
            storage_tail = copy(tail)
            storage_tail._storage_index_source = tail
            storage_tail.event_index = None
            events[-1] = tail = storage_tail
        EventStorageFilterMixin._append_content_parts(tail, event)

    def _handle_event(
        self,
        event: "WorkflowRunOutputEvent",
        workflow_run_response: "WorkflowRunOutput",
    ) -> "WorkflowRunOutputEvent":
        """重写 agno 的 ``_handle_event``，在写入内存 list 时合并/过滤事件。

        与 agno 3.1.2 的父类签名保持一致（只有 ``event`` /
        ``workflow_run_response`` 两个入参）；2.x 的 ``websocket_handler`` 形参已
        随 ``_apublish_stream_event`` 的引入删除。

        三类事件分别处理：

        1. **可合并内容增量事件**（RunContent / TeamRunContent）：临时关闭
           ``store_events`` 调父类（父类只做落库侧的形状整理与 append，事件流
           写入已由框架的 ``_apublish_stream_event`` 独立完成），随后自行维护内存
           列表——若末尾事件与当前事件同组（同类型 + 同 run_id + 同
           agent_id/team_id）则合并到末尾的落库副本，否则 append。这是阶段一"粗合并"，
           仅处理连续同组增量以省内存；team 交替等场景留待阶段二最终合并。
        2. **直接丢弃事件**（TeamRunIntermediateContent / 心跳等）：临时关闭
           ``store_events`` 调父类，跳过 ``events.append()``，事件流写入与
           WebSocket 广播不受影响。
        3. **其余事件**：原样委托父类。

        选择方案：临时关 ``store_events`` + 委托父类 + 自维护内存列表，
        而非在 Mixin 中复刻 agno 的事件处理逻辑。后者维护成本高——agno 版本
        升级时这些内部逻辑可能变化。

        备选方案：直接复制 agno 的 ``_handle_event`` 实现并只改
        ``events.append`` 那三行。不采用，原因同上。

        竞态说明（为什么临时改写共享的 ``store_events`` 是安全的）：
        为让父级跳过内容/跳过事件的 append，本方法临时把 ``self.store_events`` 置
        ``False``。本方法是**纯同步**代码：``super()._handle_event`` 只做内存/落库侧
        处理（agno 3.x 的事件传输在异步的 ``_apublish_stream_event`` →
        ``get_event_stream().add_event``，由消费方调用，不在本调用链上），**不含任何
        ``await`` 挂起点**。因此"置 False → 调用父类 → 恢复 True"的窗口内事件循环被
        冻结，其他任务根本无法运行、也就观察不到 ``store_events == False``。
        历史上已删除的异步副本曾在该窗口内 ``await`` Redis 写入，导致并发会话的非内容
        事件漏落库（见提交 ``321178b``）。

        关键不变式：**同步路径的 ``store_events`` 改写必须在阻塞区内完成，不得引入
        await**。若未来改为异步实现，必须把"本条是否落库"改成每次调用内的局部参数，
        不能再改写共享实例属性，否则会复现同样的竞态。
        """
        event = truncate_event_content(event)

        # 可合并内容增量事件：合并到内存列表末尾。
        # store_events 的临时改写仅存在于同步阻塞区内（见 docstring 竞态说明），
        # 无 await 挂起点，故不构成并发竞态。
        if self._is_mergeable_content_event(event):
            original = self.store_events
            self.store_events = False
            try:
                super()._handle_event(event, workflow_run_response)  # type: ignore[misc]
            finally:
                self.store_events = original
            if workflow_run_response.events is None:
                workflow_run_response.events = []
            self._merge_content_into_tail(workflow_run_response.events, event)
            return event

        # 直接丢弃事件：跳过内存 append，但事件流写入与 WebSocket 推送不受影响。
        # 同上，改写仅存在于同步阻塞区内，无竞态。必须保持 return，避免回落到
        # 下方"其余事件"分支被二次处理（二次处理会以 store_events 已恢复为 True
        # 把本应丢弃的事件 append 进 events）。
        if self._should_skip_memory_store(event):
            original = self.store_events
            self.store_events = False
            try:
                return super()._handle_event(event, workflow_run_response)  # type: ignore[misc]
            finally:
                self.store_events = original

        # 其余事件：原样委托父类
        return super()._handle_event(event, workflow_run_response)  # type: ignore[misc]

    # ═══════════════════════════════════════════════════════════════════
    #  阶段二：持久化前二次过滤
    #  （save_run / asave_run / save_session / asave_session）
    # ═══════════════════════════════════════════════════════════════════

    @staticmethod
    def _restore_custom_event_for_storage(event: Any) -> Any:
        """在持久化前恢复被 agno 错误反序列化的 Workflow 自定义事件。

        问题背景：
        - Workflow 的 ``CustomEvent`` 从数据库读取后，agno 可能会因为
          ``event == "CustomEvent"`` 且事件字典中存在 ``agent_id`` 键，
          将其误恢复为 Agent 侧的通用 ``CustomEvent``。
        - 通用 ``CustomEvent`` 通过 ``setattr`` 挂载动态字段，而其
          ``to_dict()`` 仅序列化 dataclass 显式字段，导致再次保存 session 时
          ``custom_event`` / ``plan_id`` / ``plan_description`` 等字段丢失。

        这里在写库前仅针对主链路关心的 Workflow 自定义事件做一次恢复，
        不修改运行时事件流，也不触碰框架源码。

        Args:
            event: ``WorkflowRunOutput.events`` 中的单条事件对象。

        Returns:
            适合持久化的事件对象；若无需恢复则原样返回。
        """
        event_name = getattr(event, "event", None)
        if event_name != RunEvent.custom_event.value:
            return event

        from schema.remote_events import restore_remote_custom_event_for_storage

        remote_event = restore_remote_custom_event_for_storage(event)
        if remote_event is not event:
            return remote_event

        custom_event = getattr(event, "custom_event", None)
        if not custom_event:
            return event

        from schema.workflow_events import (
            POST_RUN_NOTIFICATION_CUSTOM_EVENT,
            SESSION_RUN_TRIGGERED_CUSTOM_EVENT,
            PlanExecutorEvent,
            PlanExecutorNodeEvent,
            USER_RESPONSE_RECORDED_CUSTOM_EVENT,
            WORKFLOW_CHECKPOINT_CREATED_CUSTOM_EVENT,
            SessionRunTriggeredEvent,
            UserResponseRecordedEvent,
            WorkflowCheckpointCreatedEvent,
        )

        common_kwargs = {
            "created_at": getattr(event, "created_at", None),
            "workflow_id": getattr(event, "workflow_id", None),
            "workflow_name": getattr(event, "workflow_name", None),
            "session_id": getattr(event, "session_id", None),
            "run_id": getattr(event, "run_id", None),
            "step_id": getattr(event, "step_id", None),
            "parent_step_id": getattr(event, "parent_step_id", None),
        }

        if custom_event == WORKFLOW_CHECKPOINT_CREATED_CUSTOM_EVENT:
            return WorkflowCheckpointCreatedEvent(
                custom_event=custom_event,
                checkpoint_key=str(getattr(event, "checkpoint_key", "") or ""),
                source_agent_session_id=str(
                    getattr(event, "source_agent_session_id", "") or ""
                ),
                source_agent_run_id=str(
                    getattr(event, "source_agent_run_id", "") or ""
                ),
                message_index=int(getattr(event, "message_index", 0) or 0),
                continue_from=int(getattr(event, "continue_from", 0) or 0),
                checkpoint_status=getattr(event, "checkpoint_status", None),
                **common_kwargs,
            )

        if custom_event in {"PlanExecutorStarted", "PlanExecutorCompleted", "PlanExecutorCancelled"}:
            return PlanExecutorEvent(
                custom_event=custom_event,
                **common_kwargs,
            )

        if custom_event in {"PlanExecutorNodeStarted", "PlanExecutorNodeCompleted"}:
            return PlanExecutorNodeEvent(
                custom_event=custom_event,
                plan_id=getattr(event, "plan_id", None),
                plan_description=getattr(event, "plan_description", None),
                node_status=getattr(event, "node_status", None),
                remote_run_id=getattr(event, "remote_run_id", None),
                **common_kwargs,
            )

        if custom_event in {"PlanUpdated", "PlanStepStarted", "PlanStepCompleted"}:
            from schema.task_events import (
                PlanStepCompletedEvent,
                PlanStepStartedEvent,
                PlanUpdatedEvent,
            )

            if custom_event == "PlanUpdated":
                return PlanUpdatedEvent(
                    run_id=getattr(event, "run_id", None),
                    plan_id=getattr(event, "plan_id", None),
                    steps=getattr(event, "steps", None),
                    goal=getattr(event, "goal", "") or "",
                )
            if custom_event == "PlanStepStarted":
                return PlanStepStartedEvent(
                    run_id=getattr(event, "run_id", None),
                    plan_id=getattr(event, "plan_id", None),
                    step_id=getattr(event, "step_id", None),
                )
            return PlanStepCompletedEvent(
                run_id=getattr(event, "run_id", None),
                plan_id=getattr(event, "plan_id", None),
                step_id=getattr(event, "step_id", None),
                status=getattr(event, "status", None),
                remote_run_id=getattr(event, "remote_run_id", None),
            )

        if custom_event in {"RemoteAgentHITLRequest", "RemoteAgentHITLResumed"}:
            from schema.task_events import (
                RemoteAgentHITLRequestEvent,
                RemoteAgentHITLResumedEvent,
            )

            if custom_event == "RemoteAgentHITLRequest":
                return RemoteAgentHITLRequestEvent(
                    created_at=getattr(event, "created_at", None),
                    agent_id=getattr(event, "agent_id", "") or "",
                    agent_name=getattr(event, "agent_name", "") or "",
                    run_id=getattr(event, "run_id", None),
                    parent_run_id=getattr(event, "parent_run_id", None),
                    session_id=getattr(event, "session_id", None),
                    workflow_id=getattr(event, "workflow_id", None),
                    workflow_run_id=getattr(event, "workflow_run_id", None),
                    step_id=getattr(event, "step_id", "") or "",
                    step_name=getattr(event, "step_name", None),
                    step_index=getattr(event, "step_index", None),
                    nested_depth=getattr(event, "nested_depth", 0),
                    hitl_id=getattr(event, "hitl_id", "") or "",
                    content=getattr(event, "content", "") or "",
                    user_input_schema=getattr(event, "user_input_schema", None),
                    user_feedback_schema=getattr(event, "user_feedback_schema", None),
                    confirmation_requests=getattr(event, "confirmation_requests", None),
                    output_review_requests=getattr(event, "output_review_requests", None),
                    remote_run_id=getattr(event, "remote_run_id", "") or "",
                    external_execution=getattr(event, "external_execution", False),
                    requires_user_input=getattr(event, "requires_user_input", False),
                    hitl_trigger=getattr(event, "hitl_trigger", "tool") or "tool",
                    tools=getattr(event, "tools", None),
                    steps=getattr(event, "steps", None),
                )

            return RemoteAgentHITLResumedEvent(
                created_at=getattr(event, "created_at", None),
                agent_id=getattr(event, "agent_id", "") or "",
                agent_name=getattr(event, "agent_name", "") or "",
                run_id=getattr(event, "run_id", None),
                parent_run_id=getattr(event, "parent_run_id", None),
                session_id=getattr(event, "session_id", None),
                workflow_id=getattr(event, "workflow_id", None),
                workflow_run_id=getattr(event, "workflow_run_id", None),
                step_id=getattr(event, "step_id", "") or "",
                step_name=getattr(event, "step_name", None),
                step_index=getattr(event, "step_index", None),
                nested_depth=getattr(event, "nested_depth", 0),
                hitl_id=getattr(event, "hitl_id", "") or "",
                user_inputs=getattr(event, "user_inputs", None),
                user_selections=getattr(event, "user_selections", None),
                confirmations=getattr(event, "confirmations", None),
                output_reviews=getattr(event, "output_reviews", None),
            )

        if custom_event == USER_RESPONSE_RECORDED_CUSTOM_EVENT:
            # user_responses 在 agno 通用 CustomEvent 上是动态属性，
            # 重新落到显式字段以保证 to_dict 能完整序列化
            return UserResponseRecordedEvent(
                custom_event=custom_event,
                user_responses=getattr(event, "user_responses", None) or [],
                **common_kwargs,
            )

        if custom_event == "UserSteerMessage":
            # payload 在 agno 通用 CustomEvent 上是动态属性，
            # 重新落到显式字段以保证 to_dict 能完整序列化（DB 二次写库不丢字段）。
            # UserSteerMessageEvent 继承自 agent 侧 CustomEvent（→ BaseAgentRunEvent），
            # 字段集与 workflow 侧事件不同，故不能复用 common_kwargs，需按其字段逐个提取。
            # 注意：UserSteerMessageEvent 的 steer 文本承载字段为 ``payload``（dict），
            # 早期版本曾用 ``steer_messages``（list[str]），已废弃；此处不得再传
            # ``steer_messages=``，否则 dataclass 生成的 __init__ 会抛 TypeError。
            from agent_mailbox.schema import UserSteerMessageEvent
            from dataclasses import fields as _dataclass_fields

            _supported = {f.name for f in _dataclass_fields(UserSteerMessageEvent)}
            _steer_kwargs = {
                k: getattr(event, k, None)
                for k in (
                    "created_at",
                    "agent_id",
                    "agent_name",
                    "run_id",
                    "parent_run_id",
                    "session_id",
                    "workflow_id",
                    "workflow_run_id",
                    "step_id",
                    "step_name",
                    "step_index",
                    "nested_depth",
                )
                if k in _supported and getattr(event, k, None) is not None
            }
            return UserSteerMessageEvent(
                custom_event=custom_event,
                payload=getattr(event, "payload", None),
                **_steer_kwargs,
            )

        if custom_event == AGENT_MAILBOX_DELIVERED_CUSTOM_EVENT:
            # 与 steer 同理：agno 反序列化会把自定义事件降级为通用 CustomEvent，
            # 不在此重建就会在 DB 二次落库 / 重连回放时丢掉 payload 字段。
            from agent_mailbox.schema import AgentMailboxDeliveredEvent
            from dataclasses import fields as _mailbox_fields

            _mailbox_supported = {
                f.name for f in _mailbox_fields(AgentMailboxDeliveredEvent)
            }
            _mailbox_kwargs = {
                k: getattr(event, k, None)
                for k in (
                    "created_at",
                    "agent_id",
                    "agent_name",
                    "run_id",
                    "parent_run_id",
                    "session_id",
                    "workflow_id",
                    "workflow_run_id",
                    "step_id",
                    "step_name",
                    "step_index",
                    "nested_depth",
                )
                if k in _mailbox_supported and getattr(event, k, None) is not None
            }
            return AgentMailboxDeliveredEvent(
                custom_event=custom_event,
                payload=getattr(event, "payload", None),
                **_mailbox_kwargs,
            )

        if can_restore(custom_event):
            return restore_event(custom_event, event)

        if custom_event == POST_RUN_NOTIFICATION_CUSTOM_EVENT:
            # 后置处理通知：按同一理由重建（agno 反序列化会降级为通用 CustomEvent，
            # 不重建则 DB 二次写库 / 重连回放会丢掉 post_run_id 等字段，请求方就没法重连了）。
            from schema.workflow_events import PostRunNotificationEvent

            return PostRunNotificationEvent(
                phase=str(getattr(event, "phase", "") or ""),
                post_run_id=str(getattr(event, "post_run_id", "") or ""),
                worker_id=str(getattr(event, "worker_id", "") or ""),
                reference=str(getattr(event, "reference", "") or ""),
                status=getattr(event, "status", None),
                result_summary=str(getattr(event, "result_summary", "") or ""),
                message=str(getattr(event, "message", "") or ""),
                source=str(getattr(event, "source", "") or ""),
                parent_run_id=str(getattr(event, "parent_run_id", "") or ""),
                **common_kwargs,
            )

        if custom_event == SESSION_RUN_TRIGGERED_CUSTOM_EVENT:
            # 唤醒 run 的触发事件：run_input 与 origin 在通用 CustomEvent 上是动态属性，
            # 不重建会在 DB 二次落库 / 回连回放时全部丢失（含 custom_event 本身）。
            # 三个业务字段按声明类型校验：非字符串不用 str() 伪造（那会与落库值不一致），
            # 无法判定的字段降级为空值/空对象。
            trigger_source = getattr(event, "trigger_source", "")
            if not isinstance(trigger_source, str):
                trigger_source = ""
            run_input = getattr(event, "run_input", "")
            if not isinstance(run_input, str):
                run_input = ""
            origin = getattr(event, "origin", None)
            if not isinstance(origin, dict):
                origin = {}
            return SessionRunTriggeredEvent(
                custom_event=custom_event,
                trigger_source=trigger_source,
                run_input=run_input,
                origin=origin,
                **common_kwargs,
            )

        if custom_event == "RunCancelled":
            from utils.cancel_user_context import RunCancelledNotifyEvent

            return RunCancelledNotifyEvent(
                run_id=getattr(event, "run_id", None),
                session_id=getattr(event, "session_id", None),
                user_id=getattr(event, "user_id", None),
                user_display_name=getattr(event, "user_display_name", None),
            )

        return event

    @classmethod
    def _merge_content_events_for_storage(cls, events: list[Any]) -> list[Any]:
        """阶段二最终合并：在落库前对内容增量事件做一次完整合并。

        阶段一（``_merge_content_into_tail``）只合并"末尾同组"的连续增量，
        无法处理 Team 模式下不同 member agent 增量交替出现的场景（交替时
        末尾不同组，被各自 append）。本方法在落库前拿到完整事件列表，按
        ``(事件类型, run_id)`` 分组对**连续段**做最终合并，使交替的同 run_id
        增量也收敛为一条。

        合并语义：
        - 相邻内容增量事件只要 ``(事件类型, run_id)`` 相同就合并到同一条
          （不要求 agent_id / step_id / 载荷形状一致）；
        - 不同 run_id 的内容增量事件交替出现时，各自维护一条活跃合并事件，
          互不干扰（例如 agent_1 / agent_2 交替 → 产出两条）；
        - 一旦遇到**非内容增量事件**，当前所有活跃段结束（清空活跃段缓存），
          该非内容事件原样保留；其后若再出现同 run_id 的内容增量，开新段；
        - ``content`` / ``reasoning_content`` 各自按出现顺序拼接；落库时这两个
          字段**强制为字符串**——整段无内容的字段为 ``""``（而非 None），
          ``created_at`` 取段内最新。

        不复用 ``redis_event_buffer._merge_consecutive_content_events``：该函数
        额外用 agent_id / step_id / 载荷形状切分段落，与"仅按 run_id 合并"
        的需求不符（同 run_id 下 agent_id 或载荷形状切换会被误切断）。

        Args:
            events: 经阶段一粗合并后的待持久化事件列表。

        Returns:
            合并后的新事件列表（非内容事件原样保留，内容增量按段收敛）。
        """
        merged: list[Any] = []
        # 活跃段缓存：key 为 (事件类型, run_id)，value 为已追加到 merged 中的
        # 合并事件对象引用。遇到非内容事件时清空，标志当前所有段结束。
        active: dict[tuple, Any] = {}
        for event in events:
            key = cls._content_event_group_key(event) if cls._is_mergeable_content_event(event) else None
            if key is None:
                # 非内容增量事件：结束所有活跃段，原样保留该事件。
                active.clear()
                merged.append(event)
                continue
            tail = active.get(key)
            if tail is None:
                # 新段：以当前事件开段，并把 content / reasoning_content
                # 规范化为字符串（None → ""），保证落库字段始终为字符串。
                # 不就地 mutate 原运行时事件对象，故用 dataclass_replace 产出副本。
                segment_event = cls._normalize_content_event_for_storage(event)
                merged.append(segment_event)
                active[key] = segment_event
            else:
                # 续段：就地 mutate 已在 merged 中的合并事件（字段已是字符串）。
                cls._append_content_parts(tail, event)
        return merged

    @staticmethod
    def _normalize_content_event_for_storage(event: Any) -> Any:
        """将内容增量事件的 content / reasoning_content 规范化为字符串。

        落库要求这两个字段始终为字符串：有值保持原值，None / 空串统一为 ``""``。
        开段时创建副本，后续拼接可安全修改副本，并从段首发布事件保留序号。
        若事件不是预期 dataclass，退回原对象。

        Args:
            event: 待规范化的内容增量事件。

        Returns:
            字段已规范化的（可能是新的）事件对象。
        """
        content = getattr(event, "content", None)
        reasoning = getattr(event, "reasoning_content", None)
        content_is_str = isinstance(content, str)
        reasoning_is_str = isinstance(reasoning, str)
        if content_is_str and reasoning_is_str:
            return _carry_event_index(event, copy(event))
        try:
            return _replace_event_fields(
                event,
                content=content if content_is_str else "",
                reasoning_content=reasoning if reasoning_is_str else "",
            )
        except TypeError:
            # 极端兜底：事件对象不是预期 dataclass，原样返回。
            return event

    @staticmethod
    def _strip_event_session_state(event: Any) -> Any:
        """摘除事件携带的 ``session_state`` 字段（落库出口的兜底层）。

        agno 的终态事件（``RunCompletedEvent``）与远端数字员工事件都声明了该字段，值是
        整份会话状态。Redis 写入另有兜底（``redis_event_buffer._drop_session_state``）；
        但**落库副本此前没有兜底**，而它正是 ``GET /sessions/{id}/runs`` 的返回内容，
        也是进程重启后回放的来源——比 Redis 那份存活更久、读者更多。
        同一条"采集键不外流"的规则在两条出口上不一致，任何一次采集侧改动都会在这个出口上
        静默复现，故补齐同一动作。

        按**整字段**丢弃而非逐键清理：会话状态里可能夹带内部凭据（记忆提供信封），
        逐键黑名单会随载体演进而漏。字段缺失或为 None 时原样返回不复制对象——绝大多数
        事件本就不带该字段，落库是热路径。

        Args:
            event: 待落库的事件对象。

        Returns:
            已摘除 ``session_state`` 的事件对象；无该字段时返回入参本身。
        """
        if getattr(event, "session_state", None) is None:
            return event
        # 不用 dataclasses.replace：通用 CustomEvent 通过动态属性携带载荷，
        # 按声明字段重建会丢失业务数据。浅拷贝保留动态属性且不修改运行时事件；
        # 此处只替换顶层字段，无需深拷贝可能很大的业务载荷。
        cleaned_event = copy(event)
        # ``to_dict()`` 会过滤 None 值，故置 None 等价于整字段摘除。
        cleaned_event.session_state = None
        return cleaned_event

    @classmethod
    def _prepare_events_for_storage(
        cls,
        events: list[Any],
        skip_values: Set[str],
    ) -> list[Any]:
        """对待持久化事件执行恢复、清洗、合并与过滤，返回新的事件列表。

        处理顺序：
        1. 恢复 CustomEvent 子类（``_restore_custom_event_for_storage``）；
        2. 摘除事件携带的会话状态（``_strip_event_session_state``，落库出口兜底）；
        3. 过滤需直接丢弃的事件——``event`` 在 ``skip_values`` 中（如
           TeamRunIntermediateContent）或 ``custom_event`` 在
           ``_skip_custom_event_values_for_storage`` 中（如心跳）；
        4. 对剩余事件中的内容增量（RunContent / TeamRunContent）做阶段二
           最终合并（``_merge_content_events_for_storage``），处理 team 交替
           等阶段一未覆盖的场景。

        本方法不负责截断超长工具调用结果：它同时服务 session 写入口
        （``_strip_events``，agno 3.x 下 session 行只存元数据、不序列化 runs）
        与 run 写入口，而只有 run 行会原样序列化 ``run.events``。因此截断挂在
        run 写入口 :meth:`_events_for_run_storage` 中。

        Args:
            events: 待持久化的原始事件列表。
            skip_values: 需直接丢弃的事件 event 值集合。

        Returns:
            处理后的事件列表，可直接落库。
        """
        restored_events: list[Any] = []
        checkpoint_keys: set[str] = set()
        for event in events:
            restored_event = cls._restore_custom_event_for_storage(event)
            # 恢复会按字段重建 CustomEvent 子类，非 dataclass 的 event_index
            # 不会自动复制；不显式带回则 DB 回放失去真实序号。
            restored_event = _carry_event_index(event, restored_event)
            restored_event = cls._strip_event_session_state(restored_event)
            if getattr(restored_event, "event", None) in skip_values:
                continue
            if getattr(restored_event, "custom_event", None) in cls._skip_custom_event_values_for_storage:
                continue
            if getattr(restored_event, "custom_event", None) == "WorkflowCheckpointCreated":
                checkpoint_key = str(
                    getattr(restored_event, "checkpoint_key", "") or ""
                )
                if checkpoint_key and checkpoint_key in checkpoint_keys:
                    continue
                if checkpoint_key:
                    checkpoint_keys.add(checkpoint_key)
            restored_events.append(restored_event)
        return cls._merge_content_events_for_storage(restored_events)

    @staticmethod
    def _inject_pending_cancel_notify_into_run(run: Any) -> None:
        """把暂存的 ``RunCancelledNotifyEvent`` 注入**单个** run 的 events。

        ``pop_pending_cancel_notify_event`` 是"取出即消费"语义，因此本方法天然
        幂等：同一条暂存事件在同一个 run 上只会被注入一次，重复调用是空操作。

        插入规则与 :meth:`_inject_pending_cancel_notify_events` 一致：若末尾事件是
        ``WorkflowCancelledEvent``，插到它之前以保持"先收到取消请求→后完成取消"。

        Args:
            run: 待注入的 run；``run_id`` 为空时直接返回。
        """
        from utils.cancel_user_context import pop_pending_cancel_notify_event

        run_id = getattr(run, "run_id", None)
        if not run_id:
            return
        pending = pop_pending_cancel_notify_event(run_id)
        if pending is None:
            return
        if run.events is None:
            run.events = []
        if run.events and getattr(run.events[-1], "event", None) == "WorkflowCancelled":
            run.events.insert(len(run.events) - 1, pending)
        else:
            run.events.append(pending)

    @staticmethod
    def _inject_pending_cancel_notify_events(session: WorkflowSession) -> None:
        """将待落库的 ``RunCancelledNotifyEvent`` 注入到 session 对应 run 的 events 中。

        在 save_session / asave_session 持久化前调用，取出
        ``cancel_user_context._PENDING_CANCEL_NOTIFY`` 中暂存的取消通知事件，
        按时间顺序插入到匹配 run_id 的 run.events 中。消费后立即清理暂存区条目，
        避免重复写入。

        Args:
            session: 待持久化的 WorkflowSession。
        """
        for run in session.runs or []:
            EventStorageFilterMixin._inject_pending_cancel_notify_into_run(run)

    @classmethod
    def _events_for_run_storage(
        cls, run: Any, *, session_id: str | None = None
    ) -> list | None:
        """为单个 run 的落库做持久化前处理，返回原始 events 引用以便恢复。

        先注入暂存的取消通知（幂等），再执行与阶段二一致的过滤/合并
        （``_prepare_events_for_storage``），最后截断超长的工具调用结果
        （``truncate_tool_call_results_for_storage``）。agno 3.x 起 run 由
        ``db.upsert_run`` 直接序列化 ``run.to_dict()``，事件过滤必须挂在 run 写入口
        （见 :meth:`save_run` / :meth:`asave_run`），挂在 session 写入口已不生效。

        截断只生成落库副本，绝不原地修改原始事件对象；``run.events`` 被替换为
        处理后列表，调用方在 finally 中恢复本方法返回的原始引用。

        Args:
            run: 待持久化的 run。
            session_id: 所属会话 id，仅用于截断日志定位。

        Returns:
            原始的 ``run.events`` 引用（可能为 None），供调用方在 finally 中恢复。
        """
        cls._inject_pending_cancel_notify_into_run(run)
        original = run.events
        if original:
            filtered = cls._prepare_events_for_storage(
                original, cls._skip_event_values_for_storage
            )
            run.events = truncate_tool_call_results_for_storage(
                filtered, session_id=session_id
            )
        return original

    def save_run(self, run: Any, session_id: str, user_id: Any = None, run_index: Any = None) -> None:
        """重写 run 持久化：保存前过滤目标事件、保存后恢复。

        agno 3.x 起 run 独立成 runs 表，``run.to_dict()`` 会原样序列化 ``events``，
        因此阶段二的事件过滤/合并与超长工具调用结果截断都必须在这里执行，
        否则中间事件与心跳事件会直接落库、自定义事件的声明外字段也会在下次序列化
        时丢失、超长工具结果会让 run 行膨胀。

        行内执行快照（``step_executor_runs``）的瘦身见
        :func:`workflow.run_storage_slim.slim_executor_runs_for_storage`：剥离事件里
        的重复副本、终态按 ``run_id`` 去重，同样在写完后恢复内存对象。

        Args:
            run: 待持久化的 run。
            session_id: 所属会话 ID。
            user_id: 所属用户 ID。
            run_index: 会话内序号。
        """
        original = self._events_for_run_storage(run, session_id=session_id)
        try:
            with slim_executor_runs_for_storage(run):
                super().save_run(run=run, session_id=session_id, user_id=user_id, run_index=run_index)  # type: ignore[misc]
        finally:
            run.events = original

    async def asave_run(self, run: Any, session_id: str, user_id: Any = None, run_index: Any = None) -> None:
        """``save_run`` 的异步版本，事件过滤与行内快照瘦身语义完全一致。

        同步 DB 下整条落库链（事件过滤 / 行内快照瘦身 / 媒体剥离 / ``run.to_dict()`` /
        ``sanitize_postgres_strings`` / ``db.upsert_run``）交给工作线程，见
        :func:`workflow.run_persistence.asave_run_offloading`。

        必要性：框架的 ``Workflow.asave_run`` 对同步 DB 是**直接在事件循环里**调
        ``db.upsert_run``（只有 ``asave_session`` 走了 ``to_thread``），而框架内部的
        ``_apersist_session_and_run``（astream / pause / cancel / complete 等 20+ 处）
        走的就是 ``self.asave_run``。不在本入口分流，长会话（万级事件）的一次 run 写
        会占住事件循环数百毫秒到数秒——既阻塞同进程 SSE，也会被事件循环看门狗记成
        卡顿，采样栈落在 ``sanitize_postgres_strings`` 上。

        卸载由 ``run_persistence`` 门面完成：判据、取消语义与"落库视图用副本"的实现只
        保留一份。判据为 False（异步 DB / 无 DB / 同步 DB + 异步媒体）时保持原路径。

        Args:
            run: 待持久化的 run。
            session_id: 所属会话 ID。
            user_id: 所属用户 ID。
            run_index: 会话内序号。
        """
        status = getattr(run, "status", None)
        if str(getattr(status, "value", status)).lower() == "cancelled":
            from workflow.cancellation_persistence import restore_cancel_audit

            await restore_cancel_audit(run)
        if await asave_run_offloading(
            self,
            run,
            session_id=session_id,
            user_id=user_id,
            run_index=run_index,
        ):
            return
        original = self._events_for_run_storage(run, session_id=session_id)
        try:
            with slim_executor_runs_for_storage(run):
                await super().asave_run(run=run, session_id=session_id, user_id=user_id, run_index=run_index)  # type: ignore[misc]
        finally:
            run.events = original

    @staticmethod
    def _strip_events(
        session: WorkflowSession,
        skip_values: Set[str],
    ) -> list[list | None]:
        """从 session 的每个 run 中移除目标事件，返回原始 events 引用列表以便恢复。

        在过滤前先注入 ``_PENDING_CANCEL_NOTIFY`` 中暂存的取消通知事件，
        保证取消触发者信息在本次持久化中落库。

        Args:
            session: 待处理的 WorkflowSession。
            skip_values: 需要过滤的事件 event 值集合。

        Returns:
            与 ``session.runs`` 等长的列表，每个元素是对应 run 的原始
            ``events`` 引用（可能为 None），用于 ``_restore_events`` 恢复。
        """
        EventStorageFilterMixin._inject_pending_cancel_notify_events(session)

        originals: list[list | None] = []
        for run in session.runs or []:
            originals.append(run.events)
            if run.events:
                run.events = EventStorageFilterMixin._prepare_events_for_storage(
                    run.events,
                    skip_values,
                )
        return originals

    @staticmethod
    def _restore_events(
        session: WorkflowSession,
        originals: list[list | None],
    ) -> None:
        """将 ``_strip_events`` 保存的原始 events 引用恢复回 session 的每个 run。

        Args:
            session: 待恢复的 WorkflowSession。
            originals: ``_strip_events`` 返回的原始引用列表。
        """
        for run, original in zip(session.runs or [], originals):
            run.events = original

    def save_session(self, session: WorkflowSession) -> None:
        """重写持久化方法，保存前过滤目标事件、保存后恢复。

        Args:
            session: 待持久化的 WorkflowSession。
        """
        originals = self._strip_events(session, self._skip_event_values_for_storage)
        try:
            super().save_session(session=session)  # type: ignore[misc]
        finally:
            self._restore_events(session, originals)

    async def asave_session(self, session: WorkflowSession) -> None:
        """重写异步持久化方法，保存前过滤目标事件、保存后恢复。

        Args:
            session: 待持久化的 WorkflowSession。
        """
        originals = self._strip_events(session, self._skip_event_values_for_storage)
        try:
            await super().asave_session(session=session)  # type: ignore[misc]
        finally:
            self._restore_events(session, originals)


def restore_custom_event_for_storage(event: Any) -> Any:
    """把单条已反序列化的自定义事件恢复为项目的显式 dataclass 子类。

    这是 :meth:`EventStorageFilterMixin._restore_custom_event_for_storage` 的
    模块级公共门面，供读回路径（如 ``workflow.custom_event_restore``）复用同一套
    构造逻辑，避免跨模块调用私有方法。写库前恢复与 DB 读回恢复必须共用入口，
    否则两条路径会出现"一边能恢复、一边丢字段"的不一致。

    Args:
        event: 待恢复的单条事件对象；非 ``CustomEvent`` 或无需恢复时原样返回。

    Returns:
        适合持久化 / 回放的事件对象。
    """
    restored = EventStorageFilterMixin._restore_custom_event_for_storage(event)
    # 读回路径同样要保留 from_dict 恢复出来的真实序号：否则 DB 回放前
    # 又会被这里重建掉，回放仍退化为按位置编号。
    return _carry_event_index(event, restored)


__all__ = ["EventStorageFilterMixin", "restore_custom_event_for_storage"]
