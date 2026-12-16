"""远程流消费唯一依赖的钩子：核心计费、追踪，以及员工扩展处理链的转接。

流驱动器只认 ``StreamObserver`` 一个对象；扩展加工、尾部释放和收尾都经它转发，
驱动器不再分别持有观察者与正文保护器。钩子不决定取消、暂停或终态。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Literal, Protocol

from agno.utils.log import log_error

from billing.models import REMOTE_WORKER_SCOPE
from billing.service import RemoteMetricsAccumulator, begin_run
from digital_worker.events import (
    COMPLETED_EVENTS,
    MODEL_REQUEST_COMPLETED_EVENTS,
    MODEL_REQUEST_EVENTS,
    TOOL_CALL_SETTLED_EVENTS,
    ToolCallTracker,
)
from digital_worker.tracer import DigitalWorkerTracer
from digital_worker.types import DigitalWorkerTerminalState
from extensions.workers import WorkerObservation
from schema.agent_info import AgentInfo


@dataclass(frozen=True)
class StreamExit:
    """消费轮次退出的事实；暂停、关闭和异常不伪造执行终态。"""

    reason: Literal[
        "completed", "error", "cancelled", "timeout",
        "cross_cancel", "paused", "closed", "exception",
    ]
    remote_run_id: str
    event: Any = None
    terminal: DigitalWorkerTerminalState | None = None


class StreamObserver(Protocol):
    """流驱动器唯一依赖的钩子契约；事件和生命周期观察点保持明确顺序。"""

    resume_state: dict[str, Any] | None

    async def on_remote_run_id(self, remote_run_id: str) -> None:
        """宿主从原始事件确认远端运行标识后通知，早于展示身份改写。"""
        ...

    async def process(self, event: Any, event_name: str, identity: Any) -> tuple[Any, ...]:
        """在观察、交付与累计之前加工事件，可暂扣或展开；identity 为改写前的远端归属。"""
        ...

    def on_event(
        self, event: Any, event_name: str, remote_run_id: str,
        remote_session_state: Any, *, paused: bool,
    ) -> None:
        """在暂停判断后的交付前观察事件，不接管执行控制。"""
        ...

    def on_delivered(self, event: Any, event_name: str) -> None:
        """仅在调用方恢复拉取后处理已交付事件。"""
        ...

    async def finish(self, outcome: StreamExit) -> tuple[Any, ...]:
        """按退出事实收口加工链并返回待交付的尾部事件；重复调用只生效一次。"""
        ...

    def settle_output(self, terminal: DigitalWorkerTerminalState) -> None:
        """尾部交付完成后固定权威输出。"""
        ...

    def on_stopped(self, outcome: StreamExit) -> None:
        """完成本轮观测，可补充终态 metrics，但不修改执行状态。"""
        ...


class _UsageObserver:
    """按已交付事件采集用量，并在执行终态补齐审计记录。"""

    def __init__(
        self, agent_info: AgentInfo, session_state: dict[str, Any] | None,
        workflow_run_id: str | None, step_id: str,
    ) -> None:
        self.agent_id = str(agent_info.agent_id or agent_info.name or "")
        self.metrics = RemoteMetricsAccumulator()
        # 本次远程流是否出现过模型请求事件。出现过就说明上游已按 per-request 下发了
        # 用量，终态汇总 metrics 不能再兜底补记，否则同一批 token 会被记两次。
        # 该事实必须在交付前记录：暂停/提前 continue 的事件也已证明上游支持
        # per-request，终态兜底同样要关闭。
        self.model_events_seen = False
        self.usage = None
        if session_state is not None:
            if workflow_run_id:
                self.usage = begin_run(session_state, run_id=workflow_run_id)
            else:
                log_error(
                    "远程 token 采集跳过：缺少 workflow run id "
                    f"step_id={step_id} agent_id={agent_info.agent_id}"
                )

    def observe_model_event(self, event_name: str) -> None:
        """记录模型请求事件来源；started/completed 任一出现都禁用终态兜底。"""
        if event_name in MODEL_REQUEST_EVENTS:
            self.model_events_seen = True

    def on_delivered(self, event: Any, event_name: str) -> None:
        """仅在调用方继续拉取后记账，提前关闭不提前执行此副作用。"""
        if event_name in COMPLETED_EVENTS:
            self.metrics.observe_completed(event)
        if self.usage is not None and event_name in MODEL_REQUEST_COMPLETED_EVENTS:
            self.usage.collect(
                event, scope=REMOTE_WORKER_SCOPE, agent_id=self.agent_id,
            )

    def on_stopped(self, outcome: StreamExit) -> None:
        """保持暂停、跨进程取消及异常不补审计的既有口径。

        真实 completed 才把流退出终态事件交给用量账本作为汇总兜底来源；其余退出
        传 ``None``，与旧执行链的判据一致。
        """
        if outcome.reason in {"completed", "error", "cancelled", "timeout"}:
            if self.usage is not None:
                self.usage.complete_remote(
                    agent_id=self.agent_id, remote_run_id=outcome.remote_run_id,
                    is_error=outcome.reason in {"error", "timeout"},
                    terminal_event=(
                        outcome.event if outcome.reason == "completed" else None
                    ),
                    model_events_seen=self.model_events_seen,
                )
            if outcome.terminal is not None:
                outcome.terminal.metrics = self.metrics.to_payload()


class StreamObservers:
    """每轮独占的流钩子：核心计费、追踪固定装配，员工扩展经 ``WorkerExecution`` 接入。

    事件交付前、交付后和流退出是有时序含义的观察点，不使用无序广播。
    工具事实只解析一次，短暂共享给追踪与员工扩展的只读观察，不保存结果原文。
    """

    def __init__(
        self, *, agent_info: AgentInfo, step_id: str,
        session_state: dict[str, Any] | None = None,
        workflow_run_id: str | None = None,
        run_session_id: str | None = None, user_id: str | None = None,
        instruction: str | None = None, extension: Any = None,
    ) -> None:
        # 员工扩展组合（``WorkerExecution``）；持有组合而非具体尝试，后台降级换新尝试后仍有效。
        self._extension = extension
        self._tools = ToolCallTracker()
        self._tracing = DigitalWorkerTracer(
            agent_id=str(agent_info.agent_id or agent_info.name or ""),
            instruction=instruction, session_id=run_session_id, user_id=user_id,
        )
        self._usage = _UsageObserver(agent_info, session_state, workflow_run_id, step_id)

    @property
    def _chain(self) -> Any:
        """存在员工处理器时返回扩展组合；空组合不加工事件，保持原事件对象。"""
        extension = self._extension
        return extension if extension is not None and extension.attempts else None

    @property
    def resume_state(self) -> dict[str, Any] | None:
        """扩展的私有暂停恢复数据，仅交给内部暂停信号。"""
        return self._chain.resume_state if self._chain is not None else None

    async def on_remote_run_id(self, remote_run_id: str) -> None:
        """通知扩展远端已接受本次发送。"""
        if self._extension is not None:
            await self._extension.note_remote_run_id(remote_run_id)

    async def process(self, event: Any, event_name: str, identity: Any) -> tuple[Any, ...]:
        """交给扩展加工链；未装配时原样交付。"""
        if self._chain is None:
            return (event,)
        return await self._chain.aprocess_event(event, event_name, identity=identity)

    async def finish(self, outcome: StreamExit) -> tuple[Any, ...]:
        """把流退出映射为扩展的暂停、真实终态或中断收尾，返回下游已加工的尾部。

        生成器关闭（GeneratorExit）期间不能再交付，也不按中断收尾，留给尝试作用域
        关闭时统一处理；扩展组合自身保证只收尾一次。
        """
        chain = self._chain
        if chain is None:
            return ()
        if outcome.reason == "paused":
            await chain.afinalize_pause()
        elif outcome.terminal is not None:
            await chain.afinalize_terminal(outcome.terminal)
        elif isinstance(outcome.event, GeneratorExit):
            return ()
        else:
            await chain.afinalize_interrupted(
                outcome.event if isinstance(outcome.event, BaseException) else None,
            )
        return chain.take_final_events()

    def settle_output(self, terminal: DigitalWorkerTerminalState) -> None:
        """由扩展组合按加工后的完成稿固定权威输出。"""
        if self._chain is not None:
            self._chain.settle_output(terminal)

    def on_event(
        self, event: Any, event_name: str, remote_run_id: str,
        remote_session_state: Any, *, paused: bool,
    ) -> None:
        """观测已完成身份适配的事件；暂停前也读取自报产物。"""
        # 用量来源判定必须在暂停早退之前：暂停 / 提前 continue 的事件同样表明
        # 上游支持 per-request 事件，终态兜底必须据此关闭。
        self._usage.observe_model_event(event_name)
        if paused:
            self._notify_extension(WorkerObservation(
                event, event_name, remote_run_id, remote_session_state, paused=True,
            ))
            return
        facts = self._tools.observe(event, event_name, remote_run_id)
        self._notify_extension(WorkerObservation(
            event, event_name, remote_run_id, remote_session_state,
            tool_call=facts if event_name in TOOL_CALL_SETTLED_EVENTS else None,
        ))
        self._tracing.observe(event, event_name, remote_run_id, facts)

    def _notify_extension(self, observation: WorkerObservation) -> None:
        """未装配员工扩展时跳过；扩展组合内部已隔离单个观察失败。"""
        if self._extension is not None:
            self._extension.observe(observation)

    def on_delivered(self, event: Any, event_name: str) -> None:
        """观测调用方已恢复拉取的事件。"""
        self._usage.on_delivered(event, event_name)

    def set_instruction(self, instruction: str | None) -> None:
        """更新 trace 模型输入的兜底文本（background 降级可能替换实际发送文本）。"""
        self._tracing.set_instruction(instruction)

    def on_stopped(self, outcome: StreamExit) -> None:
        """按退出类型保留用量收尾和 span 关闭的历史先后顺序。"""
        if outcome.reason in {"cancelled", "timeout"}:
            try:
                self._usage.on_stopped(outcome)
            finally:
                self._tracing.close()
        else:
            self._tracing.close()
            self._usage.on_stopped(outcome)
