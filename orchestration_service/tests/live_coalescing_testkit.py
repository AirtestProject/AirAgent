# coding=utf-8
"""实时内容事件合并接入测试的共享假件（agno 3.x）。

驱动**真实**的 ``OrchestrationWorkflow._aexecute_stream``（``/runs`` 出口）与
``_aiter_continue_events``（``/continue`` 出口），只替换最外层接缝：框架执行循环的
源流（按脚本产出事件）、run 级排空登记与 post-run 挂载。事件发布走真实的
``_apublish_stream_event`` + 进程内事件流，与 agno 3.x "执行循环不做传输、消费方
逐个发布"的分工一致，因此"写入条数 = 帧数 = 索引严格递增"在真实事件链上被验证。
"""

from __future__ import annotations

import os
from types import SimpleNamespace
from typing import Any, AsyncIterator, List, Optional, Sequence, Tuple

import pytest
from agno.os import managers
from agno.os.managers import EventsBuffer
from agno.run.agent import IntermediateRunContentEvent, RunContentEvent, ToolCallStartedEvent
from agno.run.team import RunContentEvent as TeamRunContentEvent
from agno.run.workflow import WorkflowRunOutput
from agno.workflow.step import StepOutput
from agno.workflow.workflow import Workflow

# 工作流构造期会解析沙箱配置，测试环境给一个不做真实连接的占位值。
os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")

import workflow.orchestration_workflow as ow  # noqa: E402
from workflow.content_event_coalescer import ContentEventCoalescer  # noqa: E402
from workflow.orchestration_workflow import OrchestrationWorkflow  # noqa: E402

SESSION_ID = "session-coalesce"
WORKFLOW_RUN_ID = "wf-run-coalesce"
AGENT_RUN_ID = "agent-run-coalesce"
STEP_NAME = "loop_execute"
STEP_ID = "step-loop-execute"


def agent_content(
    content: Optional[str] = None,
    reasoning: Optional[str] = None,
    *,
    created_at: int = 1,
    **overrides: Any,
) -> RunContentEvent:
    """构造 Agent 流内容增量事件（真实执行器产出的形状）。"""
    payload: dict[str, Any] = {
        "run_id": AGENT_RUN_ID,
        "agent_id": "agent-1",
        "step_id": STEP_ID,
        "step_name": STEP_NAME,
        "content": content,
        "reasoning_content": reasoning,
        "created_at": created_at,
    }
    payload.update(overrides)
    return RunContentEvent(**payload)


def team_content(
    content: Optional[str] = None,
    reasoning: Optional[str] = None,
    *,
    created_at: int = 1,
    **overrides: Any,
) -> TeamRunContentEvent:
    """构造 Team 主输出内容增量事件。"""
    payload: dict[str, Any] = {
        "run_id": "team-run-coalesce",
        "team_id": "team-1",
        "step_id": STEP_ID,
        "step_name": STEP_NAME,
        "content": content,
        "reasoning_content": reasoning,
        "created_at": created_at,
    }
    payload.update(overrides)
    return TeamRunContentEvent(**payload)


def intermediate_content(
    content: Optional[str] = None, *, created_at: int = 1
) -> IntermediateRunContentEvent:
    """构造工作流中间内容事件（该类型没有 reasoning_content 字段）。"""
    return IntermediateRunContentEvent(
        content=content,
        content_type="str",
        created_at=created_at,
    )


def tool_call_event() -> ToolCallStartedEvent:
    """构造不可合并的非内容事件（合并段的屏障）。"""
    return ToolCallStartedEvent(run_id=AGENT_RUN_ID, agent_id="agent-1", tool=None)


def step_output(content: str = "done") -> StepOutput:
    """构造步骤输出（执行器事件流末尾的屏障对象）。"""
    return StepOutput(
        step_name=STEP_NAME,
        step_id=STEP_ID,
        executor_type="agent",
        content=content,
        success=True,
    )


class RunResult:
    """一次执行体驱动的结果。

    ``frames`` 记录**送达时**的 ``(事件名, 内容)`` 快照：事件对象可能在同一轮里被
    后续合并改写，事后读对象字段会看到合并后的文本，因此帧内容必须按送达时刻快照。
    """

    def __init__(self, frames: List[Tuple[Optional[str], Any]]) -> None:
        self.frames = frames

    @property
    def content_frames(self) -> List[str]:
        """内容帧的文本（按送达顺序）。"""
        return [content for name, content in self.frames if name == "RunContent"]

    @property
    def frame_names(self) -> List[Optional[str]]:
        """全部帧的事件名。"""
        return [name for name, _ in self.frames]


class Harness:
    """驱动真实 workflow 事件出口的假件集合。

    Args:
        monkeypatch: pytest 补丁器。
        coalescer: 注入的合并器；传 None 表示关闭合并（与配置缺省一致）。
        run_id: 本轮 run 标识。
        session_id: 本轮 workflow 会话标识。
    """

    def __init__(
        self,
        monkeypatch: pytest.MonkeyPatch,
        *,
        coalescer: Optional[ContentEventCoalescer] = None,
        run_id: str = WORKFLOW_RUN_ID,
        session_id: str = SESSION_ID,
    ) -> None:
        self.monkeypatch = monkeypatch
        self.run_id = run_id
        self.session_id = session_id
        self.coalescer = coalescer
        self.buffer = EventsBuffer()
        self.source_events: List[Any] = []
        self.workflow = OrchestrationWorkflow()
        self.run_response = WorkflowRunOutput(
            input="hi",
            run_id=run_id,
            session_id=session_id,
            workflow_id="workflow-coalesce",
            workflow_name="coalesce-test",
            events=[],
        )

        monkeypatch.setattr(managers, "event_buffer", self.buffer)
        monkeypatch.setattr(ow, "create_live_content_coalescer", lambda: self.coalescer)

        async def _noop(self_obj: Any, *args: Any, **kwargs: Any) -> None:
            return None

        def _noop_hook(self_obj: Any, *args: Any, **kwargs: Any) -> None:
            return None

        # run 级排空记账与 post-run 挂载不是本能力的验证对象：换成空实现，
        # 让事件出口成为唯一被测链路（它们的真实实现在邻近用例里另有覆盖）。
        monkeypatch.setattr(OrchestrationWorkflow, "_aregister_workflow_run", _noop)
        monkeypatch.setattr(OrchestrationWorkflow, "_aunregister_workflow_run", _noop)
        monkeypatch.setattr(OrchestrationWorkflow, "_aunregister_and_maybe_wakeup", _noop)
        monkeypatch.setattr(OrchestrationWorkflow, "_cleanup_on_completion", _noop)
        monkeypatch.setattr(OrchestrationWorkflow, "_amaybe_wakeup_in_run_tail", _noop)
        monkeypatch.setattr(OrchestrationWorkflow, "_make_post_run_hook", _noop_hook)
        monkeypatch.setattr(ow, "emit_session_run_triggered_event", lambda *args, **kwargs: None)

        async def _fake_aexecute_stream(self_obj: Any, *args: Any, **kwargs: Any) -> AsyncIterator[Any]:
            """替代 agno 框架执行循环：按脚本产出事件并模拟落库事件列表的追加。"""
            for event in self.source_events:
                # 框架 ``_handle_event`` 在 yield 之前把事件追加到当前 run 的事件列表，
                # 落库形态断言依赖这一行为（事件传输由消费方负责）。
                self.run_response.events.append(event)
                yield event

        monkeypatch.setattr(Workflow, "_aexecute_stream", _fake_aexecute_stream)

    # ------------------------------------------------------------------
    # 驱动
    # ------------------------------------------------------------------
    async def adrive_runs(
        self,
        events: Sequence[Any],
        *,
        close_after: Optional[int] = None,
    ) -> RunResult:
        """驱动真实的 ``_aexecute_stream``（``/runs`` 出口）。"""
        self.source_events = list(events)
        stream = self.workflow._aexecute_stream(
            session_id=self.session_id,
            user_id="u1",
            workflow_run_response=self.run_response,
            run_context=_run_context(self.run_id),
        )
        return await self._consume(stream, close_after=close_after)

    async def adrive_continue(
        self,
        events: Sequence[Any],
        *,
        close_after: Optional[int] = None,
    ) -> RunResult:
        """驱动真实的 ``_aiter_continue_events``（``/continue`` 出口）。"""

        async def _source() -> AsyncIterator[Any]:
            for event in events:
                self.run_response.events.append(event)
                yield event

        stream = self.workflow._aiter_continue_events(
            source_stream=_source(),
            session_id=self.session_id,
            run_id=self.run_id,
            run_response=self.run_response,
            main_agent_continue_tracker=None,
        )
        return await self._consume(stream, close_after=close_after)

    async def _consume(self, stream: AsyncIterator[Any], *, close_after: Optional[int]) -> RunResult:
        """扮演消费方：发布每个事件并记录帧快照。

        ``close_after`` 按**已送达的内容帧**计数：达到指定条数后立即关闭执行体
        生成器，用于验证"关闭时未送达事件"的恢复路径。
        """
        frames: List[Tuple[Optional[str], Any]] = []
        content_frames = 0
        try:
            async for event in stream:
                frames.append((getattr(event, "event", None), getattr(event, "content", None)))
                await self._publish(event)
                if getattr(event, "event", None) == "RunContent":
                    content_frames += 1
                if close_after is not None and content_frames >= close_after:
                    break
        finally:
            aclose = getattr(stream, "aclose", None)
            if aclose is not None:
                await aclose()
        return RunResult(frames)

    async def _publish(self, event: Any) -> None:
        """按 agno 3.x 口径发布单个事件（``StepOutput`` 等非事件对象不发布）。"""
        if not getattr(event, "event", None):
            return
        await self.workflow._apublish_stream_event(event, self.run_id)

    # ------------------------------------------------------------------
    # 事件流视图
    # ------------------------------------------------------------------
    def buffer_events(self) -> List[Tuple[int, Any]]:
        """事件流中本 run 的全部条目（索引 + 事件）。"""
        return list(self.buffer.get_events(self.run_id))

    def buffer_contents(self) -> List[str]:
        """事件流中内容事件的文本（按写入顺序）。"""
        return [
            event.content
            for _, event in self.buffer_events()
            if getattr(event, "event", None) == "RunContent"
        ]

    def buffer_indices(self) -> List[int]:
        """事件流中本 run 的全部索引。"""
        return [index for index, _ in self.buffer_events()]


def _run_context(run_id: str) -> Any:
    """本轮 run 的上下文（执行体只读 run_id / session_state）。"""
    return SimpleNamespace(run_id=run_id, session_state={})


def make_coalescer(max_events: int = 5, window_ms: int = 30) -> ContentEventCoalescer:
    """构造指定窗口的合并器。"""
    return ContentEventCoalescer(max_events=max_events, window_ms=window_ms)


__all__ = [
    "AGENT_RUN_ID",
    "Harness",
    "RunResult",
    "SESSION_ID",
    "STEP_ID",
    "STEP_NAME",
    "WORKFLOW_RUN_ID",
    "agent_content",
    "intermediate_content",
    "make_coalescer",
    "step_output",
    "team_content",
    "tool_call_event",
]
