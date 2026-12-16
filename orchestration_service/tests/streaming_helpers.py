"""为流算法测试装配真实上下文与观察者，不使用旧运行兼容入口。"""

from contextlib import aclosing
from sys import exception
from typing import Any, AsyncIterator, Awaitable, Callable

from digital_worker import streaming
from digital_worker.hitl.registry import get_hitl_registry
from digital_worker.request_context import resolve_auth_token
from digital_worker.stream_observers import StreamObservers
from digital_worker.streaming import StreamingContext, iter_streaming_events


async def never_cancelled(_run_id: str) -> bool:
    """测试流不涉及跨进程取消。"""
    return False


async def drive_stream(
    stream: AsyncIterator[Any], *, step_id: str, agent_info: Any, runnable: Any,
    initial_accumulated_content: str = "", initial_remote_run_id: str = "",
    overwrite_accumulated_on_complete: bool = False,
    parent_run_id: str | None = None, workflow_run_id: str | None = None,
    session_state: dict[str, Any] | None = None, run_session_id: str | None = None,
    user_id: str | None = None, instruction: str | None = None,
    stream_resume_state: Any = None,
    is_workflow_cancelled: Callable[[str], Awaitable[bool]] | None = None,
    worker_processor_factory: Callable[[Any, Any], Any] | None = None,
    worker_kind: str | None = None,
) -> AsyncIterator[Any]:
    """按生产入口的装配方式运行给定测试流，所有事件处理仍调用真实实现。

    ``worker_processor_factory`` 供测试注入自定义 worker attempt；传入时必须同时
    提供 ``worker_kind``，否则走生产默认装配。
    """
    signing_key = await streaming.get_jwt_issuer().acquire_signing_key(agent_info)
    context = StreamingContext(
        step_id=step_id, agent_info=agent_info, runnable=runnable,
        auth_token_provider=lambda: resolve_auth_token(agent_info, signing_key),
        is_workflow_cancelled=(
            is_workflow_cancelled
            if is_workflow_cancelled is not None
            else get_hitl_registry().is_workflow_cancelled
        ),
        run_session_id=run_session_id, parent_run_id=parent_run_id,
        workflow_run_id=workflow_run_id,
    )
    execution = owner = None
    if worker_processor_factory is None:
        # 与生产入口一致：按已注册的员工扩展打开组合链，未注册时为空链。
        from extensions.worker_runtime import open_execution, worker_context

        execution = await open_execution(worker_context(
            instruction=instruction or "", agent_info=agent_info,
            session_state=session_state, step_id=step_id,
            workflow_run_id=workflow_run_id or "", target_kind="agent",
            remote_run_id=initial_remote_run_id or None,
        ), delivered_text=initial_accumulated_content)
    else:
        if worker_kind is None:
            raise ValueError(
                "worker_kind is required when worker_processor_factory is provided"
            )
        from extensions.contracts import RunIdentity
        from extensions.worker_runtime import WorkerCall, WorkerExecution
        from extensions.workers import WorkerContext, WorkerProcessor

        owner = WorkerCall()
        owner.context = WorkerContext(
            RunIdentity(
                workflow_run_id=workflow_run_id, remote_run_id=initial_remote_run_id,
                agent_id=agent_info.agent_id,
            ), "test-call", instruction or "", "agent",
        )

        class Processor(WorkerProcessor):
            async def open_attempt(self, call):
                """将测试保护器接到真实通用处理链。"""
                return worker_processor_factory(self, call)

        processor = Processor()
        processor.context = owner.context
        owner.processors = {worker_kind: processor}
        execution = await WorkerExecution(owner).open(delivered_text=initial_accumulated_content)
    observers = StreamObservers(
        agent_info=agent_info, step_id=step_id, session_state=session_state,
        workflow_run_id=workflow_run_id or parent_run_id, run_session_id=run_session_id,
        user_id=user_id, instruction=instruction, extension=execution,
    )
    try:
        async with aclosing(iter_streaming_events(
            stream, context=context, observers=observers,
            initial_accumulated_content=execution.initial_accumulated_content,
            initial_remote_run_id=initial_remote_run_id,
            overwrite_accumulated_on_complete=overwrite_accumulated_on_complete,
            stream_resume_state=stream_resume_state,
        )) as events:
            async for event in events:
                yield event
    finally:
        await execution.close(exception())
        if owner is not None:
            await owner.close(exception())


def capture_traced_content(
    monkeypatch: Any, sink: list[str],
) -> None:
    """把 tracer 观测到的 ``RunContent`` 正文收集到 ``sink``（替代旧 trace 钩子）。"""
    from digital_worker.tracer import DigitalWorkerTracer

    original = DigitalWorkerTracer.observe

    def observe(self, event, event_name, run_id, tool_facts=None):
        if event_name == "RunContent":
            content = getattr(event, "content", None)
            if isinstance(content, str):
                sink.append(content)
        return original(self, event, event_name, run_id, tool_facts)

    monkeypatch.setattr(DigitalWorkerTracer, "observe", observe)


def capture_trace_pairs(monkeypatch: Any, sink: list[tuple[str, Any]]) -> None:
    """收集 tracer 每个 ``RunContent`` 的 ``(正文, 当前发送文本)`` 组合。"""
    from digital_worker.tracer import DigitalWorkerTracer

    original = DigitalWorkerTracer.observe

    def observe(self, event, event_name, run_id, tool_facts=None):
        if event_name == "RunContent":
            content = getattr(event, "content", None)
            if isinstance(content, str):
                sink.append((content, getattr(self, "_instruction", None)))
        return original(self, event, event_name, run_id, tool_facts)

    monkeypatch.setattr(DigitalWorkerTracer, "observe", observe)


def capture_trace_instruction(monkeypatch: Any) -> dict[str, Any]:
    """记录 tracer 首个事件时使用的模型输入兜底文本。

    background 降级会替换实际发送文本；首个事件到达时读取 tracer 当前值，等价于
    旧测试在 trace 钩子里取 ``instruction`` 的口径。
    """
    from digital_worker.tracer import DigitalWorkerTracer

    captured: dict[str, Any] = {}
    original = DigitalWorkerTracer.observe

    def observe(self, event, event_name, run_id, tool_facts=None):
        captured.setdefault("instruction", getattr(self, "_instruction", None))
        return original(self, event, event_name, run_id, tool_facts)

    monkeypatch.setattr(DigitalWorkerTracer, "observe", observe)
    return captured
