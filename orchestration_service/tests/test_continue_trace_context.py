"""验证工作流追踪在跨任务读取和关闭事件流时正确恢复上下文。"""

import asyncio
import json
import logging
from contextlib import aclosing
from types import SimpleNamespace

import pytest
from opentelemetry import context as context_api, trace as trace_api
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from openinference.instrumentation import get_attributes_from_context

import agno_continue_trace_patch as trace_patch
from workflow.content_event_coalescer import (
    ContentEventCoalescer,
    acoalesce_content_events,
)


@pytest.mark.asyncio
@pytest.mark.parametrize("continuing", [False, True], ids=["run", "continue"])
@pytest.mark.parametrize("ending", ["complete", "close", "error", "cancel"])
async def test_stream_trace_context_survives_task_handoff(
    monkeypatch, caplog, continuing, ending,
):
    """预读后换任务，验证上下文恢复、事件顺序、追踪关联及源流收尾。"""
    exporter = InMemorySpanExporter()
    provider = TracerProvider(
        active_span_processor=SimpleSpanProcessor(exporter),
        shutdown_on_exit=False,
    )
    tracer = provider.get_tracer(__name__)
    monkeypatch.setattr(trace_patch, "_tracer", tracer)
    caplog.set_level(logging.ERROR, logger="opentelemetry.context")
    observed_spans = []
    observed_attributes = []
    restored_contexts = []
    blocked = asyncio.Event()
    closed = asyncio.Event()
    events = [SimpleNamespace(content="开始"), SimpleNamespace(content="完成")]

    async def source(*args, **kwargs):
        """产生可正常结束、失败或取消的事件流，并记录内部追踪状态。"""
        try:
            for index, event in enumerate(events):
                observed_spans.append(trace_api.get_current_span().get_span_context())
                observed_attributes.append(dict(get_attributes_from_context()))
                if index:
                    if ending == "error":
                        raise RuntimeError("source failed")
                    if ending == "cancel":
                        blocked.set()
                        await asyncio.Event().wait()
                yield event
        finally:
            closed.set()

    async def finish(stream):
        """在新任务中消费或关闭事件流，并检查任务自身的上下文。"""
        initial_context = context_api.get_current()
        try:
            if ending == "close":
                await stream.aclose()
                return []
            async with aclosing(
                acoalesce_content_events(stream, ContentEventCoalescer()),
            ) as coalesced:
                return [event async for event in coalesced]
        finally:
            restored_contexts.append(context_api.get_current() is initial_context)

    try:
        with tracer.start_as_current_span("workflow-parent") as parent:
            parent_context = parent.get_span_context()
            initial_context = context_api.get_current()
            run_response = SimpleNamespace(
                session_state={},
                metadata={},
                run_id="workflow-run",
                user_id="user-1",
                step_requirements=[{
                    "executor_requirements": [{
                        "user_input_schema": [{"name": "answer", "value": "继续"}],
                    }],
                }],
            )
            if continuing:
                trace_patch._write_ctx_to_metadata(run_response, parent_context)
            wrapper = (
                trace_patch._wrap_wf_acontinue_stream
                if continuing else trace_patch._wrap_wf_aexecute_stream
            )
            stream = wrapper(
                source,
                SimpleNamespace(name="workflow"),
                (),
                {
                    "session": SimpleNamespace(session_id="session-1:loop"),
                    "workflow_run_response": run_response,
                },
            )
            try:
                assert await anext(stream) is events[0]
                context_after_first = context_api.get_current()
                task = asyncio.create_task(finish(stream))
                if ending == "error":
                    with pytest.raises(RuntimeError, match="source failed"):
                        await task
                elif ending == "cancel":
                    await asyncio.wait_for(blocked.wait(), timeout=5)
                    task.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await task
                else:
                    remaining = await task
                    assert remaining == ([] if ending == "close" else events[1:])
                assert context_after_first is initial_context
                assert context_api.get_current() is initial_context
                assert restored_contexts == [True]
                assert closed.is_set()
                assert not [
                    record for record in caplog.records
                    if record.getMessage() == "Failed to detach context"
                ]
                assert all(
                    observed.trace_id == parent_context.trace_id
                    for observed in observed_spans
                )
                if not continuing:
                    assert all(
                        attributes.get("session.id") == "session-1"
                        and attributes.get("user.id") == "user-1"
                        for attributes in observed_attributes
                    )
                    assert run_response.metadata["__lf_trace_ctx"]
            finally:
                await stream.aclose()
        if continuing:
            spans = [
                span for span in exporter.get_finished_spans()
                if span.name.endswith(".acontinue_run_stream")
            ]
            assert len(spans) == 1
            span = spans[0]
            assert span.parent.span_id == parent_context.span_id
            assert span.attributes["session.id"] == "session-1"
            assert span.attributes["user.id"] == "user-1"
            assert json.loads(span.attributes["input.value"]) == {"answer": "继续"}
            assert all(
                observed.span_id == span.context.span_id
                for observed in observed_spans
            )
            if ending == "complete":
                assert span.attributes["output.value"] == "完成"
            assert span.status.is_ok is not (ending == "error")
    finally:
        provider.shutdown()
