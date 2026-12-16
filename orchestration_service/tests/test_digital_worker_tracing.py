# coding=utf-8
"""``digital_worker`` tracing 打点单测（模型请求 + 工具调用 → Langfuse span）。

覆盖 spec ``digital-worker-langfuse-tracing`` 的 Requirement：
- 数字员工模型请求上报 ``{agent_id}.call_llm`` LLM span（token/模型/时长/输入输出/session）；
- 数字员工工具调用上报 ``{agent_id}.<tool_name>`` TOOL span（工具名/参数/输出/错误，input/output 从
  ``ToolCallCompleted`` 事件提取，并按 Langfuse 的 OpenInference 摄入契约写 ``input.value`` /
  ``output.value``）；
- span 挂到 run 起始时捕获的父 span（当前调用链）下；
- 生命周期兜底：终态/取消无悬挂 span；
- 打点异常不阻断主流程。

实现上用一个全局 in-memory OTel span exporter 捕获 ``digital_worker.tracer`` 生成的
span（tracer 的 get_tracer 是 TracerProxy，span 创建时懒解析全局 provider，故测试
内 set 的 provider 生效）。
"""

from __future__ import annotations

import os
import sys
from typing import AsyncIterator, Any
from unittest.mock import MagicMock, patch

import pytest

from digital_worker.types import DigitalWorkerTerminalState

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)


# 全局 in-memory OTel span exporter：模块加载时设置一次全局 TracerProvider
# （OTel 只允许设置一次，重复 set 会被忽略；tracer 的 TracerProxy 懒解析全局
# provider，故生成 span 会落到本 exporter）。每个用例前 clear() 隔离。
from opentelemetry import trace as trace_api
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

_IN_MEMORY_EXPORTER = InMemorySpanExporter()
trace_api.set_tracer_provider(
    TracerProvider(active_span_processor=SimpleSpanProcessor(_IN_MEMORY_EXPORTER))
)


@pytest.fixture()
def spans():
    """返回 in-memory span exporter（已清空上一用例残留）。"""
    _IN_MEMORY_EXPORTER.clear()
    return _IN_MEMORY_EXPORTER


def _ev(name: str, run_id: str, **kw: Any) -> MagicMock:
    """构造最小可用远程事件（仿 agno SSE 事件），字段按需覆盖。"""
    ev = MagicMock()
    ev.event = name
    ev.run_id = run_id
    ev.content = kw.pop("content", "")
    ev.reasoning_content = kw.pop("reasoning_content", "")
    ev.is_paused = False
    ev.metrics = kw.pop("metrics", None)
    ev.model = kw.pop("model", None)
    ev.model_provider = kw.pop("model_provider", None)
    ev.input_tokens = kw.pop("input_tokens", 0)
    ev.output_tokens = kw.pop("output_tokens", 0)
    ev.total_tokens = kw.pop("total_tokens", 0)
    ev.cache_read_tokens = kw.pop("cache_read_tokens", 0)
    ev.cache_write_tokens = kw.pop("cache_write_tokens", 0)
    ev.reasoning_tokens = kw.pop("reasoning_tokens", 0)
    ev.time_to_first_token = kw.pop("time_to_first_token", None)
    ev.tool = kw.pop("tool", None)
    ev.error = kw.pop("error", None)
    ev.additional_input = kw.pop("additional_input", None)
    return ev


async def _drive(events: list, *, parent_name: str = "task_execute_tool") -> tuple[str, list]:
    """在 ``parent_name`` 当前 span 下驱动 ``iter_runnable_events``。

    Returns:
        (parent_span_id_hex, terminals)：父 span id 与收集到的终态。
    """
    from agno.agent import RemoteAgent

    from streaming_helpers import drive_stream
    from schema.agent_info import AgentInfo
    from opentelemetry import trace as trace_api

    agent_info = AgentInfo(
        agent_id="dw-test",
        name="dw",
        version="1",
        endpoint="http://x",
        visible_scope=["public"],
    )
    runnable = RemoteAgent(base_url="https://host", agent_id="dw-test")

    async def _stream() -> AsyncIterator[Any]:
        for e in events:
            yield e

    tracer = trace_api.get_tracer("test")
    terminals: list = []
    with tracer.start_as_current_span(parent_name) as parent:
        parent_id = parent.get_span_context().span_id
        async for item in drive_stream(
            step_id="s1",
            agent_info=agent_info,
            runnable=runnable,
            stream=_stream(),
            session_state={},
            run_session_id="sess-1",
            user_id="user-1",
            instruction="task instruction",
        ):
            if isinstance(item, DigitalWorkerTerminalState):
                terminals.append(item)
    return f"{parent_id:016x}", terminals


def _attrs(span) -> dict:
    return dict(span.attributes or {})


def _tool_exec(name: str, args: dict | None, result: Any = None) -> MagicMock:
    from agno.models.response import ToolExecution

    tool = ToolExecution(tool_name=name, tool_args=args, result=result)
    # ToolExecution 是普通类，直接带 tool_call_id 便于区分
    return tool


def _by_name(spans, name: str):
    return [s for s in spans if s.name == name]


# ------------------------------------------------------------------
# 模型请求 span
# ------------------------------------------------------------------


@pytest.mark.asyncio
async def test_call_llm_full_attributes(spans):
    """模型请求完整事件流 → dw-test.call_llm LLM span，属性齐全且挂到父 span。"""
    from agno.run.agent import RunEvent

    rid = "remote-run-1"
    events = [
        _ev(RunEvent.model_request_started.value, rid, model="claude-sonnet-4-6", model_provider="anthropic"),
        _ev(RunEvent.run_content.value, rid, content="你好"),
        _ev(RunEvent.run_content.value, rid, content="，世界"),
        _ev(
            RunEvent.model_request_completed.value,
            rid,
            model="claude-sonnet-4-6",
            model_provider="anthropic",
            input_tokens=100,
            output_tokens=50,
            total_tokens=150,
            cache_read_tokens=10,
            cache_write_tokens=20,
            reasoning_tokens=5,
            time_to_first_token=0.8,
        ),
        _ev(RunEvent.run_completed.value, rid, content="你好，世界"),
    ]
    parent_id, terminals = await _drive(events)
    assert terminals and terminals[-1].status == "completed"

    finished = spans.get_finished_spans()
    call_llm = [s for s in finished if s.name == "dw-test.call_llm"]
    assert len(call_llm) == 1
    sp = call_llm[0]
    a = _attrs(sp)
    assert a["openinference.span.kind"] == "LLM"
    assert a["llm.model_name"] == "claude-sonnet-4-6"
    assert a["llm.provider"] == "anthropic"
    assert a["llm.token_count.prompt"] == 100
    assert a["llm.token_count.completion"] == 50
    assert a["llm.token_count.total"] == 150
    assert a["llm.token_count.prompt_details.cache_read"] == 10
    assert a["llm.token_count.prompt_details.cache_write"] == 20
    assert a["llm.token_count.completion_details.reasoning"] == 5
    assert a["llm.time_to_first_token"] == 0.8
    assert "digital_worker.duration_ms" in a
    assert a["session.id"] == "sess-1"
    assert a["user.id"] == "user-1"
    assert a["digital_worker.agent_id"] == "dw-test"
    # 窗口内 run_content 增量累计为输出
    assert a["llm.output_messages.0.message.content"] == "你好，世界"
    assert a["output.value"] == "你好，世界"
    # 无 additional_input 时用 instruction 兜底为输入
    assert a["llm.input_messages.0.message.role"] == "user"
    assert a["llm.input_messages.0.message.content"] == "task instruction"
    # 挂到父 span
    assert sp.parent and f"{sp.parent.span_id:016x}" == parent_id


@pytest.mark.asyncio
async def test_call_llm_omits_missing_time_to_first(spans):
    """completed 事件未携带 time_to_first_token 时该属性不设置。"""
    from agno.run.agent import RunEvent

    rid = "remote-run-2"
    events = [
        _ev(RunEvent.model_request_started.value, rid, model="m"),
        _ev(RunEvent.model_request_completed.value, rid, input_tokens=1, output_tokens=1),
        _ev(RunEvent.run_completed.value, rid, content="ok"),
    ]
    _, _ = await _drive(events)
    call_llm = _by_name(spans.get_finished_spans(), "dw-test.call_llm")
    assert len(call_llm) == 1
    assert "llm.time_to_first_token" not in _attrs(call_llm[0])


@pytest.mark.asyncio
async def test_call_llm_input_from_additional_input(spans):
    """run_content 携带 additional_input 时优先作为模型输入。"""
    from agno.run.agent import RunEvent

    rid = "remote-run-3"
    events = [
        _ev(RunEvent.model_request_started.value, rid, model="m"),
        _ev(RunEvent.run_content.value, rid, content="a", additional_input=[{"role": "user", "content": "追问1"}]),
        _ev(RunEvent.model_request_completed.value, rid, input_tokens=1),
        _ev(RunEvent.run_completed.value, rid, content="ok"),
    ]
    _, _ = await _drive(events)
    call_llm = _by_name(spans.get_finished_spans(), "dw-test.call_llm")
    a = _attrs(call_llm[0])
    assert a["llm.input_messages.0.message.content"] == "追问1"


@pytest.mark.asyncio
async def test_call_llm_output_truncated(spans):
    """超长输出被截断并追加截断标记。"""
    from agno.run.agent import RunEvent

    rid = "remote-run-4"
    big = "x" * (32 * 1024 + 100)
    events = [
        _ev(RunEvent.model_request_started.value, rid, model="m"),
        _ev(RunEvent.run_content.value, rid, content=big),
        _ev(RunEvent.model_request_completed.value, rid, input_tokens=1),
        _ev(RunEvent.run_completed.value, rid, content="ok"),
    ]
    _, _ = await _drive(events)
    call_llm = _by_name(spans.get_finished_spans(), "dw-test.call_llm")
    a = _attrs(call_llm[0])
    out = a["llm.output_messages.0.message.content"]
    suffix = "\n...(truncated)"
    assert out.endswith(suffix)
    assert len(out) == 32 * 1024 + len(suffix)


# ------------------------------------------------------------------
# 工具调用 span
# ------------------------------------------------------------------


@pytest.mark.asyncio
async def test_tool_call_success(spans):
    """工具调用成功 → dw-test.<tool_name> TOOL span，input/output 从 completed 事件提取。

    output 必须是工具输出结果（``ToolExecution.result``），而不是 agno 在 completed
    事件 content 上写的执行摘要（``"search(q=langfuse) completed in 1.2345s."``）。
    """
    from agno.run.agent import RunEvent

    rid = "remote-run-5"
    tool = _tool_exec("search", {"q": "langfuse"}, result="found: x")
    events = [
        _ev(RunEvent.model_request_started.value, rid, model="m"),
        _ev(RunEvent.model_request_completed.value, rid),
        _ev(RunEvent.tool_call_started.value, rid, tool=tool),
        _ev(
            RunEvent.tool_call_completed.value,
            rid,
            tool=tool,
            content="search(q=langfuse) completed in 1.2345s. ",
        ),
        _ev(RunEvent.run_completed.value, rid, content="done"),
    ]
    parent_id, _ = await _drive(events)
    finished = spans.get_finished_spans()
    tool_spans = [s for s in finished if s.name == "dw-test.search"]
    assert len(tool_spans) == 1
    sp = tool_spans[0]
    a = _attrs(sp)
    assert a["openinference.span.kind"] == "TOOL"
    assert a["tool.name"] == "search"
    assert a["tool.parameters"] == '{"q": "langfuse"}'
    # 入参双写：Langfuse 只把 input.value 映射为 observation Input
    assert a["input.value"] == '{"q": "langfuse"}'
    assert a["input.mime_type"] == "application/json"
    assert a["output.value"] == "found: x"
    assert a["output.mime_type"] == "text/plain"
    assert "digital_worker.duration_ms" in a
    assert sp.parent and f"{sp.parent.span_id:016x}" == parent_id


@pytest.mark.asyncio
async def test_tool_output_falls_back_to_content_without_result(spans):
    """completed 事件无 ``ToolExecution.result`` 时 output 回退用事件 content。"""
    from agno.run.agent import RunEvent

    rid = "remote-run-13"
    tool = _tool_exec("void_tool", {"a": 1}, result=None)
    events = [
        _ev(RunEvent.model_request_started.value, rid, model="m"),
        _ev(RunEvent.model_request_completed.value, rid),
        _ev(RunEvent.tool_call_started.value, rid, tool=tool),
        _ev(
            RunEvent.tool_call_completed.value,
            rid,
            tool=tool,
            content="Tool call limit reached. Tool call void_tool not executed.",
        ),
        _ev(RunEvent.run_completed.value, rid, content="done"),
    ]
    _, _ = await _drive(events)
    tool_spans = _by_name(spans.get_finished_spans(), "dw-test.void_tool")
    assert len(tool_spans) == 1
    a = _attrs(tool_spans[0])
    assert a["output.value"] == "Tool call limit reached. Tool call void_tool not executed."
    assert a["input.value"] == '{"a": 1}'


@pytest.mark.asyncio
async def test_tool_span_io_from_real_agno_event_payload(spans):
    """真实 agno 事件（``to_dict`` → JSON → ``from_dict`` SSE 往返）驱动出正确的 Input/Output。

    回归"Langfuse 上工具 span Input 恒为 null、Output 是 ``completed in Xs.`` 摘要"：
    线上 payload 的 content 是 agno 的执行摘要，工具参数与结果只在 ``tool`` 字段里，
    因此必须写 ``input.value``（Langfuse 的 OpenInference 摄入只认 input.value/output.value）
    且 output 取 ``tool.result``。
    """
    import json as _json

    from agno.models.response import ToolExecution
    from agno.run.agent import RunEvent, ToolCallCompletedEvent, ToolCallStartedEvent, run_output_event_from_dict

    def _real(event) -> Any:
        """按 AgentOS SSE 契约序列化再解析，得到客户端侧事件对象。"""
        payload = _json.loads(event.to_json(separators=(",", ":"), indent=None))
        return run_output_event_from_dict(_json.loads(_json.dumps(payload)))

    rid = "remote-run-14"
    tool = ToolExecution(
        tool_call_id="call_1",
        tool_name="search",
        tool_args={"q": "langfuse"},
        result="真实工具输出：found 3 results",
    )
    started = _real(
        ToolCallStartedEvent(agent_id="dw", agent_name="dw", run_id=rid, session_id="sess-1", tool=tool)
    )
    completed = _real(
        ToolCallCompletedEvent(
            agent_id="dw",
            agent_name="dw",
            run_id=rid,
            session_id="sess-1",
            tool=tool,
            content="search(q=langfuse) completed in 1.2345s. ",
        )
    )
    events = [
        _ev(RunEvent.model_request_started.value, rid, model="m"),
        _ev(RunEvent.model_request_completed.value, rid),
        started,
        completed,
        _ev(RunEvent.run_completed.value, rid, content="done"),
    ]
    _, _ = await _drive(events)
    tool_spans = _by_name(spans.get_finished_spans(), "dw-test.search")
    assert len(tool_spans) == 1
    a = _attrs(tool_spans[0])
    assert a["input.value"] == '{"q": "langfuse"}'
    assert a["tool.parameters"] == '{"q": "langfuse"}'
    assert a["output.value"] == "真实工具输出：found 3 results"


@pytest.mark.asyncio
async def test_tool_call_error(spans):
    """工具调用失败 → 工具 span 记录错误并置 error 状态。"""
    from agno.run.agent import RunEvent

    rid = "remote-run-6"
    tool = _tool_exec("api_call", {"url": "http://x"})
    events = [
        _ev(RunEvent.model_request_started.value, rid, model="m"),
        _ev(RunEvent.model_request_completed.value, rid),
        _ev(RunEvent.tool_call_started.value, rid, tool=tool),
        _ev(RunEvent.tool_call_error.value, rid, tool=tool, error="boom"),
        _ev(RunEvent.run_completed.value, rid, content="done"),
    ]
    _, _ = await _drive(events)
    tool_spans = _by_name(spans.get_finished_spans(), "dw-test.api_call")
    assert len(tool_spans) == 1
    a = _attrs(tool_spans[0])
    assert a["digital_worker.tool_error"] == "true"
    assert a["input.value"] == '{"url": "http://x"}'
    assert a["output.value"] == "boom"
    assert tool_spans[0].status.status_code.name == "ERROR"


@pytest.mark.asyncio
async def test_tool_input_output_from_completed_event(spans):
    """工具 input（tool_name/tool_args）与 output（ToolExecution.result）均从 ToolCallCompleted 提取。

    远程事件流中 ``tool_call_started`` 常不携带 tool 详情（tool=None），只有
    completed 事件带完整 ``ToolExecution``。span 名与参数必须以 completed 事件为准。
    """
    from agno.run.agent import RunEvent

    rid = "remote-run-10"
    tool = _tool_exec("search", {"q": "langfuse"}, result="found: x")
    events = [
        _ev(RunEvent.model_request_started.value, rid, model="m"),
        _ev(RunEvent.model_request_completed.value, rid),
        # started 事件不携带 tool（远程流常见）
        _ev(RunEvent.tool_call_started.value, rid, tool=None),
        _ev(
            RunEvent.tool_call_completed.value,
            rid,
            tool=tool,
            content="search(q=langfuse) completed in 0.8000s. ",
        ),
        _ev(RunEvent.run_completed.value, rid, content="done"),
    ]
    parent_id, _ = await _drive(events)
    tool_spans = _by_name(spans.get_finished_spans(), "dw-test.search")
    assert len(tool_spans) == 1
    sp = tool_spans[0]
    a = _attrs(sp)
    assert a["tool.name"] == "search"
    assert a["tool.parameters"] == '{"q": "langfuse"}'
    assert a["input.value"] == '{"q": "langfuse"}'
    assert a["output.value"] == "found: x"
    assert "digital_worker.duration_ms" in a
    assert sp.parent and f"{sp.parent.span_id:016x}" == parent_id


@pytest.mark.asyncio
async def test_tool_input_falls_back_to_started_event(spans):
    """completed 事件无 tool 详情时，input 回退用 started 事件暂存的 tool_args。"""
    from agno.run.agent import RunEvent

    rid = "remote-run-15"
    started_tool = _tool_exec("search", {"q": "from-started"}, result=None)
    events = [
        _ev(RunEvent.model_request_started.value, rid, model="m"),
        _ev(RunEvent.model_request_completed.value, rid),
        _ev(RunEvent.tool_call_started.value, rid, tool=started_tool),
        _ev(RunEvent.tool_call_completed.value, rid, tool=None, content="search(...) completed in 0.5s. "),
        _ev(RunEvent.run_completed.value, rid, content="done"),
    ]
    _, _ = await _drive(events)
    tool_spans = _by_name(spans.get_finished_spans(), "dw-test.search")
    assert len(tool_spans) == 1
    a = _attrs(tool_spans[0])
    assert a["input.value"] == '{"q": "from-started"}'
    assert a["tool.parameters"] == '{"q": "from-started"}'


@pytest.mark.asyncio
async def test_tool_error_input_from_completed_event(spans):
    """工具失败时 input 也取自 ToolCallCompleted 事件（error 事件同样携带 tool）。"""
    from agno.run.agent import RunEvent

    rid = "remote-run-11"
    tool = _tool_exec("api_call", {"url": "http://x"}, result="boom")
    events = [
        _ev(RunEvent.model_request_started.value, rid, model="m"),
        _ev(RunEvent.model_request_completed.value, rid),
        _ev(RunEvent.tool_call_started.value, rid, tool=None),
        _ev(RunEvent.tool_call_error.value, rid, tool=tool, error="boom"),
        _ev(RunEvent.run_completed.value, rid, content="done"),
    ]
    _, _ = await _drive(events)
    tool_spans = _by_name(spans.get_finished_spans(), "dw-test.api_call")
    assert len(tool_spans) == 1
    a = _attrs(tool_spans[0])
    assert a["tool.name"] == "api_call"
    assert a["tool.parameters"] == '{"url": "http://x"}'
    assert a["input.value"] == '{"url": "http://x"}'
    assert a["digital_worker.tool_error"] == "true"


@pytest.mark.asyncio
async def test_all_digital_worker_spans_same_parent_and_trace(spans):
    """同一 run 的 LLM 与工具 span 全部挂到 run 起始捕获的父 span，同一条 trace。

    回归直连模式下 span 散成多条 trace 的问题：所有数字员工 span 共享
    ``iter_runnable_events`` 起始时捕获的父上下文，稳定串成一条调用链。
    """
    from agno.run.agent import RunEvent

    rid = "remote-run-12"
    tool = _tool_exec("search", {"q": "x"}, result="res")
    events = [
        _ev(RunEvent.model_request_started.value, rid, model="m"),
        _ev(RunEvent.model_request_completed.value, rid, input_tokens=1),
        _ev(RunEvent.tool_call_started.value, rid, tool=tool),
        _ev(RunEvent.tool_call_completed.value, rid, tool=tool, content="res"),
        _ev(RunEvent.model_request_started.value, rid, model="m"),
        _ev(RunEvent.model_request_completed.value, rid, input_tokens=1),
        _ev(RunEvent.run_completed.value, rid, content="done"),
    ]
    parent_id, _ = await _drive(events)
    finished = spans.get_finished_spans()
    dw_spans = [s for s in finished if s.name.startswith("dw-test.")]
    assert len(dw_spans) == 3  # call_llm x2 + tool
    # 所有 span 的父 span id 一致，且 trace_id 一致（同一 trace 内）
    trace_ids = {s.get_span_context().trace_id for s in dw_spans}
    assert len(trace_ids) == 1
    parent_ids = {s.parent.span_id for s in dw_spans if s.parent is not None}
    assert parent_ids == {int(parent_id, 16)}


# ------------------------------------------------------------------
# 生命周期兜底 & 故障隔离
# ------------------------------------------------------------------


@pytest.mark.asyncio
async def test_no_dangling_span_when_missing_completed(spans):
    """模型请求 started 后流直接终态：兜底结束 open LLM span，不悬挂。"""
    from agno.run.agent import RunEvent

    rid = "remote-run-7"
    events = [
        _ev(RunEvent.model_request_started.value, rid, model="m"),
        _ev(RunEvent.run_completed.value, rid, content="done"),
    ]
    _, terminals = await _drive(events)
    assert terminals and terminals[-1].status == "completed"
    call_llm = _by_name(spans.get_finished_spans(), "dw-test.call_llm")
    # 兜底结束：span 已出现在 finished 列表（未悬挂），且带时长
    assert len(call_llm) == 1
    assert "digital_worker.duration_ms" in _attrs(call_llm[0])


@pytest.mark.asyncio
async def test_cancelled_cleans_up_open_spans(spans):
    """事件流中途抛 RunCancelledException：open span 全部兜底结束，产出 cancelled 终态。"""
    from agno.exceptions import RunCancelledException
    from agno.run.agent import RunEvent

    rid = "remote-run-8"
    started = _ev(RunEvent.model_request_started.value, rid, model="m")

    async def _boom() -> AsyncIterator[Any]:
        yield started
        raise RunCancelledException("cancelled by parent")

    from agno.agent import RemoteAgent

    from streaming_helpers import drive_stream
    from schema.agent_info import AgentInfo

    agent_info = AgentInfo(agent_id="dw-test", name="dw", version="1", endpoint="http://x", visible_scope=["public"])
    runnable = RemoteAgent(base_url="https://host", agent_id="dw-test")
    terminals: list = []
    async for item in drive_stream(
        step_id="s1",
        agent_info=agent_info,
        runnable=runnable,
        stream=_boom(),
        session_state={},
        run_session_id="sess-1",
        user_id="user-1",
        instruction="instr",
    ):
        if isinstance(item, DigitalWorkerTerminalState):
            terminals.append(item)
    assert terminals and terminals[-1].status == "cancelled"
    call_llm = _by_name(spans.get_finished_spans(), "dw-test.call_llm")
    assert len(call_llm) == 1  # 兜底结束，未悬挂


@pytest.mark.asyncio
async def test_tracing_failure_does_not_break_flow(spans):
    """打点抛错只告警，不影响事件透传与终态产出。"""
    from agno.run.agent import RunEvent

    rid = "remote-run-9"
    events = [
        _ev(RunEvent.model_request_started.value, rid, model="m"),
        _ev(RunEvent.model_request_completed.value, rid, input_tokens=1),
        _ev(RunEvent.run_completed.value, rid, content="ok"),
    ]
    with patch("digital_worker.tracer._start_call_llm", side_effect=RuntimeError("tracer boom")):
        _, terminals = await _drive(events)
    assert terminals and terminals[-1].status == "completed"


@pytest.mark.asyncio
async def test_nested_run_ids_isolated(spans):
    """不同 run_id 的模型请求互不串扰，各自生成独立 call_llm span。"""
    from agno.run.agent import RunEvent

    events = [
        _ev(RunEvent.model_request_started.value, "run-a", model="m"),
        _ev(RunEvent.run_content.value, "run-a", content="A"),
        _ev(RunEvent.model_request_started.value, "run-b", model="m"),
        _ev(RunEvent.run_content.value, "run-b", content="B"),
        _ev(RunEvent.model_request_completed.value, "run-a", input_tokens=1),
        _ev(RunEvent.model_request_completed.value, "run-b", input_tokens=1),
        _ev(RunEvent.run_completed.value, "run-a", content="done"),
        _ev(RunEvent.run_completed.value, "run-b", content="done"),
    ]
    _, _ = await _drive(events)
    call_llm = _by_name(spans.get_finished_spans(), "dw-test.call_llm")
    assert len(call_llm) == 2
    outputs = sorted(a["llm.output_messages.0.message.content"] for a in (_attrs(s) for s in call_llm))
    assert outputs == ["A", "B"]
