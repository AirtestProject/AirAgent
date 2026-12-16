"""共享工具事实与敏感状态摘除的独立契约。"""

from types import SimpleNamespace

import pytest

from digital_worker.events import ToolCallTracker


def test_tool_facts_are_per_round_and_result_prefers_tool():
    """相同员工并发消费不串缓存，工具结果优先于事件摘要。"""
    first = ToolCallTracker()
    second = ToolCallTracker()
    started = SimpleNamespace(tool=SimpleNamespace(
        tool_call_id="call", tool_name="read", tool_args={"path": "file"},
    ))
    first.observe(started, "ToolCallStarted", "remote")
    missing = SimpleNamespace(tool=None, content="summary")
    assert second.observe(missing, "ToolCallCompleted", "remote").name is None
    facts = first.observe(missing, "ToolCallCompleted", "remote")
    assert facts.name == "read"
    assert facts.arguments == {"path": "file"}
    assert facts.result == "summary"
    assert not first._started
    completed = SimpleNamespace(
        tool=SimpleNamespace(tool_call_id="call", tool_name="read", tool_args={}, result="actual"),
        content="summary",
    )
    assert first.observe(completed, "ToolCallCompleted", "remote").result == "actual"


@pytest.mark.asyncio
async def test_span_finalization_failure_does_not_replace_execution_terminal(monkeypatch):
    """没有模型完成事件的兜底收尾同样必须隔离观测异常。"""
    from agno.agent import RemoteAgent
    from streaming_helpers import drive_stream
    from digital_worker import tracer as tracer_module
    from schema.agent_info import AgentInfo

    ended = []

    class BrokenSpan:
        def set_attribute(self, *args):
            return None

        def end(self):
            ended.append(True)
            raise RuntimeError("exporter failed")

    monkeypatch.setattr(tracer_module, "_start_call_llm", lambda **kwargs: BrokenSpan())
    async def events():
        yield SimpleNamespace(event="ModelRequestStarted", run_id="remote")
        yield SimpleNamespace(event="RunCompleted", run_id="remote", metrics=None)

    result = [item async for item in drive_stream(
        step_id="step",
        agent_info=AgentInfo(
            agent_id="worker", name="worker", endpoint="http://remote",
            version="1", visible_scope=["public"],
        ),
        runnable=RemoteAgent(base_url="http://remote", agent_id="worker"),
        stream=events(),
    )]
    assert result[-1].status == "completed"
    assert ended == [True]
