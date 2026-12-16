"""通过直连和编排工作流验证展示副本的三个出口。"""

import json
from unittest.mock import AsyncMock, Mock

import pytest
from agno.agent import Agent, RemoteAgent
from agno.db.sqlite import SqliteDb
from agno.models.openai import OpenAIChat
from agno.models.response import ModelResponse, ToolExecution
from agno.os import event_streams
from agno.run.agent import RunCompletedEvent, ToolCallCompletedEvent
from agno.run.workflow import WorkflowRunOutput
from agno.workflow import Step, Workflow
from openai.types.chat.chat_completion_chunk import ChoiceDeltaToolCall, ChoiceDeltaToolCallFunction

from agents.digital_worker_proxy_agent import DigitalWorkerProxyAgent, LOOP_DIRECT_AGENT_INFO_KEY
from digital_worker import streaming
from redis_event_buffer import RedisEventsBuffer
from redis_event_stream import RedisBufferEventStream
from registry.store import InMemoryAgentStore
from schema.agent_info import AgentInfo, AgentProto
from schema.remote_events import is_remote_forwarded
from tools.task_tools import TaskToolkit
from workflow.event_storage_filter import EventStorageFilterMixin


class TaskCallingModel(OpenAIChat):
    """返回固定工具请求，Agno 仍走实际的异步工具执行路径。"""

    async def ainvoke_stream(self, messages, **_kwargs):
        """首次调用请求执行任务，工具返回后结束对话。"""
        if any(message.role == "tool" for message in messages):
            yield ModelResponse(content="完成")
            return
        yield ModelResponse(tool_calls=[ChoiceDeltaToolCall(
            index=0, id="call-worker", type="function",
            function=ChoiceDeltaToolCallFunction(
                name="task_execute_tool",
                arguments=json.dumps({"step_id": "step_1", "instruction": "执行任务"}),
            ),
        )])

    def _parse_provider_response_delta(self, delta, **_kwargs):
        """测试模型直接生成 Agno 的标准增量。"""
        return delta


@pytest.mark.asyncio
@pytest.mark.parametrize("direct", [True, False], ids=["direct", "orchestration"])
async def test_worker_tool_content_agrees_across_three_exits(monkeypatch, tmp_path, direct):
    """只替换模型响应、远端响应和 Redis I/O，验证真实流程的来源及展示结果。"""
    worker_info = AgentInfo(
        agent_id="demo-worker", name="员工", version="1", description="测试员工",
        proto=AgentProto.AGNO, endpoint="http://worker.invalid/agents/demo-worker",
        visible_scope=["public"], need_auth=False,
    )
    original = "x" * (5 * 1024 * 1024)
    remote_event = ToolCallCompletedEvent(
        run_id="remote-run", agent_id=worker_info.agent_id, content=original,
        tool=ToolExecution(tool_name="worker_tool", tool_call_id="worker-call", result=original),
    )

    async def remote_response(_self, *_args, **_kwargs):
        """远端返回一条大工具结果，再正常结束。"""
        yield remote_event
        yield RunCompletedEvent(run_id="remote-run", agent_id=worker_info.agent_id, content="完成")

    monkeypatch.setattr(RemoteAgent, "arun", remote_response)
    monkeypatch.setattr(streaming, "_background_enabled", AsyncMock(return_value=False))
    monkeypatch.setenv("EVENT_CONTENT_MAX_BYTES", "102400")

    store = InMemoryAgentStore()
    loop_agent = Agent(model=TaskCallingModel(), tools=[TaskToolkit(agent_store=store)])
    proxy = DigitalWorkerProxyAgent(loop_agent=loop_agent, agent_store=store)
    if direct:
        session_state = {LOOP_DIRECT_AGENT_INFO_KEY: worker_info.to_internal_state()}
    else:
        session_state = {
            "_session_agents": {worker_info.agent_id: worker_info.to_internal_state()},
            "task_toolkit_state": {
                "plan_id": "plan_1",
                "plan_steps": [{
                    "step_id": "step_1", "description": "执行任务", "status": "pending",
                    "agent_id": worker_info.agent_id, "candidate_agent_ids": [worker_info.agent_id],
                    "depends_on": [],
                }],
                "step_results": {},
            },
        }

    redis_client = Mock()
    lua_write = AsyncMock(return_value=7)
    redis_client.register_script.return_value = lua_write
    redis_stream = RedisBufferEventStream(RedisEventsBuffer(redis_client, redis_client))
    for operation in ("register_run", "set_run_status", "complete_run"):
        monkeypatch.setattr(redis_stream, operation, AsyncMock())
    event_streams.set_event_stream(redis_stream)

    captured = []

    class RecordingWorkflow(EventStorageFilterMixin, Workflow):
        """记录实际存储和发布公用的事件副本。"""

        def _handle_event(self, event, workflow_run_response):
            """只记录员工工具事件在工作流入口的状态。"""
            handled = super()._handle_event(event, workflow_run_response)
            if getattr(getattr(event, "tool", None), "tool_name", None) == "worker_tool":
                assert is_remote_forwarded(event)
                assert workflow_run_response.events[-1] is handled
                captured.append(handled)
            return handled

    workflow = RecordingWorkflow(
        id="test-workflow", steps=[Step(name="loop_execute", agent=proxy)], store_events=True,
        db=SqliteDb(db_file=str(tmp_path / "workflow.db")),
    )
    proxy.bind_workflow(workflow.id)
    stream = workflow.arun(
        input="执行任务", run_id="workflow-run", session_id="workflow-session",
        user_id="test-user", session_state=session_state,
        stream=True, stream_events=True, background=True,
    )
    expected = f"{original[:102400]}[已截断，原文{len(original)}字节]"
    sse_events = [
        json.loads(frame.splitlines()[1].removeprefix("data: "))
        async for frame in stream if frame.startswith("event: ToolCallCompleted\n")
    ]
    redis_events = [json.loads(call.kwargs["args"][8]) for call in lua_write.await_args_list]
    [sse_payload] = [item for item in sse_events if (item.get("tool") or {}).get("tool_name") == "worker_tool"]
    [redis_payload] = [item for item in redis_events if (item.get("tool") or {}).get("tool_name") == "worker_tool"]
    [stored] = captured
    assert stored.tool.result == redis_payload["tool"]["result"] == sse_payload["tool"]["result"] == expected
    assert stored.content == redis_payload["content"] == sse_payload["content"] == expected
    assert stored.event_index == sse_payload["event_index"] == 7
    assert remote_event.tool.result == remote_event.content == original


def test_webhook_dispatch_keeps_workflow_final_content(monkeypatch):
    """派单工作流沿用本地事件策略，保留派单结果。"""
    from agno.run.workflow import WorkflowCompletedEvent
    from webhook_dispatch.workflow import WebhookDispatchWorkflow

    monkeypatch.setenv("EVENT_CONTENT_MAX_BYTES", "4")
    workflow = WebhookDispatchWorkflow(source=Mock(), store_events=True)
    event = WorkflowCompletedEvent(content="派单结果")
    run = WorkflowRunOutput(run_id="webhook-run")
    assert workflow._handle_event(event, run) is event
    assert run.events == [event]
