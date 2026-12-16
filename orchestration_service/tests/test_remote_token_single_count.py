# coding=utf-8
"""远程数字员工 token 只记一次（方案 A 来源标记 + 方案 B 跨来源去重兜底）。

背景（bug）：``digital_worker.streaming.iter_streaming_events`` 会把远程数字员工的每个事件
原样 yield 给本地事件流（SSE / 落库需要），这些事件随后经 ``task_execute_tool`` 与 agno 的
模型工具循环进入主 Agent 事件流，被本地 token 采集器看到：

- ``digital_worker/stream_observers.py`` 已按 ``scope="remote_worker"`` 记过一次；
- ``digital_worker_proxy_agent._adapt_plan_events``（首跑）与
  ``OrchestrationWorkflow._adapt_loop_continue_executor_events``（HITL 续跑）若再按
  ``scope="loop_agent"`` 记一次，``calculate_token_cost`` 不去重 → 同一次请求用量/费用翻倍，
  且被归因到主 Agent 名下。

两道防线：
- A（语义）：流交付边界（``digital_worker.streaming``）在转发前调用 ``schema.remote_events.mark_remote_forwarded``，
  本地采集器按 ``is_remote_forwarded`` 跳过；
- B（兜底）：``collect_request_tokens`` 对"同 run_id + 同模型 + 同 token 明细"的跨 scope
  记录只保留 ``remote_worker``，并记告警。

覆盖：标记语义与不外泄、两个采集器的跳过行为、跨来源去重的四种情形、以及真 agno 管线下的
三条对照（两道防线都开 / 只开 B / 都关 → 1 条 / 1 条 + 告警 / 2 条）。
"""

from __future__ import annotations

import os
import sys
from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import MagicMock

os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

import pytest  # noqa: E402
from agno.agent import Agent  # noqa: E402
from agno.models.openai import OpenAIChat  # noqa: E402
from agno.models.response import ModelResponse  # noqa: E402
from agno.run.agent import ModelRequestCompletedEvent, RunStartedEvent  # noqa: E402
from agno.run.base import RunStatus  # noqa: E402
from agno.run.workflow import WorkflowRunOutput  # noqa: E402
from agno.tools.function import Function  # noqa: E402
from agno.workflow import Step  # noqa: E402
from openai.types.chat.chat_completion_chunk import (  # noqa: E402
    ChoiceDeltaToolCall,
    ChoiceDeltaToolCallFunction,
)

import schema.remote_events as scope_mod  # noqa: E402
import billing.usage.collector as token_mod  # noqa: E402
from agents import digital_worker_proxy_agent as proxy_mod  # noqa: E402
from agents.digital_worker_proxy_agent import DigitalWorkerProxyAgent  # noqa: E402
from schema.remote_events import is_remote_forwarded, mark_remote_forwarded  # noqa: E402
from billing.models import LOOP_AGENT_SCOPE, REMOTE_WORKER_SCOPE  # noqa: E402
from billing.service import begin_run  # noqa: E402
from billing.usage.collector import collect_request_tokens  # noqa: E402
from billing.usage.staging import USAGE_SESSION_KEY  # noqa: E402
from workflow.orchestration_workflow import STEP_LOOP_EXECUTE, OrchestrationWorkflow  # noqa: E402

REMOTE_RUN_ID = "remote-run-1"
LOCAL_RUN_ID = "local-run-1"
WF_RUN_ID = "wf-1"


def _request_event(
    run_id: str,
    *,
    input_tokens: int = 1000,
    output_tokens: int = 100,
    created_at: int = 1_700_000_000,
) -> ModelRequestCompletedEvent:
    """构造一条模型请求完成事件。"""
    return ModelRequestCompletedEvent(
        run_id=run_id,
        model="dw-model",
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        total_tokens=input_tokens + output_tokens,
        created_at=created_at,
    )


def _records(session_state: dict) -> list[dict]:
    """取会话态里所有 run 分组的 per-request 记录（测试中通常只有一个 run）。"""
    container = session_state.get(USAGE_SESSION_KEY) or {}
    return [
        record
        for group in container.values()
        if isinstance(group, dict)
        for record in (group.get("records") or [])
    ]


# ── 1. 来源标记（方案 A 的单点契约） ──


def test_marker_semantics_and_no_leak_into_payload():
    """标记可读可写；未标记/不可读对象按"非远程"处理；标记不进 to_dict/deepcopy 仍保留。"""
    import dataclasses

    event = _request_event(REMOTE_RUN_ID)
    assert is_remote_forwarded(event) is False

    mark_remote_forwarded(event)

    assert is_remote_forwarded(event) is True
    # 不外泄：SSE / 落库走 to_dict()，标记不能出现在里面。
    assert "_remote_forwarded" not in event.to_dict()
    assert dataclasses.asdict(event).get("_remote_forwarded") is None
    # 事件对象在链路上被 deepcopy（如 checkpoint/落库回读）时标记保留。
    assert is_remote_forwarded(deepcopy(event)) is True
    # 脏输入不抛异常，按"非远程"处理（保守口径：照旧采集）。
    assert is_remote_forwarded(None) is False
    assert is_remote_forwarded(object()) is False
    # 测试替身（MagicMock 对任意属性名都返回真值 mock）不得被误判为远程事件，
    # 否则既有采集器单测会被静默跳过。
    assert is_remote_forwarded(MagicMock()) is False


def test_mark_failure_is_swallowed(monkeypatch):
    """事件对象不可写时只记告警，不抛异常（不影响事件透传）。"""

    class _Frozen:
        __slots__ = ()

    warnings = []
    monkeypatch.setattr(scope_mod, "log_warning", warnings.append)

    mark_remote_forwarded(_Frozen())  # 不应抛异常

    assert warnings, "标记失败应记一条告警"
    assert "_remote_forwarded" in warnings[0]


# ── 2. 两个本地采集器跳过带标记的事件 ──


@pytest.mark.asyncio
async def test_continue_adapter_skips_remote_forwarded_events():
    """续跑适配器：远程转发事件不记 loop_agent，本地事件照旧记。"""
    wf = object.__new__(OrchestrationWorkflow)
    wf._loop_bookkeepings_by_session = {}
    wf._loop_orchestration_agent = SimpleNamespace(id="main-agent", name="Main Agent")

    remote_event = _request_event(REMOTE_RUN_ID)
    mark_remote_forwarded(remote_event)
    local_event = _request_event(LOCAL_RUN_ID)
    session_state: dict = {}

    async def _stream():
        yield RunStartedEvent(run_id=LOCAL_RUN_ID)
        yield local_event
        yield RunStartedEvent(run_id=REMOTE_RUN_ID)
        yield remote_event

    collected = [
        event
        async for event in wf._adapt_loop_continue_executor_events(
            _stream(),
            session_id="sess-1",
            parent_run_id=WF_RUN_ID,
            session_state=session_state,
        )
    ]

    # 事件仍全量透传（采集是旁路）。
    assert collected == [
        RunStartedEvent(run_id=LOCAL_RUN_ID),
        local_event,
        RunStartedEvent(run_id=REMOTE_RUN_ID),
        remote_event,
    ]
    records = _records(session_state)
    assert [record["run_id"] for record in records] == [LOCAL_RUN_ID]
    assert records[0]["scope"] == LOOP_AGENT_SCOPE


@pytest.mark.asyncio
async def test_first_run_adapter_skips_remote_forwarded_events(monkeypatch):
    """首跑适配器（``_adapt_plan_events``）同样跳过远程转发事件。"""
    monkeypatch.setattr(proxy_mod, "sync_task_activity", lambda *args, **kwargs: None)
    proxy = DigitalWorkerProxyAgent.__new__(DigitalWorkerProxyAgent)
    proxy.id = "digital_worker_proxy_agent"
    proxy.name = "Digital Worker"
    proxy._activity_trackers_by_session = {}
    proxy._loop_agent = SimpleNamespace(id="main-agent", name="Main Agent")

    remote_event = _request_event(REMOTE_RUN_ID)
    mark_remote_forwarded(remote_event)
    local_event = _request_event(LOCAL_RUN_ID)
    session_state: dict = {}

    async def _stream():
        yield RunStartedEvent(run_id=LOCAL_RUN_ID)
        yield local_event
        yield RunStartedEvent(run_id=REMOTE_RUN_ID)
        yield remote_event

    collected = [
        event
        async for event in proxy._adapt_plan_events(
            _stream(),
            session_id="sess-1",
            workflow_run_id="wf-1",
            session_state=session_state,
        )
    ]

    assert collected  # 事件照常向外透传
    records = _records(session_state)
    assert [record["run_id"] for record in records] == [LOCAL_RUN_ID]
    assert records[0]["scope"] == LOOP_AGENT_SCOPE


@pytest.mark.asyncio
async def test_event_consumer_marks_every_forwarded_event():
    """写入侧：``digital_worker.streaming`` 转发上来的每个事件都带远程来源标记。"""
    from agno.agent import RemoteAgent

    from streaming_helpers import drive_stream
    from digital_worker.types import DigitalWorkerTerminalState
    from schema.agent_info import AgentInfo

    def _remote_event(name: str) -> MagicMock:
        """构造最小可用的远程事件（仿 agno SSE 事件）。"""
        event = MagicMock()
        event.event = name
        event.run_id = REMOTE_RUN_ID
        event.content = "hello"
        event.reasoning_content = ""
        event.is_paused = False
        event.metrics = None
        event.model = None
        event.model_provider = None
        event.input_tokens = 0
        event.output_tokens = 0
        event.total_tokens = 0
        event.cache_read_tokens = 0
        event.cache_write_tokens = 0
        event.reasoning_tokens = 0
        return event

    async def _stream():
        yield _remote_event("RunContent")
        yield _remote_event("RunCompleted")

    agent_info = AgentInfo(
        agent_id="dw-1",
        name="dw-1",
        version="1",
        endpoint="http://x",
        visible_scope=["public"],
    )
    forwarded = []
    async for item in drive_stream(
        step_id="s1",
        agent_info=agent_info,
        runnable=RemoteAgent(base_url="https://host", agent_id="dw-1"),
        stream=_stream(),
        session_state={"real_user_id": "proj_user@x.com"},
    ):
        if isinstance(item, DigitalWorkerTerminalState):
            continue
        forwarded.append(item)

    assert forwarded, "应至少转发 RunContent / RunCompleted"
    assert all(is_remote_forwarded(item) for item in forwarded)


# ── 3. 跨来源去重兜底（方案 B） ──

def test_dedupe_keeps_remote_worker_when_it_arrives_first(monkeypatch):
    """remote_worker 先到：后到的 loop_agent 重复被丢弃并记告警。"""
    warnings: list[str] = []
    monkeypatch.setattr(token_mod, "log_warning", warnings.append)
    session_state: dict = {}
    usage = begin_run(session_state, run_id=WF_RUN_ID)
    remote_event = _request_event(REMOTE_RUN_ID)
    local_event = _request_event(REMOTE_RUN_ID)  # 同一事件被两条通道各记一次

    usage.collect(remote_event, scope=REMOTE_WORKER_SCOPE, agent_id="dw-1")
    usage.collect(local_event, scope=LOOP_AGENT_SCOPE, agent_id="main-agent")

    records = _records(session_state)
    assert len(records) == 1
    assert records[0]["scope"] == REMOTE_WORKER_SCOPE
    assert records[0]["agent_id"] == "dw-1"
    assert warnings and "远程重复" not in warnings[0]  # 告警文案只用于观测，这里只断言有告警
    assert "remote_worker" in warnings[0]


def test_dedupe_replaces_local_record_when_remote_arrives_later(monkeypatch):
    """反过来（本地先到）：就地用 remote_worker 覆盖，保持条数与时间序。"""
    warnings: list[str] = []
    monkeypatch.setattr(token_mod, "log_warning", warnings.append)
    session_state: dict = {}
    usage = begin_run(session_state, run_id=WF_RUN_ID)

    usage.collect(
        _request_event(REMOTE_RUN_ID), scope=LOOP_AGENT_SCOPE, agent_id="main-agent"
    )
    usage.collect(
        _request_event(REMOTE_RUN_ID), scope=REMOTE_WORKER_SCOPE, agent_id="dw-1"
    )

    records = _records(session_state)
    assert len(records) == 1
    assert records[0]["scope"] == REMOTE_WORKER_SCOPE
    assert records[0]["agent_id"] == "dw-1"
    assert warnings and "覆盖" in warnings[0]


def test_dedupe_does_not_touch_same_scope_or_different_requests(monkeypatch):
    """同 scope 的多次请求（含 token 明细相同）、以及 run/token 不同的请求都不去重。"""
    warnings: list[str] = []
    monkeypatch.setattr(token_mod, "log_warning", warnings.append)
    session_state: dict = {}
    usage = begin_run(session_state, run_id=WF_RUN_ID)

    # 同 scope、同 run、同 token 明细：仍各自保留（复读请求是两次真实请求）。
    usage.collect(_request_event(REMOTE_RUN_ID), scope=REMOTE_WORKER_SCOPE)
    usage.collect(_request_event(REMOTE_RUN_ID), scope=REMOTE_WORKER_SCOPE)
    # 同 scope、run 不同。
    usage.collect(_request_event("remote-run-2"), scope=REMOTE_WORKER_SCOPE)
    # 跨 scope 但 token 明细不同：不是同一次请求。
    usage.collect(
        _request_event(REMOTE_RUN_ID, input_tokens=999), scope=LOOP_AGENT_SCOPE
    )

    assert len(_records(session_state)) == 4
    assert warnings == []


# ── 4. 真 agno 管线：三道对照 ──


async def _run_remote_tool_pipeline(monkeypatch, *, mark_remote: bool, dedupe: bool):
    """跑一次"HITL 暂停 → 续跑段调用远程型工具"的真管线，返回会话态。

    ``mark_remote``：远程事件是否带来源标记（生产由 ``digital_worker.streaming`` 打）；
    ``dedupe``：是否启用记账层跨来源去重（方案 B）。
    """
    if not dedupe:
        # None = 不做跨来源去重（新语义：True 覆盖 / False 丢弃 / None 追加）。
        monkeypatch.setattr(token_mod, "_dedupe_cross_scope_request", lambda *a, **k: None)
    if not mark_remote:
        monkeypatch.setattr(scope_mod, "mark_remote_forwarded", lambda event: None)

    calls = {"n": 0}

    def ask_probe(answer: str = "") -> str:
        return "asked"

    async def remote_probe(run_context):
        """模拟 ``task_execute_tool``：记 remote_worker 并把远程事件 yield 回本地流。"""
        event = _request_event(REMOTE_RUN_ID)
        begin_run(run_context.session_state, run_id=WF_RUN_ID).collect(
            event, scope=REMOTE_WORKER_SCOPE, agent_id="dw-x"
        )
        # 走模块属性调用（而不是模块级 import 的名字），使 monkeypatch 能模拟"上游漏打标记"。
        scope_mod.mark_remote_forwarded(event)
        yield event

    def _model_response(tool_name: str | None = None, content: str | None = None) -> ModelResponse:
        tool_calls = None
        if tool_name:
            tool_calls = [
                ChoiceDeltaToolCall(
                    index=0,
                    id=f"call-{tool_name}",
                    type="function",
                    function=ChoiceDeltaToolCallFunction(name=tool_name, arguments="{}"),
                )
            ]
        return ModelResponse(content=content, tool_calls=tool_calls)

    async def fake_ainvoke_stream(self, messages, **kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            yield _model_response(tool_name="ask_probe")
            return
        if calls["n"] == 2:
            yield _model_response(tool_name="remote_probe")
            return
        yield _model_response(content="done")

    monkeypatch.setattr(OpenAIChat, "ainvoke_stream", fake_ainvoke_stream)

    agent = Agent(
        model=OpenAIChat(id="offline", api_key="offline"),
        id="main-agent",
        tools=[
            Function(name="ask_probe", entrypoint=ask_probe, requires_user_input=True),
            remote_probe,
        ],
        retries=0,
        compress_tool_results=False,
    )
    live: dict = {"l3_config": {"redmine_id": 1}}

    first_run = [
        event
        async for event in agent.arun(
            "任务",
            session_id="sess-1:loop",
            user_id="user-1",
            session_state=live,
            stream=True,
            stream_events=True,
            yield_run_output=True,
        )
    ]
    paused = next(
        event
        for event in reversed(first_run)
        if getattr(event, "status", None) == RunStatus.paused
    )

    workflow_run = WorkflowRunOutput(
        run_id="wf-1", session_id="sess-1", step_executor_runs=[paused]
    )
    answered = deepcopy(paused.requirements[0])
    answered.provide_user_input({"answer": "已确认"})
    step_req = SimpleNamespace(
        step_name=STEP_LOOP_EXECUTE,
        executor_run_id=paused.run_id,
        requires_executor_input=True,
        executor_requirements=[answered.to_dict()],
    )
    wf = object.__new__(OrchestrationWorkflow)
    wf.id = "wf-id"
    wf._loop_orchestration_agent = agent
    wf._loop_bookkeepings_by_session = {}
    wf._loop_main_agent_hitl_trackers_by_session = {}

    [
        event
        async for event in wf._aroute_executor_requirements_stream(
            step=Step(name=STEP_LOOP_EXECUTE, agent=agent),
            step_req=step_req,
            workflow_run_response=workflow_run,
            session_state=live,
        )
    ]
    return live


@pytest.mark.asyncio
async def test_pipeline_records_remote_request_exactly_once(monkeypatch):
    """两道防线都开：同一次远程请求只有一条 remote_worker 记录，且不触发兜底告警。"""
    warnings: list[str] = []
    monkeypatch.setattr(token_mod, "log_warning", warnings.append)

    live = await _run_remote_tool_pipeline(monkeypatch, mark_remote=True, dedupe=True)

    assert [(record["run_id"], record["scope"]) for record in _records(live)] == [
        (REMOTE_RUN_ID, REMOTE_WORKER_SCOPE)
    ]
    assert warnings == [], f"正常情况下不应触发跨来源去重兜底: {warnings}"


@pytest.mark.asyncio
async def test_pipeline_dedupe_backstop_catches_missing_marker(monkeypatch):
    """只开兜底（假设上游漏打标记）：仍只记一条，但会留下告警便于排查。"""
    warnings: list[str] = []
    monkeypatch.setattr(token_mod, "log_warning", warnings.append)

    live = await _run_remote_tool_pipeline(monkeypatch, mark_remote=False, dedupe=True)

    assert [(record["run_id"], record["scope"]) for record in _records(live)] == [
        (REMOTE_RUN_ID, REMOTE_WORKER_SCOPE)
    ]
    assert warnings and "remote_worker" in warnings[0]


@pytest.mark.asyncio
async def test_pipeline_without_any_guard_documents_double_count(monkeypatch):
    """两道防线都关：同一请求出现 remote_worker + loop_agent 两条（修复前的现象）。"""
    live = await _run_remote_tool_pipeline(monkeypatch, mark_remote=False, dedupe=False)

    records = _records(live)
    assert sorted(record["scope"] for record in records) == [
        LOOP_AGENT_SCOPE,
        REMOTE_WORKER_SCOPE,
    ]
    assert {record["run_id"] for record in records} == {REMOTE_RUN_ID}
