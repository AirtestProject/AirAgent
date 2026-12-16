# coding=utf-8
"""会话 post-run 挂载点测试的共享假件（integration / continue 两个用例文件共用）。

设计：驱动**真实**的 ``OrchestrationWorkflow._aexecute_stream`` / ``_aiter_continue_events``
挂载路径与真实的 ``_make_post_run_hook`` / ``_apersist_post_run_event``（→ 真实
``_handle_event``）/ ``_aself_persist_current_run`` / ``PostRunHook``，以及真实的
``_apublish_stream_event`` + agno 事件缓冲；只替换最外层接缝：内层事件流、事件适配器、
注册表、``arun``（新一轮 run 的驱动）、会话读写。``drive`` / ``drive_continue`` 扮演
消费方（后台生产者 / 续跑发布方），对每个 yield 的事件按外层 run_id 发布，与 agno 3.x
"执行循环不做传输、消费方逐个发布"的分工一致。这样"三写"（事件流 / 当前 run 持久化
事件列表 / 当前 run 行落库）与终态判定都在真实代码上被验证。
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any, AsyncIterator

import pytest
from agno.os.managers import EventsBuffer
from agno.run.agent import RunContentEvent
from agno.run.base import RunStatus
from agno.run.workflow import WorkflowRunOutput
from agno.workflow.workflow import Workflow

import workflow.orchestration_workflow as ow
from run_row_testkit import finalize_for_session
from schema.agent_info import AgentInfo, AgentProto
from workflow.orchestration_workflow import (
    STEP_PREPARE_SESSION_AGENTS,
    STEP_PREPARE_SESSION_DATA,
    OrchestrationWorkflow,
    SessionAgents,
)

OUTER_RUN_ID = "outer-run-1"
SESSION_ID = "s-1"
POST_WORKER = "grp-post"


class FakeStore:
    """按 agent_id 回源的表替身（``_agent_store.get``）。"""

    def __init__(self, agents: dict[str, AgentInfo]) -> None:
        self._agents = agents

    async def get(self, agent_id: str) -> AgentInfo | None:
        return self._agents.get(agent_id)


class FakeSession:
    """极简会话对象：够 ``upsert_run`` 与 ``session_data`` 读写。"""

    def __init__(self, runs: list[Any], session_state: dict[str, Any]) -> None:
        self.runs = runs
        self.session_data = {"session_state": session_state}
        self.saves = 0

    def upsert_run(self, run: Any) -> None:
        for index, existing in enumerate(self.runs):
            if getattr(existing, "run_id", None) == run.run_id:
                self.runs[index] = run
                return
        self.runs.append(run)


def worker(agent_id: str = POST_WORKER, **overrides: Any) -> AgentInfo:
    """构造可执行的数字员工（默认 ENABLED + AGNO + public）。"""
    payload: dict[str, Any] = {
        "agent_id": agent_id,
        "name": agent_id,
        "description": f"{agent_id} 描述",
        "version": "1.0",
        "proto": AgentProto.AGNO,
        "endpoint": f"http://example.invalid/agents/{agent_id}",
        "visible_scope": ["public"],
    }
    payload.update(overrides)
    return AgentInfo.model_validate(payload)


def content_events(events: list[Any]) -> list[str]:
    """取出事件流中的文本内容事件（用于断言用户可见提示 / 线索事件）。"""
    return [e.content for e in events if isinstance(e, RunContentEvent)]


def event_text(event: Any) -> str:
    """取事件的可读文本：内容事件用 ``content``，自定义通知事件用 ``message``。"""
    return getattr(event, "content", None) or getattr(event, "message", "") or ""


def post_run_route(*, from_post_run_hook: bool = True) -> dict[str, Any]:
    """post-run run 的持久化路由标记（``_is_post_run_run_output`` 的判据）。"""
    return {
        "is_direct_routing": True,
        "agent_id": POST_WORKER,
        "from_post_run_hook": from_post_run_hook,
    }


class Harness:
    """一次挂载点驱动的全部假件与记录。"""

    def __init__(
        self,
        monkeypatch: pytest.MonkeyPatch,
        *,
        config: dict[str, Any] | None = None,
        inner_events: list[Any] | None = None,
        inner_error: Exception | None = None,
        terminal_status: Any = RunStatus.completed,
        final_content: str = "会话终稿",
        post_run_events: list[Any] | None = None,
        post_run_error: Exception | None = None,
        workers: dict[str, AgentInfo] | None = None,
        extra_runs: list[Any] | None = None,
        db_session_state: dict[str, Any] | None = None,
        memory_session_state: dict[str, Any] | None = None,
        prepared_worker: Any = None,
    ) -> None:
        self.monkeypatch = monkeypatch
        self.arun_calls: list[dict[str, Any]] = []
        self.saves: list[FakeSession] = []
        # run 级落库记录（agno 3.x 的 ``asave_run``）：run 独立成表，与
        # ``saves``（session 行）分开记录，便于分别断言。
        self.run_saves: list[Any] = []
        # 启动嵌套 run 时的会话 runs 快照（``(run_id, status)``）：断言"预置 RUNNING 行
        # 先于嵌套 run 启动"，这是运行期间按 run_id 可查的前提。
        self.runs_at_post_run_start: list[tuple[Any, Any]] = []
        self.activity: list[str] = []
        self.buffer = EventsBuffer()
        monkeypatch.setattr("agno.os.managers.event_buffer", self.buffer)

        extra_data: dict[str, Any] = {"digital_workers": []}
        if config:
            extra_data.update(config)

        self.run_response = SimpleNamespace(
            run_id=OUTER_RUN_ID,
            status=RunStatus.running,
            content=None,
            events=[],
            step_results=[
                SimpleNamespace(step_name=STEP_PREPARE_SESSION_DATA, content=extra_data)
            ],
            user_id="proj_u@x.com",
            session_id=SESSION_ID,
        )
        if prepared_worker is not None:
            # 本轮 prepare_session_agents 的准备结果（注册表瞬时缺条时 hook 的唯一来源）
            self.run_response.step_results.append(
                SimpleNamespace(
                    step_name=STEP_PREPARE_SESSION_AGENTS,
                    content=SessionAgents(agents={}, post_run_worker=prepared_worker),
                )
            )
        self.session = FakeSession(
            runs=list(extra_runs or []),
            session_state=db_session_state
            if db_session_state is not None
            else {"real_user_id": "proj_u@x.com"},
        )
        self.session_state = (
            memory_session_state
            if memory_session_state is not None
            else {"real_user_id": "proj_u@x.com"}
        )

        workflow = object.__new__(OrchestrationWorkflow)
        workflow.store_events = True
        workflow.events_to_skip = ["TeamRunIntermediateContent"]
        workflow.db = object()
        workflow._loop_orchestration_agent = None
        workflow._post_run_configs_by_run_id = {}
        workflow._agent_store = FakeStore(workers or {POST_WORKER: worker()})
        self.workflow = workflow

        async def _aget_session(*, session_id: str, **kwargs: Any) -> FakeSession:
            return self.session

        async def _asave_session(*, session: FakeSession) -> None:
            session.saves += 1
            self.saves.append(session)

        async def _asave_run(run: Any, *, session_id: str, user_id: Any = None) -> None:
            # agno 3.x 起 run 独立落 runs 表：预置行必须出现在会话 runs 中，
            # 才能被"嵌套 run 启动瞬间行已存在"的断言观察到。
            self.session.upsert_run(run=run)
            self.run_saves.append(run)

        async def _cleanup(*, session_id: str, run_id: str) -> None:
            return None

        async def _arun(
            *, input: Any, session_id: str | None, user_id: str | None, run_id: str | None
        ) -> AsyncIterator[Any]:
            self.arun_calls.append(
                {
                    "input": input,
                    "session_id": session_id,
                    "user_id": user_id,
                    "run_id": run_id,
                }
            )
            self.runs_at_post_run_start = [
                (getattr(item, "run_id", None), getattr(item, "status", None))
                for item in self.session.runs
            ]
            if post_run_error is not None:
                raise post_run_error
            for event in post_run_events or []:
                # 模拟新一轮 run 的框架上下文回填：子事件的 workflow_run_id 指向该 run。
                # 前台流不做事件流发布，该 run 自己的流由 hook 的镜像写入。
                if hasattr(event, "workflow_run_id"):
                    event.workflow_run_id = run_id
                yield event

        workflow.aget_session = _aget_session
        workflow.asave_session = _asave_session
        workflow.asave_run = _asave_run
        async def _afinalize(workflow, **kwargs):
            """按实际宿主取会话及保存入口，避免多个测试宿主共享闭包状态。"""
            session = await workflow.aget_session(session_id=kwargs["session_id"])
            return await finalize_for_session(session, workflow.asave_run, **kwargs)

        monkeypatch.setattr(ow, "afinalize_workflow_run", _afinalize)
        workflow._cleanup_on_completion = _cleanup
        workflow.arun = _arun

        self.inner_events = list(inner_events or [])
        self.inner_error = inner_error
        self.terminal_status = terminal_status
        self.final_content = final_content

        async def _inner(workflow_obj: Any, *args: Any, **kwargs: Any) -> AsyncIterator[Any]:
            async for event in self.continue_source():
                yield event

        async def _passthrough(
            self_workflow: Any,
            stream: AsyncIterator[Any],
            session_id: str | None,
            run_id: str | None = None,
            workflow_run_response: Any = None,
            **kwargs: Any,
        ) -> AsyncIterator[Any]:
            async for event in stream:
                yield event

        monkeypatch.setattr(Workflow, "_aexecute_stream", _inner)
        monkeypatch.setattr(OrchestrationWorkflow, "_adapt_loop_workflow_events", _passthrough)
        monkeypatch.setattr(
            ow,
            "sync_task_activity",
            lambda session_id, tracker, **kwargs: self.activity.append(
                kwargs.get("override_status") or "?"
            ),
        )

    async def continue_source(self) -> AsyncIterator[Any]:
        """模拟内层续跑事件流：透传事件 → 回写终态与终稿（或抛异常）。"""
        for event in self.inner_events:
            # 模拟框架的事件处理：只追加当前 run 的持久化事件列表（传输由消费方负责）
            self.run_response.events.append(event)
            yield event
        if self.inner_error is not None:
            self.run_response.status = RunStatus.error
            self.run_response.content = str(self.inner_error)
            raise self.inner_error
        self.run_response.status = self.terminal_status
        self.run_response.content = self.final_content

    def drive(self) -> list[Any]:
        """驱动真实的 ``_aexecute_stream``（``/runs`` 挂载点）。"""
        run_context = SimpleNamespace(run_id=OUTER_RUN_ID, session_state=self.session_state)

        async def _run() -> list[Any]:
            return await self._consume(
                self.workflow._aexecute_stream(
                    session_id=SESSION_ID,
                    user_id="proj_u@x.com",
                    run_context=run_context,
                    workflow_run_response=self.run_response,
                )
            )

        return asyncio_run(_run())

    def drive_continue(self) -> list[Any]:
        """驱动真实的 ``_aiter_continue_events``（HITL 续跑挂载点）。

        ``continued_post_run`` 与真实 ``acontinue_run`` 同源（持久化路由标记重建），
        使续跑 post-run run 的用例覆盖"恢复运行期上下文"的接线。"""

        async def _run() -> list[Any]:
            return await self._consume(
                self.workflow._aiter_continue_events(
                    source_stream=self.continue_source(),
                    session_id=SESSION_ID,
                    run_id=OUTER_RUN_ID,
                    run_response=self.run_response,
                    main_agent_continue_tracker=None,
                    continued_post_run=OrchestrationWorkflow._build_continue_post_run_runtime(
                        self.run_response
                    ),
                )
            )

        return asyncio_run(_run())

    async def _consume(self, stream: AsyncIterator[Any]) -> list[Any]:
        """扮演消费方：逐个发布到外层 run 的事件流后收集（同 agno 后台生产者）。"""
        events: list[Any] = []
        async for event in stream:
            if not isinstance(event, WorkflowRunOutput):
                await self.workflow._apublish_stream_event(event, OUTER_RUN_ID)
            events.append(event)
        return events

    # 断线重连口径：外层 run_id 的回放视图（缓冲回放 + DB 回放）
    def outer_replay(self) -> list[str]:
        seen: dict[str, None] = {}
        for _, event in self.buffer.get_events(OUTER_RUN_ID):
            if isinstance(event, RunContentEvent):
                seen[event.content] = None
        for event in self.run_response.events or []:
            if isinstance(event, RunContentEvent):
                seen[event.content] = None
        return list(seen)


def asyncio_run(coro: Any) -> Any:
    """在独立事件循环中运行协程（测试内不引入 pytest-asyncio）。"""
    import asyncio

    return asyncio.run(coro)
