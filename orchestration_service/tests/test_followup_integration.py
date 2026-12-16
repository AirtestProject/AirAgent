# coding=utf-8
"""数字员工后置串跑（follow-up）端到端集成用例（tasks 4.1-4.3）。

在 resolver 接缝（``resolve_remote_target`` / ``build_remote_runnable``）以假
runnable 替换真实 HTTP，其余链路全部走**真实代码**：
``DigitalWorkerProxyAgent._arun_stream`` / ``TaskToolkit.task_execute_tool`` →
``DigitalWorker.arun`` → ``stream_remote_run`` →
``iter_runnable_events``（含 cancel_registry 登记、事件 run_id 改写、终态映射、
``_adapt_plan_events`` 事件转换）。

覆盖：
- 直连模式串跑：A 完成 → B 自动执行 → 会话最终输出为 B；
- webhook/派单直连（trigger="webhook"）串跑同样生效；
- 取消级联：A→B 执行中取消，B 的 remote run_id 已登记且级联取消生效；
- auth_token：need_auth 后置员工首跑携带现签 JWT（续跑与首跑共用 runtime 内
  同一签发点，follow-up 零新增传递代码）；
- 编排模式串跑：A 完成 → B 自动执行 → 计划上下文包含 A/B 全量结果（主 Agent
  终答依据）。

测试环境要求 SANDBOX_SERVER / SANDBOX_SELF_SERVER（import 期 pydantic 校验）。
"""

import os

os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")
os.environ.setdefault("DIGITAL_WORKER_ENABLE_BACKGROUND", "false")

import asyncio
from types import SimpleNamespace
from typing import Any, AsyncIterator, Callable

import pytest
from agno.run.agent import RunCompletedEvent, RunContentEvent, RunStartedEvent
from agno.run.base import RunStatus
from agno.run.cancel import acancel_run, acleanup_run, ais_cancelled, aregister_run

import digital_worker.streaming as dw_streaming
import agents.digital_worker_proxy_agent as proxy_mod
import digital_worker.worker as worker_mod
from agents.digital_worker_proxy_agent import DigitalWorkerProxyAgent
from digital_worker import LOOP_DIRECT_AGENT_INFO_KEY, set_direct_route_state
from digital_worker.direct import DIRECT_PLAN_STEP_ID
from digital_worker.followup import followup_step_id
from schema.agent_info import AgentInfo, AgentProto
from schema.task import InputPart, TaskContext
from schema.task_events import PlanStepCompletedEvent, PlanStepStartedEvent, PlanUpdatedEvent
from tools.task_tools import TaskToolkit

# ── 假 runnable：在 resolver 接缝替换真实远程 HTTP，事件流为真实 agno 事件对象 ──

ArunScript = Callable[[dict, str], AsyncIterator[Any]]


class FakeRunnable:
    def __init__(self, agent_id: str, recorder: list[dict], script: ArunScript) -> None:
        self._agent_id = agent_id
        self._recorder = recorder
        self._script = script

    async def arun(self, instruction: str, **kwargs: Any) -> AsyncIterator[Any]:
        record: dict[str, Any] = {
            "agent_id": self._agent_id,
            "instruction": instruction,
            "auth_token": kwargs.get("auth_token"),
            "session_id": kwargs.get("session_id"),
        }
        self._recorder.append(record)
        async for event in self._script(record, instruction):
            yield event


def _default_script(chunks: list[str], final: str) -> ArunScript:
    async def script(record: dict, instruction: str) -> AsyncIterator[Any]:
        run_id = f"remote-{record['agent_id']}"
        yield RunStartedEvent(run_id=run_id, agent_id=record["agent_id"])
        for chunk in chunks:
            yield RunContentEvent(run_id=run_id, agent_id=record["agent_id"], content=chunk)
        yield RunCompletedEvent(run_id=run_id, agent_id=record["agent_id"], content=final)

    return script


class _PatchedWorker:
    """把 worker 的 resolve/build 接缝替换为脚本化假 runnable。"""

    def __init__(self, scripts: dict[str, ArunScript], recorder: list[dict]) -> None:
        self._scripts = scripts
        self._recorder = recorder
        self._orig_resolve = worker_mod.resolve_remote_target
        self._orig_build = worker_mod.build_remote_runnable

    def __enter__(self) -> "_PatchedWorker":
        async def _resolve(agent_info):
            return agent_info

        def _build(candidate, timeout=None, **kwargs):
            return FakeRunnable(candidate.agent_id, self._recorder, self._scripts[candidate.agent_id])

        worker_mod.resolve_remote_target = _resolve
        worker_mod.build_remote_runnable = _build
        return self

    def __exit__(self, *exc):
        worker_mod.resolve_remote_target = self._orig_resolve
        worker_mod.build_remote_runnable = self._orig_build
        return False


def _agent(agent_id: str, *, follow_up: str | None = None, need_auth: bool = False) -> AgentInfo:
    return AgentInfo(
        agent_id=agent_id,
        name=agent_id,
        description=f"{agent_id} 描述",
        version="1.0",
        proto=AgentProto.AGNO,
        endpoint=f"http://example.invalid/agents/{agent_id}",
        visible_scope=["public"],
        follow_up_worker_id=follow_up,
        need_auth=need_auth,
    )


class _FakeStore:
    def __init__(self, agents: dict[str, AgentInfo]) -> None:
        self._agents = agents

    async def get(self, agent_id: str) -> AgentInfo | None:
        return self._agents.get(agent_id)


def _proxy(store: dict[str, AgentInfo]) -> DigitalWorkerProxyAgent:
    proxy = DigitalWorkerProxyAgent.__new__(DigitalWorkerProxyAgent)
    proxy.id = "digital_worker_proxy_agent"
    proxy.name = "Digital Worker"
    proxy._agent_store = _FakeStore(store)
    proxy._graceful_shutdown_manager = None
    proxy._activity_trackers_by_session = {}
    proxy._loop_agent = SimpleNamespace(id="loop", name="loop")
    proxy._workflow_id = None
    return proxy


def _task_context(user_id: str = "proj_u@x.com") -> TaskContext:
    return TaskContext(
        trace_id="trace_1",
        request_id="req_1",
        session_id="sess_1",
        user_id=user_id,
        source="chat",
        inputs=[InputPart(type="text", text="执行任务")],
    )


def _direct_session_state(workflow_run_id: str, agent_info: AgentInfo, instruction: str) -> dict:
    session_state: dict[str, Any] = {
        "real_user_id": "proj_u@x.com",
        "_workflow_run_id": workflow_run_id,
        "_session_extra_data": {"run_mode": "direct"},
    }
    set_direct_route_state(session_state, agent_info=agent_info, instruction=instruction)
    session_state["_loop_direct_plan_display"] = instruction
    return session_state


async def _collect(stream) -> list[Any]:
    return [item async for item in stream]


@pytest.fixture(autouse=True)
def _no_activity_sync(monkeypatch):
    """打桩任务活动上报（真实实现会访问后端），聚焦 follow-up 链路本身。"""
    monkeypatch.setattr(proxy_mod, "sync_task_activity", lambda *a, **k: None)
    # 跨进程取消检查依赖 Redis hitl registry；单测环境用恒 False 替身。

    class _NoCrossCancel:
        async def is_workflow_cancelled(self, run_id):
            return False

    monkeypatch.setattr(
        "digital_worker.worker.get_hitl_registry", lambda: _NoCrossCancel(),
    )


# ── 4.1 直连 / webhook 派单 ──


def test_integration_direct_chain_final_output_is_followup():
    """直连全流程：路由态 → A 完成 → B 自动执行 → 会话最终输出为 B 的终态输出。"""
    a = _agent("a", follow_up="b")
    b = _agent("b")
    proxy = _proxy({"a": a, "b": b})
    recorder: list[dict] = []
    scripts = {
        "a": _default_script(["A 内容"], "A 的完整终稿"),
        "b": _default_script(["B 内容"], "B 的完整终稿"),
    }
    session_state = _direct_session_state("wf-int-direct", a, "执行任务")

    with _PatchedWorker(scripts, recorder):
        items = asyncio.run(_collect(proxy._arun_stream(
            input=_task_context(),
            session_id="sess_1",
            session_state=session_state,
            stream_events=True,
            user_id="proj_u@x.com",
            yield_run_output=True,
        )))

    # 两步先后执行，B 输入按 [历史上下文] 注入 A 终稿
    assert [r["agent_id"] for r in recorder] == ["a", "b"]
    assert recorder[1]["instruction"] == "[历史上下文]\nA 的完整终稿\n\n[当前任务]\n执行任务"
    # 会话最终输出 = B 的终态输出
    final = items[-1]
    assert getattr(final, "content", None) == "B 的完整终稿"
    # 事件经 _adapt_plan_events 转换：两步各有 PlanExecutorNodeStarted/Completed
    node_events = [
        (e.custom_event, e.plan_id, getattr(e, "node_status", None))
        for e in items
        if getattr(e, "custom_event", "") in {"PlanExecutorNodeStarted", "PlanExecutorNodeCompleted"}
    ]
    assert node_events == [
        ("PlanExecutorNodeStarted", DIRECT_PLAN_STEP_ID, None),
        ("PlanExecutorNodeCompleted", DIRECT_PLAN_STEP_ID, "succeeded"),
        ("PlanExecutorNodeStarted", followup_step_id(DIRECT_PLAN_STEP_ID), None),
        ("PlanExecutorNodeCompleted", followup_step_id(DIRECT_PLAN_STEP_ID), "succeeded"),
    ]
    # 路由态一次性消费（防重入重复启动）
    assert LOOP_DIRECT_AGENT_INFO_KEY not in session_state


def test_integration_webhook_dispatch_direct_chain():
    """webhook/派单直连（trigger="webhook"）串跑同样生效（D3：与普通直连同路径）。"""
    a = _agent("a", follow_up="b")
    b = _agent("b")
    proxy = _proxy({"a": a, "b": b})
    recorder: list[dict] = []
    scripts = {
        "a": _default_script([], "A 终稿"),
        "b": _default_script([], "B 终稿"),
    }
    session_state = _direct_session_state("wf-int-webhook", a, "派单任务")
    # 派单会话特征：trigger=webhook 随 _session_extra_data 透传，不影响直连+follow-up
    session_state["_session_extra_data"]["trigger"] = "webhook"
    session_state["trigger"] = "webhook"

    with _PatchedWorker(scripts, recorder):
        items = asyncio.run(_collect(proxy._arun_stream(
            input=_task_context(),
            session_id="sess_1",
            session_state=session_state,
            stream_events=True,
            user_id="proj_u@x.com",
            yield_run_output=True,
        )))
    assert [r["agent_id"] for r in recorder] == ["a", "b"]
    assert items[-1].content == "B 终稿"


# ── 4.2 取消级联 ──


def test_integration_cancel_cascades_to_followup_remote_run():
    """A→B 执行中取消：B 的 remote run_id 已登记到取消注册表并被级联取消。"""
    a = _agent("a", follow_up="b")
    b = _agent("b")
    proxy = _proxy({"a": a, "b": b})
    recorder: list[dict] = []
    captured: dict[str, Any] = {}
    wf_run = "wf-int-cancel"
    from utils.cancel_registry import get_cancel_registry, reset_cancel_registry_for_testing

    reset_cancel_registry_for_testing()

    async def b_script(record: dict, instruction: str):
        run_id = "remote-b"
        yield RunStartedEvent(run_id=run_id, agent_id="b")
        # 真实链路：iter_runnable_events 收到首个事件即登记 parent→remote run 映射
        captured["children"] = await get_cancel_registry().get_children(wf_run)
        # 模拟顶层 /cancel（orchestration_workflow 的取消路径）：标记父 run 并把
        # 已登记子 run 级联取消——此刻 B 的 run 仍在飞行、尚未被循环摘除
        await acancel_run(wf_run)
        captured["cascaded"] = await get_cancel_registry().cascade_cancel(wf_run)
        yield RunContentEvent(run_id=run_id, agent_id="b", content="半途")

    try:
        with _PatchedWorker({"a": _default_script([], "A 终稿"), "b": b_script}, recorder):
            items = asyncio.run(_collect(proxy._arun_stream(
                input=_task_context(),
                session_id="sess_1",
                session_state=_direct_session_state(wf_run, a, "任务"),
                stream_events=True,
                user_id="proj_u@x.com",
                yield_run_output=True,
            )))
        # B 的 remote run 已登记在同一父 run 下（级联取消的前提）
        assert "remote-b" in captured.get("children", set())
        node_completed = [
            (e.plan_id, e.node_status)
            for e in items
            if getattr(e, "custom_event", "") == "PlanExecutorNodeCompleted"
        ]
        # A 保持 succeeded；B 被取消（不是 completed，也不会误标 succeeded）
        assert node_completed == [
            (DIRECT_PLAN_STEP_ID, "succeeded"),
            (followup_step_id(DIRECT_PLAN_STEP_ID), "cancelled"),
        ]
        # 级联取消语义：/cancel 的 cascade_cancel 把已登记子级（含 B 的 remote run）
        # 一并标记取消；B 的 run 边界命中父取消，产出 cancelled 终态。
        assert "remote-b" in captured.get("cascaded", set())
        assert asyncio.run(ais_cancelled("remote-b"))
    finally:
        asyncio.run(acleanup_run(wf_run))
        asyncio.run(acleanup_run("remote-b"))
        reset_cancel_registry_for_testing()


def test_integration_top_level_cancel_before_start_blocks_followup():
    """A 完成前顶层已取消：B 不得被启动（register_child cancel-before-start 兜底）。"""
    a = _agent("a", follow_up="b")
    b = _agent("b")
    proxy = _proxy({"a": a, "b": b})
    recorder: list[dict] = []
    wf_run = "wf-int-cancel2"

    async def a_script(record: dict, instruction: str):
        yield RunStartedEvent(run_id="remote-a2", agent_id="a")
        # A 收尾前用户取消整个会话
        await acancel_run(wf_run)
        yield RunCompletedEvent(run_id="remote-a2", agent_id="a", content="A 终稿")

    try:
        with _PatchedWorker({"a": a_script, "b": _default_script([], "不应启动")}, recorder):
            items = asyncio.run(_collect(proxy._arun_stream(
                input=_task_context(),
                session_id="sess_1",
                session_state=_direct_session_state(wf_run, a, "任务"),
                stream_events=True,
                user_id="proj_u@x.com",
                yield_run_output=True,
            )))
    finally:
        asyncio.run(acleanup_run(wf_run))
        asyncio.run(acleanup_run("remote-a2"))

    # B 从未被启动：A 的 run 边界取消检查抛 RunCancelledException → cancelled 终态
    assert [r["agent_id"] for r in recorder] == ["a"]
    assert items[-1].status == RunStatus.cancelled


# ── 4.3 auth_token ──


def test_integration_need_auth_followup_carries_issued_jwt(monkeypatch):
    """need_auth 后置员工：远程调用携带运行时现签 JWT（与直连启动 B 一致）。"""

    class _FakeIssuer:
        async def acquire_signing_key(self, agent_info):
            return SimpleNamespace(agent_id=agent_info.agent_id)

    monkeypatch.setattr(dw_streaming, "get_jwt_issuer", lambda: _FakeIssuer())
    monkeypatch.setattr(
        dw_streaming,
        "_resolve_auth_token",
        lambda agent_info, signing_key, user_id=None: (
            f"jwt::{agent_info.agent_id}" if agent_info.need_auth else None
        ),
    )

    a = _agent("a", follow_up="b", need_auth=True)
    b = _agent("b", need_auth=True)
    proxy = _proxy({"a": a, "b": b})
    recorder: list[dict] = []
    scripts = {
        "a": _default_script([], "A 终稿"),
        "b": _default_script([], "B 终稿"),
    }
    with _PatchedWorker(scripts, recorder):
        asyncio.run(_collect(proxy._arun_stream(
            input=_task_context(),
            session_id="sess_1",
            session_state=_direct_session_state("wf-int-auth", a, "任务"),
            stream_events=True,
            user_id="proj_u@x.com",
            yield_run_output=True,
        )))
    # 首跑 A 与串跑 B 均经 runtime 同一签发点现签并下发（follow-up 零新增传递代码）
    assert [(r["agent_id"], r["auth_token"]) for r in recorder] == [
        ("a", "jwt::a"),
        ("b", "jwt::b"),
    ]


# ── 4.1 编排模式全链路 ──


def _session_agents() -> dict:
    return {
        "a": _agent("a", follow_up="b").to_internal_state(),
        "b": _agent("b").to_internal_state(),
    }


def test_integration_orchestration_chain_results_enter_main_context():
    """编排：计划写入展开 → A 执行 → 主 Agent 执行 B（输入系统物化）→ 两步结果入终答上下文。"""

    class _RunContextNS(SimpleNamespace):
        pass

    session_state: dict[str, Any] = {
        "request_trace_id": "trace_1",
        "trace_id": "trace_1",
        "_project": "proj",
        "_user_email": "u@x.com",
        "_session_agents": _session_agents(),
        "real_user_id": "proj_u@x.com",
        "_workflow_run_id": "wf-int-orch",
        "_session_extra_data": {},
    }
    run_context = _RunContextNS(
        run_id="agent_run_1", session_id="sess_1", user_id="u1", session_state=session_state
    )
    toolkit = TaskToolkit(agent_store=_FakeStore({"a": _agent("a", follow_up="b"), "b": _agent("b")}))
    recorder: list[dict] = []
    scripts = {
        "a": _default_script(["A 增量"], "A 的完整终稿"),
        "b": _default_script(["B 增量"], "B 的归档结果"),
    }

    async def _drive(tool, **kwargs):
        return [item async for item in tool(**kwargs)]

    with _PatchedWorker(scripts, recorder):
        update_items = asyncio.run(_drive(
            toolkit.task_update_plan_tool,
            steps=[{
                "step_id": "step_a",
                "description": "任务A",
                "candidate_agent_ids": ["a"],
                "status": "pending",
                "depends_on": [],
            }],
            goal="串跑验证",
            run_context=run_context,
        ))
        plan = session_state["task_toolkit_state"]["plan_steps"]
        assert [s["step_id"] for s in plan] == ["step_a", followup_step_id("step_a")]
        assert any(isinstance(e, PlanUpdatedEvent) for e in update_items)

        asyncio.run(_drive(
            toolkit.task_execute_tool,
            step_id="step_a",
            instruction="完成任务A",
            run_context=run_context,
        ))
        execute_b_items = asyncio.run(_drive(
            toolkit.task_execute_tool,
            step_id=followup_step_id("step_a"),
            instruction="完成任务B",  # 会被系统物化输入覆盖
            run_context=run_context,
        ))

    assert [r["agent_id"] for r in recorder] == ["a", "b"]
    # B 的远程输入含 A 完整终稿、不经 LLM
    assert recorder[1]["instruction"] == "[历史上下文]\nA 的完整终稿\n\n[当前任务]\n" + next(
        s["description"] for s in plan if s["step_id"] == followup_step_id("step_a")
    )
    # 主 Agent 终答依据：B 执行确认文本携带全量计划状态（A/B 均 succeeded）
    final_text = [i for i in execute_b_items if isinstance(i, str)][-1]
    assert "步骤执行完成" in final_text
    assert "step_a: 任务A [succeeded]" in final_text
    assert "系统追加 follow-up" in final_text
    statuses = {s["step_id"]: s["status"] for s in plan}
    assert statuses[followup_step_id("step_a")] == "succeeded"
    # B 的执行事件（started/completed）随工具流广播，与普通步骤一致
    started = [e for e in execute_b_items if isinstance(e, PlanStepStartedEvent)]
    completed = [e for e in execute_b_items if isinstance(e, PlanStepCompletedEvent)]
    assert [(e.step_id, e.status) for e in completed] == [
        (followup_step_id("step_a"), "succeeded")
    ]
    assert started[0].step_id == followup_step_id("step_a")
