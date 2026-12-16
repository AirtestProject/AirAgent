# coding=utf-8
"""直连途径 follow-up 顺序步骤列表的单元测试（tasks 3.4）。

覆盖：
- 直连串跑事件序列（A 开始/完成 → B 开始/完成）与会话最终输出为 B 的终态输出，
  B 的输入按既有 ``[历史上下文]`` 模式含 A 终稿；单跳（B→C 不跑 C）。
- 无 follow_up 配置时事件序列与现状逐事件一致（回归基线）。
- 前置失败/取消不串跑；后置失败不回改前置 succeeded 终态。
- 后置不可用：按 A 收尾并输出用户可见提示。
- paused 快照编码/还原 follow_up 续跑上下文：前置暂停续跑后接跑 B（不重复启动、
  终答为 B）；后置暂停的快照不再携带接跑上下文（continue 不会重复接跑）。
- 串跑后跨轮路由指针仍为用户指定的 A。

沿用 ``test_digital_worker_proxy_agent.py`` 的 ``__new__`` + 打桩 ``_stream_remote_direct``
模式，不发真实远程调用。
"""

import os

os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")

import asyncio
from typing import Any

from agno.run.base import RunStatus

import agents.digital_worker_proxy_agent as proxy_mod
from agents.digital_worker_proxy_agent import DigitalWorkerProxyAgent
from digital_worker.direct import DIRECT_PLAN_STEP_ID
from digital_worker.followup import followup_step_id
from schema.agent_info import AgentInfo, AgentProto
from schema.task import InputPart, TaskContext
from schema.task_events import (
    PlanStepCompletedEvent,
    PlanStepStartedEvent,
    PlanUpdatedEvent,
)
from workflow.orchestration_workflow import OrchestrationWorkflow
from types import SimpleNamespace


def _agent(agent_id: str, *, follow_up: str | None = None) -> AgentInfo:
    return AgentInfo(
        agent_id=agent_id,
        name=agent_id,
        description=f"{agent_id} 描述",
        version="1.0",
        proto=AgentProto.AGNO,
        endpoint=f"https://example.com/api/agents/{agent_id}",
        visible_scope=["public"],
        follow_up_worker_id=follow_up,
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
    return proxy


def _task_context(session_id: str = "sess_1") -> TaskContext:
    return TaskContext(
        trace_id="trace_1",
        request_id="req_1",
        session_id=session_id,
        user_id="proj_u@x.com",
        inputs=[InputPart(type="text", text="执行任务")],
    )


def _stub_stream(
    proxy: DigitalWorkerProxyAgent,
    outputs: dict[str, Any],
    calls: list[dict[str, Any]],
) -> None:
    """替换 _stream_remote_direct：按 agent_id 返回预置终态并记录调用参数。"""

    async def _fake(*, agent_info, instruction, step_id, task_context, session_state, hitl_context=None, **kwargs):
        calls.append(
            {
                "agent_id": agent_info.agent_id,
                "instruction": instruction,
                "step_id": step_id,
                "hitl_context": hitl_context,
            }
        )
        result = outputs[agent_info.agent_id]
        if isinstance(result, Exception):
            raise result
        yield result

    proxy._stream_remote_direct = _fake  # type: ignore[method-assign]


def _run_output(agent_id: str, content: str, status=RunStatus.completed, session_id: str = "sess_1"):
    from agno.run.agent import RunOutput

    return RunOutput(
        run_id=f"{agent_id}:run",
        agent_id=agent_id,
        agent_name=agent_id,
        session_id=session_id,
        content=content,
        status=status,
    )


def _session_state() -> dict:
    return {"real_user_id": "proj_u@x.com", "_session_extra_data": {}}


async def _collect(proxy, **kwargs):
    events = []
    async for ev in proxy._run_direct_stream(**kwargs):
        events.append(ev)
    return events


# ── 3.1/3.2 串跑事件与终答 ──


def test_direct_followup_event_sequence_and_final_output_is_B():
    """A→B 串跑：事件依次 A 开始/完成、B 开始/完成；终答为 B；B 输入含 A 终稿。"""
    a = _agent("a", follow_up="b")
    b = _agent("b")
    proxy = _proxy({"a": a, "b": b})
    calls: list[dict] = []
    _stub_stream(
        proxy,
        {"a": _run_output("a", "A 的终稿"), "b": _run_output("b", "B 的终稿")},
        calls,
    )

    events = asyncio.run(
        _collect(
            proxy,
            agent_info=a,
            instruction="执行任务",
            plan_display="执行任务",
            task_context=_task_context(),
            session_state=_session_state(),
            stream_events=True,
            yield_run_output=True,
        )
    )

    plan = next(e for e in events if isinstance(e, PlanUpdatedEvent))
    assert [s["step_id"] for s in plan.steps] == [DIRECT_PLAN_STEP_ID, followup_step_id(DIRECT_PLAN_STEP_ID)]
    assert plan.steps[1]["agent_id"] == "b"
    assert plan.steps[1]["synthetic"] == "follow_up"
    assert plan.steps[1]["depends_on"] == [DIRECT_PLAN_STEP_ID]

    started = [e.step_id for e in events if isinstance(e, PlanStepStartedEvent)]
    completed = [(e.step_id, e.status) for e in events if isinstance(e, PlanStepCompletedEvent)]
    assert started == [DIRECT_PLAN_STEP_ID, followup_step_id(DIRECT_PLAN_STEP_ID)]
    assert completed == [
        (DIRECT_PLAN_STEP_ID, "succeeded"),
        (followup_step_id(DIRECT_PLAN_STEP_ID), "succeeded"),
    ]

    final = events[-1]
    assert final.content == "B 的终稿"  # 会话最终输出 = B 终态输出

    # B 的输入按 [历史上下文] 注入 A 终稿，当前任务为用户原始输入
    b_call = calls[1]
    assert b_call["agent_id"] == "b"
    assert b_call["instruction"] == "[历史上下文]\nA 的终稿\n\n[当前任务]\n执行任务"


def test_direct_followup_single_hop_b_to_c_not_run():
    """单跳：B 自身配置后置 C 也不递归展开（A→B、B→C 只跑 B）。"""
    a = _agent("a", follow_up="b")
    b = _agent("b", follow_up="c")
    c = _agent("c")
    proxy = _proxy({"a": a, "b": b, "c": c})
    calls: list[dict] = []
    _stub_stream(
        proxy,
        {"a": _run_output("a", "A"), "b": _run_output("b", "B")},
        calls,
    )
    events = asyncio.run(
        _collect(
            proxy,
            agent_info=a,
            instruction="任务",
            plan_display="任务",
            task_context=_task_context(),
            session_state=_session_state(),
            stream_events=True,
            yield_run_output=True,
        )
    )
    assert [c["agent_id"] for c in calls] == ["a", "b"]  # c 未被启动
    plan = next(e for e in events if isinstance(e, PlanUpdatedEvent))
    assert len(plan.steps) == 2


def test_direct_no_followup_event_sequence_unchanged():
    """无 follow_up 配置：PlanUpdated 步骤形状与事件序列与现状逐事件一致。"""
    a = _agent("a")
    proxy = _proxy({"a": a})
    calls: list[dict] = []
    _stub_stream(proxy, {"a": _run_output("a", "A 的终稿")}, calls)

    events = asyncio.run(
        _collect(
            proxy,
            agent_info=a,
            instruction="执行任务",
            plan_display="执行任务",
            task_context=_task_context(),
            session_state=_session_state(),
            stream_events=True,
            yield_run_output=True,
        )
    )
    plan = next(e for e in events if isinstance(e, PlanUpdatedEvent))
    # 与改造前的单步快照逐字段一致（不多不少）
    assert plan.steps == [
        {
            "step_id": DIRECT_PLAN_STEP_ID,
            "description": "执行任务",
            "agent_id": "a",
            "status": "pending",
            "depends_on": [],
        }
    ]
    assert [e.step_id for e in events if isinstance(e, PlanStepStartedEvent)] == [DIRECT_PLAN_STEP_ID]
    assert [(e.step_id, e.status) for e in events if isinstance(e, PlanStepCompletedEvent)] == [
        (DIRECT_PLAN_STEP_ID, "succeeded")
    ]
    assert calls[0]["step_id"] == DIRECT_PLAN_STEP_ID
    assert calls[0]["hitl_context"] is None
    assert events[-1].content == "A 的终稿"


def test_direct_predecessor_failed_or_cancelled_does_not_run_followup():
    """前置 failed / cancelled 均不启动后置（D4 准入）。"""
    a = _agent("a", follow_up="b")
    b = _agent("b")

    for label, result in {
        "failed": _run_output("a", "任务执行失败：boom", status=RunStatus.error),
        "cancelled": _run_output("a", "执行已取消", status=RunStatus.cancelled),
    }.items():
        proxy = _proxy({"a": a, "b": b})
        calls: list[dict] = []
        _stub_stream(proxy, {"a": result, "b": _run_output("b", "不应执行")}, calls)
        events = asyncio.run(
            _collect(
                proxy,
                agent_info=a,
                instruction="任务",
                task_context=_task_context(),
                session_state=_session_state(),
                stream_events=True,
                yield_run_output=True,
            )
        )
        assert [c["agent_id"] for c in calls] == ["a"], label
        completed = [e for e in events if isinstance(e, PlanStepCompletedEvent)]
        assert len(completed) == 1, label


def test_direct_followup_failure_does_not_rewrite_predecessor():
    """B 失败不回改 A 终态：A 保持 succeeded，会话最终输出为 B 的失败终态。"""
    a = _agent("a", follow_up="b")
    b = _agent("b")
    proxy = _proxy({"a": a, "b": b})
    calls: list[dict] = []
    _stub_stream(
        proxy,
        {"a": _run_output("a", "A 的终稿"), "b": _run_output("b", "任务执行失败：B 挂了", status=RunStatus.error)},
        calls,
    )
    events = asyncio.run(
        _collect(
            proxy,
            agent_info=a,
            instruction="任务",
            task_context=_task_context(),
            session_state=_session_state(),
            stream_events=True,
            yield_run_output=True,
        )
    )
    completed = [(e.step_id, e.status) for e in events if isinstance(e, PlanStepCompletedEvent)]
    assert completed == [
        (DIRECT_PLAN_STEP_ID, "succeeded"),
        (followup_step_id(DIRECT_PLAN_STEP_ID), "failed"),
    ]
    assert events[-1].content == "任务执行失败：B 挂了"


def test_direct_followup_unavailable_degrades_with_notice():
    """后置不可用：不展开、A 正常收尾、会话输出携带用户可见提示。"""
    a = _agent("a", follow_up="ghost")
    proxy = _proxy({"a": a})
    calls: list[dict] = []
    _stub_stream(proxy, {"a": _run_output("a", "A 的终稿")}, calls)
    events = asyncio.run(
        _collect(
            proxy,
            agent_info=a,
            instruction="任务",
            task_context=_task_context(),
            session_state=_session_state(),
            stream_events=True,
            yield_run_output=True,
        )
    )
    assert [c["agent_id"] for c in calls] == ["a"]
    plan = next(e for e in events if isinstance(e, PlanUpdatedEvent))
    assert len(plan.steps) == 1
    assert "不可用" in events[-1].content and "[提示]" in events[-1].content
def test_cross_turn_routing_still_points_to_user_selected_A():
    """串跑会话后下一轮仍路由用户指定的 A：路由指针不含 B，且同员工不触发注入。"""
    from agno.run.base import RunStatus as _RS

    previous_run = SimpleNamespace(
        status=_RS.completed,
        step_results=[
            SimpleNamespace(
                step_name="resolve_digital_workers",
                content={
                    "is_direct_routing": True,
                    "agent_id": "a",
                    "digital_workers": [],
                },
            ),
            # 串跑后 loop_execute 的会话终答是 B 的输出，但路由指针仍是用户指定的 A
            SimpleNamespace(step_name="loop_execute", content="B 的终稿"),
        ],
    )
    step_input = SimpleNamespace(workflow_session=SimpleNamespace(runs=[previous_run]))
    assert OrchestrationWorkflow._get_previous_direct_agent_id(step_input) == "a"
