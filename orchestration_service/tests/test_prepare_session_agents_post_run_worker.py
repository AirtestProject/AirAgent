# coding=utf-8
"""``_prepare_session_agents`` 对会话后置员工的准备与兜底测试（核心用例）。

覆盖交付口径：
- 上游裸名引用在本步骤被消解成注册表条目，写进 ``SessionAgents.post_run_worker``，
  且**不进** LLM 可见的 ``agents`` 候选映射；
- 注册表解析不到时用会话态已准备快照兜底；陈旧/不可用的快照不被采用；
- post-run run 的路由员工在注册表缺条时用快照兜底且不进入"不在线重试等待"；
  无快照可兜底时保持既有的 ``DIGITAL_WORKER_UNAVAILABLE`` 失败语义；
- ``_build_loopagent_session_state`` 把准备结果写进会话态（本 run 内存 + 随 run 落库）。
"""

from __future__ import annotations

import os
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_K8S_HOST", "https://k8s.test")

from agno.run.agent import RunContentEvent  # noqa: E402
from agno.workflow.types import StepOutput  # noqa: E402

import workflow.orchestration_workflow as ow  # noqa: E402
from post_run import (  # noqa: E402
    POST_RUN_PREPARED_WORKER_KEY,
    PreparedPostRunWorker,
)
from schema.agent_info import AgentInfo  # noqa: E402
from schema.result import AggregationResult  # noqa: E402

_REFERENCE = "hackernews-chat"
_WORKER_AGENT_ID = "prj1-hackernews-chat"
_SCOPED_AGENT = AgentInfo(
    agent_id="dw-1",
    name="dw-1",
    version="1.0.0",
    endpoint="http://dw-1.test",
    visible_scope=["public"],
)
_POST_WORKER = AgentInfo(
    agent_id=_WORKER_AGENT_ID,
    name=_WORKER_AGENT_ID,
    version="1.0.0",
    endpoint="http://post.test",
    visible_scope=["public"],
)


class _FakeAgentStore:
    """按预设序列依次返回 ``list_all`` 结果的假 agent_store。"""

    def __init__(self, snapshots: list[list[AgentInfo]]) -> None:
        self._snapshots = snapshots
        self.calls = 0

    async def list_all(self) -> list[AgentInfo]:
        snapshot = self._snapshots[min(self.calls, len(self._snapshots) - 1)]
        self.calls += 1
        return snapshot


def _route(
    digital_workers: list[SimpleNamespace],
    *,
    from_post_run_hook: bool = False,
    agent_id: str | None = None,
) -> SimpleNamespace:
    return SimpleNamespace(
        digital_workers=digital_workers,
        expert_teams=[],
        from_post_run_hook=from_post_run_hook,
        agent_id=agent_id,
    )


def _dw(agent_id: str) -> SimpleNamespace:
    return SimpleNamespace(agent_id=agent_id, display_name=agent_id)


def _make_step_input(
    extra_data: dict, session_state: dict | None = None
) -> SimpleNamespace:
    session_data: dict = {"extra_data": extra_data}
    if session_state is not None:
        session_data["session_state"] = session_state
    return SimpleNamespace(
        workflow_session=SimpleNamespace(session_id="sess_1", session_data=session_data)
    )


def _make_workflow(store: _FakeAgentStore, route: SimpleNamespace) -> ow.OrchestrationWorkflow:
    """构造 ``_prepare_session_agents`` 依赖的最小 self（真实实例 + 少数依赖打桩）。"""
    task_context = SimpleNamespace(trace_id="trace_1", user_id="proj_u@x.com")
    workflow = object.__new__(ow.OrchestrationWorkflow)
    workflow._agent_store = store
    workflow._post_run_configs_by_run_id = {}
    workflow._get_task_context = lambda step_input: task_context
    workflow._get_digital_worker_route = lambda step_input: route
    workflow._get_visibility_user_id = lambda step_input, task_context: task_context.user_id
    return workflow


def _snapshot_state(worker: AgentInfo = _POST_WORKER) -> dict:
    """会话态里"上一轮已准备"的快照（按上游引用键控）。"""
    prepared = PreparedPostRunWorker(reference=_REFERENCE, worker=worker)
    return {POST_RUN_PREPARED_WORKER_KEY: prepared.model_dump(mode="json")}


async def _run_step(workflow, step_input) -> tuple[list[str], list[StepOutput]]:
    """驱动真实 ``_prepare_session_agents``，拆出（等待消息, 步骤输出）。"""
    items = [
        item
        async for item in ow.OrchestrationWorkflow._prepare_session_agents(
            workflow, step_input, SimpleNamespace(run_id="run_1")
        )
    ]
    contents = [item.content for item in items if isinstance(item, RunContentEvent)]
    outputs = [item for item in items if isinstance(item, StepOutput)]
    return contents, outputs


@pytest.fixture()
def patched_sleep(monkeypatch: pytest.MonkeyPatch) -> AsyncMock:
    """屏蔽外部副作用：任务状态上报与等待 sleep（返回可断言的 AsyncMock）。"""
    monkeypatch.setattr(ow, "sync_task_activity", lambda *args, **kwargs: None)
    sleep_mock = AsyncMock(return_value=None)
    monkeypatch.setattr(ow, "_cancellation_aware_sleep", sleep_mock)
    return sleep_mock


# ── 准备：引用消解 → 注册表条目（且不进入候选映射） ──


@pytest.mark.asyncio
async def test_reference_resolved_and_kept_out_of_candidate_map(patched_sleep):
    route = _route([_dw("dw-1")])
    workflow = _make_workflow(
        _FakeAgentStore(snapshots=[[_SCOPED_AGENT, _POST_WORKER]]), route
    )
    step_input = _make_step_input({"post_hook": {"digital_worker": _REFERENCE}})

    contents, outputs = await _run_step(workflow, step_input)

    assert contents == []
    assert len(outputs) == 1 and not outputs[0].stop
    session_agents = outputs[0].content
    assert session_agents.post_run_worker is not None
    assert session_agents.post_run_worker.reference == _REFERENCE
    assert session_agents.post_run_worker.worker.agent_id == _WORKER_AGENT_ID
    # 候选映射只含会话员工（后置员工只供 post-run 链路使用）
    assert list(session_agents.agents) == ["dw-1"]


# ── 准备：会话态快照兜底 ──


@pytest.mark.asyncio
async def test_prepare_falls_back_to_previous_session_snapshot(patched_sleep):
    """注册表瞬时缺条（长 run 期间同步全量替换）→ 用本会话早前的快照兜底。"""
    workflow = _make_workflow(
        _FakeAgentStore(snapshots=[[_SCOPED_AGENT]]), _route([_dw("dw-1")])
    )
    step_input = _make_step_input(
        {"post_hook": {"digital_worker": _REFERENCE}},
        session_state=_snapshot_state(),
    )

    contents, outputs = await _run_step(workflow, step_input)

    assert contents == []
    prepared = outputs[0].content.post_run_worker
    assert prepared is not None and prepared.worker.agent_id == _WORKER_AGENT_ID


@pytest.mark.asyncio
async def test_stale_unusable_snapshot_is_not_prepared(patched_sleep):
    """快照里的员工已禁用 → 不准备（陈旧记录不得绕过启用状态）。"""
    workflow = _make_workflow(
        _FakeAgentStore(snapshots=[[_SCOPED_AGENT]]), _route([_dw("dw-1")])
    )
    disabled = _POST_WORKER.model_copy(update={"status": "DISABLED"})
    step_input = _make_step_input(
        {"post_hook": {"digital_worker": _REFERENCE}},
        session_state=_snapshot_state(disabled),
    )

    _, outputs = await _run_step(workflow, step_input)

    assert outputs[0].content.post_run_worker is None


# ── post-run run 的路由员工：快照兜底（且不等待） ──


@pytest.mark.asyncio
async def test_post_run_route_worker_falls_back_to_snapshot_without_waiting(patched_sleep):
    route = _route(
        [_dw(_WORKER_AGENT_ID)],
        from_post_run_hook=True,
        agent_id=_WORKER_AGENT_ID,
    )
    workflow = _make_workflow(_FakeAgentStore(snapshots=[[]]), route)
    step_input = _make_step_input(
        {"post_hook": {"digital_worker": _REFERENCE}},
        session_state=_snapshot_state(),
    )

    contents, outputs = await _run_step(workflow, step_input)

    # 不等待：快照已能提供同一员工记录（等待只为等注册表同步周期把它带回来）
    assert contents == []
    patched_sleep.assert_not_awaited()
    assert not outputs[0].stop
    assert _WORKER_AGENT_ID in outputs[0].content.agents


@pytest.mark.asyncio
async def test_post_run_route_worker_without_snapshot_keeps_previous_failure(patched_sleep):
    """无快照可兜底 → 保持既有语义：等待重试后 DIGITAL_WORKER_UNAVAILABLE 硬失败。"""
    route = _route(
        [_dw(_WORKER_AGENT_ID)],
        from_post_run_hook=True,
        agent_id=_WORKER_AGENT_ID,
    )
    workflow = _make_workflow(_FakeAgentStore(snapshots=[[]]), route)
    step_input = _make_step_input({"post_hook": {"digital_worker": _REFERENCE}})

    contents, outputs = await _run_step(workflow, step_input)

    assert len(contents) == 3  # 3 次等待消息
    assert outputs[0].stop is True
    result = AggregationResult.model_validate(outputs[0].content)
    assert result.errors[0].startswith("DIGITAL_WORKER_UNAVAILABLE:")
    assert "等待重试 3 次后仍不在线" in result.errors[0]


# ── 会话态写入（post-run run 与 HITL 续跑读回的准备结果） ──


def test_build_loopagent_session_state_stores_and_clears_prepared_worker():
    task_context = SimpleNamespace(trace_id="trace_1", user_id="proj_u@x.com")
    workflow = object.__new__(ow.OrchestrationWorkflow)
    workflow._get_visibility_user_id = lambda step_input, task_context: task_context.user_id
    prepared = PreparedPostRunWorker(reference=_REFERENCE, worker=_POST_WORKER)

    stored = workflow._build_loopagent_session_state(
        step_input=_make_step_input({}),
        task_context=task_context,
        session_agents=ow.SessionAgents(agents={}, post_run_worker=prepared),
    )
    assert stored[POST_RUN_PREPARED_WORKER_KEY] == prepared.model_dump(mode="json")

    cleared = workflow._build_loopagent_session_state(
        step_input=_make_step_input({}),
        task_context=task_context,
        session_agents=ow.SessionAgents(agents={}),
    )
    assert POST_RUN_PREPARED_WORKER_KEY not in cleared
