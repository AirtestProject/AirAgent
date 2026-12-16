# coding=utf-8
"""OrchestrationWorkflow.afork_session 核心逻辑单元测试。

用 mock 隔离 DB / Redis / 主 Agent，聚焦验证 session 级 fork 的纯逻辑：
deepcopy、workflow run + step_executor_runs 内嵌 agent run 坐标重写、
lineage 写入、session_state 暂存清理、终态校验、checkpoint 坐标映射。
"""

from __future__ import annotations

from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock

import pytest
from agno.run.agent import RunOutput
from agno.run.base import RunStatus
from agno.run.workflow import WorkflowRunOutput
from agno.session.workflow import WorkflowSession

from db.agent_run_checkpoint import (
    AgentRunCheckpoint,
    AgentRunCheckpointRepository,
)
from utils.workflow_checkpoint import CheckpointSemanticStateV1


@pytest.fixture(autouse=True)
def _restore_mocked_globals(monkeypatch):
    """旧夹具直接赋全局函数，测试结束必须恢复，避免污染 checkpoint API 用例。"""
    import db.agent_run_checkpoint as checkpoints
    import workflow.orchestration_workflow as workflow

    monkeypatch.setattr(checkpoints, "get_repository", checkpoints.get_repository)
    monkeypatch.setattr(workflow, "get_hitl_registry", workflow.get_hitl_registry)


def _semantic() -> CheckpointSemanticStateV1:
    return CheckpointSemanticStateV1.model_validate(
        {
            "task_toolkit_state": {
                "trace_id": "wf-run-src",
                "plan_id": "plan-1",
                "plan_steps": [],
                "step_results": {},
            }
        }
    )


def _build_source_session() -> WorkflowSession:
    """构造一个含 1 个 workflow run + 内嵌 agent run + 暂存态的源 session。"""
    agent_run = RunOutput(
        run_id="agent-run-src",
        session_id="session-src:loop",
        parent_run_id="wf-run-src",
        status=RunStatus.completed,
        messages=[],
    )
    wf_run = WorkflowRunOutput(
        run_id="wf-run-src",
        session_id="session-src",
        workflow_id="workflow-1",
        status=RunStatus.completed,
        step_executor_runs=[agent_run],
        metadata={"existing": "keep"},
    )
    return WorkflowSession(
        session_id="session-src",
        workflow_id="workflow-1",
        user_id="user-1",
        runs=[wf_run],
        session_data={
            "session_state": {
                "workflow_id": "workflow-1",
                "plan": {"nodes": []},
                "task_toolkit_state": {"keep": True},
                "_token_usage": {
                    "wf-run-src": {"records": [{"r": 1}], "errors": {"e": True}}
                },
                # 旧版扁平暂存：fork 清理同样要丢掉（迁移期残留）。
                "_token_requests": [{"r": 1}],
                "_token_request_errors": {"e": True},
                "_active_task_context": {"x": 1},
                "_workflow_run_id": "wf-run-src",
                "_eval_plan_snapshots": [{"s": 1}],
                "_eval_loop_iterations": [{"i": 1}],
                "_eval_loop_meta": {"k": "v"},
            },
            "session_name": "源会话",
        },
        metadata={"orig": 1},
    )


def _make_workflow_with_mocks(
    *,
    source_session: WorkflowSession,
    source_agent_session,
    repository: AgentRunCheckpointRepository,
):
    """构造 OrchestrationWorkflow 实例并 mock 掉 DB / agent / repository 依赖。"""
    from workflow.orchestration_workflow import OrchestrationWorkflow

    workflow = OrchestrationWorkflow()
    workflow.initialize_workflow()

    # mock workflow 层 session 存取
    workflow.aget_session = AsyncMock(return_value=source_session)
    workflow.asave_session = AsyncMock()

    # mock 主 loop agent 的 session 存取
    main_agent = MagicMock()
    main_agent.aget_session = AsyncMock(return_value=source_agent_session)
    main_agent.asave_session = AsyncMock()
    workflow._loop_orchestration_agent = main_agent

    # mock hitl_registry：终态，无 pending
    hitl_registry = MagicMock()
    hitl_registry.has_pending_hitl_for_workflow_run = AsyncMock(return_value=False)
    import workflow.orchestration_workflow as ow_mod
    ow_mod.get_hitl_registry = lambda: hitl_registry

    # mock checkpoint repository
    import db.agent_run_checkpoint as cp_mod
    cp_mod.get_repository = lambda *, required=False: repository

    return workflow


@pytest.mark.asyncio
async def test_afork_session_rewrites_workflow_run_and_nested_agent_run_coordinates():
    """fork 后 workflow run 与内嵌 agent run 的 run_id/session_id/parent_run_id 全重写。"""
    source = _build_source_session()
    source_agent = WorkflowSession(
        session_id="session-src:loop",
        workflow_id="workflow-1",
        user_id="user-1",
        runs=[
            RunOutput(
                run_id="agent-run-src",
                session_id="session-src:loop",
                parent_run_id="wf-run-src",
                status=RunStatus.completed,
                messages=[],
            )
        ],
        session_data={},
    )
    engine = MagicMock()
    repo = AgentRunCheckpointRepository.__new__(AgentRunCheckpointRepository)
    repo.engine = engine
    repo.ready = True
    repo.list_full_for_workflow_session = AsyncMock(return_value=[])
    repo.bulk_insert_for_fork = AsyncMock(return_value=0)

    workflow = _make_workflow_with_mocks(
        source_session=source, source_agent_session=source_agent, repository=repo
    )

    result = await workflow.afork_session("session-src", user_id="user-1")

    assert result.forked_from_session_id == "session-src"
    assert result.session_id != "session-src"
    assert result.workflow_id == "workflow-1"
    assert result.runs_copied == 1

    saved = workflow.asave_session.await_args.args[0]
    assert saved.session_id == result.session_id
    # workflow run 坐标重写
    wf_run = saved.runs[0]
    assert wf_run.run_id != "wf-run-src"
    assert wf_run.session_id == result.session_id
    # lineage 写 metadata
    assert wf_run.metadata["forked_from_session_id"] == "session-src"
    assert wf_run.metadata["forked_from_run_id"] == "wf-run-src"
    assert wf_run.metadata["existing"] == "keep"  # 原有 metadata 保留
    # 内嵌 agent run 坐标重写
    agent_run = wf_run.step_executor_runs[0]
    assert agent_run.run_id != "agent-run-src"
    assert agent_run.session_id == f"{result.session_id}:loop"
    assert agent_run.parent_run_id == wf_run.run_id
    # 原生 forked_from_* 写入（嵌套保留根语义）
    assert agent_run.forked_from_session_id == "session-src"
    assert agent_run.forked_from_run_id == "agent-run-src"


@pytest.mark.asyncio
async def test_afork_session_cleans_per_run_session_state_and_keeps_business_state():
    """fork 后清理 billing 暂存（``_token_usage`` / 旧版键），保留 plan/task_toolkit_state。"""
    source = _build_source_session()
    source_agent = WorkflowSession(
        session_id="session-src:loop", workflow_id="workflow-1", runs=[], session_data={}
    )
    repo = AgentRunCheckpointRepository.__new__(AgentRunCheckpointRepository)
    repo.ready = True
    repo.list_full_for_workflow_session = AsyncMock(return_value=[])
    repo.bulk_insert_for_fork = AsyncMock(return_value=0)

    workflow = _make_workflow_with_mocks(
        source_session=source, source_agent_session=source_agent, repository=repo
    )
    result = await workflow.afork_session("session-src", user_id="user-1")
    saved = workflow.asave_session.await_args.args[0]
    ss = saved.session_data["session_state"]

    # 暂存被清理
    for key in (
        "_token_usage",
        "_token_requests",
        "_token_request_errors",
        "_active_task_context",
        "_workflow_run_id",
    ):
        assert key not in ss, key
    # eval 暂存被重置
    assert ss["_eval_plan_snapshots"] == []
    assert ss["_eval_loop_iterations"] == []
    assert ss["_eval_loop_meta"] == {}
    # 业务态保留
    assert ss["plan"] == {"nodes": []}
    assert ss["task_toolkit_state"] == {"keep": True}
    assert ss["workflow_id"] == "workflow-1"
    # session 级 lineage
    assert saved.session_data["forked_from_session_id"] == "session-src"
    assert saved.metadata["forked_from_session_id"] == "session-src"
    assert "forked_at" in saved.metadata
    _ = result


@pytest.mark.asyncio
async def test_afork_session_copies_checkpoints_with_remapped_coordinates():
    """checkpoint 行按 workflow_run_id_map / agent_run_id_map 重写后插入。"""
    source = _build_source_session()
    source_agent = WorkflowSession(
        session_id="session-src:loop", workflow_id="workflow-1", runs=[], session_data={}
    )
    repo = MagicMock()
    repo.list_full_for_workflow_session = AsyncMock(
        return_value=[
            AgentRunCheckpoint(
                session_id="session-src:loop",
                run_id="agent-run-src",
                message_index=3,
                workflow_id="workflow-1",
                workflow_session_id="session-src",
                workflow_run_id="wf-run-src",
                semantic_state=_semantic(),
                created_at=datetime.now(timezone.utc),
            )
        ]
    )
    repo.bulk_insert_for_fork = AsyncMock(return_value=1)

    workflow = _make_workflow_with_mocks(
        source_session=source, source_agent_session=source_agent, repository=repo
    )
    result = await workflow.afork_session("session-src", user_id="user-1")

    assert result.checkpoints_copied == 1
    forked = repo.bulk_insert_for_fork.await_args.args[0]
    assert len(forked) == 1
    cp = forked[0]
    # 坐标重写为新值
    assert cp.session_id == f"{result.session_id}:loop"
    assert cp.run_id != "agent-run-src"  # 来自 agent_run_id_map
    assert cp.workflow_session_id == result.session_id
    assert cp.workflow_run_id != "wf-run-src"  # 来自 workflow_run_id_map
    # 不变的列
    assert cp.workflow_id == "workflow-1"
    assert cp.message_index == 3
    assert cp.semantic_state is not None


@pytest.mark.asyncio
async def test_afork_session_rejects_paused_source_with_409():
    """源 last run 处于 paused 时拒绝 fork（409）。"""
    source = _build_source_session()
    source.runs[-1].status = RunStatus.paused
    source_agent = WorkflowSession(
        session_id="session-src:loop", workflow_id="workflow-1", runs=[], session_data={}
    )
    repo = MagicMock()
    repo.list_full_for_workflow_session = AsyncMock(return_value=[])
    repo.bulk_insert_for_fork = AsyncMock(return_value=0)

    workflow = _make_workflow_with_mocks(
        source_session=source, source_agent_session=source_agent, repository=repo
    )
    from workflow.orchestration_workflow import SessionForkError

    with pytest.raises(SessionForkError) as exc:
        await workflow.afork_session("session-src", user_id="user-1")
    assert exc.value.status == 409


@pytest.mark.asyncio
async def test_afork_session_rejects_when_source_session_not_found():
    """源 session 不存在时 404。"""
    repo = MagicMock()
    workflow = _make_workflow_with_mocks(
        source_session=None, source_agent_session=None, repository=repo
    )
    from workflow.orchestration_workflow import SessionForkError

    with pytest.raises(SessionForkError) as exc:
        await workflow.afork_session("missing", user_id="user-1")
    assert exc.value.status == 404
