from __future__ import annotations

import pytest
from sqlalchemy import create_engine, inspect
from sqlalchemy.pool import StaticPool

from db.agent_run_checkpoint import (
    AgentRunCheckpoint,
    AgentRunCheckpointRepository,
    CheckpointConflictError,
)
from utils.workflow_checkpoint import CheckpointSemanticStateV1


def _semantic(result: str = "full") -> CheckpointSemanticStateV1:
    return CheckpointSemanticStateV1.model_validate(
        {
            "task_toolkit_state": {
                "trace_id": "workflow-run",
                "plan_id": "plan-1",
                "plan_steps": [],
                "step_results": {
                    "step-1": {
                        "step_id": "step-1",
                        "agent_id": "worker",
                        "status": "succeeded",
                        "result_ref": "step-1",
                        "result_summary": "summary",
                        "result_text": result,
                    }
                },
            }
        }
    )


def _record(result: str = "full", **overrides) -> AgentRunCheckpoint:
    values = {
        "session_id": "session-1:loop",
        "run_id": "agent-run",
        "message_index": 4,
        "workflow_id": "workflow-1",
        "workflow_session_id": "session-1",
        "workflow_run_id": "workflow-run",
        "semantic_state": _semantic(result),
    }
    values.update(overrides)
    return AgentRunCheckpoint(**values)


@pytest.mark.asyncio
async def test_repository_roundtrip_idempotency_and_immutability():
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    repository = AgentRunCheckpointRepository(engine)
    await repository.initialize()

    assert await repository.insert(_record()) is True
    assert await repository.insert(_record()) is False
    with pytest.raises(CheckpointConflictError):
        await repository.insert(_record("different"))

    coordinates = await repository.list_for_workflow(
        "workflow-1", "session-1", "workflow-run"
    )
    assert [(item.run_id, item.message_index) for item in coordinates] == [
        ("agent-run", 4)
    ]
    selected = await repository.get("session-1:loop", "agent-run", 4)
    assert selected is not None
    assert (
        selected.semantic_state.task_toolkit_state.step_results["step-1"].result_text
        == "full"
    )

    columns = {item["name"] for item in inspect(engine).get_columns("agent_run_checkpoints")}
    assert "agent_id" not in columns
    assert inspect(engine).get_pk_constraint("agent_run_checkpoints")["constrained_columns"] == [
        "session_id",
        "run_id",
        "message_index",
    ]
    engine.dispose()


@pytest.mark.asyncio
async def test_repository_detects_cross_unique_key_conflict():
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    repository = AgentRunCheckpointRepository(engine)
    await repository.initialize()
    await repository.insert(_record())
    await repository.insert(
        _record(
            run_id="agent-run-2",
            workflow_run_id="workflow-run-2",
        )
    )
    with pytest.raises(CheckpointConflictError):
        await repository.insert(
            _record(
                run_id="agent-run",
                workflow_run_id="workflow-run-2",
            )
        )
    engine.dispose()


@pytest.mark.asyncio
async def test_list_full_for_workflow_session_loads_all_payloads():
    """list_full_for_workflow_session 按 workflow_session 维度加载全部行含 payload。"""
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    repository = AgentRunCheckpointRepository(engine)
    await repository.initialize()
    # 两个 workflow run，各两条 checkpoint
    await repository.insert(_record(message_index=2, workflow_run_id="wf-run-1", result="a"))
    await repository.insert(_record(message_index=4, workflow_run_id="wf-run-1", result="b"))
    await repository.insert(
        _record(message_index=2, workflow_run_id="wf-run-2", run_id="agent-run-2", result="c")
    )

    loaded = await repository.list_full_for_workflow_session("workflow-1", "session-1")
    assert len(loaded) == 3
    # payload 完整带回
    texts = {cp.semantic_state.task_toolkit_state.step_results["step-1"].result_text for cp in loaded}
    assert texts == {"a", "b", "c"}
    # 不混入其他 session
    await repository.insert(
        _record(
            workflow_session_id="session-2",
            workflow_run_id="wf-run-x",
            run_id="agent-run-x",
        )
    )
    loaded2 = await repository.list_full_for_workflow_session("workflow-1", "session-1")
    assert len(loaded2) == 3
    engine.dispose()


@pytest.mark.asyncio
async def test_bulk_insert_for_fork_writes_new_coordinates_without_conflict():
    """bulk_insert_for_fork 写入全新坐标行，不与源行冲突，payload 保留。"""
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    repository = AgentRunCheckpointRepository(engine)
    await repository.initialize()
    # 源：1 个 workflow run 的 2 条 checkpoint
    await repository.insert(_record(message_index=2, workflow_run_id="wf-run-1", result="src"))
    await repository.insert(_record(message_index=4, workflow_run_id="wf-run-1", result="src2"))

    source = await repository.list_full_for_workflow_session("workflow-1", "session-1")
    assert len(source) == 2

    # fork：坐标全部重写为新值，semantic_state 复用
    forked = [
        AgentRunCheckpoint(
            session_id="session-forked:loop",
            run_id="agent-run-forked",
            message_index=cp.message_index,
            workflow_id=cp.workflow_id,
            workflow_session_id="session-forked",
            workflow_run_id="wf-run-forked",
            semantic_state=cp.semantic_state,
        )
        for cp in source
    ]
    count = await repository.bulk_insert_for_fork(forked)
    assert count == 2

    # 新坐标可按新 session 维度读回，payload 完整
    new_loaded = await repository.list_full_for_workflow_session("workflow-1", "session-forked")
    assert len(new_loaded) == 2
    assert {cp.run_id for cp in new_loaded} == {"agent-run-forked"}
    assert {cp.message_index for cp in new_loaded} == {2, 4}
    texts = {cp.semantic_state.task_toolkit_state.step_results["step-1"].result_text for cp in new_loaded}
    assert texts == {"src", "src2"}

    # 源行不受影响
    src_loaded = await repository.list_full_for_workflow_session("workflow-1", "session-1")
    assert len(src_loaded) == 2
    engine.dispose()


@pytest.mark.asyncio
async def test_bulk_insert_for_fork_idempotent_on_repeat():
    """相同新坐标重复写入幂等放过，不抛冲突。"""
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    repository = AgentRunCheckpointRepository(engine)
    await repository.initialize()

    forked = [
        AgentRunCheckpoint(
            session_id="session-forked:loop",
            run_id="agent-run-forked",
            message_index=2,
            workflow_id="workflow-1",
            workflow_session_id="session-forked",
            workflow_run_id="wf-run-forked",
            semantic_state=_semantic("x"),
        )
    ]
    assert await repository.bulk_insert_for_fork(forked) == 1
    # 重复写同一新坐标应幂等成功
    assert await repository.bulk_insert_for_fork(forked) == 1
    engine.dispose()
