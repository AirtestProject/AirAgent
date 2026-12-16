"""远程 HITL 审计事实写入父工作流运行的契约。"""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from workflow.hitl_persistence import persist_remote_hitl_event_to_run


@pytest.mark.asyncio
@pytest.mark.parametrize("custom_event", [
    "RemoteAgentHITLRequest", "RemoteAgentHITLResumed",
])
@pytest.mark.parametrize("stored_as_dict", [False, True])
async def test_hitl_audit_persists_parent_run_once(custom_event, stored_as_dict):
    """历史对象或字典中的重复审计不会再次写库，也不修改其他运行。"""
    event = SimpleNamespace(
        custom_event=custom_event, hitl_id="hitl-1",
        workflow_run_id="parent-run", run_id="remote-run",
    )
    other_run = SimpleNamespace(run_id="other-run", events=[])
    target = SimpleNamespace(run_id="parent-run", events=None, user_id="owner")
    session = SimpleNamespace(runs=[other_run, target], user_id="session-owner")
    load = AsyncMock(return_value=session)
    save = AsyncMock()
    arguments = {
        "session_id": "session-1", "run_id": "fallback-run",
        "aget_session": load, "asave_run": save,
    }

    await persist_remote_hitl_event_to_run(event, **arguments)

    save.assert_awaited_once_with(
        target, session_id="session-1", user_id="owner",
    )
    assert other_run.events == []
    assert target.events == [event]
    if stored_as_dict:
        target.events = [vars(event)]

    await persist_remote_hitl_event_to_run(event, **arguments)

    assert save.await_count == 1


@pytest.mark.asyncio
async def test_hitl_audit_storage_failure_does_not_interrupt_event_delivery():
    """写库失败只告警，不中断仍驻留在工具中的 HITL 等待流程。"""
    event = SimpleNamespace(
        custom_event="RemoteAgentHITLRequest", hitl_id="hitl-1",
    )
    await persist_remote_hitl_event_to_run(
        event, session_id="session-1", run_id="parent-run",
        aget_session=AsyncMock(side_effect=RuntimeError("database unavailable")),
        asave_run=AsyncMock(),
    )
