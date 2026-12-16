# coding=utf-8
"""``OrchestrationWorkflow._aload_or_create_session`` 的线程化与三元组契约。

覆盖 master 提交 d68dc27 的适配：
- 同步 DB 下会话读取必须离开事件循环线程（``asyncio.to_thread``）；
- 返回值必须是 agno 3.1.2 的**三元组** ``(session, session_state, session_metadata)``，
  其中 ``session_metadata`` 是 ``_update_metadata`` 合并 ``self.metadata`` 之前的快照；
- 异步 DB 仍委托框架原实现（避免复制上游逻辑）。
"""

from __future__ import annotations

import asyncio
import os
import sys
import threading
from pathlib import Path
from typing import Any

os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")

import pytest
from agno.session.workflow import WorkflowSession
from agno.workflow.workflow import Workflow

_SRC_DIR = Path(__file__).resolve().parents[1] / "src"
if str(_SRC_DIR) not in sys.path:
    sys.path.insert(0, str(_SRC_DIR))

from workflow.orchestration_workflow import OrchestrationWorkflow  # noqa: E402


def _session() -> WorkflowSession:
    """构造一个带元数据的会话替身（真实 WorkflowSession，字段最小化）。"""
    return WorkflowSession(
        session_id="session-1",
        user_id="user-1",
        session_data={"session_state": {"from_db": "yes"}},
        metadata={"from_session": 1},
    )


@pytest.mark.asyncio
async def test_sync_db_read_runs_in_worker_thread_and_returns_triple(monkeypatch):
    """同步 DB：读取在工作线程执行，返回三元组，state 按 3.1.2 语义合并。"""
    workflow = OrchestrationWorkflow()
    session = _session()
    main_thread = threading.get_ident()
    seen: dict[str, Any] = {}

    def _fake_read_or_create_session(*, session_id: str, user_id: str | None = None):
        seen["thread"] = threading.get_ident()
        seen["call"] = (session_id, user_id)
        return session

    def _fake_load_session_state(*, session: WorkflowSession, session_state: dict):
        session_state["merged_from_db"] = True
        return session_state

    monkeypatch.setattr(workflow, "_has_async_db", lambda: False)
    monkeypatch.setattr(
        workflow, "read_or_create_session", _fake_read_or_create_session
    )
    monkeypatch.setattr(workflow, "_update_metadata", lambda *, session: None)
    monkeypatch.setattr(workflow, "_load_session_state", _fake_load_session_state)

    loaded, state, metadata = await workflow._aload_or_create_session(
        session_id="session-1",
        user_id="user-1",
        session_state={"caller": 1},
    )

    assert loaded is session
    assert seen["thread"] != main_thread, "同步 DB 读取必须移出事件循环线程"
    assert seen["call"] == ("session-1", "user-1")
    assert state == {"caller": 1, "merged_from_db": True}
    # _update_metadata 被替换为空操作，快照仍是合并前的会话元数据副本。
    assert metadata == {"from_session": 1}
    metadata["mutated"] = True
    assert "mutated" not in session.metadata


@pytest.mark.asyncio
async def test_session_metadata_snapshot_precedes_metadata_merge(monkeypatch):
    """快照必须早于 ``_update_metadata``：run 级参数解析读的是会话自己的值。"""
    workflow = OrchestrationWorkflow()
    workflow.metadata = {"from_workflow": 2}
    session = _session()

    monkeypatch.setattr(workflow, "_has_async_db", lambda: False)
    monkeypatch.setattr(
        workflow,
        "read_or_create_session",
        lambda *, session_id, user_id=None: session,
    )
    monkeypatch.setattr(
        workflow,
        "_load_session_state",
        lambda *, session, session_state: session_state,
    )

    _, _, metadata = await workflow._aload_or_create_session(
        session_id="session-1", user_id="user-1", session_state={}
    )

    # 3.1.2 的 _update_metadata 把 self.metadata 合并进 session.metadata；
    # 快照取合并前，故只含会话自己的键。
    assert metadata == {"from_session": 1}
    assert session.metadata["from_session"] == 1
    assert session.metadata["from_workflow"] == 2


@pytest.mark.asyncio
async def test_async_db_delegates_to_framework(monkeypatch):
    """异步 DB：不线程化，委托框架原实现（保持上游行为）。"""
    workflow = OrchestrationWorkflow()
    expected = (object(), {"db": "state"}, {"meta": 1})
    called: dict[str, Any] = {}

    async def _fake_super(self, session_id, user_id, session_state):
        called["args"] = (session_id, user_id, session_state)
        return expected

    monkeypatch.setattr(workflow, "_has_async_db", lambda: True)
    monkeypatch.setattr(Workflow, "_aload_or_create_session", _fake_super)

    result = await workflow._aload_or_create_session(
        session_id="s", user_id="u", session_state={"caller": 1}
    )

    assert result is expected
    assert called["args"] == ("s", "u", {"caller": 1})


def test_async_wrapper_exists() -> None:
    """覆写签名与框架一致（回归：返回二元组会解包失败）。"""
    from inspect import signature

    params = list(signature(OrchestrationWorkflow._aload_or_create_session).parameters)
    assert params == ["self", "session_id", "user_id", "session_state"]
    assert asyncio.iscoroutinefunction(
        OrchestrationWorkflow._aload_or_create_session
    )
