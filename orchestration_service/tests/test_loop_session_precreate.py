# coding=utf-8
"""loop 主会话行预创建回归测试（agno 3 ``agno_runs`` 外键）。

线上事故背景：agno 3 起 run 单独落 ``agno_runs`` 且外键指向 ``agno_sessions``，
而会话行要等一轮 run 结束才 upsert。首轮 run 一开始写 RUNNING 状态即外键失败，
同一 run 内反复重试刷满 ERROR 日志，主 Agent 的运行记录整轮丢失。修复是在进入
agentic loop 之前先建一行空会话。本文件只验证这个"先建行"的判定与容错。
"""

from __future__ import annotations

import pytest

from agno.session.agent import AgentSession

from agents.loop_orchestration_agent import LoopOrchestrationAgent


class _StubAgent:
    """只保留 ``_ensure_loop_session_row`` 依赖的接口。"""

    id = "main-agent"
    name = "Main Agent"
    sdk = "agno"

    def __init__(self, *, existing=None, save_error: BaseException | None = None, db=object()):
        self.db = db
        self._existing = existing
        self._save_error = save_error
        self.reads: list[str | None] = []
        self.saved: list[AgentSession] = []

    async def aget_session(self, session_id=None, user_id=None):
        self.reads.append(session_id)
        return self._existing

    async def asave_session(self, session):
        if self._save_error is not None:
            raise self._save_error
        self.saved.append(session)


async def _ensure(stub: _StubAgent, session_id=None, user_id="user@example.com") -> None:
    await LoopOrchestrationAgent._ensure_loop_session_row(
        stub,
        session_id=session_id,
        user_id=user_id,
    )


@pytest.mark.asyncio
async def test_creates_missing_loop_session_row():
    stub = _StubAgent()

    await _ensure(stub, session_id="ws-1:loop")

    assert stub.reads == ["ws-1:loop"]
    assert len(stub.saved) == 1
    session = stub.saved[0]
    assert session.session_id == "ws-1:loop"
    assert session.agent_id == "main-agent"
    assert session.user_id == "user@example.com"
    # agno ``save_session`` 只在 session_data 非 None 时写行。
    assert session.session_data == {}
    # 会话行插入依赖 created_at；缺失会直接 NOT NULL 失败。
    assert isinstance(session.created_at, int)


@pytest.mark.asyncio
async def test_existing_session_is_not_overwritten():
    existing = AgentSession(session_id="ws-2:loop", agent_id="main-agent")
    stub = _StubAgent(existing=existing)

    await _ensure(stub, session_id="ws-2:loop")

    assert stub.saved == []


@pytest.mark.asyncio
async def test_skips_when_db_or_session_id_missing():
    no_db = _StubAgent(db=None)
    await _ensure(no_db, session_id="ws-3:loop")
    assert no_db.reads == [] and no_db.saved == []

    no_session = _StubAgent()
    await _ensure(no_session, session_id=None)
    assert no_session.reads == [] and no_session.saved == []


@pytest.mark.asyncio
async def test_save_failure_is_swallowed():
    """建行失败只退回原有表现，不能把本轮 run 判失败。"""
    stub = _StubAgent(save_error=RuntimeError("db down"))

    await _ensure(stub, session_id="ws-4:loop")

    assert stub.saved == []


class _FakeDb:
    """只实现 agno 会话读写所需的同步接口。"""

    def __init__(self) -> None:
        self.rows: dict[str, AgentSession] = {}

    def get_session(self, session_id, session_type=None, user_id=None, deserialize=True, runs_limit=None):
        return self.rows.get(session_id)

    def upsert_session(self, session=None, deserialize=True):
        self.rows[session.session_id] = session
        return session


@pytest.mark.asyncio
async def test_real_agent_writes_session_row_through_agno():
    """走真实 agno ``asave_session`` 链路：会话行必须真的落库且可重复调用。"""
    db = _FakeDb()
    agent = LoopOrchestrationAgent(db=db, id="main-agent")

    await agent._ensure_loop_session_row(
        session_id="ws-5:loop", user_id="user@example.com"
    )

    row = db.rows.get("ws-5:loop")
    assert row is not None
    assert row.agent_id == "main-agent"
    assert row.user_id == "user@example.com"
    assert row.session_data == {}
    assert isinstance(row.created_at, int)

    # 已存在时不重复写（同会话的第 N 轮不应该再产生一次插入）。
    await agent._ensure_loop_session_row(
        session_id="ws-5:loop", user_id="user@example.com"
    )
    assert list(db.rows) == ["ws-5:loop"]
