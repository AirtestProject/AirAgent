"""验证旧版空用户主会话的历史兼容、归属回填与用户隔离。"""

import json
from copy import deepcopy
from unittest.mock import AsyncMock, MagicMock, Mock

import pytest
from agno.db.base import SessionType
from agno.db.postgres import AsyncPostgresDb, PostgresDb
from agno.db.sqlite import SqliteDb
from agno.models.message import Message
from agno.models.openai import OpenAIChat
from agno.models.response import ModelResponse, ModelResponseEvent
from agno.session.agent import AgentSession
from agno.session.workflow import WorkflowSession
from sqlalchemy import Update, event, text

from db.legacy_loop_session import (
    LegacyLoopAsyncPostgresDb,
    LegacyLoopPostgresDb,
    LegacyLoopSqliteDb,
    build_session_compatible_db,
)


@pytest.fixture
def legacy_db(tmp_path):
    """构造只有旧 runs 列保存历史、主会话归属为空的真实数据库。"""
    db_file = str(tmp_path / "legacy.db")
    seed = SqliteDb(db_file=db_file)
    seed.upsert_session(
        WorkflowSession(session_id="session", workflow_id="workflow", user_id="owner")
    )
    seed.upsert_session(
        AgentSession(
            session_id="session:loop",
            agent_id="old-main",
            session_data={"session_state": {"legacy_state": "preserved"}},
        )
    )
    runs = [
        {
            "run_id": "legacy-run",
            "session_id": "session:loop",
            "agent_id": "old-main",
            "status": "COMPLETED",
            "created_at": 1,
            "messages": [
                {"role": "user", "content": "旧用户消息", "from_history": False},
                {"role": "assistant", "content": "旧助手回复", "from_history": False},
            ],
        }
    ]
    with seed.db_engine.begin() as connection:
        connection.execute(text("ALTER TABLE agno_sessions ADD COLUMN runs JSON"))
        connection.execute(
            text(
                "UPDATE agno_sessions SET runs = :runs "
                "WHERE session_id = :session_id"
            ),
            {"runs": json.dumps(runs), "session_id": "session:loop"},
        )
    seed.db_engine.dispose()
    db = LegacyLoopSqliteDb(db_file=db_file)
    yield db
    db.db_engine.dispose()


def test_read_legacy_history_and_claim_owner(legacy_db):
    """正常过滤未命中时恢复旧历史，并把归属回填给通过父会话校验的用户。"""
    session = legacy_db.get_session(
        "session:loop", session_type=SessionType.AGENT, user_id="owner"
    )
    assert session.user_id == "owner"
    assert session.session_data["session_state"]["legacy_state"] == "preserved"
    assert [message.content for message in session.get_messages()] == [
        "旧用户消息", "旧助手回复"
    ]
    raw = legacy_db.get_session(
        "session:loop", user_id="owner", deserialize=False, runs_limit=1
    )
    assert raw["user_id"] == "owner"
    assert raw["runs"][0]["run_id"] == "legacy-run"
    with legacy_db.db_engine.connect() as connection:
        stored = connection.execute(
            text(
                "SELECT user_id, runs FROM agno_sessions "
                "WHERE session_id = 'session:loop'"
            )
        ).one()
    assert stored.user_id == "owner"
    # 回填只写归属：历史 runs 仍从旧列读取，不搬 runs、不改写旧列。
    assert json.loads(stored.runs)[0]["run_id"] == "legacy-run"
    assert legacy_db.get_runs(session_id="session:loop") == []


def test_owner_backfill_happens_only_once(legacy_db):
    """回填一次后按用户直接命中，不再发父会话校验或回填写语句。"""
    first = legacy_db.get_session(
        "session:loop", session_type=SessionType.AGENT, user_id="owner"
    )
    assert first.user_id == "owner"

    statements: list[str] = []

    def capture(conn, cursor, statement, parameters, context, executemany):
        """记录第二次读取实际执行的 SQL。"""
        statements.append(" ".join(statement.split()))

    event.listen(legacy_db.db_engine, "before_cursor_execute", capture)
    try:
        session = legacy_db.get_session(
            "session:loop", session_type=SessionType.AGENT, user_id="owner"
        )
    finally:
        event.remove(legacy_db.db_engine, "before_cursor_execute", capture)
    assert session.user_id == "owner"
    assert not [sql for sql in statements if sql.upper().startswith("UPDATE")]
    assert not [sql for sql in statements if "agno_sessions.session_type = " in sql]


def test_failed_ownership_check_does_not_backfill(legacy_db):
    """父会话归属不匹配时既不返回会话，也不写任何归属。"""
    assert (
        legacy_db.get_session(
            "session:loop", session_type=SessionType.AGENT, user_id="intruder"
        )
        is None
    )
    with legacy_db.db_engine.connect() as connection:
        assert (
            connection.execute(
                text(
                    "SELECT user_id FROM agno_sessions "
                    "WHERE session_id = 'session:loop'"
                )
            ).scalar_one()
            is None
        )


@pytest.mark.parametrize(
    "change",
    [
        "wrong_user", "missing_parent", "null_parent_owner",
        "wrong_parent_type", "wrong_child_type", "owned_by_other", "empty_owner",
    ],
)
def test_legacy_fallback_does_not_bypass_ownership(legacy_db, change):
    """父归属缺失、错误或子会话已有归属时，禁止兼容读取。"""
    user_id = "owner"
    with legacy_db.db_engine.begin() as connection:
        if change == "wrong_user":
            user_id = "other"
        elif change == "missing_parent":
            connection.execute(
                text("DELETE FROM agno_sessions WHERE session_id = 'session'")
            )
        elif change == "null_parent_owner":
            connection.execute(
                text(
                    "UPDATE agno_sessions SET user_id = NULL "
                    "WHERE session_id = 'session'"
                )
            )
        elif change == "wrong_parent_type":
            connection.execute(
                text(
                    "UPDATE agno_sessions SET session_type = 'agent' "
                    "WHERE session_id = 'session'"
                )
            )
        elif change == "wrong_child_type":
            connection.execute(
                text(
                    "UPDATE agno_sessions SET session_type = 'workflow' "
                    "WHERE session_id = 'session:loop'"
                )
            )
        else:
            connection.execute(
                text(
                    "UPDATE agno_sessions SET user_id = :owner "
                    "WHERE session_id = 'session:loop'"
                ),
                {"owner": "other" if change == "owned_by_other" else ""},
            )
    assert legacy_db.get_session("session:loop", user_id=user_id) is None


@pytest.mark.parametrize("session_type", [SessionType.WORKFLOW, SessionType.TEAM])
def test_fallback_is_limited_to_agent_sessions(legacy_db, session_type):
    """其它会话类型不能借助旧主会话规则绕过用户过滤。"""
    assert legacy_db.get_session(
        "session:loop", user_id="owner", session_type=session_type
    ) is None
    assert legacy_db.get_session("session", user_id="other") is None


def test_list_and_delete_keep_original_user_filter(legacy_db):
    """兼容读取不扩展列表可见性，也不放宽删除的用户过滤。"""
    assert legacy_db.get_sessions(
        session_type=SessionType.AGENT, user_id="owner"
    ) == []
    assert legacy_db.delete_session("session:loop", user_id="owner") is False


@pytest.mark.asyncio
async def test_new_turn_receives_legacy_history_and_claims_owner(legacy_db, monkeypatch):
    """驱动真实主智能体的框架执行链路，确认模型输入含旧历史且归属被回填。"""
    monkeypatch.setenv("SANDBOX_SERVER", "http://localhost:1")
    monkeypatch.setenv("SANDBOX_SELF_SERVER", "http://localhost:1")
    from agents.loop_orchestration_agent import LoopOrchestrationAgent

    captured = []

    async def respond(self, messages, **kwargs):
        """隔离模型出网，仅记录实际模型输入。"""
        captured.append(deepcopy(messages))
        messages.append(Message(role="assistant", content="本轮回复"))
        yield ModelResponse(
            content="本轮回复", event=ModelResponseEvent.assistant_response.value
        )

    monkeypatch.setattr(OpenAIChat, "aresponse_stream", respond)
    for turn in range(2):
        agent = LoopOrchestrationAgent(db=legacy_db, id="new-main").deep_copy()
        assert agent.db is legacy_db
        agent.model = OpenAIChat(id="offline", api_key="offline")
        agent.fallback_config = None
        agent.checkpoint = None
        agent.compress_tool_results = False
        async for _ in agent.arun(
            f"新问题{turn}", session_id="session:loop",
            user_id="owner", stream=True,
        ):
            pass
        history = [
            message.content for message in captured[-1] if message.from_history
        ]
        assert "旧用户消息" in history
        assert "旧助手回复" in history
        if turn:
            assert any("新问题0" in str(content) for content in history)
    session = legacy_db.get_session("session:loop", user_id="owner")
    assert session.user_id == "owner"
    assert len(session.runs) == 3
    assert session.session_data["session_state"]["legacy_state"] == "preserved"
    with legacy_db.db_engine.connect() as connection:
        stored = connection.execute(
            text(
                "SELECT user_id, runs FROM agno_sessions "
                "WHERE session_id = 'session:loop'"
            )
        ).one()
    assert stored.user_id == "owner"
    assert json.loads(stored.runs)[0]["run_id"] == "legacy-run"


@pytest.mark.parametrize(
    "base_class,compatible_class",
    [(PostgresDb, LegacyLoopPostgresDb), (SqliteDb, LegacyLoopSqliteDb)],
)
def test_sync_adapters_preserve_normal_read_and_errors(
    monkeypatch, base_class, compatible_class
):
    """正常命中不做额外读取；数据库异常直接传播，不伪装成空会话。"""
    expected = AgentSession(session_id="session:loop", user_id="owner")
    calls = []

    def read(self, **kwargs):
        """记录数据库原始读取参数。"""
        calls.append(kwargs)
        return expected

    monkeypatch.setattr(base_class, "get_session", read)
    db = object.__new__(compatible_class)
    assert db.get_session("session:loop", user_id="owner") is expected
    assert len(calls) == 1

    def fail(self, **kwargs):
        """模拟存储读取错误。"""
        raise RuntimeError("database unavailable")

    monkeypatch.setattr(base_class, "get_session", fail)
    with pytest.raises(RuntimeError, match="database unavailable"):
        db.get_session("session:loop", user_id="owner")


@pytest.mark.asyncio
@pytest.mark.parametrize("allowed", [True, False])
async def test_async_postgres_uses_same_ownership_rules(monkeypatch, allowed):
    """异步 PostgreSQL 仅在父工作流校验通过后回填归属并读取旧主会话。"""
    legacy = {
        "session_id": "session:loop",
        "session_type": "agent",
        "agent_id": "old-main",
        "user_id": "owner",
    }
    read = AsyncMock(side_effect=[None, legacy])
    monkeypatch.setattr(AsyncPostgresDb, "get_session", read)
    db = object.__new__(LegacyLoopAsyncPostgresDb)
    db.session_table_name = "custom_sessions"
    db.db_schema = "custom_schema"
    # 父类读取已完成表解析，进程内不再发目录查询
    db.session_table = Mock()
    db.db_engine = MagicMock()
    connection = db.db_engine.begin.return_value.__aenter__.return_value
    connection.execute = AsyncMock(
        return_value=Mock(first=lambda: ("session",) if allowed else None)
    )
    result = await db.get_session("session:loop", user_id="owner", runs_limit=2)
    assert (result is not None) == allowed
    assert read.await_count == (2 if allowed else 1)

    queries = [call.args[0] for call in connection.execute.await_args_list]
    assert "custom_schema.custom_sessions" in str(queries[0])
    assert "runs" not in str(queries[0])
    if allowed:
        assert len(queries) == 2
        assert isinstance(queries[1], Update)
        assert "SET user_id" in str(queries[1])
        assert read.await_args.kwargs["user_id"] == "owner"
        assert read.await_args.kwargs["runs_limit"] == 2
    else:
        assert len(queries) == 1


@pytest.mark.parametrize(
    "base_class,expected",
    [
        (PostgresDb, LegacyLoopPostgresDb),
        (AsyncPostgresDb, LegacyLoopAsyncPostgresDb),
        (SqliteDb, LegacyLoopSqliteDb),
    ],
)
def test_configuration_builds_compatible_builtin_database(
    monkeypatch, base_class, expected
):
    """配置工厂选择兼容子类，同时保留数据库类型和连接参数。"""
    calls = []
    monkeypatch.setattr(
        expected, "__init__", lambda self, **kwargs: calls.append(kwargs)
    )
    db = build_session_compatible_db(base_class, db_url="test-url")
    assert isinstance(db, expected)
    assert calls == [{"db_file" if base_class is SqliteDb else "db_url": "test-url"}]


def test_configuration_reuses_compatible_db(tmp_path):
    """真实配置入口缓存兼容数据库实例，保留现有连接池复用语义。"""
    from configuration import DbConfiguration

    config = DbConfiguration(db_url=str(tmp_path / "config.db"))
    db = config.get_db()
    try:
        assert isinstance(db, LegacyLoopSqliteDb)
        assert config.get_db() is db
    finally:
        db.db_engine.dispose()


def test_empty_database_has_no_legacy_fallback(tmp_path):
    """首次运行还没有会话表时正常返回空，不把兼容校验变成数据库错误。"""
    db = LegacyLoopSqliteDb(db_file=str(tmp_path / "empty.db"))
    try:
        assert db.get_session("new:loop", user_id="owner") is None
    finally:
        db.db_engine.dispose()


def test_custom_database_class_is_preserved():
    """显式指定的自定义数据库类不被内置兼容实现覆盖。"""
    class CustomDb(PostgresDb):
        """用于验证自定义构造入口的数据库替身。"""

        def __init__(self, **kwargs):
            """记录构造参数，不创建连接。"""
            self.options = kwargs

    db = build_session_compatible_db(CustomDb, db_url="custom-url")
    assert type(db) is CustomDb
    assert db.options == {"db_url": "custom-url"}
