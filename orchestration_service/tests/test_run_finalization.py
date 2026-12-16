"""Agno 3.1.2 原子收口的真实 SQLite 与 PostgreSQL 事务语义。"""

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from agno.db.sqlite import SqliteDb
from agno.run.base import RunStatus
from agno.run.workflow import WorkflowRunOutput
from agno.session.workflow import WorkflowSession
from sqlalchemy import text
from sqlalchemy.dialects import postgresql

from db.run_finalization import afinalize_run, finalize_run


@pytest.fixture
def db(tmp_path):
    """在测试专用临时目录初始化独立运行表。"""
    database = SqliteDb(db_file=str(tmp_path / "runs.db"))
    database.upsert_session(WorkflowSession(session_id="s1", user_id="owner"))
    database.upsert_run(
        WorkflowRunOutput(
            run_id="r1", session_id="s1", status=RunStatus.running,
            metadata={"post_run": False, "keep": None}, content="original",
        ),
        session_id="s1", user_id="owner", run_index=7,
    )
    yield database
    database.db_engine.dispose()


@pytest.mark.parametrize(
    "status", ["RUNNING", "PENDING", None, "COMPLETED", "ERROR", "CANCELLED", "PAUSED"]
)
def test_only_active_rows_are_finalized(db, status):
    """列与行内状态同时更新，已有终态、历史载荷及原用户归属不被破坏。"""
    with db.db_engine.begin() as connection:
        payload = json.loads(connection.execute(
            text("SELECT run_data FROM agno_runs WHERE run_id='r1'")
        ).scalar_one())
        payload.update(status=status, events=[{"event": "kept"}])
        connection.execute(
            text("UPDATE agno_runs SET status=:status, run_data=:data"),
            {"status": status, "data": json.dumps(payload)},
        )
    changed = finalize_run(
        db, session_id="s1", run_id="r1", user_id="owner",
        status=RunStatus.error, reason="interrupted",
        markers={"post_run": True, "added": True},
    )
    with db.db_engine.connect() as connection:
        row = connection.execute(text("SELECT * FROM agno_runs")).mappings().one()
    stored = json.loads(row["run_data"])
    assert changed is (status in ("RUNNING", "PENDING", None))
    if changed:
        assert row["status"] == stored["status"] == "ERROR"
        assert stored["content"] == "interrupted"
        assert stored["metadata"] == {
            "post_run": False, "keep": None, "added": True
        }
        assert stored["events"] == payload["events"]
    else:
        assert stored == payload
    assert row["user_id"] == "owner"
    assert row["run_index"] == 7


@pytest.mark.parametrize(
    "coordinates",
    [
        {"session_id": "other", "run_id": "r1", "user_id": "owner"},
        {"session_id": "s1", "run_id": "r1", "user_id": "other"},
        {"session_id": "s1", "run_id": "missing", "user_id": "owner"},
    ],
)
def test_wrong_coordinates_never_insert_or_update(db, coordinates):
    """坐标或归属不匹配时不插入，也不改写原行。"""
    assert finalize_run(
        db, **coordinates, status=RunStatus.error, reason="", markers={}
    ) is False
    with db.db_engine.connect() as connection:
        assert connection.execute(text("SELECT count(*) FROM agno_runs")).scalar() == 1
        status = connection.execute(text("SELECT status FROM agno_runs")).scalar()
        assert status == "RUNNING"


def test_json_terminal_state_is_protected_when_column_is_missing(db):
    """兼容缺失状态时也不能把行内已有终态误判为活跃行。"""
    with db.db_engine.begin() as connection:
        connection.execute(text(
            """UPDATE agno_runs SET status=NULL,
               run_data=json_set(run_data, '$.status', 'CANCELLED')"""
        ))
    assert finalize_run(
        db, session_id="s1", run_id="r1", user_id="owner",
        status=RunStatus.error, reason="", markers={},
    ) is False


def test_postgres_locks_before_read_and_keeps_conditional_update():
    """PostgreSQL 先锁行，实际更新仍带状态和归属守卫，且使用自定义表配置。"""
    engine = MagicMock()
    engine.dialect.name = "postgresql"
    connection = engine.begin.return_value.__enter__.return_value
    connection.execute.side_effect = [
        SimpleNamespace(first=lambda: ({"status": "RUNNING", "messages": ["latest"]},)),
        SimpleNamespace(rowcount=1),
    ]
    database = SimpleNamespace(
        db_engine=engine, runs_table_name="tenant_runs", db_schema="custom"
    )
    assert finalize_run(
        database, session_id="s1", run_id="r1", user_id="owner",
        status=RunStatus.error, reason="", markers={},
    ) is True
    read, write = [call.args[0] for call in connection.execute.call_args_list]
    assert "FOR UPDATE" in str(read.compile(dialect=postgresql.dialect()))
    compiled = write.compile(dialect=postgresql.dialect())
    assert "custom.tenant_runs" in str(compiled)
    assert "upper(custom.tenant_runs.status)" in str(compiled)
    assert compiled.params["run_data"]["messages"] == ["latest"]
    assert "user_id" in str(compiled)


@pytest.mark.asyncio
async def test_async_postgres_uses_one_transaction():
    """异步 PostgreSQL 与同步版本使用相同的锁行、合并及条件更新逻辑。"""
    engine = MagicMock()
    engine.dialect.name = "postgresql"
    connection = engine.begin.return_value.__aenter__.return_value
    connection.execute = AsyncMock(side_effect=[
        SimpleNamespace(first=lambda: ({"status": "RUNNING"},)),
        SimpleNamespace(rowcount=1),
    ])
    database = SimpleNamespace(
        db_engine=engine, runs_table_name="agno_runs", db_schema="ai"
    )
    assert await afinalize_run(
        database, session_id="s1", run_id="r1", user_id="owner",
        status=RunStatus.error, reason="", markers={},
    ) is True
    assert connection.execute.await_count == 2
    engine.begin.assert_called_once()
