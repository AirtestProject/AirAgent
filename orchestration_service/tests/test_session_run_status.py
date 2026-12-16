"""验证运行状态接口的优先级、批量读库和旧数据兼容。"""

import pytest
from agno.db.sqlite import SqliteDb
from agno.os import AgentOS
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, event, text
from sqlalchemy.pool import StaticPool

from api.session_status_router import register_session_status_routes
from db.session_run_status import query_run_statuses


@pytest.fixture
def status_db():
    """构造包含新旧运行数据的数据库。"""
    db = SqliteDb(db_engine=create_engine(
        "sqlite://", poolclass=StaticPool, connect_args={"check_same_thread": False},
    ))
    with db.db_engine.begin() as connection:
        connection.execute(text(
            "CREATE TABLE agno_sessions (session_id TEXT PRIMARY KEY, user_id TEXT, runs JSON)"
        ))
        connection.execute(text(
            "CREATE TABLE agno_runs (run_id TEXT PRIMARY KEY, session_id TEXT, status TEXT)"
        ))
        connection.execute(text(
            "INSERT INTO agno_sessions VALUES (:session, :owner, :runs)"
        ), [
            {"session": "first", "owner": "alice", "runs": (
                '[{"run_id":"current","status":"ERROR"},'
                '{"run_id":"null-status","status":"ERROR"},'
                '{"run_id":"legacy-a","status":"Paused"}]'
            )},
            {"session": "second", "owner": "bob", "runs": (
                '[{"run_id":"legacy-b","status":"Completed"}]'
            )},
        ])
        connection.execute(text(
            "INSERT INTO agno_runs VALUES ('current', 'first', 'RUNNING'), "
            "('null-status', 'first', NULL), ('private', 'second', 'COMPLETED')"
        ))
    yield db
    db.db_engine.dispose()


def test_session_status_endpoints_batch_reads(status_db):
    """批量接口保留顺序和重复项，且每个数据来源只读一次。"""
    agent_os = AgentOS(db=status_db, telemetry=False, auto_provision_dbs=False)
    app = agent_os.get_app()
    register_session_status_routes(app, agent_os)
    client = TestClient(app)
    paths = app.openapi()["paths"]
    assert paths["/sessions/{session_id}/runs/{run_id}/status"]["get"]["tags"] == ["Sessions"]
    assert paths["/sessions/query-status"]["post"]["tags"] == ["Sessions"]

    assert client.get("/sessions/first/runs/current/status").json() == {"status": "RUNNING"}
    assert client.get("/sessions/first/runs/null-status/status").json() == {"status": None}
    assert client.get("/sessions/first/runs/legacy-a/status").json() == {"status": "Paused"}
    assert client.get("/sessions/second/runs/current/status").status_code == 404

    data_reads = []

    @event.listens_for(status_db.db_engine, "before_cursor_execute")
    def record_read(connection, cursor, statement, parameters, context, executemany):
        """记录实际读取运行数据的 SQL。"""
        if statement.startswith("SELECT agno_"):
            data_reads.append(statement)

    pairs = [
        ("second", "legacy-b"), ("first", "current"), ("first", "legacy-a"),
        ("second", "current"), ("first", "current"), ("first", "null-status"),
    ]
    payload = [{"session_id": session, "run_id": run} for session, run in pairs]
    response = client.post("/sessions/query-status", json=payload)
    assert response.status_code == 200
    assert response.json() == [
        {**item, "status": status}
        for item, status in zip(payload, ["Completed", "RUNNING", "Paused", None, "RUNNING", None])
    ]
    assert len(data_reads) == 2
    assert "run_data" not in data_reads[0]
    assert client.post("/sessions/query-status", json=[]).json() == []
    assert len(data_reads) == 2


@pytest.mark.asyncio
async def test_session_status_respects_session_owner_on_both_sources(status_db):
    """会话归属同时限制新版与旧版数据。"""
    keys = {("first", "current"), ("second", "private"), ("second", "legacy-b")}
    assert await query_run_statuses(status_db, keys, "alice") == {("first", "current"): "RUNNING"}


@pytest.mark.asyncio
@pytest.mark.parametrize("legacy_only", [True, False])
async def test_session_status_on_legacy_and_current_schemas(status_db, legacy_only):
    """兼容只有旧表以及已经移除旧 runs 列的数据库。"""
    with status_db.db_engine.begin() as connection:
        if legacy_only:
            connection.execute(text("DROP TABLE agno_runs"))
        else:
            connection.execute(text("ALTER TABLE agno_sessions DROP COLUMN runs"))
    keys = {("first", "current"), ("first", "legacy-a")}
    statuses = await query_run_statuses(status_db, keys, None)
    if legacy_only:
        assert statuses == {("first", "current"): "ERROR", ("first", "legacy-a"): "Paused"}
    else:
        assert statuses == {("first", "current"): "RUNNING"}
