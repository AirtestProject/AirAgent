"""批量读取运行状态，兼容旧会话中的 runs 数据。"""

import json
from itertools import batched

from agno.db.utils import merge_runs_table_with_legacy_blob
from sqlalchemy import Connection, Text, cast, column, inspect, select, table
from sqlalchemy.exc import DBAPIError, NoSuchTableError
from sqlalchemy.ext.asyncio import AsyncEngine
from starlette.concurrency import run_in_threadpool

RunKey = tuple[str, str]
RunStatuses = dict[RunKey, str | None]
_BATCH_SIZE = 900


def _read_rows(connection: Connection, db, keys: set[RunKey], user_id: str | None):
    """在同一连接中读取状态列，仅对未命中的会话批量读取旧数据。"""
    schema = getattr(db, "db_schema", None)
    runs = table(
        db.runs_table_name, column("session_id"), column("run_id"),
        column("status"), schema=schema,
    )
    sessions = table(
        db.session_table_name, column("session_id"), column("user_id"),
        column("runs"), schema=schema,
    )
    query = select(runs.c.session_id, runs.c.run_id, runs.c.status)
    if user_id is not None:
        query = query.join(sessions, runs.c.session_id == sessions.c.session_id).where(
            sessions.c.user_id == user_id,
        )

    statuses: RunStatuses = {}
    try:
        for run_ids in batched({run_id for _, run_id in keys}, _BATCH_SIZE):
            rows = connection.execute(query.where(runs.c.run_id.in_(run_ids)))
            for session_id, run_id, status in rows:
                if (session_id, run_id) in keys:
                    statuses[session_id, run_id] = status
    except DBAPIError as exc:
        connection.rollback()
        if exc.connection_invalidated or inspect(connection).has_table(runs.name, schema=schema):
            raise

    missing = keys - statuses.keys()
    if not missing:
        return statuses, []

    try:
        columns = inspect(connection).get_columns(sessions.name, schema=schema)
    except NoSuchTableError:
        return statuses, []
    if not any(item["name"] == "runs" for item in columns):
        return statuses, []

    legacy_query = select(sessions.c.session_id, cast(sessions.c.runs, Text)).where(
        sessions.c.runs.is_not(None),
    )
    if user_id is not None:
        legacy_query = legacy_query.where(sessions.c.user_id == user_id)
    legacy_rows = []
    for session_ids in batched({session_id for session_id, _ in missing}, _BATCH_SIZE):
        legacy_rows.extend(
            connection.execute(legacy_query.where(sessions.c.session_id.in_(session_ids))),
        )
    return statuses, legacy_rows


def _merge_legacy(statuses: RunStatuses, legacy_rows, keys: set[RunKey]) -> RunStatuses:
    """在线程中解析历史 JSON，只为请求的运行补充状态。"""
    for session_id, raw_runs in legacy_rows:
        for run in merge_runs_table_with_legacy_blob([], json.loads(raw_runs)):
            key = (session_id, run.get("run_id"))
            if key in keys:
                statuses.setdefault(key, run.get("status"))
    return statuses


async def query_run_statuses(db, keys: set[RunKey], user_id: str | None) -> RunStatuses:
    """返回可见且存在的运行状态，以 (session_id, run_id) 为键。"""
    if not keys:
        return {}
    engine = db.db_engine
    if isinstance(engine, AsyncEngine):
        async with engine.connect() as connection:
            statuses, legacy_rows = await connection.run_sync(_read_rows, db, keys, user_id)
        if legacy_rows:
            return await run_in_threadpool(_merge_legacy, statuses, legacy_rows, keys)
        return statuses

    def read() -> RunStatuses:
        """在线程中完成同步数据库读取和历史 JSON 解析。"""
        with engine.connect() as connection:
            statuses, legacy_rows = _read_rows(connection, db, keys, user_id)
        return _merge_legacy(statuses, legacy_rows, keys)

    return await run_in_threadpool(read)
