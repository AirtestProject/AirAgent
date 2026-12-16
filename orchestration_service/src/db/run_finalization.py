"""兼容 Agno 3.1.2 的原子运行收口，不创建新行或覆盖已有终态。"""

import asyncio
from time import time
from typing import Any, Mapping

from agno.run.base import RunStatus
from agno.utils.string import sanitize_postgres_strings
from sqlalchemy import JSON, column, func, or_, select, table, update
from sqlalchemy.dialects.postgresql import JSONB


def _queries(
    db: Any, session_id: str, run_id: str, user_id: str | None,
    expected_statuses: tuple[RunStatus, ...],
):
    """按配置构造归属及活跃状态守卫，同时保护状态列和行内状态。"""
    runs = table(
        db.runs_table_name,
        column("run_id"),
        column("session_id"),
        column("user_id"),
        column("status"),
        column("updated_at"),
        column("run_data", JSON().with_variant(JSONB(), "postgresql")),
        schema=getattr(db, "db_schema", None),
    )
    conditions = [
        runs.c.run_id == run_id,
        runs.c.session_id == session_id,
        or_(runs.c.user_id == user_id, runs.c.user_id.is_(None)),
    ]
    for value in (runs.c.status, runs.c.run_data["status"].as_string()):
        conditions.append(
            or_(func.upper(value).in_(
                tuple(status.value.upper() for status in expected_statuses),
            ), value.is_(None))
        )
    read = select(runs.c.run_data).where(*conditions).with_for_update()
    write = update(runs).where(*conditions)
    return read, write, runs


def _values(
    stored: dict[str, Any],
    status: RunStatus,
    reason: str,
    markers: Mapping[str, Any],
    events: list[dict[str, Any]] | None,
) -> dict[str, Any]:
    """只在刚锁定的最新载荷上补齐收口字段，保留历史与已有标记。"""
    if status in (RunStatus.running, RunStatus.pending):
        raise ValueError("收口目标必须为终态或暂停态")
    run = dict(stored)
    run["status"] = status.value
    if reason:
        run["content"] = reason
    metadata = dict(run.get("metadata") or {})
    for key, value in markers.items():
        metadata.setdefault(key, value)
    run["metadata"] = metadata
    if events:
        stored_events = list(run.get("events") or [])
        for event in events:
            if event not in stored_events:
                stored_events.append(event)
        run["events"] = stored_events
    return {
        "status": status.value,
        "run_data": sanitize_postgres_strings(run),
        "updated_at": int(time()),
    }


def _dialect(db: Any) -> str:
    """只接受提供事务能力的 PostgreSQL 或 SQLite，禁止不安全回退。"""
    engine = getattr(db, "db_engine", None)
    name = engine.dialect.name if engine is not None else None
    if name not in ("postgresql", "sqlite"):
        raise NotImplementedError("运行收口需要 PostgreSQL 或 SQLite 条件更新")
    return name


def finalize_run(
    db: Any,
    *,
    session_id: str,
    run_id: str,
    status: RunStatus,
    reason: str,
    markers: Mapping[str, Any],
    user_id: str | None = None,
    expected_statuses: tuple[RunStatus, ...] = (RunStatus.running, RunStatus.pending),
    events: list[dict[str, Any]] | None = None,
) -> bool:
    """在单个事务内检查最新状态并收口，返回是否更新了已有活跃行。

    PostgreSQL 先锁行；SQLite 先执行带同一守卫的空更新取得写锁。
    检查、合并最新载荷、条件更新始终使用同一连接；零行更新不插入、不降级。
    expected_statuses 限制可收口的旧状态，events 仅追加到事务内读取的最新历史。
    """
    dialect = _dialect(db)
    read, write, runs = _queries(db, session_id, run_id, user_id, expected_statuses)
    with db.db_engine.begin() as connection:
        if dialect == "sqlite":
            locked = connection.execute(write.values(run_id=runs.c.run_id))
            if not locked.rowcount:
                return False
        row = connection.execute(read).first()
        if row is None:
            return False
        values = _values(row[0], status, reason, markers, events)
        return connection.execute(write.values(**values)).rowcount == 1


async def afinalize_run(
    db: Any,
    *,
    session_id: str,
    run_id: str,
    status: RunStatus,
    reason: str,
    markers: Mapping[str, Any],
    user_id: str | None = None,
    expected_statuses: tuple[RunStatus, ...] = (RunStatus.running, RunStatus.pending),
    events: list[dict[str, Any]] | None = None,
) -> bool:
    """异步事务版本，参数及返回值与同步收口入口一致。"""
    dialect = _dialect(db)
    read, write, runs = _queries(db, session_id, run_id, user_id, expected_statuses)
    async with db.db_engine.begin() as connection:
        if dialect == "sqlite":
            locked = await connection.execute(write.values(run_id=runs.c.run_id))
            if not locked.rowcount:
                return False
        result = await connection.execute(read)
        row = result.first()
        if row is None:
            return False
        values = await asyncio.to_thread(_values, row[0], status, reason, markers, events)
        result = await connection.execute(write.values(**values))
        return result.rowcount == 1
