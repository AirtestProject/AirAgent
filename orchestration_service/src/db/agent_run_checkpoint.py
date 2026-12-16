# coding=utf-8
"""不可变 Agent tool-batch checkpoint repository。"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import (
    JSON,
    CheckConstraint,
    Column,
    DateTime,
    Index,
    Integer,
    MetaData,
    PrimaryKeyConstraint,
    String,
    Table,
    UniqueConstraint,
    and_,
    delete,
    func,
    inspect,
    or_,
    select,
    tuple_,
)
from sqlalchemy.dialects.postgresql import JSONB, insert as postgres_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.engine import Engine
from sqlalchemy.ext.asyncio import AsyncEngine
from sqlalchemy.schema import CreateIndex, CreateTable

from utils.workflow_checkpoint import (
    CHECKPOINT_SCHEMA_VERSION,
    CheckpointSemanticStateV1,
)


class CheckpointRepositoryError(RuntimeError):
    """Checkpoint repository 基础异常。"""


class CheckpointRepositoryUnavailable(CheckpointRepositoryError):
    """Repository 未初始化或初始化失败。"""


class CheckpointConflictError(CheckpointRepositoryError):
    """不可变坐标已存在但内容不一致。"""


class CheckpointSchemaError(CheckpointRepositoryError):
    """数据库中的现有表结构不兼容。"""


_metadata = MetaData()
agent_run_checkpoints = Table(
    "agent_run_checkpoints",
    _metadata,
    # 项目表固定在 public；SQLite 会自动忽略 schema 概念，故不在 Table 上写 schema。
    # PostgreSQL 连接通常 search_path 包含 public，保持跨方言同一 Table 对象。
    Column("session_id", String, nullable=False),
    Column("run_id", String, nullable=False),
    Column("message_index", Integer, nullable=False),
    Column("workflow_id", String, nullable=False),
    Column("workflow_session_id", String, nullable=False),
    Column("workflow_run_id", String, nullable=False),
    Column("schema_version", Integer, nullable=False),
    Column(
        "semantic_state",
        JSON().with_variant(JSONB, "postgresql"),
        nullable=False,
    ),
    Column(
        "created_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
    PrimaryKeyConstraint(
        "session_id", "run_id", "message_index", name="pk_agent_run_checkpoints"
    ),
    UniqueConstraint(
        "workflow_id",
        "workflow_session_id",
        "workflow_run_id",
        "message_index",
        name="uq_agent_run_checkpoints_workflow",
    ),
    CheckConstraint("message_index > 0", name="ck_agent_run_checkpoints_message_index"),
    CheckConstraint("schema_version > 0", name="ck_agent_run_checkpoints_schema_version"),
)
Index("ix_agent_run_checkpoints_created_at", agent_run_checkpoints.c.created_at)


@dataclass(frozen=True, slots=True)
class AgentRunCheckpoint:
    """一条完整且规范化的 checkpoint 记录。"""

    session_id: str
    run_id: str
    message_index: int
    workflow_id: str
    workflow_session_id: str
    workflow_run_id: str
    semantic_state: CheckpointSemanticStateV1
    schema_version: int = CHECKPOINT_SCHEMA_VERSION
    created_at: datetime | None = None

    def insert_values(self) -> dict[str, Any]:
        """返回数据库写入值。"""
        return {
            "session_id": self.session_id,
            "run_id": self.run_id,
            "message_index": self.message_index,
            "workflow_id": self.workflow_id,
            "workflow_session_id": self.workflow_session_id,
            "workflow_run_id": self.workflow_run_id,
            "schema_version": self.schema_version,
            "semantic_state": self.semantic_state.model_dump(mode="json"),
            "created_at": self.created_at or datetime.now(timezone.utc),
        }


@dataclass(frozen=True, slots=True)
class AgentRunCheckpointCoordinate:
    """列表查询使用的不含 payload 的坐标。"""

    session_id: str
    run_id: str
    message_index: int
    workflow_id: str
    workflow_session_id: str
    workflow_run_id: str
    schema_version: int
    created_at: datetime


class AgentRunCheckpointRepository:
    """同时支持同步 Engine 与 AsyncEngine 的异步 repository。"""

    def __init__(self, engine: Engine | AsyncEngine):
        self.engine = engine
        self.ready = False
        self.initialization_error: Exception | None = None

    def require_ready(self) -> None:
        """Repository 不可用时抛出明确异常。"""
        if not self.ready:
            raise CheckpointRepositoryUnavailable(
                "workflow checkpoint repository is unavailable"
            ) from self.initialization_error

    async def initialize(self) -> None:
        """幂等创建表并严格校验关键结构。"""
        try:
            if isinstance(self.engine, AsyncEngine):
                async with self.engine.begin() as connection:
                    await connection.run_sync(self._initialize_sync_connection)
            else:
                await asyncio.to_thread(self._initialize_sync_engine)
            self.ready = True
            self.initialization_error = None
        except Exception as exc:
            self.ready = False
            self.initialization_error = exc
            raise

    def _initialize_sync_engine(self) -> None:
        with self.engine.begin() as connection:  # type: ignore[union-attr]
            self._initialize_sync_connection(connection)

    @staticmethod
    def _initialize_sync_connection(connection: Any) -> None:
        connection.execute(CreateTable(agent_run_checkpoints, if_not_exists=True))
        for index in agent_run_checkpoints.indexes:
            connection.execute(CreateIndex(index, if_not_exists=True))
        inspector = inspect(connection)
        columns = {
            column["name"]: column
            for column in inspector.get_columns(agent_run_checkpoints.name)
        }
        expected = {
            "session_id",
            "run_id",
            "message_index",
            "workflow_id",
            "workflow_session_id",
            "workflow_run_id",
            "schema_version",
            "semantic_state",
            "created_at",
        }
        if set(columns) != expected:
            raise CheckpointSchemaError(
                f"agent_run_checkpoints columns mismatch: {sorted(columns)}"
            )
        if any(columns[name].get("nullable", True) for name in expected):
            raise CheckpointSchemaError("agent_run_checkpoints contains nullable columns")
        primary_key = inspector.get_pk_constraint(agent_run_checkpoints.name)
        if primary_key.get("constrained_columns") != [
            "session_id",
            "run_id",
            "message_index",
        ]:
            raise CheckpointSchemaError("agent_run_checkpoints primary key mismatch")
        unique_sets = {
            tuple(item.get("column_names") or [])
            for item in inspector.get_unique_constraints(agent_run_checkpoints.name)
        }
        workflow_key = (
            "workflow_id",
            "workflow_session_id",
            "workflow_run_id",
            "message_index",
        )
        if workflow_key not in unique_sets:
            raise CheckpointSchemaError("agent_run_checkpoints workflow unique key missing")
        check_sql = " ".join(
            str(item.get("sqltext", "")).lower()
            for item in inspector.get_check_constraints(agent_run_checkpoints.name)
        )
        if "message_index > 0" not in check_sql or "schema_version > 0" not in check_sql:
            raise CheckpointSchemaError("agent_run_checkpoints check constraints missing")
        indexes = {
            (item.get("name"), tuple(item.get("column_names") or []))
            for item in inspector.get_indexes(agent_run_checkpoints.name)
        }
        if (
            "ix_agent_run_checkpoints_created_at",
            ("created_at",),
        ) not in indexes:
            raise CheckpointSchemaError("agent_run_checkpoints created_at index missing")

    async def insert(self, checkpoint: AgentRunCheckpoint) -> bool:
        """追加记录；完全相同的重复写幂等，不同内容拒绝覆盖。"""
        self.require_ready()
        values = checkpoint.insert_values()
        if isinstance(self.engine, AsyncEngine):
            async with self.engine.begin() as connection:
                inserted = await self._ainsert(connection, values)
                if inserted:
                    return True
                agent_row, workflow_row = await self._aread_conflict_rows(connection, values)
        else:
            return await asyncio.to_thread(self._insert_sync, values)
        self._assert_idempotent(values, agent_row, workflow_row)
        return False

    def _insert_statement(self, values: dict[str, Any]):
        dialect = self.engine.dialect.name
        if dialect == "postgresql":
            return postgres_insert(agent_run_checkpoints).values(**values).on_conflict_do_nothing()
        if dialect == "sqlite":
            return sqlite_insert(agent_run_checkpoints).values(**values).on_conflict_do_nothing()
        raise CheckpointRepositoryError(f"unsupported checkpoint dialect: {dialect}")

    def _insert_sync(self, values: dict[str, Any]) -> bool:
        with self.engine.begin() as connection:  # type: ignore[union-attr]
            result = connection.execute(self._insert_statement(values))
            if result.rowcount == 1:
                return True
            agent_row, workflow_row = self._read_conflict_rows_sync(connection, values)
        self._assert_idempotent(values, agent_row, workflow_row)
        return False

    async def _ainsert(self, connection: Any, values: dict[str, Any]) -> bool:
        result = await connection.execute(self._insert_statement(values))
        return result.rowcount == 1

    @staticmethod
    def _agent_key(values: dict[str, Any]):
        return and_(
            agent_run_checkpoints.c.session_id == values["session_id"],
            agent_run_checkpoints.c.run_id == values["run_id"],
            agent_run_checkpoints.c.message_index == values["message_index"],
        )

    @staticmethod
    def _workflow_key(values: dict[str, Any]):
        return and_(
            agent_run_checkpoints.c.workflow_id == values["workflow_id"],
            agent_run_checkpoints.c.workflow_session_id == values["workflow_session_id"],
            agent_run_checkpoints.c.workflow_run_id == values["workflow_run_id"],
            agent_run_checkpoints.c.message_index == values["message_index"],
        )

    def _read_conflict_rows_sync(self, connection: Any, values: dict[str, Any]):
        agent_row = connection.execute(
            select(agent_run_checkpoints).where(self._agent_key(values))
        ).mappings().one_or_none()
        workflow_row = connection.execute(
            select(agent_run_checkpoints).where(self._workflow_key(values))
        ).mappings().one_or_none()
        return agent_row, workflow_row

    async def _aread_conflict_rows(self, connection: Any, values: dict[str, Any]):
        agent_result = await connection.execute(
            select(agent_run_checkpoints).where(self._agent_key(values))
        )
        workflow_result = await connection.execute(
            select(agent_run_checkpoints).where(self._workflow_key(values))
        )
        return agent_result.mappings().one_or_none(), workflow_result.mappings().one_or_none()

    @staticmethod
    def _immutable_values(row: Any) -> dict[str, Any] | None:
        if row is None:
            return None
        return {
            key: row[key]
            for key in (
                "session_id",
                "run_id",
                "message_index",
                "workflow_id",
                "workflow_session_id",
                "workflow_run_id",
                "schema_version",
                "semantic_state",
            )
        }

    def _assert_idempotent(self, values: dict[str, Any], agent_row: Any, workflow_row: Any) -> None:
        candidate = {key: value for key, value in values.items() if key != "created_at"}
        agent_values = self._immutable_values(agent_row)
        workflow_values = self._immutable_values(workflow_row)
        if agent_values is None or workflow_values is None or agent_values != workflow_values:
            raise CheckpointConflictError("checkpoint unique keys resolve to different records")
        if agent_values != candidate:
            raise CheckpointConflictError("checkpoint is immutable and existing content differs")

    async def list_for_workflow(
        self, workflow_id: str, workflow_session_id: str, workflow_run_id: str
    ) -> list[AgentRunCheckpointCoordinate]:
        """只读取指定 Workflow run 的坐标，不加载 semantic_state。"""
        self.require_ready()
        statement = (
            select(
                agent_run_checkpoints.c.session_id,
                agent_run_checkpoints.c.run_id,
                agent_run_checkpoints.c.message_index,
                agent_run_checkpoints.c.workflow_id,
                agent_run_checkpoints.c.workflow_session_id,
                agent_run_checkpoints.c.workflow_run_id,
                agent_run_checkpoints.c.schema_version,
                agent_run_checkpoints.c.created_at,
            )
            .where(
                agent_run_checkpoints.c.workflow_id == workflow_id,
                agent_run_checkpoints.c.workflow_session_id == workflow_session_id,
                agent_run_checkpoints.c.workflow_run_id == workflow_run_id,
            )
            .order_by(agent_run_checkpoints.c.message_index)
        )
        rows = await self._execute_mappings(statement)
        return [AgentRunCheckpointCoordinate(**dict(row)) for row in rows]

    async def get(
        self, session_id: str, run_id: str, message_index: int
    ) -> AgentRunCheckpoint | None:
        """按完整 Agent 主键读取并校验一次 payload。"""
        self.require_ready()
        statement = select(agent_run_checkpoints).where(
            agent_run_checkpoints.c.session_id == session_id,
            agent_run_checkpoints.c.run_id == run_id,
            agent_run_checkpoints.c.message_index == message_index,
        )
        rows = await self._execute_mappings(statement)
        if not rows:
            return None
        return self._row_to_checkpoint(rows[0])

    @staticmethod
    def _row_to_checkpoint(row: Any) -> AgentRunCheckpoint:
        """将查询行规范化为 AgentRunCheckpoint，校验 schema_version 与 payload。"""
        if row["schema_version"] != CHECKPOINT_SCHEMA_VERSION:
            raise CheckpointSchemaError(
                f"unsupported checkpoint schema version: {row['schema_version']}"
            )
        semantic_state = CheckpointSemanticStateV1.model_validate(row["semantic_state"])
        return AgentRunCheckpoint(
            session_id=row["session_id"],
            run_id=row["run_id"],
            message_index=row["message_index"],
            workflow_id=row["workflow_id"],
            workflow_session_id=row["workflow_session_id"],
            workflow_run_id=row["workflow_run_id"],
            schema_version=row["schema_version"],
            semantic_state=semantic_state,
            created_at=row["created_at"],
        )

    async def list_full_for_workflow_session(
        self, workflow_id: str, workflow_session_id: str
    ) -> list[AgentRunCheckpoint]:
        """按 workflow_session 维度加载全部 checkpoint（含 semantic_state payload）。

        用于 session fork：需要复制整条会话的所有 checkpoint 行。
        区别于 ``list_for_workflow``（按 run 维度，只返回坐标不含 payload）。
        """
        self.require_ready()
        statement = (
            select(agent_run_checkpoints)
            .where(
                agent_run_checkpoints.c.workflow_id == workflow_id,
                agent_run_checkpoints.c.workflow_session_id == workflow_session_id,
            )
            .order_by(
                agent_run_checkpoints.c.workflow_run_id,
                agent_run_checkpoints.c.message_index,
            )
        )
        rows = await self._execute_mappings(statement)
        return [self._row_to_checkpoint(row) for row in rows]

    async def bulk_insert_for_fork(self, checkpoints: list[AgentRunCheckpoint]) -> int:
        """批量插入 fork 复制的 checkpoint 行。

        fork 产生的行具有全新的 session_id / run_id / workflow_run_id，不会与源行
        冲突（唯一键按新坐标）。逐条复用幂等 insert：相同新坐标重复写入视为成功
        （幂等），不同内容才会触发 CheckpointConflictError——fork 场景下新坐标
        全新建，正常不会命中冲突路径。
        """
        self.require_ready()
        count = 0
        for cp in checkpoints:
            # fork 行强制使用新时间戳，使新行有自己的 created_at。
            values = cp.insert_values()
            values["created_at"] = cp.created_at or datetime.now(timezone.utc)
            if isinstance(self.engine, AsyncEngine):
                async with self.engine.begin() as connection:
                    inserted = await self._ainsert(connection, values)
                    if not inserted:
                        # 新坐标理论上不应已存在；若存在则走幂等校验，内容一致即放过。
                        agent_row, workflow_row = await self._aread_conflict_rows(
                            connection, values
                        )
                        self._assert_idempotent(values, agent_row, workflow_row)
            else:
                await asyncio.to_thread(self._bulk_insert_sync_one, values)
            count += 1
        return count

    def _bulk_insert_sync_one(self, values: dict[str, Any]) -> None:
        """同步引擎下 fork 批量插入的单条实现，复用幂等 insert 语义。"""
        with self.engine.begin() as connection:  # type: ignore[union-attr]
            result = connection.execute(self._insert_statement(values))
            if result.rowcount == 1:
                return
            agent_row, workflow_row = self._read_conflict_rows_sync(connection, values)
        self._assert_idempotent(values, agent_row, workflow_row)

    async def delete_for_agent_run(self, session_id: str, run_id: str) -> int:
        """来源 Agent run 硬删除时清理其 checkpoint。"""
        self.require_ready()
        statement = delete(agent_run_checkpoints).where(
            agent_run_checkpoints.c.session_id == session_id,
            agent_run_checkpoints.c.run_id == run_id,
        )
        return await self._execute_write(statement)

    async def list_sweep_candidates(
        self,
        cutoff: datetime,
        *,
        limit: int = 200,
        after: AgentRunCheckpointCoordinate | None = None,
    ) -> list[AgentRunCheckpointCoordinate]:
        """按 created_at 分页读取 orphan sweep 坐标，不加载 payload。"""
        self.require_ready()
        conditions = [agent_run_checkpoints.c.created_at < cutoff]
        if after is not None:
            conditions.append(
                or_(
                    agent_run_checkpoints.c.created_at > after.created_at,
                    and_(
                        agent_run_checkpoints.c.created_at == after.created_at,
                        tuple_(
                            agent_run_checkpoints.c.session_id,
                            agent_run_checkpoints.c.run_id,
                            agent_run_checkpoints.c.message_index,
                        )
                        > (after.session_id, after.run_id, after.message_index),
                    ),
                )
            )
        statement = (
            select(
                agent_run_checkpoints.c.session_id,
                agent_run_checkpoints.c.run_id,
                agent_run_checkpoints.c.message_index,
                agent_run_checkpoints.c.workflow_id,
                agent_run_checkpoints.c.workflow_session_id,
                agent_run_checkpoints.c.workflow_run_id,
                agent_run_checkpoints.c.schema_version,
                agent_run_checkpoints.c.created_at,
            )
            .where(*conditions)
            .order_by(
                agent_run_checkpoints.c.created_at,
                agent_run_checkpoints.c.session_id,
                agent_run_checkpoints.c.run_id,
                agent_run_checkpoints.c.message_index,
            )
            .limit(limit)
        )
        rows = await self._execute_mappings(statement)
        return [AgentRunCheckpointCoordinate(**dict(row)) for row in rows]

    async def delete_exact(
        self,
        session_id: str,
        run_id: str,
        message_index: int,
    ) -> int:
        """orphan GC 按完整主键删除单行。"""
        self.require_ready()
        statement = delete(agent_run_checkpoints).where(
            agent_run_checkpoints.c.session_id == session_id,
            agent_run_checkpoints.c.run_id == run_id,
            agent_run_checkpoints.c.message_index == message_index,
        )
        return await self._execute_write(statement)

    async def delete_for_workflow_run(
        self, workflow_id: str, workflow_session_id: str, workflow_run_id: str
    ) -> int:
        """来源 Workflow run 硬删除时清理其 checkpoint。"""
        self.require_ready()
        statement = delete(agent_run_checkpoints).where(
            agent_run_checkpoints.c.workflow_id == workflow_id,
            agent_run_checkpoints.c.workflow_session_id == workflow_session_id,
            agent_run_checkpoints.c.workflow_run_id == workflow_run_id,
        )
        return await self._execute_write(statement)

    async def _execute_mappings(self, statement: Any) -> list[Any]:
        if isinstance(self.engine, AsyncEngine):
            async with self.engine.connect() as connection:
                result = await connection.execute(statement)
                return list(result.mappings().all())
        return await asyncio.to_thread(self._execute_mappings_sync, statement)

    def _execute_mappings_sync(self, statement: Any) -> list[Any]:
        with self.engine.connect() as connection:  # type: ignore[union-attr]
            return list(connection.execute(statement).mappings().all())

    async def _execute_write(self, statement: Any) -> int:
        if isinstance(self.engine, AsyncEngine):
            async with self.engine.begin() as connection:
                result = await connection.execute(statement)
                return int(result.rowcount or 0)
        return await asyncio.to_thread(self._execute_write_sync, statement)

    def _execute_write_sync(self, statement: Any) -> int:
        with self.engine.begin() as connection:  # type: ignore[union-attr]
            result = connection.execute(statement)
            return int(result.rowcount or 0)


_repository: AgentRunCheckpointRepository | None = None


def configure_repository(engine: Engine | AsyncEngine) -> AgentRunCheckpointRepository:
    """构造并注册进程级 repository；初始化由 lifespan 异步执行。"""
    global _repository
    _repository = AgentRunCheckpointRepository(engine)
    return _repository


def set_repository(repository: AgentRunCheckpointRepository | None) -> None:
    """注入 repository，供测试和应用装配使用。"""
    global _repository
    _repository = repository


def get_repository(*, required: bool = False) -> AgentRunCheckpointRepository | None:
    """取得进程级 repository。"""
    if required and _repository is None:
        raise CheckpointRepositoryUnavailable(
            "workflow checkpoint repository is not configured"
        )
    return _repository


__all__ = [
    "AgentRunCheckpoint",
    "AgentRunCheckpointCoordinate",
    "AgentRunCheckpointRepository",
    "CheckpointConflictError",
    "CheckpointRepositoryError",
    "CheckpointRepositoryUnavailable",
    "CheckpointSchemaError",
    "agent_run_checkpoints",
    "configure_repository",
    "get_repository",
    "set_repository",
]
