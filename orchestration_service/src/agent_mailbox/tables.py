# coding=utf-8
"""mailbox 的数据库结构与行级映射。

本模块只关心"数据在库里长什么样、怎么和信封对象互转"：

- 两张表（``ai.agent_mailbox_messages`` / ``ai.agent_mailbox_sessions``）的
  SQLAlchemy Core 定义，含索引与 CHECK 约束；
- 方言差异：表所属 schema（PostgreSQL 落 ``ai``，SQLite 不带 schema）与
  "按 UTF-8 字节计的内容长度"表达式；
- DB 行 → :class:`~agent_mailbox.schema.MailboxEnvelope` 的转换（含时间归一化）。

事务化的读写状态机（入队/认领/确认/归还）在 :mod:`agent_mailbox.store`；
对外的契约类型在 :mod:`agent_mailbox.schema`（本模块依赖它，反向不依赖）。
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from sqlalchemy import (
    CheckConstraint,
    Boolean,
    Column,
    DateTime,
    Index,
    LargeBinary,
    MetaData,
    String,
    Table,
    Text,
    cast,
    func,
    true,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.types import JSON

from agent_mailbox.schema import (
    DEFAULT_MAX_CONTENT_BYTES,
    EnvelopeType,
    MailboxEnvelope,
    MailboxState,
    MailboxUrgency,
)

# mailbox 两张表与 agno 自身表同 schema（PostgresDb 默认 "ai"），避免跨 schema 权限问题。
MAILBOX_SCHEMA = "ai"
TABLE_MESSAGES = "agent_mailbox_messages"
TABLE_SESSIONS = "agent_mailbox_sessions"

_metadata = MetaData()
_tables_cache: dict[str, tuple[Table, Table]] = {}


def as_utc(value: datetime | None) -> datetime | None:
    """把从 DB 读回的时间归一化为 aware UTC。

    naive 值按 UTC 解释（与写入侧"一律写 aware UTC"的约定一致），aware 值换算到 UTC。

    Args:
        value: 待归一化的时间；None 原样返回。

    Returns:
        aware UTC datetime 或 None。
    """
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _content_bytes_expr(dialect: str, column: Column):
    """构造"按 UTF-8 字节计的内容长度"表达式，用于 CHECK 约束兜底。

    PostgreSQL 用原生 ``octet_length``；SQLite（仅本地单测）用
    ``length(CAST(content AS BLOB))`` —— SQLite 的 ``length(text)`` 计的是字符数，
    只有转成 BLOB 后才按 UTF-8 字节计数，与生产口径一致。
    """
    if dialect == "postgresql":
        return func.octet_length(column)
    return func.length(cast(column, LargeBinary))


def _build_messages_table(metadata: MetaData, dialect: str, schema: str | None) -> Table:
    """构造 ``agent_mailbox_messages`` 表（邮件 + 状态机）。"""
    table = Table(
        TABLE_MESSAGES,
        metadata,
        Column("message_id", Text, primary_key=True),
        Column("session_id", Text, nullable=False),
        Column("envelope_type", String(16), nullable=False),
        # 来源是自由字符串（不设取值白名单），列不设长度上限；DB 侧也不设取值 CHECK。
        Column("source", Text, nullable=False),
        Column("urgency", String(16), nullable=False, server_default="normal"),
        Column("content", Text, nullable=True),
        Column("payload", JSON().with_variant(JSONB, "postgresql"), nullable=True),
        # 空闲会话唤醒资格：由投递方声明（默认 true），steer 信封恒为 false
        # （见 schema.MailboxEnvelope 的模型校验）。留库是因为判定可能发生在入队之后很久。
        Column(
            "trigger_new_run",
            Boolean,
            nullable=False,
            server_default=true(),
        ),
        Column("created_at", DateTime(timezone=True), nullable=False),
        Column("state", String(16), nullable=False),
        Column("claimed_run_id", Text, nullable=True),
        Column("lease_until", DateTime(timezone=True), nullable=True),
        Column("processed_run_id", Text, nullable=True),
        Column("processed_at", DateTime(timezone=True), nullable=True),
        CheckConstraint(
            "envelope_type IN ('steer', 'message')",
            name="ck_agent_mailbox_messages_envelope_type",
        ),
        Index(
            "ix_agent_mailbox_messages_session_state_created",
            "session_id",
            "state",
            "created_at",
        ),
        Index("ix_agent_mailbox_messages_state_lease", "state", "lease_until"),
        schema=schema,
        extend_existing=True,
    )
    # 内容体积 CHECK 必须在表构造完成后追加：约束表达式要引用表自身的 content 列，
    # 否则 SQLAlchemy 会把它当作独立列（而非 table.content）渲染，约束失去意义。
    table.append_constraint(
        CheckConstraint(
            f"{_content_bytes_expr(dialect, table.c.content)} <= {DEFAULT_MAX_CONTENT_BYTES}",
            name="ck_agent_mailbox_messages_content_size",
        )
    )
    return table


def _build_sessions_table(metadata: MetaData, schema: str | None) -> Table:
    """构造 ``agent_mailbox_sessions`` 表（会话行锁 + 观测）。"""
    return Table(
        TABLE_SESSIONS,
        metadata,
        Column("session_id", Text, primary_key=True),
        Column("created_at", DateTime(timezone=True), nullable=False),
        Column(
            "updated_at",
            DateTime(timezone=True),
            nullable=False,
            onupdate=lambda: datetime.now(timezone.utc),
        ),
        schema=schema,
        extend_existing=True,
    )


def get_tables(dialect: str) -> tuple[Table, Table]:
    """按方言返回 mailbox 两张表对象 ``(messages, sessions)``。

    表与 agno 自身表同 schema：PostgreSQL 落在 ``ai`` 下；SQLite（仅本地单测使用，
    不支持 schema 限定）不带 schema。按方言缓存，避免同一 MetaData 重复定义。

    Args:
        dialect: SQLAlchemy 方言名（``postgresql`` / ``sqlite``）。

    Returns:
        tuple[Table, Table]: ``(agent_mailbox_messages, agent_mailbox_sessions)``。
    """
    cached = _tables_cache.get(dialect)
    if cached is not None:
        return cached
    schema = MAILBOX_SCHEMA if dialect == "postgresql" else None
    messages = _build_messages_table(_metadata, dialect, schema)
    sessions = _build_sessions_table(_metadata, schema)
    _tables_cache[dialect] = (messages, sessions)
    return messages, sessions


def get_metadata() -> MetaData:
    """返回 mailbox 表所在的 MetaData（建表入口使用）。"""
    return _metadata


def _as_bool(value: Any, *, default: bool) -> bool:
    """把 DB 读回的布尔列归一为 ``bool``（缺失 / NULL / 异常取值回退默认值）。

    方言差异：PostgreSQL 的 ``boolean`` 列读回即 ``bool``；SQLite 存的是 0/1 整数。
    ``None``（列缺失或 NULL）按 ``default`` 处理——脏数据不应把语义反转成"关闭唤醒"。
    """
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    text = str(value).strip().lower()
    if text in ("1", "true", "t", "yes", "y", "on"):
        return True
    if text in ("0", "false", "f", "no", "n", "off"):
        return False
    return default


def row_to_envelope(row: Any) -> MailboxEnvelope:
    """由 DB 行构造信封模型。

    SQLite 的 ``DATETIME`` 列读回的是 naive datetime（生产用的 PostgreSQL 是
    ``timestamptz``，读回为 aware），这里统一归一化为 aware UTC，避免调用方在
    不同方言/不同读取路径（认领 vs 续租）之间拿到不一致的时间对象。

    Args:
        row: SQLAlchemy 结果行（需含信封全部列）。

    Returns:
        MailboxEnvelope: 反序列化后的信封。

    Raises:
        ValueError: 行中 ``envelope_type`` / ``state`` / ``urgency``
            不是已知枚举值时（说明库中有脏数据或被外部写入）。
    """
    mapping = row._mapping if hasattr(row, "_mapping") else row
    return MailboxEnvelope(
        message_id=mapping["message_id"],
        envelope_type=EnvelopeType(mapping["envelope_type"]),
        session_id=mapping["session_id"],
        # 来源是自由字符串，原样回读（不做枚举校验）。
        source=mapping["source"],
        urgency=MailboxUrgency(mapping["urgency"]),
        content=mapping["content"],
        payload=mapping["payload"],
        # 唤醒资格：列缺失（旧表未迁移、单测手工构造的行）时按"默认开启"回退，
        # 与契约默认值一致；`None` 同样按默认值处理（脏数据不改变语义）。
        trigger_new_run=_as_bool(mapping.get("trigger_new_run"), default=True),
        # created_at 为 NOT NULL 列，这里的回退仅作防御（脏数据/NULL 时不至于抛校验错）。
        created_at=as_utc(mapping["created_at"]) or datetime.now(timezone.utc),
        state=MailboxState(mapping["state"]),
        claimed_run_id=mapping["claimed_run_id"],
        lease_until=as_utc(mapping["lease_until"]),
        processed_run_id=mapping["processed_run_id"],
        processed_at=as_utc(mapping["processed_at"]),
    )
