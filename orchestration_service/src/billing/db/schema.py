# coding=utf-8
"""计费表结构定义：表/列/索引、表构造函数与列名常量。

本模块只依赖 SQLAlchemy 与标准库：不含引擎注册、迁移、查询、写入、算费，也不包含
scope / 零用量 / 身份 / run 归属等业务规则。原有的 UTC 默认值与结构工厂不属于业务规则。
"""

from __future__ import annotations

from datetime import datetime, timezone

from sqlalchemy import (
    BigInteger,
    Boolean,
    Column,
    Date,
    DateTime,
    Float,
    Index,
    MetaData,
    String,
    Table,
)

# 表名集中定义，方便测试覆盖。
TABLE_LOG = "token_usage_log"
TABLE_DAILY = "token_usage_daily"



# ---------------------------------------------------------------------------
# 表定义
# ---------------------------------------------------------------------------

# 用独立 MetaData，避免和 agno 的表注册冲突。
metadata = MetaData()


def _build_log_table(metadata: MetaData) -> Table:
    return Table(
        TABLE_LOG,
        metadata,
        Column("run_id", String(255), primary_key=True),
        Column("scope", String(32), nullable=False),
        Column("agent_id", String(255), nullable=False),
        Column("session_id", String(255), nullable=False),
        # project / email 由会话 user_id 拆分而来，新数据写入时自动填充；
        # 历史数据留空串，refresh 聚合时优先取本列，空串兜底查 sessions 表。
        Column("project", String(255), nullable=False, default=""),
        Column("email", String(255), nullable=False, default=""),
        # workflow_run_id 用于按 workflow run 维度关联 token 开销；remote_worker 行也带，
        # 方便后续若需要"某次 workflow 调用了哪些远程 worker"维度排障。
        Column("workflow_run_id", String(255), nullable=True),
        Column("model_id", String(128), nullable=True),
        Column("input_tokens", BigInteger, nullable=False, default=0),
        Column("output_tokens", BigInteger, nullable=False, default=0),
        Column("total_tokens", BigInteger, nullable=False, default=0),
        Column("cache_read_tokens", BigInteger, nullable=False, default=0),
        Column("cache_write_tokens", BigInteger, nullable=False, default=0),
        Column("reasoning_tokens", BigInteger, nullable=False, default=0),
        Column("cost", Float, nullable=False, default=0.0),
        # 远程数字员工本次 run 是否以 error 终态结束（仅 remote_worker scope 有意义；
        # loop_agent / title_agent 恒为 False）。用于审计"哪些 agent 表现异常"。
        Column("is_error", Boolean, nullable=False, default=False),
        Column(
            "created_at",
            DateTime(timezone=True),
            nullable=False,
            default=lambda: datetime.now(timezone.utc),
        ),
        Index(f"ix_{TABLE_LOG}_created_at", "created_at"),
    )


def _build_daily_table(metadata: MetaData) -> Table:
    return Table(
        TABLE_DAILY,
        metadata,
        Column("date", Date, nullable=False),
        Column("scope", String(32), nullable=False),
        Column("agent_id", String(255), nullable=False),
        Column("model_id", String(128), nullable=False, default=""),
        # project / email 由会话 user_id（格式 ``{project}_{email}``）拆分而来，
        # 取代旧的单一 user_id 维度，便于按项目和邮箱分别统计开销。
        Column("project", String(255), nullable=False, default=""),
        Column("email", String(255), nullable=False, default=""),
        Column("session_count", BigInteger, nullable=False, default=0),
        Column("input_tokens", BigInteger, nullable=False, default=0),
        Column("output_tokens", BigInteger, nullable=False, default=0),
        Column("total_tokens", BigInteger, nullable=False, default=0),
        Column("cache_read_tokens", BigInteger, nullable=False, default=0),
        Column("cache_write_tokens", BigInteger, nullable=False, default=0),
        Column("reasoning_tokens", BigInteger, nullable=False, default=0),
        Column("cost", Float, nullable=False, default=0.0),
        Column(
            "updated_at",
            DateTime(timezone=True),
            nullable=False,
            default=lambda: datetime.now(timezone.utc),
            onupdate=lambda: datetime.now(timezone.utc),
        ),
        # 复合唯一索引确保 upsert 幂等。
        # model_id / project / email 用空串而非 NULL，避免 NULL 在唯一索引里的特殊比较语义。
        Index(
            f"uk_{TABLE_DAILY}",
            "date",
            "scope",
            "agent_id",
            "model_id",
            "project",
            "email",
            unique=True,
        ),
    )


token_usage_log = _build_log_table(metadata)
token_usage_daily = _build_daily_table(metadata)

# token_usage_log 命中幂等键时需要覆盖写入的列。
# 单条写入与批量写入共用，避免两处列清单漂移（新增列时只改这里）。
TOKEN_USAGE_LOG_UPDATE_COLUMNS: tuple[str, ...] = (
    "input_tokens",
    "output_tokens",
    "total_tokens",
    "cache_read_tokens",
    "cache_write_tokens",
    "reasoning_tokens",
    "cost",
    "is_error",
    "model_id",
    "project",
    "email",
    "created_at",
)
# token_usage_daily 命中唯一索引时需要覆盖写入的列。
TOKEN_USAGE_DAILY_UPDATE_COLUMNS: tuple[str, ...] = (
    "session_count",
    "input_tokens",
    "output_tokens",
    "total_tokens",
    "cache_read_tokens",
    "cache_write_tokens",
    "reasoning_tokens",
    "cost",
    "updated_at",
)
