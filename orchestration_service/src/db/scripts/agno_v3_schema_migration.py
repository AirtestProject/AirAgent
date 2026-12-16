# coding=utf-8
r"""agno 2.6.20 → v3 的 PostgreSQL schema 迁移（只改表结构，不搬运 runs 数据）。

## 为什么不直接用框架的迁移方法

``agno.db.migrations.MigrationManager(db).up()`` 的 v3.0.0 迁移会把 ``agno_sessions.runs``
这一 JSONB 列逐行展开、再逐条写进新的 ``agno_runs`` 表（见
``agno/db/migrations/versions/v3_0_0.py`` 的 ``_migrate_postgres_sessions``）。线上
``agno_sessions`` 有几百万行、单表近 200G，维护期内既读不完也写不完，因此本脚本只执行
v3.0.0 迁移里的 **DDL 部分**，跳过 runs 数据的搬运。

## 为什么可以只做 schema

v3 的 ``PostgresDb.get_session`` / ``get_sessions`` 在读取时会调用
``agno.db.utils.merge_runs_table_with_legacy_blob``：``agno_runs`` 里没有的 run 直接回退到
``agno_sessions.runs`` 旧列的内容，同 run_id 时以 runs 表为准（见
``agno/db/postgres/postgres.py`` 的读取分支）。因此"旧列保留 + runs 表为空"是完全受支持的
中间状态：历史会话照常可读，新产生的 run 写进 ``agno_runs``，两条数据源自动合并。

## 本脚本做什么（与 v3.0.0 迁移的 PostgreSQL 分支等价，仅省去数据搬运）

1. 新建 ``agno_runs``（含主键、指向 ``agno_sessions.session_id`` 的 ON DELETE CASCADE 外键与
   9 个索引），不写入任何数据；
2. 给 ``agno_eval_runs`` / ``agno_components`` / ``agno_knowledge`` / ``agno_schedules`` /
   ``agno_schedule_runs`` 增加 ``user_id`` 列、单列索引，以及 v3 schema 声明的 user_id 复合索引；
3. ``agno_metrics``：增加 ``user_id VARCHAR NOT NULL DEFAULT ''``、去掉该默认值、增加单列索引，
   并把唯一键从 ``(date, aggregation_period)`` 换成 ``(user_id, date, aggregation_period)``；
   同时清掉"最新一天、未完成、无归属"的那一行 metrics（与框架一致，避免该天被重复计入，
   可用 ``--skip-metrics-cleanup`` 关闭）；
4. ``agno_schedules``：增加 8 个 provenance 列（``managed_by`` / ``target_*`` /
   ``created_by_*`` / ``updated_by_*`` / ``disabled_reason``）及其中两列的索引，补两条
   "按 owner 名字唯一"的部分唯一索引（存量重名会导致该步失败，需人工清理后重跑）；
5. 仅在全部结构迁移步骤及迁移后校验成功后，把 ``agno_schema_versions`` 中相关表的版本戳
   推进到 ``3.0.0``（``--no-stamp`` 可关闭；``--dry-run`` 只打印版本戳 SQL）。
   这是**刻意**的：不戳版本的话，任何人（或 AgentOS 的 ``/database/migrate`` 路由）再调一次
   ``MigrationManager(db).up()`` 就会触发全量搬运。旧列仍在，真要搬运时用
   ``up(table_type="sessions", force=True)`` 即可。

## 本脚本不做什么

- 不读、不搬、不清空 ``agno_sessions.runs``；
- 不删除 ``agno_sessions.runs`` 列（要回收空间另调 ``db.cleanup_legacy_runs_column()``）；
- 不创建 v3 新增的其它表（``agno_jobs`` / ``agno_tool_results`` / ``agno_compactions`` /
  ``agno_service_accounts`` / ``agno_mcp_oauth_*`` / ``agno_authz_*``）——它们由框架在首次使用时
  按 v3 schema 按需创建；2.6.20 的 ``agno_culture`` 表在 3.x 已无代码引用，可另行手工清理。

## 安全性

- 只支持 PostgreSQL；只触碰 ``--schema``（默认 ``ai``）下 agno 自己的表，表名与 agno 3.1.2 的
  默认值一致（本项目 ``PostgresDb(db_url=...)`` 未自定义表名）；
- 找不到 ``agno_sessions`` 时直接报错退出（库/schema 指错时不会静默初始化出一套空表）；
- 每条 DDL 独立事务，可重复执行（幂等），中断后重跑即可；
- 默认 ``lock_timeout=5s``：抢不到表锁立刻失败，不会把业务请求排队堵在 ``agno_sessions`` 后面；
- 全程持有 ``pg_advisory_lock``，避免与另一个迁移实例并发；
- 对 ``agno_sessions`` 只做 catalog 读（不扫描、不写、不改），并在开头/结尾打印其估算行数供核对；
- ``--dry-run`` 只打印将要执行的 SQL，不修改数据库。

## 用法（工作目录 ``src/``）

    # 演练：打印将要执行的 SQL
    PGDB_URL="postgresql://user:pass@host:5432/db" python -m db.scripts.agno_v3_schema_migration --dry-run

    # 正式迁移
    PGDB_URL=... python -m db.scripts.agno_v3_schema_migration

    # 迁移后核对（用 agno 3.x 自己的 schema 定义校验，并检查旧列是否仍在）
    PGDB_URL=... python -m db.scripts.agno_v3_schema_migration --verify-only

## 已知取舍

- 历史 runs 只对"读会话"的路径可见：``get_session`` / ``get_sessions`` 会合并旧列与 runs 表，
  但**直接查 runs 表**的接口（``get_runs``、按 runs 表做的计数）看不到未搬运的历史 run；
  ``get_metrics`` 自身会补上旧列里的条数（``postgres.py`` 里有注释说明）。
- 迁移耗时集中在几张小表上：``agno_sessions`` 全程只读 catalog（不扫表、不建索引、不改列），
  因此 200G 的表不影响本次迁移时长。

## 迁移后核对清单

1. ``select count(*) from ai.agno_runs``：应随新会话持续增长（迁移刚结束时可能为 0）；
2. 取一个历史 session_id 用应用读取，runs 不应为空（来源是 ``agno_sessions.runs`` 旧列）；
3. ``select table_name, version from ai.agno_schema_versions``：相关表应为 ``3.0.0``；
4. 确认代码里不再有 ``MigrationManager(db).up()`` 的调用。

## 为什么是单文件脚本

维护窗口里这份脚本要能直接在只有 venv（sqlalchemy + psycopg）的环境里跑，因此刻意保持单文件、
不依赖项目其它模块；与 agno 的一致性校验在 agno 可导入时自动启用、不可用则跳过并给出提示。
DDL 是硬编码的（便于 review 与演练），由 ``tests/test_agno_v3_schema_migration.py`` 把它钉在
当前 agno 版本声明的 schema 上，升级 agno 后若定义漂移该测试会失败。
"""

from __future__ import annotations

import argparse
import logging
import os
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Callable, Iterator, Optional, Sequence

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

logger = logging.getLogger("agno_v3_schema_migration")

# 数据库连接串环境变量名，与 billing/cli/daily_refresh.py（计费日报表 CLI）保持一致。
ENV_PGDB_URL = "PGDB_URL"

# agno PostgresDb 默认 schema 与表名（BaseDb.__init__ 的默认值，本项目未自定义）。
DEFAULT_SCHEMA = "ai"
TARGET_VERSION = "3.0.0"

SESSIONS_TABLE = "agno_sessions"
RUNS_TABLE = "agno_runs"
MEMORY_TABLE = "agno_memories"
METRICS_TABLE = "agno_metrics"
EVAL_TABLE = "agno_eval_runs"
KNOWLEDGE_TABLE = "agno_knowledge"
COMPONENTS_TABLE = "agno_components"
LEARNINGS_TABLE = "agno_learnings"
SCHEDULES_TABLE = "agno_schedules"
SCHEDULE_RUNS_TABLE = "agno_schedule_runs"
APPROVALS_TABLE = "agno_approvals"
VERSIONS_TABLE = "agno_schema_versions"

# 需要新增 user_id 列的表 -> 该列的 DDL 片段（与 agno/db/postgres/schemas.py 的 v3 定义一致）。
# metrics 是唯一 NOT NULL 的表：它用空串表示"无归属"，因为 SQL 里 NULL 互不相等，唯一键含 NULL 时约束会失效。
USER_ID_COLUMN_DDL = {
    EVAL_TABLE: "VARCHAR",
    COMPONENTS_TABLE: "VARCHAR",
    KNOWLEDGE_TABLE: "VARCHAR",
    SCHEDULES_TABLE: "VARCHAR",
    SCHEDULE_RUNS_TABLE: "VARCHAR",
    METRICS_TABLE: "VARCHAR NOT NULL DEFAULT ''",
}

# 含 user_id 的复合索引（表 -> [(索引名, 列)]），索引名遵循 v3 schema 的 __composite_indexes__ 拼名规则。
USER_ID_COMPOSITE_INDEXES: dict[str, list[tuple[str, list[str]]]] = {
    KNOWLEDGE_TABLE: [("idx_agno_knowledge_user_id_linked_to", ["user_id", "linked_to"])],
    SCHEDULES_TABLE: [("idx_agno_schedules_user_id_enabled_next_run_at", ["user_id", "enabled", "next_run_at"])],
}

# agno_runs 的索引（与 v3 schema 的索引声明一致；复合索引名同样遵循拼名规则）。
RUNS_INDEXES: list[tuple[str, list[str]]] = [
    ("idx_agno_runs_session_id", ["session_id"]),
    ("idx_agno_runs_run_type", ["run_type"]),
    ("idx_agno_runs_agent_id", ["agent_id"]),
    ("idx_agno_runs_team_id", ["team_id"]),
    ("idx_agno_runs_workflow_id", ["workflow_id"]),
    ("idx_agno_runs_user_id", ["user_id"]),
    ("idx_agno_runs_status", ["status"]),
    ("idx_agno_runs_created_at", ["created_at"]),
    ("idx_agno_runs_session_id_run_index", ["session_id", "run_index"]),
]

# Studio 3.0 的 schedule 溯源列（可空文本列，存量行只需 ALTER）。
SCHEDULE_PROVENANCE_COLUMNS = (
    "managed_by",
    "target_type",
    "target_id",
    "created_by_run_id",
    "created_by_session_id",
    "updated_by_run_id",
    "updated_by_session_id",
    "disabled_reason",
)
SCHEDULE_PROVENANCE_INDEXED = ("managed_by", "target_id")

# v3 之前的 metrics 唯一键列；按"列集合"而不是名字查找（表被改过名的话索引名还是旧的）。
METRICS_LEGACY_UNIQUE_COLUMNS = ["date", "aggregation_period"]
METRICS_UNIQUE_SUFFIX = "uq_metrics_user_date_period"

# 需要把版本戳推进到 3.0.0 的表：MigrationManager._table_type_to_attr 的 10 个表类型 +
# 由建表动作自行戳版本的 runs 表。表不存在时同样戳记（框架的 MigrationManager 也会戳）。
STAMPED_TABLES = (
    MEMORY_TABLE,
    SESSIONS_TABLE,
    METRICS_TABLE,
    EVAL_TABLE,
    KNOWLEDGE_TABLE,
    APPROVALS_TABLE,
    COMPONENTS_TABLE,
    SCHEDULES_TABLE,
    SCHEDULE_RUNS_TABLE,
    LEARNINGS_TABLE,
    RUNS_TABLE,
)

# 迁移后用 agno 自己的 schema 定义做一致性校验的表 -> agno table_type。
VERIFY_TARGETS = {
    SESSIONS_TABLE: "sessions",
    RUNS_TABLE: "runs",
    MEMORY_TABLE: "memories",
    METRICS_TABLE: "metrics",
    EVAL_TABLE: "evals",
    KNOWLEDGE_TABLE: "knowledge",
    COMPONENTS_TABLE: "components",
    SCHEDULES_TABLE: "schedules",
    SCHEDULE_RUNS_TABLE: "schedule_runs",
    LEARNINGS_TABLE: "learnings",
    APPROVALS_TABLE: "approvals",
}

# 迁移互斥用的 advisory lock 键（按库生效；取字符串哈希，避免手工维护魔数）。
LOCK_KEY_TEXT = "agno_v3_schema_migration"


# ---------------------------------------------------------------------------
# 运行参数与执行器
# ---------------------------------------------------------------------------


@dataclass
class MigrationOptions:
    """迁移运行参数。"""

    schema: str = DEFAULT_SCHEMA
    dry_run: bool = False
    stamp_versions: bool = True
    cleanup_unfinished_metrics: bool = True


@dataclass
class StepResult:
    """单个迁移步骤的结果，用于汇总输出。"""

    name: str
    applied: bool = False
    skipped: bool = False
    detail: str = ""
    error: Optional[str] = None

    @property
    def status(self) -> str:
        """OK / SKIP / FAIL，供汇总表打印。"""
        if self.error:
            return "FAIL"
        return "OK" if self.applied else "SKIP"


class Runner:
    """DDL 执行器：真实执行时每条语句一个事务，``--dry-run`` 时只打印不执行。

    每条语句独立事务是刻意的：单条 DDL 失败只回滚它自己，也不会让后续语句落进
    "当前事务已被中止"的 Postgres 状态（框架的 v3_0_0 迁移为此用 savepoint，
    这里用更简单的"一语句一事务"达到同样效果）。脚本整体幂等，失败后修好重跑即可。
    """

    def __init__(self, engine: Engine, dry_run: bool) -> None:
        self.engine = engine
        self.dry_run = dry_run

    def execute(self, sql: str, params: Optional[dict] = None) -> None:
        """执行（或打印）一条语句。"""
        if self.dry_run:
            suffix = f"   -- params={params}" if params else ""
            print(f"-- [dry-run] {sql}{suffix}")
            return
        logger.info("执行: %s", sql)
        with self.engine.begin() as conn:
            conn.execute(text(sql), params or {})

    def execute_all(self, statements: Sequence[str]) -> None:
        """按顺序执行一组语句（各自独立事务）。"""
        for sql in statements:
            self.execute(sql)


# ---------------------------------------------------------------------------
# catalog 查询（只读）
# ---------------------------------------------------------------------------


def _quote(engine: Engine, name: str) -> str:
    """按方言引用标识符。"""
    return engine.dialect.identifier_preparer.quote(name)


def _full_table(engine: Engine, schema: str, table: str) -> str:
    """返回 schema.table 的全限定名（已引用）。"""
    return f"{_quote(engine, schema)}.{_quote(engine, table)}"


def _table_exists(engine: Engine, schema: str, table: str) -> bool:
    """表是否存在于给定 schema。"""
    with engine.connect() as conn:
        return (
            conn.execute(
                text(
                    "SELECT 1 FROM information_schema.tables "
                    "WHERE table_schema = :schema AND table_name = :table"
                ),
                {"schema": schema, "table": table},
            ).scalar()
            is not None
        )


def _column_exists(engine: Engine, schema: str, table: str, column: str) -> bool:
    """列是否存在于给定表。"""
    with engine.connect() as conn:
        return (
            conn.execute(
                text(
                    "SELECT 1 FROM information_schema.columns "
                    "WHERE table_schema = :schema AND table_name = :table AND column_name = :column"
                ),
                {"schema": schema, "table": table, "column": column},
            ).scalar()
            is not None
        )


def _column_default(engine: Engine, schema: str, table: str, column: str) -> Optional[str]:
    """列默认值表达式；无默认值返回 None。"""
    with engine.connect() as conn:
        return conn.execute(
            text(
                "SELECT column_default FROM information_schema.columns "
                "WHERE table_schema = :schema AND table_name = :table AND column_name = :column"
            ),
            {"schema": schema, "table": table, "column": column},
        ).scalar()


def _index_columns(engine: Engine, schema: str, table: str, index: str) -> list[str]:
    """索引覆盖的列（按索引内的顺序）；索引不存在返回空列表。

    Postgres 会把超过 63 字节的标识符截断，查索引名前先按同样规则截断。
    """
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                "SELECT a.attname FROM pg_class t "
                "JOIN pg_namespace n ON n.oid = t.relnamespace "
                "JOIN pg_index ix ON ix.indrelid = t.oid "
                "JOIN pg_class i ON i.oid = ix.indexrelid "
                "JOIN unnest(ix.indkey) WITH ORDINALITY AS k(attnum, ord) ON true "
                "JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum "
                "WHERE n.nspname = :schema AND t.relname = :table AND i.relname = :index "
                "ORDER BY k.ord"
            ),
            {"schema": schema, "table": table, "index": index[:63]},
        ).fetchall()
    return [row[0] for row in rows]


def _index_exists(
    engine: Engine, schema: str, table: str, index: str, columns: Optional[Sequence[str]] = None
) -> bool:
    """索引是否存在；给了 ``columns`` 时还要求列集合完全一致。"""
    found = _index_columns(engine, schema, table, index)
    if not found:
        return False
    return columns is None or sorted(found) == sorted(columns)


def _unique_indexes(engine: Engine, schema: str, table: str) -> dict[str, list[str]]:
    """表上所有唯一索引的 ``{索引名: [列]}``。"""
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                "SELECT i.relname, a.attname FROM pg_class t "
                "JOIN pg_namespace n ON n.oid = t.relnamespace "
                "JOIN pg_index ix ON ix.indrelid = t.oid "
                "JOIN pg_class i ON i.oid = ix.indexrelid "
                "JOIN unnest(ix.indkey) WITH ORDINALITY AS k(attnum, ord) ON true "
                "JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum "
                "WHERE n.nspname = :schema AND t.relname = :table AND ix.indisunique "
                "ORDER BY i.relname, k.ord"
            ),
            {"schema": schema, "table": table},
        ).fetchall()
    result: dict[str, list[str]] = {}
    for index_name, column in rows:
        result.setdefault(index_name, []).append(column)
    return result


def _estimated_rows(engine: Engine, schema: str, table: str) -> Optional[int]:
    """表的估算行数（pg_class.reltuples，纯 catalog 读，不扫描表）。"""
    with engine.connect() as conn:
        value = conn.execute(
            text(
                "SELECT c.reltuples::bigint FROM pg_class c "
                "JOIN pg_namespace n ON n.oid = c.relnamespace "
                "WHERE n.nspname = :schema AND c.relname = :table"
            ),
            {"schema": schema, "table": table},
        ).scalar()
    return int(value) if value is not None else None


def _has_foreign_key(engine: Engine, schema: str, table: str, column: str, ref_table: str) -> bool:
    """表上是否存在"某列指向 ref_table"的外键。"""
    with engine.connect() as conn:
        return (
            conn.execute(
                text(
                    "SELECT 1 FROM pg_constraint con "
                    "JOIN pg_class rel ON rel.oid = con.conrelid "
                    "JOIN pg_namespace n ON n.oid = rel.relnamespace "
                    "JOIN pg_class ref ON ref.oid = con.confrelid "
                    "JOIN pg_attribute att ON att.attrelid = rel.oid AND att.attnum = ANY(con.conkey) "
                    "WHERE con.contype = 'f' AND n.nspname = :schema "
                    "AND rel.relname = :table AND ref.relname = :ref_table AND att.attname = :column"
                ),
                {"schema": schema, "table": table, "column": column, "ref_table": ref_table},
            ).scalar()
            is not None
        )


# ---------------------------------------------------------------------------
# DDL 生成与执行辅助
# ---------------------------------------------------------------------------


def _create_index_sql(engine: Engine, schema: str, table: str, index: str, columns: Sequence[str]) -> str:
    """生成 CREATE INDEX IF NOT EXISTS。"""
    column_list = ", ".join(_quote(engine, column) for column in columns)
    return (
        f"CREATE INDEX IF NOT EXISTS {_quote(engine, index)} "
        f"ON {_full_table(engine, schema, table)} ({column_list})"
    )


def _ensure_indexes(
    runner: Runner,
    engine: Engine,
    schema: str,
    table: str,
    specs: Sequence[tuple[str, Sequence[str]]],
    planned_columns: Sequence[str] = (),
) -> list[str]:
    """为缺失的索引建索引，返回补建的索引名列表。

    索引引用的列在当前表里不存在时跳过（对齐框架迁移的容错：复合索引可能引用 v3 才有的列）。
    ``planned_columns`` 是本步骤里刚由 ALTER 加上的列：``--dry-run`` 下 DDL 并未真正执行，
    按"已存在"处理才能把后续索引语句也演练出来；真实执行时这些列此时已经存在，传了也无影响。
    """
    planned = set(planned_columns)
    created: list[str] = []
    for index, columns in specs:
        missing = [
            column
            for column in columns
            if column not in planned and not _column_exists(engine, schema, table, column)
        ]
        if missing:
            logger.warning("跳过索引 %s：%s.%s 缺少列 %s", index, schema, table, ", ".join(missing))
            continue
        if _index_exists(engine, schema, table, index, columns):
            continue
        runner.execute(_create_index_sql(engine, schema, table, index, columns))
        created.append(index)
    return created


def _runs_table_statements(engine: Engine, schema: str) -> list[str]:
    """v3 agno_runs 的建表语句：字段、类型、约束名与索引名都与 agno 建表结果一致。"""
    table = _full_table(engine, schema, RUNS_TABLE)
    sessions = _full_table(engine, schema, SESSIONS_TABLE)
    statements = [
        f"CREATE TABLE IF NOT EXISTS {table} ("
        "run_id VARCHAR NOT NULL, "
        "session_id VARCHAR NOT NULL, "
        "run_type VARCHAR NOT NULL, "
        "agent_id VARCHAR, "
        "team_id VARCHAR, "
        "workflow_id VARCHAR, "
        "user_id VARCHAR, "
        "parent_run_id VARCHAR, "
        "status VARCHAR, "
        "run_index BIGINT, "
        "run_data JSONB NOT NULL, "
        "created_at BIGINT NOT NULL, "
        "updated_at BIGINT, "
        f"CONSTRAINT {_quote(engine, RUNS_TABLE + '_pkey')} PRIMARY KEY (run_id), "
        f"CONSTRAINT {_quote(engine, RUNS_TABLE + '_session_id_fkey')} "
        f"FOREIGN KEY (session_id) REFERENCES {sessions} (session_id) ON DELETE CASCADE)",
    ]
    statements.extend(
        _create_index_sql(engine, schema, RUNS_TABLE, index, columns) for index, columns in RUNS_INDEXES
    )
    return statements


def _versions_table_statements(engine: Engine, schema: str) -> list[str]:
    """v3 agno_schema_versions 的建表语句（仅在表缺失时兜底使用）。"""
    table = _full_table(engine, schema, VERSIONS_TABLE)
    return [
        f"CREATE TABLE IF NOT EXISTS {table} ("
        "table_name VARCHAR NOT NULL, "
        "version VARCHAR NOT NULL, "
        "created_at VARCHAR NOT NULL, "
        "updated_at VARCHAR, "
        f"CONSTRAINT {_quote(engine, VERSIONS_TABLE + '_pkey')} PRIMARY KEY (table_name))",
        _create_index_sql(engine, schema, VERSIONS_TABLE, f"idx_{VERSIONS_TABLE}_created_at", ["created_at"]),
    ]


def _is_duplicate_key_error(exc: Exception) -> bool:
    """判断异常是否为"唯一索引/约束冲突"（存量重复数据），而不是连接类故障。"""
    original = getattr(exc, "orig", exc)
    sqlstate = getattr(original, "sqlstate", None) or getattr(original, "pgcode", None)
    if sqlstate == "23505":  # unique_violation
        return True
    return "duplicate key" in str(original).lower() or "unique" in str(original).lower()


# ---------------------------------------------------------------------------
# 迁移步骤
# ---------------------------------------------------------------------------


def _step_runs_table(runner: Runner, engine: Engine, schema: str) -> StepResult:
    """新建 agno_runs 空表（不搬运任何 runs 数据）。"""
    name = f"新建 {schema}.{RUNS_TABLE}（空表）"
    if not _table_exists(engine, schema, RUNS_TABLE):
        runner.execute_all(_runs_table_statements(engine, schema))
        return StepResult(name, applied=True, detail="建表（含外键与 9 个索引），不涉及 runs 数据")

    # 表已存在（重跑，或框架已按需建过）：只补缺失的索引，不动数据。
    created = _ensure_indexes(runner, engine, schema, RUNS_TABLE, RUNS_INDEXES)
    if created:
        return StepResult(name, applied=True, detail=f"表已存在，补建索引 {', '.join(created)}")
    return StepResult(name, skipped=True, detail="表与索引均已存在")


def _step_user_id_column(runner: Runner, engine: Engine, schema: str, table: str) -> StepResult:
    """给一张表补 user_id 列、单列索引与 v3 声明的 user_id 复合索引。"""
    name = f"{schema}.{table} 补 user_id"
    if not _table_exists(engine, schema, table):
        return StepResult(name, skipped=True, detail="表不存在（框架会按 v3 schema 按需创建）")

    full_table = _full_table(engine, schema, table)
    actions: list[str] = []
    if not _column_exists(engine, schema, table, "user_id"):
        runner.execute(
            f"ALTER TABLE {full_table} ADD COLUMN IF NOT EXISTS user_id {USER_ID_COLUMN_DDL[table]}"
        )
        actions.append("加列 user_id")

    created = _ensure_indexes(
        runner, engine, schema, table, [(f"idx_{table}_user_id", ["user_id"])], planned_columns=["user_id"]
    )
    created += _ensure_indexes(
        runner,
        engine,
        schema,
        table,
        USER_ID_COMPOSITE_INDEXES.get(table, []),
        planned_columns=["user_id"],
    )
    if created:
        actions.append(f"建索引 {', '.join(created)}")

    if not actions:
        return StepResult(name, skipped=True, detail="列与索引均已存在")
    return StepResult(name, applied=True, detail="；".join(actions))


def _legacy_metrics_unique_names(engine: Engine, schema: str, table: str) -> list[str]:
    """仍在 (date, aggregation_period) 两列上的唯一索引名（按列集合而不是名字查找）。"""
    wanted = sorted(METRICS_LEGACY_UNIQUE_COLUMNS)
    return sorted(
        index for index, columns in _unique_indexes(engine, schema, table).items() if sorted(columns) == wanted
    )


def _swap_metrics_unique_key(runner: Runner, engine: Engine, schema: str, table: str) -> bool:
    """把 metrics 的唯一键换成 (user_id, date, aggregation_period)，返回是否有改动。

    先建新键再删旧键：表在任意时刻都至少带着一个唯一键。旧键按两种方式各删一次，因为
    Postgres 不允许 DROP INDEX 删约束拥有的索引，而 DROP CONSTRAINT 又看不到手工建的索引。
    """
    full_table = _full_table(engine, schema, table)
    changed = False

    unique_name = f"{table}_{METRICS_UNIQUE_SUFFIX}"
    unique_columns = ["user_id", *METRICS_LEGACY_UNIQUE_COLUMNS]
    if not _index_exists(engine, schema, table, unique_name, unique_columns):
        runner.execute(
            f"ALTER TABLE {full_table} ADD CONSTRAINT {_quote(engine, unique_name)} "
            f"UNIQUE ({', '.join(_quote(engine, column) for column in unique_columns)})"
        )
        changed = True

    for legacy_name in _legacy_metrics_unique_names(engine, schema, table):
        logger.info("-- 删除 %s 上的旧唯一键 %s", table, legacy_name)
        runner.execute(f"ALTER TABLE {full_table} DROP CONSTRAINT IF EXISTS {_quote(engine, legacy_name)}")
        runner.execute(f"DROP INDEX IF EXISTS {_quote(engine, schema)}.{_quote(engine, legacy_name)}")
        changed = True

    return changed


def _metrics_unfinished_rows(
    engine: Engine, schema: str, table: str, user_id_present: bool
) -> tuple[Optional[object], int]:
    """返回（最新日期, 该日期上"未完成且无归属"的行数）；无需清理时返回 (None, 0)。

    该行加完 user_id 后归属为空串，按用户重算 metrics 时永远不会被覆盖，会让这一天被重复计入。
    只处理"最新且晚于所有已完成日期"的那一天，也就是重算一定会重新生成的那一天。
    ``user_id_present`` 为假时（``--dry-run`` 下列还没真正加上）整天的未完成行都算无归属。
    """
    full_table = _full_table(engine, schema, table)
    ownership_filter = "AND (user_id = '' OR user_id IS NULL) " if user_id_present else ""
    with engine.connect() as conn:
        last_completed = conn.execute(text(f"SELECT MAX(date) FROM {full_table} WHERE completed = true")).scalar()
        newest = conn.execute(text(f"SELECT MAX(date) FROM {full_table}")).scalar()
        if newest is None or (last_completed is not None and newest <= last_completed):
            return None, 0
        count = conn.execute(
            text(
                f"SELECT COUNT(*) FROM {full_table} WHERE completed = false "
                f"{ownership_filter}AND date = :newest"
            ),
            {"newest": newest},
        ).scalar()
    return newest, int(count or 0)


def _step_metrics(runner: Runner, engine: Engine, schema: str, options: MigrationOptions) -> StepResult:
    """metrics 的 user_id 列与唯一键迁移（唯一一个 NOT NULL 的 user_id）。"""
    name = f"{schema}.{METRICS_TABLE} 补 user_id 并换唯一键"
    table = METRICS_TABLE
    if not _table_exists(engine, schema, table):
        return StepResult(name, skipped=True, detail="表不存在（框架会按 v3 schema 按需创建）")

    full_table = _full_table(engine, schema, table)
    actions: list[str] = []

    column_added = False
    if not _column_exists(engine, schema, table, "user_id"):
        runner.execute(
            f"ALTER TABLE {full_table} ADD COLUMN IF NOT EXISTS user_id {USER_ID_COLUMN_DDL[table]}"
        )
        column_added = True
        actions.append("加列 user_id NOT NULL DEFAULT ''")

    key_swapped = _swap_metrics_unique_key(runner, engine, schema, table)
    if key_swapped:
        actions.append(f"唯一键换为 {table}_{METRICS_UNIQUE_SUFFIX}")

    created = _ensure_indexes(
        runner, engine, schema, table, [(f"idx_{table}_user_id", ["user_id"])], planned_columns=["user_id"]
    )
    if created:
        actions.append(f"建索引 {', '.join(created)}")

    # 过渡用的默认值必须去掉：v3 schema 里该列没有默认值，留着会让后续写入静默拿到空串归属。
    if _column_default(engine, schema, table, "user_id") is not None:
        runner.execute(f"ALTER TABLE {full_table} ALTER COLUMN user_id DROP DEFAULT")
        actions.append("去掉 user_id 默认值")

    # 只在真正发生归属/唯一键切换时才清理，和框架迁移一致（纯重跑不动当天的桶）。
    if options.cleanup_unfinished_metrics and (column_added or key_swapped):
        # 这里查的是"列此刻是否真的存在"：dry-run 下列还没加上，此时该天所有未完成行都算无归属，
        # 与加列（DEFAULT '' 回填存量行）之后的判定结果一致。
        user_id_present = _column_exists(engine, schema, table, "user_id")
        newest, count = _metrics_unfinished_rows(engine, schema, table, user_id_present)
        if newest is not None and count:
            sql = (
                f"DELETE FROM {full_table} WHERE completed = false "
                f"AND (user_id = '' OR user_id IS NULL) AND date = '{newest}'"
            )
            runner.execute(sql)
            actions.append(f"清理未完成的最新一天 metrics（{newest}，{count} 行）")

    if not actions:
        return StepResult(name, skipped=True, detail="列、唯一键与索引均已符合 v3")
    return StepResult(name, applied=True, detail="；".join(actions))


def _step_schedules(runner: Runner, engine: Engine, schema: str) -> StepResult:
    """schedules 的 provenance 列与"按 owner 名字唯一"的部分唯一索引。"""
    name = f"{schema}.{SCHEDULES_TABLE} 补溯源列与唯一索引"
    table = SCHEDULES_TABLE
    if not _table_exists(engine, schema, table):
        return StepResult(name, skipped=True, detail="表不存在（框架会按 v3 schema 按需创建）")

    full_table = _full_table(engine, schema, table)
    actions: list[str] = []

    added_columns = [
        column for column in SCHEDULE_PROVENANCE_COLUMNS if not _column_exists(engine, schema, table, column)
    ]
    for column in added_columns:
        runner.execute(f"ALTER TABLE {full_table} ADD COLUMN IF NOT EXISTS {_quote(engine, column)} VARCHAR")
    if added_columns:
        actions.append(f"加列 {', '.join(added_columns)}")

    created = _ensure_indexes(
        runner,
        engine,
        schema,
        table,
        [(f"idx_{table}_{column}", [column]) for column in SCHEDULE_PROVENANCE_INDEXED],
        planned_columns=added_columns,
    )
    if created:
        actions.append(f"建索引 {', '.join(created)}")

    # 按 owner 的部分唯一索引：NULL 在唯一索引里互不相等，所以"无归属"单独一条。
    # 存量重名会让 CREATE UNIQUE INDEX 失败——必须报出来（不清掉重名无法自愈），但不阻断其它步骤。
    duplicate_indexes: list[str] = []
    backstop_indexes = [
        (f"{table}_uq_user_name", f"({_quote(engine, 'user_id')}, {_quote(engine, 'name')})", "user_id IS NOT NULL"),
        (f"{table}_uq_unowned_name", f"({_quote(engine, 'name')})", "user_id IS NULL"),
    ]
    for index, columns_sql, predicate in backstop_indexes:
        if _index_exists(engine, schema, table, index):
            continue
        try:
            runner.execute(f"CREATE UNIQUE INDEX {_quote(engine, index)} ON {full_table} {columns_sql} WHERE {predicate}")
        except Exception as exc:  # noqa: BLE001 - 需要区分"存量重名"与其它故障
            if not _is_duplicate_key_error(exc):
                raise
            duplicate_indexes.append(index)
            logger.error(
                "无法创建唯一索引 %s：%s.%s 存在同一 owner 下的重名记录。请先清理重名"
                "（router 只在创建时校验唯一性，这些是历史数据），再重跑本脚本。",
                index,
                schema,
                table,
            )
        else:
            actions.append(f"建唯一索引 {index}")

    detail = "；".join(actions)
    if duplicate_indexes:
        return StepResult(
            name,
            applied=bool(actions),
            detail=detail,
            error=f"存在重名导致唯一索引创建失败：{', '.join(duplicate_indexes)}",
        )
    if not actions:
        return StepResult(name, skipped=True, detail="列与索引均已符合 v3")
    return StepResult(name, applied=True, detail=detail)


def _step_stamp_versions(runner: Runner, engine: Engine, schema: str) -> StepResult:
    """把相关表的 schema 版本戳推进到 3.0.0，避免框架再次触发 v3.0.0 迁移（含 runs 搬运）。"""
    name = f"{schema}.{VERSIONS_TABLE} 版本戳 → {TARGET_VERSION}"
    if not _table_exists(engine, schema, VERSIONS_TABLE):
        logger.warning("%s.%s 不存在，按 v3 schema 新建", schema, VERSIONS_TABLE)
        runner.execute_all(_versions_table_statements(engine, schema))

    full_table = _full_table(engine, schema, VERSIONS_TABLE)
    timestamp = datetime.now().isoformat()
    for table in STAMPED_TABLES:
        runner.execute(
            f"INSERT INTO {full_table} (table_name, version, created_at, updated_at) "
            "VALUES (:table_name, :version, :created_at, :updated_at) "
            "ON CONFLICT (table_name) DO UPDATE SET version = EXCLUDED.version, updated_at = EXCLUDED.updated_at",
            {
                "table_name": table,
                "version": TARGET_VERSION,
                "created_at": timestamp,
                "updated_at": timestamp,
            },
        )
    existing = [table for table in STAMPED_TABLES if _table_exists(engine, schema, table)]
    return StepResult(
        name,
        applied=True,
        detail=f"{len(STAMPED_TABLES)} 张表已戳记（其中 {len(existing)} 张已存在；表不存在也戳记，与框架行为一致）",
    )


# ---------------------------------------------------------------------------
# 校验
# ---------------------------------------------------------------------------


def _verify_columns_with_agno(engine: Engine, schema: str) -> list[str]:
    """用 agno 3.x 自己的 schema 定义校验各表列是否齐全（等价于框架的 ``is_valid_table``）。"""
    try:
        from agno.db.postgres.utils import is_valid_table
    except Exception as exc:  # noqa: BLE001 - agno 不可用时降级为跳过
        logger.warning("无法导入 agno 的校验工具（%s），跳过与 agno v3 schema 的逐表列校验", exc)
        return []

    problems: list[str] = []
    for table, table_type in VERIFY_TARGETS.items():
        if not _table_exists(engine, schema, table):
            logger.info("[校验] %s.%s 不存在，跳过（框架会按需创建）", schema, table)
            continue
        try:
            if is_valid_table(engine, table, table_type, schema):
                logger.info("[校验] %s.%s 的列与 agno v3 schema 一致", schema, table)
            else:
                problems.append(f"{schema}.{table} 缺少 agno v3 schema 要求的列")
        except Exception as exc:  # noqa: BLE001 - 校验异常只记录，不影响迁移结果
            problems.append(f"{schema}.{table} 校验异常: {exc}")
    return problems


def _verify_migration_shape(engine: Engine, schema: str) -> list[str]:
    """校验迁移关键点：runs 表、旧 runs 列、metrics 唯一键、schedules 唯一索引。"""
    problems: list[str] = []

    if _table_exists(engine, schema, RUNS_TABLE):
        if _has_foreign_key(engine, schema, RUNS_TABLE, "session_id", SESSIONS_TABLE):
            logger.info("[校验] %s.%s 存在，且外键指向 %s", schema, RUNS_TABLE, SESSIONS_TABLE)
        else:
            problems.append(f"{schema}.{RUNS_TABLE} 缺少指向 {schema}.{SESSIONS_TABLE}(session_id) 的外键")
    else:
        problems.append(f"{schema}.{RUNS_TABLE} 不存在")

    # 旧列必须还在：它承载着尚未搬运的历史 runs，是当前读取路径的数据来源。
    if _column_exists(engine, schema, SESSIONS_TABLE, "runs"):
        logger.info("[校验] %s.%s.runs 旧列仍在（历史 runs 未搬运，由框架读取时合并）", schema, SESSIONS_TABLE)
    else:
        problems.append(f"{schema}.{SESSIONS_TABLE}.runs 旧列不存在：历史 runs 已无处可读")

    if _table_exists(engine, schema, METRICS_TABLE):
        unique_name = f"{METRICS_TABLE}_{METRICS_UNIQUE_SUFFIX}"
        if _index_exists(engine, schema, METRICS_TABLE, unique_name, ["user_id", *METRICS_LEGACY_UNIQUE_COLUMNS]):
            logger.info("[校验] %s.%s 的唯一键为 %s", schema, METRICS_TABLE, unique_name)
        else:
            problems.append(f"{schema}.{METRICS_TABLE} 缺少 v3 唯一键 {unique_name}")
        if _legacy_metrics_unique_names(engine, schema, METRICS_TABLE):
            problems.append(f"{schema}.{METRICS_TABLE} 仍存在旧唯一键 (date, aggregation_period)")

    if _table_exists(engine, schema, SCHEDULES_TABLE):
        for index in (f"{SCHEDULES_TABLE}_uq_user_name", f"{SCHEDULES_TABLE}_uq_unowned_name"):
            if _index_exists(engine, schema, SCHEDULES_TABLE, index):
                logger.info("[校验] %s.%s 的唯一索引 %s 存在", schema, SCHEDULES_TABLE, index)
            else:
                problems.append(f"{schema}.{SCHEDULES_TABLE} 缺少唯一索引 {index}（存量重名需人工清理）")

    return problems


# ---------------------------------------------------------------------------
# 引擎与锁
# ---------------------------------------------------------------------------


def _normalize_db_url(db_url: str) -> str:
    """把异步/缺省驱动名统一成同步 psycopg 驱动（项目依赖里只有 psycopg 3，没有 psycopg2）。"""
    for async_driver in ("postgresql+psycopg_async://", "postgresql+asyncpg://"):
        if db_url.startswith(async_driver):
            return "postgresql+psycopg://" + db_url[len(async_driver) :]
    if db_url.startswith("postgresql://"):
        return "postgresql+psycopg://" + db_url[len("postgresql://") :]
    return db_url


def _engine_options(lock_timeout: float, statement_timeout: float) -> dict[str, Any]:
    """所有连接统一的锁/语句超时（连接级 GUC，随连接生效）。"""
    return {
        "connect_args": {
            "options": (
                f"-c lock_timeout={int(lock_timeout * 1000)} "
                f"-c statement_timeout={int(statement_timeout * 1000)}"
            )
        },
        "pool_pre_ping": True,
    }


def _create_engine(db_url: str, lock_timeout: float, statement_timeout: float) -> Engine:
    """创建迁移用的同步引擎。"""
    return create_engine(_normalize_db_url(db_url), **_engine_options(lock_timeout, statement_timeout))


@contextmanager
def _advisory_lock(lock_engine: Engine, key_text: str) -> Iterator[bool]:
    """尝试获取会话级 advisory lock，退出时显式释放。

    单独用一个 AUTOCOMMIT 引擎持有该连接：一是会话级锁不能被事务结束自动释放，
    二是把 AUTOCOMMIT 隔离级别限制在这个专用引擎里，不会影响主引擎事务的语义。
    """
    with lock_engine.connect() as conn:
        acquired = conn.execute(
            text("SELECT pg_try_advisory_lock(CAST(hashtext(:key) AS bigint))"), {"key": key_text}
        ).scalar()
        try:
            yield bool(acquired)
        finally:
            conn.execute(text("SELECT pg_advisory_unlock(CAST(hashtext(:key) AS bigint))"), {"key": key_text})


# ---------------------------------------------------------------------------
# 入口
# ---------------------------------------------------------------------------


def _collect_steps(
    runner: Runner, engine: Engine, options: MigrationOptions
) -> list[tuple[str, Callable[[], StepResult]]]:
    """构造结构迁移步骤列表；版本戳由入口在迁移及校验成功后单独推进。"""
    schema = options.schema
    steps: list[tuple[str, Callable[[], StepResult]]] = [
        (f"{schema}.{RUNS_TABLE}", lambda: _step_runs_table(runner, engine, schema)),
        (EVAL_TABLE, lambda: _step_user_id_column(runner, engine, schema, EVAL_TABLE)),
        (COMPONENTS_TABLE, lambda: _step_user_id_column(runner, engine, schema, COMPONENTS_TABLE)),
        (KNOWLEDGE_TABLE, lambda: _step_user_id_column(runner, engine, schema, KNOWLEDGE_TABLE)),
        (SCHEDULE_RUNS_TABLE, lambda: _step_user_id_column(runner, engine, schema, SCHEDULE_RUNS_TABLE)),
        (SCHEDULES_TABLE, lambda: _step_user_id_column(runner, engine, schema, SCHEDULES_TABLE)),
        (METRICS_TABLE, lambda: _step_metrics(runner, engine, schema, options)),
        (SCHEDULES_TABLE, lambda: _step_schedules(runner, engine, schema)),
    ]
    return steps


def _run_migration(runner: Runner, engine: Engine, options: MigrationOptions) -> list[StepResult]:
    """按顺序执行结构迁移步骤，单步失败只记录不中断（便于一次看到所有问题）。"""
    results: list[StepResult] = []
    for name, step in _collect_steps(runner, engine, options):
        try:
            results.append(step())
        except Exception as exc:  # noqa: BLE001 - 单步失败不应吞掉后续步骤
            logger.exception("步骤 %s 执行失败", name)
            results.append(StepResult(name=name, error=f"{type(exc).__name__}: {exc}"))
    return results


def _print_summary(results: Sequence[StepResult], problems: Sequence[str], dry_run: bool) -> None:
    """打印迁移步骤汇总与校验问题。"""
    print("")
    print("=" * 100)
    if dry_run:
        print("迁移步骤汇总（dry-run：以下 SQL 只打印未执行，数据库未被修改）")
    else:
        print("迁移步骤汇总")
    print("=" * 100)
    for result in results:
        print(f"[{result.status:<4}] {result.name}")
        if result.detail:
            print(f"         {result.detail}")
        if result.error:
            print(f"         错误: {result.error}")
    print("-" * 100)
    if problems:
        print(f"校验发现问题 {len(problems)} 项：")
        for problem in problems:
            print(f"  - {problem}")
    else:
        print("校验未发现问题。")
    print("=" * 100)


def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="agno_v3_schema_migration",
        description=(
            "把 agno 2.6.20 的 PostgreSQL schema 迁移到 agno v3（3.0.0+）：只做表结构变更，"
            "不搬运 agno_sessions.runs 里的历史 runs 数据。"
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
示例（工作目录 src/）:
  PGDB_URL="postgresql://user:pass@host:5432/db" python -m db.scripts.agno_v3_schema_migration --dry-run
  PGDB_URL=... python -m db.scripts.agno_v3_schema_migration
  PGDB_URL=... python -m db.scripts.agno_v3_schema_migration --verify-only
  PGDB_URL=... python -m db.scripts.agno_v3_schema_migration --schema public --lock-timeout 30
""",
    )
    parser.add_argument("--db-url", default=None, help=f"数据库连接串（默认取环境变量 {ENV_PGDB_URL}）")
    parser.add_argument("--schema", default=DEFAULT_SCHEMA, help=f"agno 表所在 schema（默认: {DEFAULT_SCHEMA}）")
    parser.add_argument("--dry-run", action="store_true", help="只打印将要执行的 SQL，不修改数据库")
    parser.add_argument("--verify-only", action="store_true", help="不执行迁移，只做结构与一致性校验")
    parser.add_argument("--no-stamp", action="store_true", help=f"不把 schema 版本戳推进到 {TARGET_VERSION}")
    parser.add_argument(
        "--skip-metrics-cleanup",
        action="store_true",
        help="不清理 metrics 中「未完成的最新一天」（框架迁移会清理，以便该天按用户重算）",
    )
    parser.add_argument(
        "--lock-timeout",
        type=float,
        default=5.0,
        help="获取表锁的等待上限（秒），超时即失败而非排队阻塞业务（默认: 5）",
    )
    parser.add_argument(
        "--statement-timeout",
        type=float,
        default=0.0,
        help="单条语句执行上限（秒），0 表示不限制（默认: 0）",
    )
    parser.add_argument("--verbose", "-v", action="store_true", help="打印 DEBUG 日志")
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    """脚本入口，返回退出码：0 成功 / 1 有步骤或校验失败 / 2 未抢到迁移锁 / 3 参数或连接错误。"""
    args = _build_arg_parser().parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )

    db_url = args.db_url or os.environ.get(ENV_PGDB_URL)
    if not db_url:
        logger.error("未提供数据库连接串：请用 --db-url 或设置环境变量 %s", ENV_PGDB_URL)
        return 3

    try:
        engine = _create_engine(db_url, args.lock_timeout, args.statement_timeout)
        if engine.dialect.name != "postgresql":
            logger.error("本脚本只支持 PostgreSQL，当前方言: %s", engine.dialect.name)
            engine.dispose()
            return 3
        # 锁用独立 AUTOCOMMIT 引擎：不与主引擎的隔离级别互相影响。
        lock_engine = create_engine(
            _normalize_db_url(db_url),
            isolation_level="AUTOCOMMIT",
            **_engine_options(args.lock_timeout, args.statement_timeout),
        )
    except Exception as exc:  # noqa: BLE001 - 连接串非法时给出可读错误
        logger.error("创建数据库引擎失败: %s", exc)
        return 3

    options = MigrationOptions(
        schema=args.schema,
        dry_run=args.dry_run,
        stamp_versions=not args.no_stamp,
        cleanup_unfinished_metrics=not args.skip_metrics_cleanup,
    )

    try:
        with _advisory_lock(lock_engine, LOCK_KEY_TEXT) as acquired:
            if not acquired:
                logger.error("未获取到迁移锁（另一个迁移实例正在执行），本次退出")
                return 2

            rows_before = _estimated_rows(engine, options.schema, SESSIONS_TABLE)
            logger.info(
                "开始迁移: schema=%s dry_run=%s verify_only=%s；%s.%s 估算行数(reltuples)=%s（-1 表示从未 analyze）",
                options.schema,
                options.dry_run,
                args.verify_only,
                options.schema,
                SESSIONS_TABLE,
                rows_before,
            )

            # 前置守卫：sessions 表不在就说明库/schema 指错了（或本来就是空库，那也不需要本脚本）。
            # 此时继续会凭空建出一整套空表，应用随后连到空表上、看不到真实数据，属于静默事故。
            if not args.verify_only and not _table_exists(engine, options.schema, SESSIONS_TABLE):
                logger.error(
                    "未找到 %s.%s：请确认 --db-url / --schema 指向正确的 agno 库"
                    "（agno PostgresDb 默认 schema 为 %s）。空库无需本脚本，直接启动应用即可由框架按 v3 "
                    "schema 建表。",
                    options.schema,
                    SESSIONS_TABLE,
                    DEFAULT_SCHEMA,
                )
                return 3

            runner = Runner(engine, options.dry_run)
            results = [] if args.verify_only else _run_migration(runner, engine, options)
            if options.dry_run:
                # dry-run 下 DDL 只打印不执行，此刻校验到的必然是迁移前的状态，跳过以免误导。
                logger.info("dry-run：跳过迁移后校验（校验反映的是迁移前状态）")
                problems: list[str] = []
            else:
                problems = _verify_columns_with_agno(engine, options.schema)
                problems += _verify_migration_shape(engine, options.schema)

            if not args.verify_only and options.stamp_versions:
                if any(result.error for result in results) or problems:
                    results.append(
                        StepResult(
                            name=VERSIONS_TABLE,
                            skipped=True,
                            detail="结构迁移或校验未全部成功，跳过版本戳推进",
                        )
                    )
                else:
                    try:
                        results.append(_step_stamp_versions(runner, engine, options.schema))
                    except Exception as exc:  # noqa: BLE001 - 版本戳失败同样需要汇总并返回失败
                        logger.exception("步骤 %s 执行失败", VERSIONS_TABLE)
                        results.append(StepResult(name=VERSIONS_TABLE, error=f"{type(exc).__name__}: {exc}"))

            if not args.verify_only:
                rows_after = _estimated_rows(engine, options.schema, SESSIONS_TABLE)
                logger.info(
                    "%s.%s 估算行数(reltuples)=%s（迁移只做 DDL，不读写该表数据）",
                    options.schema,
                    SESSIONS_TABLE,
                    rows_after,
                )

            _print_summary(results, problems, options.dry_run)
            failed = [result for result in results if result.error]
            if failed or problems:
                logger.error("迁移未全部成功：%d 个步骤失败，%d 项校验问题", len(failed), len(problems))
                return 1
            logger.info("迁移完成，未发现问题")
            return 0
    finally:
        lock_engine.dispose()
        engine.dispose()


if __name__ == "__main__":
    raise SystemExit(main())
