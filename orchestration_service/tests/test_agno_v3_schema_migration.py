# coding=utf-8
"""``db.scripts.agno_v3_schema_migration`` 的契约测试（不连数据库）。

迁移脚本里的 DDL 是**硬编码**的（维护窗口要能在只有 sqlalchemy + psycopg 的环境里单文件运行），
因此这里把每一项硬编码都钉在**当前安装的 agno 版本自己声明的 schema** 上：

- 列名 / 类型 / 是否可空 / 外键，对 ``get_table_schema_definition`` 逐个核对；
- 索引名（含 user_id 复合索引、schedules 的部分唯一索引）按 agno 建表时的拼名规则重算后比对；
- metrics 唯一键名与列、schedules 溯源列、版本戳记的表集合，对 ``v3_0_0`` 迁移与 ``PostgresDb``
  的默认表名核对。
- 版本戳必须晚于结构迁移及校验，任一步失败均不推进版本戳。

升级 agno 后如果框架改了这些定义，本文件会失败并指出漂移点，避免脚本静默迁移出与框架不一致的表。
"""

from __future__ import annotations

from contextlib import nullcontext
from typing import Any
from unittest.mock import Mock

import pytest
from sqlalchemy.dialects import postgresql

from agno.db.migrations.versions import v3_0_0 as agno_v3_0_0
from agno.db.postgres import PostgresDb
from agno.db.postgres.schemas import get_table_schema_definition
from db.scripts import agno_v3_schema_migration as mig

# agno v3_0_0 迁移里的 table_type -> 本脚本使用的表名。
TABLE_TYPE_TO_TABLE = {
    "evals": mig.EVAL_TABLE,
    "components": mig.COMPONENTS_TABLE,
    "knowledge": mig.KNOWLEDGE_TABLE,
    "schedules": mig.SCHEDULES_TABLE,
    "schedule_runs": mig.SCHEDULE_RUNS_TABLE,
    "metrics": mig.METRICS_TABLE,
}


@pytest.fixture(scope="module")
def postgres_db() -> PostgresDb:
    """拿一个只用于取默认表名的 PostgresDb（构造期不建连接、不建表）。"""
    return PostgresDb(db_url="postgresql+psycopg://user:pass@127.0.0.1:5432/agno_schema_contract")


def _compile(column_spec: dict[str, Any]) -> str:
    """按 PostgreSQL 方言编译 agno schema 里的列类型。"""
    return column_spec["type"]().compile(dialect=postgresql.dialect())


def _agno_user_id_column_ddl(table_type: str) -> str:
    """复刻 agno ``_user_id_column_ddl``：NOT NULL 且带字符串默认值时补上默认值。"""
    column = get_table_schema_definition(table_type)["user_id"]
    column_ddl = _compile(column)
    default = column.get("default")
    if column.get("nullable") is False and isinstance(default, str):
        column_ddl = f"{column_ddl} NOT NULL DEFAULT '{default}'"
    return column_ddl


def test_table_names_match_agno_defaults(postgres_db: PostgresDb) -> None:
    """脚本里的表名必须与 agno PostgresDb 的默认表名逐一相同。"""
    assert mig.SESSIONS_TABLE == postgres_db.session_table_name
    assert mig.RUNS_TABLE == postgres_db.runs_table_name
    assert mig.MEMORY_TABLE == postgres_db.memory_table_name
    assert mig.METRICS_TABLE == postgres_db.metrics_table_name
    assert mig.EVAL_TABLE == postgres_db.eval_table_name
    assert mig.KNOWLEDGE_TABLE == postgres_db.knowledge_table_name
    assert mig.COMPONENTS_TABLE == postgres_db.components_table_name
    assert mig.LEARNINGS_TABLE == postgres_db.learnings_table_name
    assert mig.SCHEDULES_TABLE == postgres_db.schedules_table_name
    assert mig.SCHEDULE_RUNS_TABLE == postgres_db.schedule_runs_table_name
    assert mig.APPROVALS_TABLE == postgres_db.approvals_table_name
    assert mig.VERSIONS_TABLE == postgres_db.versions_table_name


def test_stamped_tables_match_migration_manager_scope(postgres_db: PostgresDb) -> None:
    """戳记集合 = MigrationManager 逐表迁移的 10 个表类型 + 建表时自戳的 runs 表。"""
    expected = {
        postgres_db.memory_table_name,
        postgres_db.session_table_name,
        postgres_db.metrics_table_name,
        postgres_db.eval_table_name,
        postgres_db.knowledge_table_name,
        postgres_db.approvals_table_name,
        postgres_db.components_table_name,
        postgres_db.schedules_table_name,
        postgres_db.schedule_runs_table_name,
        postgres_db.learnings_table_name,
        postgres_db.runs_table_name,
    }
    assert set(mig.STAMPED_TABLES) == expected


def test_runs_table_columns_match_agno_schema() -> None:
    """agno_runs 的建表语句必须逐列匹配 agno 的 runs schema。"""
    schema = get_table_schema_definition("runs")
    create_sql = mig._runs_table_statements(_FakeEngine(), mig.DEFAULT_SCHEMA)[0]  # noqa: SLF001

    for name, spec in schema.items():
        if name.startswith("_"):
            continue
        fragment = f"{name} {_compile(spec)}"
        if spec.get("nullable") is False:
            fragment += " NOT NULL"
        assert fragment in create_sql, f"runs 建表语句缺少或不匹配列定义: {fragment}"

    assert (
        f"FOREIGN KEY (session_id) REFERENCES {mig.DEFAULT_SCHEMA}.{mig.SESSIONS_TABLE} "
        "(session_id) ON DELETE CASCADE" in create_sql
    )
    assert f"CONSTRAINT {mig.RUNS_TABLE}_pkey PRIMARY KEY (run_id)" in create_sql


def test_runs_index_specs_match_agno_schema() -> None:
    """runs 的索引名与列必须与 agno 建表时生成的完全一致（名字不一致会重复建索引）。"""
    schema = get_table_schema_definition("runs")
    expected = {
        (f"idx_{mig.RUNS_TABLE}_{name}", (name,))
        for name, spec in schema.items()
        if isinstance(spec, dict) and spec.get("index")
    }
    expected |= {
        (f"idx_{mig.RUNS_TABLE}_{'_'.join(index['columns'])}", tuple(index["columns"]))
        for index in schema.get("__composite_indexes__", [])
    }
    assert {(name, tuple(columns)) for name, columns in mig.RUNS_INDEXES} == expected


def test_user_id_columns_match_agno_schema() -> None:
    """user_id 列集合与列定义（含 metrics 的 NOT NULL DEFAULT ''）必须与 agno schema 一致。"""
    expected_tables = {TABLE_TYPE_TO_TABLE[t] for t in agno_v3_0_0.USER_ID_TABLE_TYPES}
    assert set(mig.USER_ID_COLUMN_DDL) == expected_tables

    for table_type in agno_v3_0_0.USER_ID_TABLE_TYPES:
        table = TABLE_TYPE_TO_TABLE[table_type]
        assert mig.USER_ID_COLUMN_DDL[table] == _agno_user_id_column_ddl(table_type), table


def test_user_id_composite_indexes_match_agno_schema() -> None:
    """含 user_id 的复合索引名与列必须与 agno schema 声明的拼名规则一致。"""
    for table_type in agno_v3_0_0.USER_ID_TABLE_TYPES:
        table = TABLE_TYPE_TO_TABLE[table_type]
        schema = get_table_schema_definition(table_type)
        expected = [
            (f"idx_{table}_{'_'.join(index['columns'])}", list(index["columns"]))
            for index in schema.get("__composite_indexes__", [])
            if "user_id" in index["columns"]
        ]
        assert mig.USER_ID_COMPOSITE_INDEXES.get(table, []) == expected, table


def test_metrics_unique_key_matches_agno_schema() -> None:
    """metrics 的新唯一键名与列来自 agno schema，不能与旧键 (date, aggregation_period) 混同。"""
    schema = get_table_schema_definition("metrics")
    declared = [
        (f"{mig.METRICS_TABLE}_{constraint['name']}", list(constraint["columns"]))
        for constraint in schema["_unique_constraints"]
        if "user_id" in constraint["columns"]
    ]
    assert declared == [
        (f"{mig.METRICS_TABLE}_{mig.METRICS_UNIQUE_SUFFIX}", ["user_id", *mig.METRICS_LEGACY_UNIQUE_COLUMNS])
    ]


def test_schedule_provenance_matches_v3_migration() -> None:
    """schedules 溯源列与索引列必须与 agno v3_0_0 迁移声明的完全一致。"""
    assert mig.SCHEDULE_PROVENANCE_COLUMNS == agno_v3_0_0.SCHEDULE_PROVENANCE_COLUMNS
    assert mig.SCHEDULE_PROVENANCE_INDEXED == agno_v3_0_0.SCHEDULE_PROVENANCE_INDEXED
    assert mig.SCHEDULE_PROVENANCE_COLUMNS == tuple(
        name for name in get_table_schema_definition("schedules") if name.startswith(("managed_by", "target_", "created_by_", "updated_by_", "disabled_reason"))
    )
    for column in mig.SCHEDULE_PROVENANCE_INDEXED:
        assert get_table_schema_definition("schedules")[column].get("index") is True


def test_verify_targets_are_known_table_types() -> None:
    """校验用的 table_type 必须是 agno 认识的类型，否则迁移后校验会整体失效。"""
    for table, table_type in mig.VERIFY_TARGETS.items():
        assert get_table_schema_definition(table_type), f"{table} -> {table_type}"
        assert table in mig.STAMPED_TABLES


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("postgresql://u:p@h:5432/db", "postgresql+psycopg://u:p@h:5432/db"),
        ("postgresql+psycopg://u:p@h:5432/db", "postgresql+psycopg://u:p@h:5432/db"),
        ("postgresql+psycopg_async://u:p@h:5432/db", "postgresql+psycopg://u:p@h:5432/db"),
        ("postgresql+asyncpg://u:p@h:5432/db", "postgresql+psycopg://u:p@h:5432/db"),
        ("sqlite:///tmp/x.db", "sqlite:///tmp/x.db"),
    ],
)
def test_normalize_db_url_uses_sync_psycopg(raw: str, expected: str) -> None:
    """异步/缺省驱动统一转成同步 psycopg（项目只装了 psycopg 3，没有 psycopg2）。"""
    assert mig._normalize_db_url(raw) == expected  # noqa: SLF001


def test_is_duplicate_key_error() -> None:
    """只有唯一性冲突才算"存量重名"，其它故障必须继续抛出。"""

    class _UniqueViolation(Exception):
        sqlstate = "23505"

    class _ConnectionFailure(Exception):
        sqlstate = "08006"

    assert mig._is_duplicate_key_error(_UniqueViolation("boom")) is True  # noqa: SLF001
    assert mig._is_duplicate_key_error(_ConnectionFailure("boom")) is False  # noqa: SLF001

    wrapped = Exception("wrapped")
    wrapped.orig = _UniqueViolation("dup")  # type: ignore[attr-defined]
    assert mig._is_duplicate_key_error(wrapped) is True  # noqa: SLF001


class _FakeEngine:
    """只为拿到 PostgreSQL 标识符引用规则的替身引擎。"""

    dialect = postgresql.dialect()


@pytest.fixture
def migration_main(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """隔离数据库连接，保留真实入口和步骤异常处理以验证版本戳时序。"""
    engine = _FakeEngine()
    engine.dispose = Mock()
    engine.begin = Mock(side_effect=AssertionError("测试不应连接数据库"))
    lock_engine = Mock()
    events: list[str] = []

    def migrate_step() -> mig.StepResult:
        events.append("migration")
        return mig.StepResult("ddl", applied=True)

    def verify_columns(*args: Any) -> list[str]:
        events.append("columns")
        return []

    def verify_shape(*args: Any) -> list[str]:
        events.append("shape")
        return []

    def stamp_versions(*args: Any) -> mig.StepResult:
        events.append("stamp")
        return mig.StepResult(mig.VERSIONS_TABLE, applied=True)

    step = Mock(side_effect=migrate_step)
    columns = Mock(side_effect=verify_columns)
    shape = Mock(side_effect=verify_shape)
    original_stamp = mig._step_stamp_versions  # noqa: SLF001
    stamp = Mock(side_effect=stamp_versions)
    monkeypatch.setattr(mig, "_create_engine", lambda *args: engine)
    monkeypatch.setattr(mig, "create_engine", lambda *args, **kwargs: lock_engine)
    monkeypatch.setattr(mig, "_advisory_lock", lambda *args: nullcontext(True))
    monkeypatch.setattr(mig, "_estimated_rows", lambda *args: 0)
    monkeypatch.setattr(mig, "_table_exists", lambda *args: True)
    monkeypatch.setattr(mig, "_collect_steps", lambda *args: [("ddl", step)])
    monkeypatch.setattr(mig, "_verify_columns_with_agno", columns)
    monkeypatch.setattr(mig, "_verify_migration_shape", shape)
    monkeypatch.setattr(mig, "_step_stamp_versions", stamp)
    return {
        "engine": engine,
        "events": events,
        "step": step,
        "columns": columns,
        "shape": shape,
        "stamp": stamp,
        "original_stamp": original_stamp,
    }


def test_structural_steps_exclude_version_stamp() -> None:
    """版本戳不能作为普通结构迁移步骤执行。"""
    engine = _FakeEngine()
    steps = mig._collect_steps(mig.Runner(engine, dry_run=True), engine, mig.MigrationOptions())  # noqa: SLF001
    assert mig.VERSIONS_TABLE not in [name for name, _ in steps]


def test_main_stamps_only_after_migration_and_verification(migration_main: dict[str, Any]) -> None:
    """全部结构迁移及两类校验通过后才推进版本戳。"""
    assert mig.main(["--db-url", "postgresql://unused"]) == 0
    assert migration_main["events"] == ["migration", "columns", "shape", "stamp"]
    migration_main["stamp"].assert_called_once()


@pytest.mark.parametrize("failure", ["exception", "result"])
def test_main_does_not_stamp_after_step_failure(
    migration_main: dict[str, Any], failure: str, capsys: pytest.CaptureFixture[str]
) -> None:
    """结构步骤抛异常或返回失败结果时，即使校验通过也不推进版本戳。"""
    step = migration_main["step"]
    if failure == "exception":
        step.side_effect = RuntimeError("ddl failed")
    else:
        step.side_effect = None
        step.return_value = mig.StepResult("ddl", error="ddl failed")

    assert mig.main(["--db-url", "postgresql://unused"]) == 1
    migration_main["columns"].assert_called_once()
    migration_main["shape"].assert_called_once()
    migration_main["stamp"].assert_not_called()
    assert "跳过版本戳推进" in capsys.readouterr().out


@pytest.mark.parametrize("verification", ["columns", "shape"])
def test_main_does_not_stamp_after_verification_failure(
    migration_main: dict[str, Any], verification: str
) -> None:
    """任意一种迁移后校验报告问题时均不推进版本戳。"""
    verifier = migration_main[verification]
    verifier.side_effect = None
    verifier.return_value = ["schema mismatch"]

    assert mig.main(["--db-url", "postgresql://unused"]) == 1
    migration_main["stamp"].assert_not_called()


def test_main_reports_version_stamp_failure(migration_main: dict[str, Any]) -> None:
    """版本戳写入异常必须进入失败汇总，并以失败退出码返回。"""
    migration_main["stamp"].side_effect = RuntimeError("stamp failed")

    assert mig.main(["--db-url", "postgresql://unused"]) == 1
    migration_main["stamp"].assert_called_once()


@pytest.mark.parametrize("flag", ["--verify-only", "--no-stamp"])
def test_main_does_not_stamp_when_disabled(migration_main: dict[str, Any], flag: str) -> None:
    """仅校验模式及显式禁用版本戳均不触发版本戳步骤。"""
    assert mig.main(["--db-url", "postgresql://unused", flag]) == 0
    migration_main["stamp"].assert_not_called()
    migration_main["columns"].assert_called_once()
    migration_main["shape"].assert_called_once()
    if flag == "--verify-only":
        migration_main["step"].assert_not_called()
    else:
        migration_main["step"].assert_called_once()


def test_main_dry_run_only_prints_version_stamp_sql(
    migration_main: dict[str, Any], capsys: pytest.CaptureFixture[str]
) -> None:
    """演练继续展示版本戳 SQL，但不连接数据库执行或校验未落地的结构。"""
    migration_main["stamp"].side_effect = migration_main["original_stamp"]

    assert mig.main(["--db-url", "postgresql://unused", "--dry-run"]) == 0
    assert "INSERT INTO ai.agno_schema_versions" in capsys.readouterr().out
    migration_main["engine"].begin.assert_not_called()
    migration_main["columns"].assert_not_called()
    migration_main["shape"].assert_not_called()
