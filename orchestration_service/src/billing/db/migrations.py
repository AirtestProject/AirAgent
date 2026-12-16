# coding=utf-8
"""计费表建表与幂等迁移。

只做结构演进，不含业务规则与算费。``token_usage_meta`` 已废弃：代码侧不再建表、不再
读写；已有物理表保持原状，本模块不生成 ``DROP TABLE``（物理清理另行单独立项）。
"""

from __future__ import annotations

from agno.utils.log import log_info, log_warning
from sqlalchemy import inspect, text
from sqlalchemy.engine import Engine

from billing.db.schema import TABLE_DAILY, TABLE_LOG, metadata

# 已建表 / 迁移过的引擎身份集合：用 id(engine) 缓存，避免每次都向 DB 发起 metadata 检查。
_tables_created_for: set[int] = set()




def ensure_tables(engine: Engine) -> None:
    """幂等建表。

    用 id(engine) 缓存避免每次都向 DB 发起 metadata 检查。
    """
    if id(engine) in _tables_created_for:
        return
    metadata.create_all(engine, checkfirst=True)
    _tables_created_for.add(id(engine))
    # 建表完成后执行迁移，为已有表添加缺失列 / 索引。
    _migrate_log_table(engine)
    _migrate_daily_table(engine)


def _migrate_log_table(engine: Engine) -> None:
    """幂等迁移 ``token_usage_log`` 表结构。

    历史上该表无 project / email 列；为已有表补充缺失列，新表由 create_all 创建
    时已包含。

    迁移步骤（均幂等，已迁移过的表会跳过）：
      1. 补充缺失的 ``project`` / ``email`` 列（NOT NULL DEFAULT ''）。
    """

    inspector = inspect(engine)
    if not inspector.has_table(TABLE_LOG, schema=None):
        return

    existing_cols = {col["name"] for col in inspector.get_columns(TABLE_LOG)}
    for col_name in ("project", "email"):
        if col_name not in existing_cols:
            log_info(f"迁移 token_usage_log：添加 {col_name} 列")
            with engine.begin() as conn:
                conn.execute(
                    text(
                        f"ALTER TABLE {TABLE_LOG} ADD COLUMN {col_name}"
                        f" VARCHAR(255) NOT NULL DEFAULT ''"
                    )
                )
    if "cost" not in existing_cols:
        log_info("迁移 token_usage_log：添加 cost 列")
        with engine.begin() as conn:
            conn.execute(
                text(f"ALTER TABLE {TABLE_LOG} ADD COLUMN cost FLOAT NOT NULL DEFAULT 0.0")
            )
    if "is_error" not in existing_cols:
        log_info("迁移 token_usage_log：添加 is_error 列")
        with engine.begin() as conn:
            conn.execute(
                text(
                    f"ALTER TABLE {TABLE_LOG} ADD COLUMN is_error"
                    f" BOOLEAN NOT NULL DEFAULT FALSE"
                )
            )


def _migrate_daily_table(engine: Engine) -> None:
    """幂等迁移 ``token_usage_daily`` 表结构。

    历史上该表使用单一 ``user_id`` 列；现改为 ``project`` + ``email`` 两列，
    唯一索引相应从 ``(date, scope, agent_id, model_id, user_id)`` 变为
    ``(date, scope, agent_id, model_id, project, email)``。

    迁移步骤（均幂等，已迁移过的表会跳过）：
      1. 补充缺失的 ``project`` / ``email`` 列；
      2. 重建唯一索引为 v3 版本（含 project / email）；
      3. best-effort 删除遗留的 ``user_id`` 列（旧数据无法可靠回填 project/email，
         留空由下一次 force refresh 重算覆盖）。

    与 _ensure_tables 一起被调用，每次引擎注册时检查并补全表结构。
    """

    inspector = inspect(engine)
    # 检查表是否存在（初次建表时已经由 create_all 处理，不需迁移）
    if not inspector.has_table(TABLE_DAILY, schema=None):
        return

    dialect = engine.dialect.name
    existing_cols = {col["name"] for col in inspector.get_columns(TABLE_DAILY)}

    # 1. 添加 cost 列（缺失时补充）
    if "cost" not in existing_cols:
        log_info("迁移 token_usage_daily：添加 cost 列")
        with engine.begin() as conn:
            conn.execute(
                text(f"ALTER TABLE {TABLE_DAILY} ADD COLUMN cost FLOAT NOT NULL DEFAULT 0.0")
            )

    # 2. 添加 project / email 列（缺失时补充）
    for col_name in ("project", "email"):
        if col_name not in existing_cols:
            log_info(f"迁移 token_usage_daily：添加 {col_name} 列")
            with engine.begin() as conn:
                conn.execute(
                    text(
                        f"ALTER TABLE {TABLE_DAILY} ADD COLUMN {col_name}"
                        f" VARCHAR(255) NOT NULL DEFAULT ''"
                    )
                )

    # 3. 重建唯一索引：删除任何不含 project/email 的旧版本，创建 v3。
    #    旧索引可能叫 uk_token_usage_daily 或 uk_token_usage_daily_v2。
    new_uk_name = f"uk_{TABLE_DAILY}_v3"
    existing_indexes = inspector.get_indexes(TABLE_DAILY)
    has_v3 = False
    stale_index_names: list[str] = []
    for info in existing_indexes:
        idx_cols = {c.lower() for c in (info.get("column_names") or [])}
        idx_name = info.get("name")
        if not idx_name:
            continue
        if "project" in idx_cols and "email" in idx_cols:
            has_v3 = True
        elif "user_id" in idx_cols or idx_name in {
            f"uk_{TABLE_DAILY}",
            f"uk_{TABLE_DAILY}_v2",
        }:
            stale_index_names.append(idx_name)

    if not has_v3:
        log_info(f"迁移 token_usage_daily：重建唯一索引为 {new_uk_name}（含 project/email）")
        with engine.begin() as conn:
            for idx_name in stale_index_names:
                conn.execute(text(f"DROP INDEX IF EXISTS {idx_name}"))
            conn.execute(
                text(
                    f"CREATE UNIQUE INDEX {new_uk_name} ON {TABLE_DAILY}"
                    f" (date, scope, agent_id, model_id, project, email)"
                )
            )

    # 4. best-effort 删除遗留的 user_id 列。SQLite < 3.35 不支持 DROP COLUMN，
    #    失败时忽略（该列已不在唯一索引中，残留也不影响新逻辑）。
    if "user_id" in existing_cols:
        log_info("迁移 token_usage_daily：删除遗留 user_id 列")
        try:
            with engine.begin() as conn:
                conn.execute(text(f"ALTER TABLE {TABLE_DAILY} DROP COLUMN user_id"))
        except Exception:  # noqa: BLE001
            log_warning(
                "删除 token_usage_daily.user_id 列失败（可能是 SQLite 旧版本不支持 "
                "DROP COLUMN）；该列已脱离唯一索引，保留不影响新逻辑。"
            )
