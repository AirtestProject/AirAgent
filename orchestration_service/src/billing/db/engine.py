# coding=utf-8
"""计费引擎装配：全局同步引擎注册与 agno sessions 表定位。

应用启动时一次性注册项目 ``PostgresDb`` 的同一份同步引擎；不在每次写入注入回调。
只读模式（``session_readonly_app``）不建表、不记账。
"""

from __future__ import annotations

from threading import Lock

from sqlalchemy import create_engine as _create_sync_engine
from sqlalchemy.engine import Engine, make_url
from sqlalchemy.ext.asyncio import AsyncEngine

from billing.db.migrations import ensure_tables

# agno sessions 表名 / schema，报表回填时用于查询 user_id 兜底。
# 可通过 configure_sessions_table() 覆盖。
# agno PostgresDb 默认使用 "ai" schema（定义为 ``PostgresDb(db_schema="ai")``），
# 而计费表在 public schema，跨 schema 查询需要带 schema 限定。
_sessions_table_name: str = "agno_sessions"
_sessions_schema: str | None = None



def configure_sessions_table(name: str, *, schema: str | None = None) -> None:
    """设置 agno sessions 表名和 schema，供 refresh 聚合时 JOIN 获取 user_id。

    默认表名为 ``agno_sessions``，schema 为 None（走 search_path 中的第一个 schema）。
    当 agno 使用了非默认 schema（如 PostgresDb 默认 ``ai``），需要显式传入 schema。

    Args:
        name: sessions 表名。
        schema: sessions 表所在的 PostgreSQL schema（如 ``ai``）。
    """
    global _sessions_table_name, _sessions_schema
    _sessions_table_name = name
    _sessions_schema = schema


def get_sessions_table_name() -> str:
    """获取当前配置的 sessions 表名。"""
    return _sessions_table_name


def get_sessions_schema() -> str | None:
    """获取当前配置的 sessions schema。"""
    return _sessions_schema


# ---------------------------------------------------------------------------
# 引擎注册
# ---------------------------------------------------------------------------

_engine_lock = Lock()
_engine: Engine | None = None



def _extract_sync_engine(engine: Engine | AsyncEngine) -> Engine:
    """从传入的引擎提取同步 Engine。

    兼容双方：直接传入同步 Engine 时原样返回；传入 AsyncEngine 时，从其 URL
    派生一个独立同步 Engine（不用 ``sync_engine`` 属性，因为异步驱动如
    ``psycopg_async`` 创建的底层同步引擎也无法在 asyncio 上下文之外建立连接，
    会抛 ``MissingGreenlet``）。
    """
    if isinstance(engine, AsyncEngine):
        url_obj = make_url(engine.url)
        # 将异步驱动替换为同系同步驱动。
        # 注意：make_url() 返回的 drivername 是完整格式如
        # "postgresql+psycopg_async"，不是单独的 "psycopg_async"。
        drivername = str(url_obj.drivername)
        if drivername == "postgresql+psycopg_async":
            url_obj = url_obj.set(drivername="postgresql+psycopg")
        elif drivername == "sqlite+aiosqlite":
            url_obj = url_obj.set(drivername="sqlite+pysqlite")
        return _create_sync_engine(
            url_obj,
            pool_size=2,
            max_overflow=4,
            pool_pre_ping=True,
            pool_recycle=3600,
        )
    return engine


def configure_engine(engine: Engine | AsyncEngine) -> None:
    """注册全局 SQLAlchemy 引擎。

    一般在 AgentOS 启动时调用一次，传入 ``config.db.get_db().db_engine``。
    同时兼容同步 Engine 和 AsyncEngine：
      - 同步 Engine 直接保存；
      - AsyncEngine 会通过 ``_extract_sync_engine`` 派生独立同步引擎保存。

    注：对外查询端点（``/metrics/usage`` 等）已移除，目前仅写入/同步查询路径
    需要引擎，因此只保存同步 Engine。
    """
    global _engine
    with _engine_lock:
        if isinstance(engine, AsyncEngine):
            _engine = _extract_sync_engine(engine)
        else:
            _engine = engine
        ensure_tables(_engine)


def get_engine() -> Engine | None:
    """获取已注册的同步引擎，未注册返回 None。

    调用方在引擎缺失时应跳过记账（例如未配置 db 的运行环境）。
    """
    return _engine

def begin_billing_transaction(engine: Engine):
    """开启一次计费写事务的公开上下文。

    离线报表需要在**同一事务**内完成区间删除、明细读取、聚合与 daily upsert
    （中途异常整批回滚），因此由存储层提供事务句柄，报表把连接透传给
    ``repository`` 的读取辅助与 ``writer`` 的写入辅助。

    Args:
        engine: 已注册的同步引擎。

    Returns:
        上下文管理器，``with`` 块内产出 ``Connection``。
    """
    return engine.begin()
