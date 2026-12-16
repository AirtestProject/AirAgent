"""兼容旧版用户归属为空的主智能体会话，校验父会话归属后回填用户标识。"""

from typing import Any

from agno.db.base import AsyncBaseDb, BaseDb, SessionType
from agno.db.postgres import AsyncPostgresDb, PostgresDb
from agno.db.sqlite import SqliteDb
from agno.session import Session
from agno.utils.log import log_debug
from sqlalchemy import column, select, table, update
from sqlalchemy.sql import Select, Update
from sqlalchemy.sql.selectable import TableClause


def _parent_session_id(
    session_id: str, session_type: SessionType | None, user_id: str | None
) -> str | None:
    """返回允许兼容读取的父会话标识；无用户或非主智能体会话不回退。"""
    if (
        not user_id
        or session_type not in (None, SessionType.AGENT)
        or not session_id.endswith(":loop")
    ):
        return None
    return session_id.removesuffix(":loop") or None


def _sessions_table(db: Any) -> TableClause:
    """只引用归属校验所需的列，避免为鉴权加载会话的大体积历史列。"""
    return table(
        db.session_table_name,
        column("session_id"),
        column("session_type"),
        column("user_id"),
        schema=getattr(db, "db_schema", None),
    )


def _parent_owner_query(db: Any, parent_id: str, user_id: str) -> Select:
    """校验父工作流会话是否属于请求用户。"""
    sessions = _sessions_table(db)
    return select(sessions.c.session_id).where(
        sessions.c.session_id == parent_id,
        sessions.c.session_type == SessionType.WORKFLOW.value,
        sessions.c.user_id == user_id,
    )


def _claim_owner_query(db: Any, session_id: str, user_id: str) -> Update:
    """把仍无归属的旧主会话回填给已通过父会话校验的用户。

    ``user_id IS NULL`` 与 ``session_type`` 是并发和类型的双重守卫：已有归属的
    会话（其它用户，或写回了空串）以及其它会话类型的行都不会被改写。
    """
    sessions = _sessions_table(db)
    return (
        update(sessions)
        .where(
            sessions.c.session_id == session_id,
            sessions.c.session_type == SessionType.AGENT.value,
            sessions.c.user_id.is_(None),
        )
        .values(user_id=user_id)
    )


def _sessions_table_missing(db: Any) -> bool:
    """父类读取是否已判定会话表不存在。

    agno 的表解析结果存放在 ``session_table``（表缺失时为 None），父类读取已经
    跑过一次解析，这里复用该结论而不是再发一次目录查询（PostgreSQL 的
    ``information_schema`` / SQLite 的 ``sqlite_master``）。
    """
    return getattr(db, "session_table", None) is None


class _LegacyLoopSessionMixin:
    """旧版主智能体会话的兼容读取：校验父会话归属后回填用户标识。"""

    def get_session(
        self,
        session_id: str,
        session_type: SessionType | None = None,
        user_id: str | None = None,
        deserialize: bool | None = True,
        runs_limit: int | None = None,
    ) -> Session | dict[str, Any] | None:
        """优先按用户读取，未命中时经父会话校验读取并认领旧版空归属历史。"""
        session = super().get_session(
            session_id=session_id,
            session_type=session_type,
            user_id=user_id,
            deserialize=deserialize,
            runs_limit=runs_limit,
        )
        parent_id = _parent_session_id(session_id, session_type, user_id)
        if session is not None or parent_id is None:
            return session
        if _sessions_table_missing(self):
            return None
        if not self._claim_legacy_session(session_id, parent_id, user_id):
            return None
        # 回填后按正常用户过滤重读：返回对象自带新归属，并直接复用框架的
        # deserialize / runs_limit / run 缓存语义，无需另行拼装历史。
        return super().get_session(
            session_id=session_id,
            session_type=session_type,
            user_id=user_id,
            deserialize=deserialize,
            runs_limit=runs_limit,
        )

    def _claim_legacy_session(
        self, session_id: str, parent_id: str, user_id: str
    ) -> bool:
        """在同一事务内校验父会话归属并回填子会话用户标识。

        校验失败时不写任何数据；回填只作用于仍为 NULL 的 agent 会话行。
        """
        with self.db_engine.begin() as connection:
            parent = connection.execute(
                _parent_owner_query(self, parent_id, user_id)
            ).first()
            if parent is None:
                return False
            claimed = connection.execute(
                _claim_owner_query(self, session_id, user_id)
            ).rowcount
        if claimed:
            log_debug(f"回填旧版主智能体会话归属: {session_id} -> {user_id}")
        return True


class LegacyLoopPostgresDb(_LegacyLoopSessionMixin, PostgresDb):
    """支持旧版主智能体会话归属回填的同步 PostgreSQL 数据库。"""


class LegacyLoopSqliteDb(_LegacyLoopSessionMixin, SqliteDb):
    """支持旧版主智能体会话归属回填的 SQLite 数据库。"""


class LegacyLoopAsyncPostgresDb(AsyncPostgresDb):
    """支持旧版主智能体会话归属回填的异步 PostgreSQL 数据库。"""

    async def get_session(
        self,
        session_id: str,
        session_type: SessionType | None = None,
        user_id: str | None = None,
        deserialize: bool | None = True,
        runs_limit: int | None = None,
    ) -> Session | dict[str, Any] | None:
        """异步执行与同步实现相同的归属校验、回填与历史读取。"""
        session = await super().get_session(
            session_id=session_id,
            session_type=session_type,
            user_id=user_id,
            deserialize=deserialize,
            runs_limit=runs_limit,
        )
        parent_id = _parent_session_id(session_id, session_type, user_id)
        if session is not None or parent_id is None:
            return session
        if _sessions_table_missing(self):
            return None
        if not await self._aclaim_legacy_session(session_id, parent_id, user_id):
            return None
        return await super().get_session(
            session_id=session_id,
            session_type=session_type,
            user_id=user_id,
            deserialize=deserialize,
            runs_limit=runs_limit,
        )

    async def _aclaim_legacy_session(
        self, session_id: str, parent_id: str, user_id: str
    ) -> bool:
        """异步校验父会话归属并回填子会话用户标识，语义与同步实现一致。"""
        async with self.db_engine.begin() as connection:
            parent = await connection.execute(
                _parent_owner_query(self, parent_id, user_id)
            )
            if parent.first() is None:
                return False
            claimed = (
                await connection.execute(
                    _claim_owner_query(self, session_id, user_id)
                )
            ).rowcount
        if claimed:
            log_debug(f"回填旧版主智能体会话归属: {session_id} -> {user_id}")
        return True


def build_session_compatible_db(
    db_class: type[BaseDb | AsyncBaseDb], *, db_url: str
) -> BaseDb | AsyncBaseDb:
    """构造带旧会话兼容的内置数据库；显式指定的自定义数据库类保持原样。"""
    compatible_class = {
        PostgresDb: LegacyLoopPostgresDb,
        AsyncPostgresDb: LegacyLoopAsyncPostgresDb,
        SqliteDb: LegacyLoopSqliteDb,
    }.get(db_class, db_class)
    if issubclass(compatible_class, SqliteDb):
        return compatible_class(db_file=db_url)
    return compatible_class(db_url=db_url)
