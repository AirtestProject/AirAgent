# coding=utf-8
"""计费只读查询：身份补全、SQL 日期表达式与 workflow 汇总。

只做读取与 SQL 构造，不含定价、算费或写入。写入侧的 upsert SQL 归 ``writer``。
"""

from __future__ import annotations

from datetime import date
from typing import Any, Sequence

from sqlalchemy import Column, MetaData, String, Table, and_, func, or_, select
from sqlalchemy.engine import Connection, Engine

from agno.utils.log import log_warning

from billing.db.engine import get_engine, get_sessions_schema, get_sessions_table_name
from billing.db.schema import token_usage_daily, token_usage_log
from billing.identity import UNKNOWN_USER_ID, split_user_id
from billing.time import BILLING_TZ_NAME



def resolve_project_email(
    engine: Engine,
    session_id: str | None,
) -> tuple[str, str]:
    """根据 session_id 查 sessions 表获取 project/email。

    仅在 project/email 都未传入时作为兜底使用。查不到时返回代表未知的
    (UNKNOWN_USER_ID, "")。sessions 表不存在时静默回退，不影响主体逻辑。

    Args:
        engine: 数据库引擎。
        session_id: 父会话 ID。

    Returns:
        (project, email) 二元组。
    """
    if not session_id:
        return UNKNOWN_USER_ID, ""
    try:
        sessions_table = _build_sessions_table_for_join(engine)
        with engine.begin() as conn:
            row = conn.execute(
                select(sessions_table.c.user_id).where(
                    sessions_table.c.session_id == session_id
                )
            ).first()
        if not row or not row[0]:
            return UNKNOWN_USER_ID, ""
        return split_user_id(row[0])
    except Exception:
        log_warning(
            "无法查询 sessions 表获取 project/email（表可能不存在），"
            "将对 session_id=%s 标记为未知",
            session_id,
        )
        return UNKNOWN_USER_ID, ""


def complete_project_email(
    project: str | None,
    email: str | None,
    session_id: str | None,
) -> tuple[str, str]:
    """补全 project/email：传入有效值时直接返回，否则查 sessions 表兜底。

    project 非空且不是 UNKNOWN_USER_ID 时视为有效，不再触发 sessions 查询；
    此时 email 为空也保持为空，不覆盖调用方明确提供的项目维度。

    Args:
        project: 调用方传入的 project（可能为 None / 空 / UNKNOWN_USER_ID）。
        email: 调用方传入的 email（可能为 None / 空）。
        session_id: 父会话 ID，仅在需要兜底查询时使用。

    Returns:
        (project, email) 二元组，保证非 None。
    """
    if project and project != UNKNOWN_USER_ID:
        return project, email or ""
    engine = get_engine()
    if engine is None:
        return UNKNOWN_USER_ID, ""
    return resolve_project_email(engine, session_id)


def build_log_date_expr(dialect: str):
    """构建 ``token_usage_log.created_at`` 的东8区（Asia/Shanghai）日历日表达式。

    daily 表按东8区自然日分桶：把落库的 ``timestamptz``（UTC）换算到上海钟面时间后取其
    日历日。Postgres 用 ``at time zone``（``func.timezone`` 等价）；SQLite 兜底按原样取
    日期（生产走 Postgres，SQLite 仅为本地测试/兜底）。

    Args:
        dialect: SQLAlchemy 方言名（``postgresql`` / ``sqlite``）。

    Returns:
        可作用于 ``token_usage_log`` 的日期表达式，供 SELECT / GROUP BY / WHERE 复用同一实例，
        避免 PG 上同列表达式在 SELECT 与 GROUP BY 中出现两个 bind 参数而被判为不同列引用。
    """
    if dialect == "postgresql":
        return func.date(func.timezone(BILLING_TZ_NAME, token_usage_log.c.created_at))
    return func.date(token_usage_log.c.created_at)


def _build_sessions_table_for_join(engine: Engine) -> Table:
    """构建 sessions 表对象用于 LEFT JOIN，仅取所需的 2 列。

    直接显式定义列，避免自动反射（agno_sessions 有大 JSONB 列且可能在非 public
    schema 下，autoload 在 schema 未正确匹配时会失败）。

    调用时通过 ``_sessions_schema`` 全局变量指定 schema（如 ``ai``），
    SQLAlchemy 在生成 SQL 时会自动带上 schema 前缀。
    """
    st_name = get_sessions_table_name()
    st_schema = get_sessions_schema()
    return Table(
        st_name,
        MetaData(),
        Column("session_id", String, primary_key=True),
        Column("session_type", String),
        Column("user_id", String),
        schema=st_schema,
        extend_existing=True,
    )


def get_workflow_cost_summary(workflow_run_id: str) -> list[dict] | None:
    """按 workflow_run_id 查询 token_usage_log 中的 cost 明细。

    返回所有 ``workflow_run_id`` 匹配的行（排除 ``title_agent``）按 model_id 聚合后的
    数据，每行包含 model_id、各维度 token 数和 cost 总和。

    不以 ``cost > 0`` 作为过滤条件——cost=0 的模型行（如价格拉取失败走 default
    兜底的模型）仍纳入 token 总量与 details 明细，不被静默丢弃。

    Args:
        workflow_run_id: 顶层 OrchestrationWorkflow 的 run_id。

    Returns:
        list[dict]: 聚合明细列表；无记录时返回 None。
    """
    engine = get_engine()
    if engine is None:
        return None

    with engine.begin() as conn:
        rows = conn.execute(
            select(
                token_usage_log.c.model_id,
                func.sum(token_usage_log.c.input_tokens).label("input_tokens"),
                func.sum(token_usage_log.c.output_tokens).label("output_tokens"),
                func.sum(token_usage_log.c.cache_read_tokens).label("cache_read_tokens"),
                func.sum(token_usage_log.c.cache_write_tokens).label("cache_write_tokens"),
                func.sum(token_usage_log.c.reasoning_tokens).label("reasoning_tokens"),
                func.sum(token_usage_log.c.total_tokens).label("total_tokens"),
                func.sum(token_usage_log.c.cost).label("cost"),
            )
            .where(
                and_(
                    token_usage_log.c.workflow_run_id == workflow_run_id,
                    token_usage_log.c.scope != "title_agent",
                )
            )
            .group_by(token_usage_log.c.model_id)
        ).fetchall()

    if not rows:
        return None
    return [dict(row._mapping) for row in rows]


def fetch_involved_model_ids(
    engine: Engine,
    date_expr: Any,
    start_date: date,
    end_date: date,
    *,
    scopes: Sequence[str],
) -> list[str]:
    """查询区间内明细涉及的非空 model_id（去重），供离线回填预热价格。

    查询失败时返回空列表，调用方据此跳过预热（算费时未命中模型按 0 计）。

    Args:
        engine: 数据库引擎（独立查询，不参与写事务）。
        date_expr: ``build_log_date_expr`` 生成的日期表达式。
        start_date: 起始日期（计费时区日历日，闭区间）。
        end_date: 结束日期（闭区间）。
        scopes: 参与回填的明细 scope 元组。

    Returns:
        list[str]: 去重后的非空 model_id 列表。
    """
    model_id_expr = func.coalesce(token_usage_log.c.model_id, "")
    stmt = (
        select(model_id_expr)
        .where(
            and_(
                date_expr >= start_date,
                date_expr <= end_date,
                token_usage_log.c.scope.in_(tuple(scopes)),
                model_id_expr != "",
            )
        )
        .group_by(model_id_expr)
    )
    try:
        with engine.begin() as conn:
            rows = conn.execute(stmt).fetchall()
        return [str(row[0]) for row in rows if row[0]]
    except Exception as exc:  # noqa: BLE001 - 预热失败不阻断回填
        log_warning("查询区间涉及 model_id 失败，跳过价格预热: %s", exc)
        return []


def fetch_request_rows(
    conn: Connection,
    date_expr: Any,
    start_date: date,
    end_date: date,
    *,
    scopes: Sequence[str],
) -> list[Any]:
    """读取区间内**每请求一行**的明细（供离线回填逐请求算费）。

    回填粒度必须是单次模型请求：log 表本身已是一请求一行、各自带 ``created_at``，
    逐行按自身请求时刻算费才能让按时间/星期/日期类型选档的 policy 取到真实档位。

    Args:
        conn: 已开启的写事务连接（与区间删除、daily upsert 同一事务）。
        date_expr: ``build_log_date_expr`` 生成的日期表达式。
        start_date: 起始日期（闭区间）。
        end_date: 结束日期（闭区间）。
        scopes: 明细 scope 元组。

    Returns:
        list: 逐请求明细行，含 date 标签、scope、agent_id、session_id、model_id、
        project/email、六维 token、cost 与 ``created_at``。
    """
    model_id_expr = func.coalesce(token_usage_log.c.model_id, "")
    stmt = (
        select(
            date_expr.label("d"),
            token_usage_log.c.scope,
            token_usage_log.c.agent_id,
            token_usage_log.c.session_id,
            model_id_expr.label("model_id"),
            token_usage_log.c.project,
            token_usage_log.c.email,
            token_usage_log.c.input_tokens,
            token_usage_log.c.output_tokens,
            token_usage_log.c.total_tokens,
            token_usage_log.c.cache_read_tokens,
            token_usage_log.c.cache_write_tokens,
            token_usage_log.c.reasoning_tokens,
            token_usage_log.c.cost,
            # 该请求自身的发生时间，作为 cost 缺失行回填时的选档依据。
            token_usage_log.c.created_at,
        )
        .where(
            and_(
                date_expr >= start_date,
                date_expr <= end_date,
                token_usage_log.c.scope.in_(tuple(scopes)),
            )
        )
    )
    return conn.execute(stmt).fetchall()


def fetch_session_user_map(
    engine: Engine,
    session_ids: set[str],
) -> dict[str, str]:
    """批量查询 sessions 表，返回 ``{session_id: user_id}`` 映射。

    仅用于 ``log.project`` 为空的历史行兜底拆分 project/email。表不存在或查询失败时
    静默回退为空 dict，所有未匹配 session_id 在下游统一归入 ``UNKNOWN_USER_ID``。
    按既有语义使用独立查询连接，不并入日报表的写事务。

    Args:
        engine: 数据库引擎。
        session_ids: 需要查询的 session_id 集合；为空时直接返回空 dict。

    Returns:
        ``{session_id: user_id}`` 映射；user_id 为空时落为 ``UNKNOWN_USER_ID``。
    """
    if not session_ids:
        return {}
    sessions_table = _build_sessions_table_for_join(engine)
    try:
        stmt = select(
            sessions_table.c.session_id,
            sessions_table.c.user_id,
        ).where(sessions_table.c.session_id.in_(list(session_ids)))
        with engine.begin() as conn:
            rows = conn.execute(stmt).fetchall()
        result: dict[str, str] = {}
        for row in rows:
            uid = row.user_id
            result[row.session_id] = uid if uid else UNKNOWN_USER_ID
        return result
    except Exception:  # noqa: BLE001 - sessions 表缺失时按未知处理
        log_warning(
            "无法查询 sessions 表获取 user_id（表可能不存在），"
            "相关 project/email 将标记为 %s",
            UNKNOWN_USER_ID,
        )
        return {}


def query_daily_rows(
    engine: Engine,
    *,
    start_date: date,
    end_date: date,
    scope: str | None = None,
    project_filter: str | None = None,
    email_filter: str | None = None,
    agent_id_filter: str | None = None,
) -> list[Any]:
    """查询区间内的 daily 行（日表口径，已含回填金额）。

    过滤条件与排序保持原实现：date 倒序，同 date 内按 (project, email, agent_id, scope)。

    Args:
        engine: 数据库引擎（独立查询连接）。
        start_date: 起始日期（闭区间）。
        end_date: 结束日期（闭区间）。
        scope: 按 scope 精确过滤；None 表示不过滤。
        project_filter: 按 project 模糊过滤（大小写不敏感）。
        email_filter: 按 email 模糊过滤（大小写不敏感）。
        agent_id_filter: 按 agent_id 精确过滤。

    Returns:
        list: daily 行，字段与 ``token_usage_daily`` 列一致。
    """
    stmt = select(token_usage_daily).where(
        and_(
            token_usage_daily.c.date >= start_date,
            token_usage_daily.c.date <= end_date,
        )
    )
    if scope:
        stmt = stmt.where(token_usage_daily.c.scope == scope)
    if agent_id_filter:
        stmt = stmt.where(token_usage_daily.c.agent_id == agent_id_filter)
    if project_filter:
        stmt = stmt.where(
            func.lower(token_usage_daily.c.project).contains(func.lower(project_filter))
        )
    if email_filter:
        stmt = stmt.where(
            func.lower(token_usage_daily.c.email).contains(func.lower(email_filter))
        )
    stmt = stmt.order_by(
        token_usage_daily.c.date.desc(),
        token_usage_daily.c.project,
        token_usage_daily.c.email,
        token_usage_daily.c.agent_id,
        token_usage_daily.c.scope,
    )
    with engine.begin() as conn:
        return conn.execute(stmt).fetchall()


def query_log_audit_groups(
    engine: Engine,
    date_expr: Any,
    *,
    start_date: date,
    end_date: date,
    scope: str | None = None,
    project_filter: str | None = None,
    email_filter: str | None = None,
    agent_id_filter: str | None = None,
) -> list[Any]:
    """按会话维度聚合区间内的明细行（原始记账金额口径）。

    不做 JOIN：project/email 取 log 自身列，历史空值由 Python 侧查 sessions 兜底。
    project/email 过滤下推 SQL 时保留"log 列为空"的行，交由调用方解析后再过滤。

    Args:
        engine: 数据库引擎（独立查询连接）。
        date_expr: ``build_log_date_expr`` 生成的日期表达式。
        start_date: 起始日期（闭区间）。
        end_date: 结束日期（闭区间）。
        scope: 按 scope 精确过滤。
        project_filter: 按 project 模糊过滤。
        email_filter: 按 email 模糊过滤。
        agent_id_filter: 按 agent_id 精确过滤。

    Returns:
        list: 聚合行，含 date 标签、agent_id、scope、session_id、model_id、
        project/email、六维 token 与 cost 汇总。
    """
    model_id_expr = func.coalesce(token_usage_log.c.model_id, "")
    select_cols = [
        date_expr.label("date"),
        token_usage_log.c.agent_id,
        token_usage_log.c.scope,
        token_usage_log.c.session_id,
        model_id_expr.label("model_id"),
        token_usage_log.c.project,
        token_usage_log.c.email,
        func.sum(token_usage_log.c.input_tokens).label("input_tokens"),
        func.sum(token_usage_log.c.output_tokens).label("output_tokens"),
        func.sum(token_usage_log.c.total_tokens).label("total_tokens"),
        func.sum(token_usage_log.c.cache_read_tokens).label("cache_read_tokens"),
        func.sum(token_usage_log.c.cache_write_tokens).label("cache_write_tokens"),
        func.sum(token_usage_log.c.reasoning_tokens).label("reasoning_tokens"),
        func.sum(token_usage_log.c.cost).label("cost"),
    ]

    where_conditions: list = [date_expr >= start_date, date_expr <= end_date]
    if scope:
        where_conditions.append(token_usage_log.c.scope == scope)
    if agent_id_filter:
        where_conditions.append(token_usage_log.c.agent_id == agent_id_filter)
    if project_filter:
        where_conditions.append(
            or_(
                token_usage_log.c.project == "",
                func.lower(token_usage_log.c.project).contains(func.lower(project_filter)),
            )
        )
    if email_filter:
        where_conditions.append(
            or_(
                token_usage_log.c.email == "",
                func.lower(token_usage_log.c.email).contains(func.lower(email_filter)),
            )
        )

    stmt = (
        select(*select_cols)
        .select_from(token_usage_log)
        .where(and_(*where_conditions))
        .group_by(
            date_expr,
            token_usage_log.c.agent_id,
            token_usage_log.c.scope,
            token_usage_log.c.session_id,
            model_id_expr,
            token_usage_log.c.project,
            token_usage_log.c.email,
        )
    )
    with engine.begin() as conn:
        return conn.execute(stmt).fetchall()


__all__ = [
    "resolve_project_email",
    "complete_project_email",
    "build_log_date_expr",
    "get_workflow_cost_summary",
    "fetch_involved_model_ids",
    "fetch_request_rows",
    "fetch_session_user_map",
    "query_daily_rows",
    "query_log_audit_groups",
]
