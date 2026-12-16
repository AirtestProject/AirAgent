# coding=utf-8
"""离线日报表：日聚合回填、日表查询与明细审计查询。

两种 cost 口径显式区分（不新增 SSE/CLI 字段，只体现在入口命名上）：

  - ``query_log_audit_cost``：明细表 ``token_usage_log.cost`` 的**原始记账金额**，
    即写入当时算出的金额，本模块不重算；
  - ``query_daily_backfilled_cost`` / ``refresh_daily_backfilled_cost``：日表
    ``token_usage_daily.cost`` 为"保留已有正金额 + 按各请求自身时间补算缺失金额"的
    汇总口径。回填只写 daily 表，**不回写 log**。

回填粒度必须是**单次模型请求**：以每条 log 行自身的 ``created_at`` 选档，之后再聚合；
不先合并 token 再按代表时间算费。日刷新在**同一事务**内完成区间删除、明细读取、聚合与
upsert（中途异常整批回滚），价格预热在事务之前完成，日历使用已加载的本地文件。
"""

from __future__ import annotations

import asyncio
import csv
import json
import logging
from dataclasses import asdict, dataclass
from datetime import date, datetime
from io import StringIO
from typing import Any, Sequence

from sqlalchemy.engine import Engine

from billing.db.engine import begin_billing_transaction, get_engine
from billing.db.repository import (
    build_log_date_expr,
    fetch_involved_model_ids,
    fetch_request_rows,
    fetch_session_user_map,
    query_daily_rows,
    query_log_audit_groups,
)
from billing.db.writer import delete_daily_range, upsert_daily_row
from billing.identity import UNKNOWN_USER_ID, split_user_id
from billing.pricing.strategy import (
    QaAgentPricingStrategy,
    calculate_run_cost,
    set_pricing_strategy,
)

logger = logging.getLogger(__name__)

# 明细 scope（直接聚合，不派生）。
DETAIL_SCOPES: tuple[str, ...] = (
    "loop_agent",
    "title_agent",
    "remote_worker",
    "webhook_agent",
)


# ---------------------------------------------------------------------------
# cost 回填
# ---------------------------------------------------------------------------


def _resolve_row_cost(
    row_cost: float,
    model_id: str | None,
    input_tokens: int,
    output_tokens: int,
    total_tokens: int,
    cache_read_tokens: int,
    cache_write_tokens: int,
    reasoning_tokens: int,
    request_time: int | float | datetime | None = None,
) -> float:
    """解析一行明细的 cost：已有正金额直接保留，缺失时按当前定价补算。

    只用于日表回填（写 daily 时的费用口径）。查询阶段直接用 log 行原始 cost，不调用
    本函数，避免触发定价策略算费。

    回填分支保持原实现：非正金额仅在 ``model_id`` 非空且 input/output/total 任一非零时
    才尝试补算；缺模型、三项全零或算费异常一律返回 0。不透传请求时间以外的语义，
    也不借重构修正负金额处理。

    Args:
        row_cost: log 行已有金额。
        model_id: 模型标识。
        input_tokens / output_tokens / total_tokens / cache_read_tokens
            / cache_write_tokens / reasoning_tokens: 该请求的六维 token。
        request_time: 该请求自身的发生时间，供按时间选档的 policy 选档。

    Returns:
        float: 用于日表的金额。
    """
    if row_cost > 0:
        return row_cost
    if not model_id:
        return 0.0
    if input_tokens == 0 and output_tokens == 0 and total_tokens == 0:
        return 0.0
    try:
        return calculate_run_cost(
            model_id=model_id,
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            total_tokens=total_tokens,
            cache_read_tokens=cache_read_tokens,
            cache_write_tokens=cache_write_tokens,
            reasoning_tokens=reasoning_tokens,
            request_time=request_time,
        )
    except Exception:  # noqa: BLE001 - 单行算费失败按 0 计，不影响整批
        return 0.0


# ---------------------------------------------------------------------------
# 查询结果数据结构
# ---------------------------------------------------------------------------


@dataclass
class PerUserTokenRow:
    """单行查询结果：一个 (date, project, email, agent_id, scope) 组合的 token 开销。"""

    date: str
    project: str
    email: str
    agent_id: str
    scope: str
    input_tokens: int = 0
    output_tokens: int = 0
    total_tokens: int = 0
    cache_read_tokens: int = 0
    cache_write_tokens: int = 0
    reasoning_tokens: int = 0
    session_count: int = 0
    cost: float = 0.0

    @classmethod
    def from_db_row(cls, row: Any) -> "PerUserTokenRow":
        return cls(
            date=str(getattr(row, "date", "")),
            project=str(getattr(row, "project", "") or ""),
            email=str(getattr(row, "email", "") or ""),
            agent_id=str(getattr(row, "agent_id", "")),
            scope=str(getattr(row, "scope", "")),
            input_tokens=int(getattr(row, "input_tokens", 0) or 0),
            output_tokens=int(getattr(row, "output_tokens", 0) or 0),
            total_tokens=int(getattr(row, "total_tokens", 0) or 0),
            cache_read_tokens=int(getattr(row, "cache_read_tokens", 0) or 0),
            cache_write_tokens=int(getattr(row, "cache_write_tokens", 0) or 0),
            reasoning_tokens=int(getattr(row, "reasoning_tokens", 0) or 0),
            session_count=int(getattr(row, "session_count", 0) or 0),
            cost=float(getattr(row, "cost", 0) or 0),
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class QueryResult:
    """一次查询的完整结果。"""

    rows: list[PerUserTokenRow]
    total_rows: int
    start_date: str
    end_date: str
    summary: dict[str, Any]

    def to_json(self) -> str:
        return json.dumps(
            {
                "start_date": self.start_date,
                "end_date": self.end_date,
                "summary": self.summary,
                "rows": [r.to_dict() for r in self.rows],
            },
            ensure_ascii=False,
            indent=2,
        )

    def to_csv(self) -> str:
        output = StringIO()
        writer = csv.writer(output)
        writer.writerow([
            "date", "project", "email", "agent_id", "scope",
            "input_tokens", "output_tokens", "total_tokens",
            "cache_read_tokens", "cache_write_tokens", "reasoning_tokens",
            "session_count", "cost",
        ])
        for row in self.rows:
            writer.writerow([
                row.date, row.project, row.email, row.agent_id, row.scope,
                row.input_tokens, row.output_tokens, row.total_tokens,
                row.cache_read_tokens, row.cache_write_tokens, row.reasoning_tokens,
                row.session_count, f"{row.cost:.6f}",
            ])
        return output.getvalue()


# ---------------------------------------------------------------------------
# 查询
# ---------------------------------------------------------------------------


def _coerce_date(value: Any) -> date:
    """把 SQL 引擎返回的 date 表达式结果统一为 ``datetime.date``。"""
    if isinstance(value, date) and not isinstance(value, datetime):
        return value
    if isinstance(value, datetime):
        return value.date()
    return date.fromisoformat(str(value))


def _build_query_result(
    rows: list[PerUserTokenRow],
    start_date: date,
    end_date: date,
) -> QueryResult:
    """把明细行汇总为查询结果（含总计摘要）。"""
    total_tokens = sum(r.total_tokens for r in rows)
    total_input = sum(r.input_tokens for r in rows)
    total_output = sum(r.output_tokens for r in rows)
    total_cost = sum(r.cost for r in rows)

    return QueryResult(
        rows=rows,
        total_rows=len(rows),
        start_date=start_date.isoformat(),
        end_date=end_date.isoformat(),
        summary={
            "total_tokens": total_tokens,
            "total_input_tokens": total_input,
            "total_output_tokens": total_output,
            "total_cost": total_cost,
            "unique_projects": len(set(r.project for r in rows)),
            "unique_emails": len(set(r.email for r in rows)),
            "unique_agents": len(set(r.agent_id for r in rows)),
        },
    )


def query_daily_backfilled_cost(
    *,
    start_date: date,
    end_date: date,
    scope: str | None = None,
    project_filter: str | None = None,
    email_filter: str | None = None,
    agent_id_filter: str | None = None,
) -> QueryResult:
    """从 ``token_usage_daily`` 查询（回填后的费用口径，默认模式）。

    Args:
        start_date: 起始日期（闭区间）。
        end_date: 结束日期（闭区间）。
        scope: 按 scope 精确过滤；None 表示不过滤。
        project_filter: 按 project 模糊过滤（大小写不敏感）。
        email_filter: 按 email 模糊过滤（大小写不敏感）。
        agent_id_filter: 按 agent_id 精确过滤。

    Returns:
        QueryResult: 查询结果。
    """
    engine = get_engine()
    if engine is None:
        raise RuntimeError("数据库引擎未注册")

    db_rows = query_daily_rows(
        engine,
        start_date=start_date,
        end_date=end_date,
        scope=scope,
        project_filter=project_filter,
        email_filter=email_filter,
        agent_id_filter=agent_id_filter,
    )

    rows = [PerUserTokenRow.from_db_row(r) for r in db_rows]
    return _build_query_result(rows, start_date, end_date)


def query_log_audit_cost(
    *,
    start_date: date,
    end_date: date,
    scope: str | None = None,
    project_filter: str | None = None,
    email_filter: str | None = None,
    agent_id_filter: str | None = None,
) -> QueryResult:
    """从 ``token_usage_log`` 明细聚合查询（原始记账金额口径）。

    与 ``refresh_daily_backfilled_cost`` 同口径：优先用 log 行自身的 ``project`` /
    ``email`` 列，仅对历史空值行批量查 sessions 表兜底拆分 user_id。**不使用 JOIN**，
    避免 agno_sessions 同 session_id 多行导致 token 行被放大。

    cost 直接累加 log 行原始金额（写入时审计口径），**不重算**；因此历史 ``cost=0``
    行在此仍为 0，而日表回填会用当前定价补算。

    Args:
        start_date: 起始日期（闭区间）。
        end_date: 结束日期（闭区间）。
        scope: 按 scope 精确过滤。
        project_filter: 按 project 模糊过滤。
        email_filter: 按 email 模糊过滤。
        agent_id_filter: 按 agent_id 精确过滤。

    Returns:
        QueryResult: 查询结果。
    """
    engine = get_engine()
    if engine is None:
        raise RuntimeError("数据库引擎未注册")

    db_rows = query_log_audit_groups(
        engine,
        build_log_date_expr(engine.dialect.name),
        start_date=start_date,
        end_date=end_date,
        scope=scope,
        project_filter=project_filter,
        email_filter=email_filter,
        agent_id_filter=agent_id_filter,
    )

    # 历史空值行：批量查 sessions 表拆出 user_id，再 split 成 (project, email)
    stale_session_ids = {
        r.session_id
        for r in db_rows
        if r.session_id and (not r.project or r.project == UNKNOWN_USER_ID)
    }
    session_user_map = fetch_session_user_map(engine, stale_session_ids)

    project_filter_lower = project_filter.lower() if project_filter else None
    email_filter_lower = email_filter.lower() if email_filter else None
    groups: dict[tuple, dict] = {}
    for r in db_rows:
        # project/email 取值（方案B）：log 列有效直接用，空值查 sessions 兜底
        if r.project and r.project != UNKNOWN_USER_ID:
            project = r.project
            email = r.email or ""
        else:
            project, email = split_user_id(
                session_user_map.get(r.session_id, UNKNOWN_USER_ID)
            )
        # 历史空值行的 project/email 在 Python 侧再做一次匹配
        if project_filter_lower and project_filter_lower not in project.lower():
            continue
        if email_filter_lower and email_filter_lower not in email.lower():
            continue
        key = (str(r.date), project, email, r.agent_id, r.scope)
        groups.setdefault(key, {
            "session_ids": set(),
            "input_tokens": 0,
            "output_tokens": 0,
            "total_tokens": 0,
            "cache_read_tokens": 0,
            "cache_write_tokens": 0,
            "reasoning_tokens": 0,
            "cost": 0.0,
        })
        g = groups[key]
        g["session_ids"].add(r.session_id)
        g["input_tokens"] += int(r.input_tokens or 0)
        g["output_tokens"] += int(r.output_tokens or 0)
        g["total_tokens"] += int(r.total_tokens or 0)
        g["cache_read_tokens"] += int(r.cache_read_tokens or 0)
        g["cache_write_tokens"] += int(r.cache_write_tokens or 0)
        g["reasoning_tokens"] += int(r.reasoning_tokens or 0)
        # 仅累加 log 行原始金额（审计口径），不在查询阶段重算费用。
        g["cost"] += float(r.cost or 0)

    rows = [
        PerUserTokenRow(
            date=d,
            project=project,
            email=email,
            agent_id=agent_id,
            scope=scope_,
            input_tokens=g["input_tokens"],
            output_tokens=g["output_tokens"],
            total_tokens=g["total_tokens"],
            cache_read_tokens=g["cache_read_tokens"],
            cache_write_tokens=g["cache_write_tokens"],
            reasoning_tokens=g["reasoning_tokens"],
            session_count=len(g["session_ids"]),
            cost=g["cost"],
        )
        for (d, project, email, agent_id, scope_), g in groups.items()
    ]
    # date 倒序，同 date 内按 (project, email, agent_id, scope) 升序
    rows.sort(key=lambda r: (r.date, r.project, r.email, r.agent_id, r.scope))
    rows.sort(key=lambda r: r.date, reverse=True)
    return _build_query_result(rows, start_date, end_date)


# ---------------------------------------------------------------------------
# 日表覆盖式重算（--write-daily）
# ---------------------------------------------------------------------------


def _warm_up_pricing(engine: Engine, start_date: date, end_date: date) -> None:
    """写事务前注入最新定价策略并预热价格。

    预热必须在写事务之外完成：避免 DB 长事务持锁期间交织网络请求。注入为全局策略后，
    回填阶段同步算费即命中价格缓存；日历直接使用进程已加载的本地配置。
    """
    pricing_strategy = QaAgentPricingStrategy()
    set_pricing_strategy(pricing_strategy)
    date_expr = build_log_date_expr(engine.dialect.name)
    involved_model_ids = fetch_involved_model_ids(
        engine, date_expr, start_date, end_date, scopes=DETAIL_SCOPES
    )
    if involved_model_ids:
        logger.info("QA Agent 定价预热: 区间涉及 %d 个 model_id", len(involved_model_ids))
        asyncio.run(pricing_strategy.preload(involved_model_ids))
    else:
        logger.info("区间内无涉及 model_id，跳过 QA Agent 定价预热")


def _aggregate_request_rows(
    engine: Engine,
    conn: Any,
    detail_rows: Sequence[Any],
) -> dict[tuple, dict]:
    """按 (date, scope, agent_id, model_id, project, email) 聚合逐请求明细。

    project/email 优先取 log 已固化列；空值行批量查 sessions 表兜底拆分 user_id。
    cost 在该请求自身的时间口径下解析（正金额保留、缺失按当前定价补算）。
    """
    stale_session_ids = {
        r.session_id
        for r in detail_rows
        if r.session_id and (not r.project or r.project == UNKNOWN_USER_ID)
    }
    session_user_map = fetch_session_user_map(engine, stale_session_ids)

    detail_groups: dict[tuple, dict] = {}
    for row in detail_rows:
        if row.project and row.project != UNKNOWN_USER_ID:
            project = row.project
            email = row.email or ""
        else:
            project, email = split_user_id(
                session_user_map.get(row.session_id, UNKNOWN_USER_ID)
            )
        key = (
            _coerce_date(row.d),
            row.scope,
            row.agent_id,
            row.model_id or "",
            project,
            email,
        )
        g = detail_groups.setdefault(key, {
            "session_ids": set(),
            "input_tokens": 0,
            "output_tokens": 0,
            "total_tokens": 0,
            "cache_read_tokens": 0,
            "cache_write_tokens": 0,
            "reasoning_tokens": 0,
            "cost": 0.0,
        })
        g["session_ids"].add(row.session_id)
        g["input_tokens"] += int(row.input_tokens or 0)
        g["output_tokens"] += int(row.output_tokens or 0)
        g["total_tokens"] += int(row.total_tokens or 0)
        g["cache_read_tokens"] += int(row.cache_read_tokens or 0)
        g["cache_write_tokens"] += int(row.cache_write_tokens or 0)
        g["reasoning_tokens"] += int(row.reasoning_tokens or 0)
        g["cost"] += _resolve_row_cost(
            float(row.cost or 0),
            row.model_id,
            int(row.input_tokens or 0),
            int(row.output_tokens or 0),
            int(row.total_tokens or 0),
            int(row.cache_read_tokens or 0),
            int(row.cache_write_tokens or 0),
            int(row.reasoning_tokens or 0),
            # 缺失金额行按该请求自身的 created_at 选档回填（精确到单次请求）。
            row.created_at,
        )
    return detail_groups


def refresh_daily_backfilled_cost(start_date: date, end_date: date) -> int:
    """从 ``token_usage_log`` 覆盖式重算 [start, end] 区间的 ``token_usage_daily``。

    步骤（保持原事务边界）：
      1. 事务外预热：注入最新定价策略、预热区间涉及的模型价格；
      2. 事务内删除区间现有 daily 行；
      3. 事务内逐请求读取明细，逐行解析 cost 后按
         (date, scope, agent_id, model_id, project, email) 聚合 upsert；
      4. project/email 优先取 log 已固化列，空值行批量查 sessions 兜底。

    cost 口径：已有正金额保留；``log.cost <= 0`` 且模型与 token 满足原条件时用当前定价
    按该请求自身时间补算；结果**只写入 daily 表，不回写 log**（log 保持写入时原始金额）。

    Args:
        start_date: 起始日期（计费时区日历日，闭区间）。
        end_date: 结束日期（闭区间）。

    Returns:
        int: upsert 的 daily 行数。
    """
    engine = get_engine()
    if engine is None:
        raise RuntimeError("数据库引擎未注册")

    _warm_up_pricing(engine, start_date, end_date)
    date_expr = build_log_date_expr(engine.dialect.name)

    inserted = 0
    with begin_billing_transaction(engine) as conn:
        delete_daily_range(conn, start_date, end_date)
        detail_rows = fetch_request_rows(
            conn, date_expr, start_date, end_date, scopes=DETAIL_SCOPES
        )
        detail_groups = _aggregate_request_rows(engine, conn, detail_rows)
        for (d, scope, agent_id, model_id, project, email), g in detail_groups.items():
            upsert_daily_row(
                engine,
                conn,
                d=d,
                scope=scope,
                agent_id=agent_id,
                model_id=model_id,
                project=project,
                email=email,
                session_count=len(g["session_ids"]),
                input_tokens=g["input_tokens"],
                output_tokens=g["output_tokens"],
                total_tokens=g["total_tokens"],
                cache_read_tokens=g["cache_read_tokens"],
                cache_write_tokens=g["cache_write_tokens"],
                reasoning_tokens=g["reasoning_tokens"],
                cost=g["cost"],
            )
            inserted += 1

    return inserted


__all__ = [
    "DETAIL_SCOPES",
    "PerUserTokenRow",
    "QueryResult",
    "query_daily_backfilled_cost",
    "query_log_audit_cost",
    "refresh_daily_backfilled_cost",
]
