# coding=utf-8
"""计费存储写入：单行直接记账与批量集中写入共用同一套字段映射与冲突语义。

两种调用方式的事务语义必须分别保留：

  - ``record_usage``（单行）：一条记录一个事务；
  - ``arecord_usage_rows``（批量）：一次线程跳转 + 一个事务 + 多行 upsert，仅当行数超过
    方言绑定参数上限时才分块；行级约束/数据错误才回退逐行写入，连接类故障不回退。

写入器只接收已计算金额与已判定的业务字段，不 import 定价、不查价格、不算费。
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Any, Sequence

from agno.utils.log import log_exception, log_warning
from sqlalchemy import Table, and_
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.exc import DataError, IntegrityError

from billing.db.engine import get_engine
from billing.db.repository import complete_project_email, resolve_project_email
from billing.db.schema import (
    TOKEN_USAGE_DAILY_UPDATE_COLUMNS,
    TOKEN_USAGE_LOG_UPDATE_COLUMNS,
    token_usage_daily,
    token_usage_log,
)
from billing.identity import UNKNOWN_USER_ID
from billing.models import TokenUsageMetrics, TokenUsageScope



# ---------------------------------------------------------------------------
# 存储写入 SQL
# ---------------------------------------------------------------------------


def build_on_conflict_insert(
    engine: Engine,
    table: Table,
    values: dict[str, Any] | list[dict[str, Any]],
    index_elements: list[str],
    update_cols: Sequence[str] | None,
):
    """统一的 dialect-aware INSERT ... ON CONFLICT。

    ``values`` 支持单行 ``dict`` 和多行 ``list[dict]``。多行模式生成一条
    ``INSERT ... VALUES (...), (...)``，供批量写入用一次往返写多行；各行
    必须具有相同的键集合（批量写入的构造函数已保证这一点）。

    Args:
        engine: 引擎，用于判断方言。
        table: 目标表。
        values: 要插入的列值；单行 dict 或等键的多行 list[dict]。
        index_elements: 冲突识别列。
        update_cols: 冲突时需要更新的列；为 None 表示 DO NOTHING。

    Returns:
        SQLAlchemy 可执行的 insert 语句。
    """
    dialect = engine.dialect.name
    if dialect == "postgresql":
        stmt = pg_insert(table).values(values)
        if update_cols is None:
            return stmt.on_conflict_do_nothing(index_elements=index_elements)
        return stmt.on_conflict_do_update(
            index_elements=index_elements,
            set_={col: stmt.excluded[col] for col in update_cols},
        )
    if dialect == "sqlite":
        stmt = sqlite_insert(table).values(values)
        if update_cols is None:
            return stmt.on_conflict_do_nothing(index_elements=index_elements)
        return stmt.on_conflict_do_update(
            index_elements=index_elements,
            set_={col: stmt.excluded[col] for col in update_cols},
        )
    # 其他方言：退化为先 delete 再 insert（不在本期支持范围，留作兜底）。
    raise NotImplementedError(f"Unsupported dialect for token_usage upsert: {dialect}")


def coerce_request_time_to_datetime(
    request_time: int | float | datetime | None,
) -> datetime:
    """把 request_time 归一化为 aware UTC datetime；缺失/异常回退当前 UTC。

    ``record_usage`` 用它决定 ``token_usage_log.created_at``：请求时间存在时
    落请求时刻（需求：created_at 记录模型请求发生的时间），否则维持旧的落库时刻兜底。
    未带时区的 datetime 视为 UTC（与计价口径一致）。

    Args:
        request_time: 请求时间。Unix 秒（int/float）或 datetime；None 表示缺失。

    Returns:
        datetime: aware UTC datetime。
    """
    if request_time is None:
        return datetime.now(timezone.utc)
    if isinstance(request_time, (int, float)):
        return datetime.fromtimestamp(float(request_time), tz=timezone.utc)
    if isinstance(request_time, datetime):
        if request_time.tzinfo is None:
            return request_time.replace(tzinfo=timezone.utc)
        return request_time
    return datetime.now(timezone.utc)


def build_token_usage_values(
    *,
    run_id: str,
    scope: str,
    agent_id: str,
    session_id: str,
    workflow_run_id: str | None,
    metrics: TokenUsageMetrics,
    model_id: str | None,
    project: str,
    email: str,
    cost: float,
    is_error: bool = False,
    request_time: int | float | datetime | None = None,
) -> dict[str, Any]:
    """构造 ``token_usage_log`` 的一行写入值。

    单条写入（``record_usage``）与批量写入
    （批量写入）共用本函数，保证两条路径的列映射、默认值和
    ``created_at`` 时间口径完全一致；新增列时只需改这一处。

    Args:
        run_id: 幂等主键；批量路径为调用方生成的 ``run_id#seq``。
        scope: 计费范围。
        agent_id: Agent / 数字员工标识。
        session_id: 父会话 ID。
        workflow_run_id: 关联的编排工作流 run ID。
        metrics: 本次模型请求的 token 用量。
        model_id: 模型标识。
        project: 已解析的项目名。
        email: 已解析的邮箱。
        cost: 已算好的费用（批量路径由 per-request 算费传入）。
        is_error: 远程数字员工本次 run 是否以 error 终态结束。
        request_time: 请求发生时间；缺失时 ``created_at`` 回退落库时刻。

    Returns:
        dict：可直接交给 upsert 语句的列值。
    """
    return {
        "run_id": run_id,
        "scope": scope,
        "agent_id": agent_id,
        "session_id": session_id or "",
        "project": project,
        "email": email,
        "workflow_run_id": workflow_run_id,
        "model_id": model_id,
        "input_tokens": metrics.input_tokens,
        "output_tokens": metrics.output_tokens,
        "total_tokens": metrics.total_tokens,
        "cache_read_tokens": metrics.cache_read_tokens,
        "cache_write_tokens": metrics.cache_write_tokens,
        "reasoning_tokens": metrics.reasoning_tokens,
        "cost": cost,
        "is_error": is_error,
        # created_at = 请求发生时间（模型请求事件 created_at），缺失时回退落库时刻。
        "created_at": coerce_request_time_to_datetime(request_time),
    }


def record_usage(
    *,
    scope: TokenUsageScope,
    agent_id: str,
    session_id: str,
    run_id: str,
    workflow_run_id: str | None,
    metrics: TokenUsageMetrics,
    cost: float,
    model_id: str | None = None,
    project: str | None = None,
    email: str | None = None,
    allow_zero: bool = False,
    is_error: bool = False,
    request_time: int | float | datetime | None = None,
) -> bool:
    """写一条 token 开销明细（一条记录一个事务）。

    批量场景（``calculate_token_cost`` 的 per-request 落库）用 ``arecord_usage_rows``：
    一次线程跳转 + 一个事务，避免在事件循环上逐条写库。

    ``scope`` / ``allow_zero`` / ``is_error`` 与零用量取舍由服务判定后传入；本函数只做
    字段映射、结构性校验（缺 ``run_id``）与写入，不重新解释这些取值。``metrics`` 全零
    且未带 ``allow_zero`` 时跳过写入——这是对服务判定的防御性兜底，不是唯一判定源。

    Args:
        scope: 范围标识（``loop_agent`` / ``title_agent`` / ``remote_worker`` /
            ``webhook_agent``）。
        agent_id: 业务侧的 agent / 数字员工标识。
        session_id: 父会话 ID。
        run_id: 本次 run 的唯一标识，作为幂等键。
        workflow_run_id: 关联的 OrchestrationWorkflow run ID。
        metrics: token 数据。
        cost: 服务已算好的费用（元）。写入器不取价、不算费。
        model_id: 模型 ID，用于按模型维度聚合。
        project: 项目名；为空时通过 session_id 查 sessions 表兜底。
        email: 邮箱；project 有效时为空也保持空（不因 email 为空覆盖 project）。
        allow_zero: 允许写入全零 metrics（远程数字员工审计记录）。
        is_error: 远程数字员工本次 run 是否以 error 终态结束（仅 remote_worker 有意义）。
        request_time: 请求时间，同时作为 ``token_usage_log.created_at``；缺失时回退落库时刻。

    Returns:
        bool：是否实际入库（False 表示缺 run_id、引擎未注册、全零被跳过或写入失败）。
    """
    if not run_id:
        # run_id 是幂等主键，缺失时拒绝写入并打日志。
        log_warning(
            "record_usage skipped: missing run_id (scope=%s, agent_id=%s)", scope, agent_id
        )
        return False
    if metrics.is_empty() and not allow_zero:
        return False
    engine = get_engine()
    if engine is None:
        # 引擎未注册（例如单元测试未初始化），静默跳过。调用方逻辑不应被记账影响。
        return False

    # 补全 project/email：优先用传入值，空则查 sessions 表兜底。
    resolved_project, resolved_email = complete_project_email(
        project, email, session_id or None
    )

    values = build_token_usage_values(
        run_id=run_id,
        scope=scope,
        agent_id=agent_id,
        session_id=session_id or "",
        workflow_run_id=workflow_run_id,
        metrics=metrics,
        model_id=model_id,
        project=resolved_project,
        email=resolved_email,
        cost=float(cost),
        is_error=is_error,
        request_time=request_time,
    )
    stmt = build_on_conflict_insert(
        engine,
        token_usage_log,
        values,
        index_elements=["run_id"],
        # 幂等兜底：同一 run_id 命中时覆盖写入旧值。典型场景是同一请求被重放/重算时
        # 再次写入（如取消后 fire-and-forget 与正常结算竞态、或崩溃后重跑同一批）。
        # 每模型请求已成独立行，不再存在旧机制"暂停写部分 + 续跑写累计覆盖"的语义。
        update_cols=TOKEN_USAGE_LOG_UPDATE_COLUMNS,
    )
    try:
        with engine.begin() as conn:
            conn.execute(stmt)
        return True
    except Exception:
        # 记账失败不应影响业务流程，仅记录日志。
        log_exception("record_usage failed: scope=%s run_id=%s", scope, run_id)
        return False


# ---------------------------------------------------------------------------
# 批量写入（一次线程跳转 + 一个事务 + 多行 upsert）
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class TokenUsageRow:
    """一条待写入的 token 用量明细（对应一次模型请求）。

    Attributes:
        run_id: 幂等主键，由调用方生成（``run_id#seq``）。
        scope: 计费范围（``loop_agent`` / ``remote_worker`` 等）。
        agent_id: Agent / 数字员工标识。
        session_id: 父会话 ID。
        workflow_run_id: 关联的编排工作流 run ID。
        model_id: 模型标识。
        metrics: 本次模型请求的 token 用量。
        cost: 已算好的费用（本模块不重新算费）。
        is_error: 远程数字员工本次 run 是否以 error 终态结束。
        allow_zero: 允许写入全零 metrics（远程数字员工审计记录）。
        request_time: 请求发生时间，作为 ``created_at``；缺失时回退落库时刻。
        project: 调用方已解析的项目名；空或未知时整批兜底查一次 sessions 表。
        email: 调用方已解析的邮箱。
    """

    run_id: str
    scope: str
    agent_id: str
    session_id: str
    workflow_run_id: str | None
    model_id: str | None
    metrics: TokenUsageMetrics
    cost: float
    is_error: bool = False
    allow_zero: bool = False
    request_time: int | float | datetime | None = None
    project: str = ""
    email: str = ""


async def arecord_usage_rows(rows: Sequence[TokenUsageRow]) -> int:
    """异步批量写入 token 用量明细。

    一次调用只做一次线程跳转。整批记录在同一事务内写入，因此不会在事件循环
    线程上产生数据库往返。

    Args:
        rows: 待写入的记录；空列表直接返回。

    Returns:
        int：写入的记录数（命中 on_conflict 覆盖时也计数，不等同于新增行数）。
            引擎未注册、全部被过滤或写入失败时返回 0。写入失败不会抛出异常。

    取消说明：本函数不吞 ``CancelledError``。若调用方在等待期间被取消，批次
    可能已完成、未开始或被放弃；暂存清理由调用方按既有规则执行。
    """
    if not rows:
        return 0
    engine = get_engine()
    if engine is None:
        # 引擎未注册（如未配置 db 的运行环境 / 纯单测）时静默跳过。
        return 0
    try:
        return await asyncio.to_thread(_write_rows_sync, engine, rows)
    except Exception:
        # to_thread 调度失败或批量写入前处理异常时，同样不能抛给业务调用方。
        log_exception("token 批量写入调用失败: rows=%d", len(rows))
        return 0


def _write_rows_sync(engine: Engine, rows: Sequence[TokenUsageRow]) -> int:
    """同步写入整批记录：构造值 → 一个事务批量 upsert。

    必须在线程池中执行。连接与事务不跨 ``await`` 传递（本函数内即开即关）。

    Args:
        engine: 同步 SQLAlchemy 引擎。
        rows: 待写入的记录。

    Returns:
        int：写入的记录数（冲突覆盖也计数）；失败时返回 0 或逐行回退成功的条数。
    """
    values_list = _build_values(engine, rows)
    if not values_list:
        return 0

    try:
        return _execute_in_one_transaction(engine, values_list)
    except (IntegrityError, DataError) as exc:
        # 行相关的约束/数据错误：整批回滚后用逐行写入兜底，保留"一行坏数据
        # 不拖累整批"的原行为。连接类故障（OperationalError 等）不回退，
        # 避免 DB 不可用时再放大 N 次等待。
        log_warning(
            "token 批量写入失败，回退逐行写入: rows=%d error=%s",
            len(values_list),
            type(exc).__name__,
        )
        return _fallback_row_by_row(engine, values_list)
    except Exception:
        # 记账失败不应影响业务流程，仅记录日志（与 record_usage 一致）。
        log_exception("token 批量写入失败: rows=%d", len(values_list))
        return 0


def _build_values(
    engine: Engine,
    rows: Sequence[TokenUsageRow],
) -> list[dict[str, Any]]:
    """把记录转成可写入的列值列表，并统一过滤与身份兜底。

    - 缺 ``run_id`` 无法构造幂等键，跳过；
    - metrics 全零且未允许零值，跳过（与 ``record_usage`` 一致）；
    - project/email 未知时**整批只查一次** sessions 表，避免逐行查询。因此同一批
      记录应属于同一 ``session_id``（当前唯一调用方满足该前提）。

    Args:
        engine: 同步引擎，仅用于身份兜底查询。
        rows: 待转换的记录。

    Returns:
        list[dict]：等键的列值列表；全部被过滤时为空列表。
    """
    resolved_project: str | None = None
    resolved_email = ""
    values_list: list[dict[str, Any]] = []
    for row in rows:
        if not row.run_id:
            # 与 record_usage 一致：缺幂等主键时拒写并留日志。
            log_warning(
                "token 批量写入跳过缺 run_id 的记录: scope=%s agent_id=%s",
                row.scope,
                row.agent_id,
            )
            continue
        if row.metrics.is_empty() and not row.allow_zero:
            continue
        project = row.project or ""
        email = row.email or ""
        if not project or project == UNKNOWN_USER_ID:
            if resolved_project is None:
                resolved_project, resolved_email = resolve_project_email(
                    engine, row.session_id or None
                )
            project = resolved_project or UNKNOWN_USER_ID
            email = resolved_email
        values_list.append(
            build_token_usage_values(
                run_id=row.run_id,
                scope=row.scope,
                agent_id=row.agent_id,
                session_id=row.session_id,
                workflow_run_id=row.workflow_run_id,
                metrics=row.metrics,
                model_id=row.model_id,
                project=project,
                email=email,
                cost=row.cost,
                is_error=row.is_error,
                request_time=row.request_time,
            )
        )
    return values_list


def _execute_in_one_transaction(engine: Engine, values_list: list[dict[str, Any]]) -> int:
    """在一个事务内写入所有行；行数超方言参数上限时才分块。

    Args:
        engine: 同步引擎。
        values_list: 等键的列值列表。

    Returns:
        int：语句覆盖的行数（冲突覆盖也计数）。

    Raises:
        Exception: 交给调用方决定回退或记录日志。
    """
    max_rows = _max_rows_per_statement(engine, len(values_list[0]))
    inserted = 0
    with engine.begin() as conn:
        for start in range(0, len(values_list), max_rows):
            chunk = values_list[start : start + max_rows]
            stmt = build_on_conflict_insert(
                engine,
                token_usage_log,
                chunk,
                index_elements=["run_id"],
                update_cols=TOKEN_USAGE_LOG_UPDATE_COLUMNS,
            )
            conn.execute(stmt)
            inserted += len(chunk)
    return inserted


def _fallback_row_by_row(
    engine: Engine,
    values_list: list[dict[str, Any]],
) -> int:
    """批量失败后逐行写入，隔离单行错误。

    每行仍是独立事务，行为与历史 ``record_usage`` 一致。只用于行相关的
    约束/数据错误，不在连接故障时调用。

    Args:
        engine: 同步引擎。
        values_list: 等键的列值列表。

    Returns:
        int：成功写入的行数。
    """
    inserted = 0
    for values in values_list:
        try:
            stmt = build_on_conflict_insert(
                engine,
                token_usage_log,
                values,
                index_elements=["run_id"],
                update_cols=TOKEN_USAGE_LOG_UPDATE_COLUMNS,
            )
            with engine.begin() as conn:
                conn.execute(stmt)
            inserted += 1
        except Exception:
            log_exception(
                "token 单行写入失败: run_id=%s",
                values.get("run_id"),
            )
    return inserted


def _max_rows_per_statement(engine: Engine, columns: int) -> int:
    """按方言绑定参数上限计算单条语句最多写多少行。

    SQLite 旧版本单语句上限 999 个绑定参数（3.32+ 提高到 32766）；
    PostgreSQL 上限 65535。取保守值，避免超限报错。

    Args:
        engine: 同步引擎，用于判断方言。
        columns: 每行的列数。

    Returns:
        int：单条语句允许的最大行数，至少为 1。
    """
    max_params = 900 if engine.dialect.name == "sqlite" else 60000
    return max(1, max_params // max(1, columns))


# ---------------------------------------------------------------------------
# 日表事务内操作（供离线报表在同一事务中调用）
# ---------------------------------------------------------------------------


def delete_daily_range(conn: Connection, start: date, end: date) -> None:
    """删除区间内现有 daily 行（覆盖式刷新前的清空动作）。

    在调用方已开启的事务连接内执行，使删除、明细读取、聚合与 upsert 处于同一事务：
    中途异常时整批回滚，不会留下"已删未写"的部分区间。

    Args:
        conn: 调用方已开启的写事务连接。
        start: 起始日期（闭区间）。
        end: 结束日期（闭区间）。
    """
    conn.execute(
        token_usage_daily.delete().where(
            and_(
                token_usage_daily.c.date >= start,
                token_usage_daily.c.date <= end,
            )
        )
    )


def upsert_daily_row(
    engine: Engine,
    conn: Connection,
    *,
    d: date,
    scope: str,
    agent_id: str,
    model_id: str,
    project: str,
    email: str,
    session_count: int,
    input_tokens: int,
    output_tokens: int,
    total_tokens: int,
    cache_read_tokens: int,
    cache_write_tokens: int,
    reasoning_tokens: int,
    cost: float,
) -> None:
    """在调用方事务内 upsert 一行日表聚合结果。

    Args:
        engine: 同步引擎（仅用于判断方言）。
        conn: 调用方已开启的写事务连接。
        d: 计费时区下的日历日。
        scope: 计费范围。
        agent_id: Agent / 数字员工标识。
        model_id: 模型标识（空串表示未知）。
        project: 项目名（空串表示未知）。
        email: 邮箱（空串表示未知）。
        session_count: 去重会话数。
        input_tokens / output_tokens / total_tokens / cache_read_tokens
            / cache_write_tokens / reasoning_tokens: 各维度 token 汇总。
        cost: 已计算的费用汇总（回填口径）。
    """
    stmt = build_on_conflict_insert(
        engine,
        token_usage_daily,
        {
            "date": d,
            "scope": scope,
            "agent_id": agent_id,
            "model_id": model_id,
            "project": project,
            "email": email,
            "session_count": session_count,
            "input_tokens": input_tokens,
            "output_tokens": output_tokens,
            "total_tokens": total_tokens,
            "cache_read_tokens": cache_read_tokens,
            "cache_write_tokens": cache_write_tokens,
            "reasoning_tokens": reasoning_tokens,
            "cost": cost,
            "updated_at": datetime.now(timezone.utc),
        },
        index_elements=["date", "scope", "agent_id", "model_id", "project", "email"],
        update_cols=list(TOKEN_USAGE_DAILY_UPDATE_COLUMNS),
    )
    conn.execute(stmt)

