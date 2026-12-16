# coding=utf-8
"""离线运维 CLI：按 (date, project, email, agent_id, scope) 维度查询/刷新 token 消耗。

新入口为 ``python -m billing.cli.daily_refresh``，参数、默认区间、退出码与输出语义与
旧命令 ``python -m db.scripts.token_usage_daily_refresh`` 完全一致；旧路径在迁移期保留
为纯转发入口，cron 切换后删除。
"""

from __future__ import annotations

import argparse
import logging
import os
from datetime import date, datetime, timedelta

from sqlalchemy import create_engine

from billing.db.engine import configure_engine, configure_sessions_table, get_engine
from billing.reporting.daily import (
    QueryResult,
    query_daily_backfilled_cost,
    query_log_audit_cost,
    refresh_daily_backfilled_cost,
)
from billing.time import log_today

logger = logging.getLogger(__name__)

# 环境变量名，用于指定 PostgreSQL 连接字符串。
ENV_PGDB_URL = "PGDB_URL"

# agno sessions 表名及所在 schema。
DEFAULT_SESSIONS_TABLE = "agno_sessions"
DEFAULT_SESSIONS_SCHEMA = "ai"  # agno PostgresDb 固定使用 "ai" schema


def _format_table(result: QueryResult) -> str:
    """按终端表格格式输出。"""
    if not result.rows:
        return "（无数据）"

    col_widths = {
        "date": 12, "project": 16, "email": 30, "agent_id": 30, "scope": 16,
        "input_tokens": 14, "output_tokens": 14, "total_tokens": 14,
        "sessions": 10, "cost": 10,
    }

    for r in result.rows:
        col_widths["date"] = max(col_widths["date"], len(r.date))
        col_widths["project"] = max(col_widths["project"], len(r.project))
        col_widths["email"] = max(col_widths["email"], len(r.email))
        col_widths["agent_id"] = max(col_widths["agent_id"], len(r.agent_id))
        col_widths["scope"] = max(col_widths["scope"], len(r.scope))
        col_widths["input_tokens"] = max(col_widths["input_tokens"], len(f"{r.input_tokens:,}"))
        col_widths["output_tokens"] = max(col_widths["output_tokens"], len(f"{r.output_tokens:,}"))
        col_widths["total_tokens"] = max(col_widths["total_tokens"], len(f"{r.total_tokens:,}"))
        col_widths["cost"] = max(col_widths["cost"], len(f"{r.cost:.4f}"))

    header = (
        f"{'date':<{col_widths['date']}}  "
        f"{'project':<{col_widths['project']}}  "
        f"{'email':<{col_widths['email']}}  "
        f"{'agent_id':<{col_widths['agent_id']}}  "
        f"{'scope':<{col_widths['scope']}}  "
        f"{'input_tokens':>{col_widths['input_tokens']}}  "
        f"{'output_tokens':>{col_widths['output_tokens']}}  "
        f"{'total_tokens':>{col_widths['total_tokens']}}  "
        f"{'sessions':>{col_widths['sessions']}}  "
        f"{'cost':>{col_widths['cost']}}"
    )
    separator = "-" * len(header)
    lines = [separator, header, separator]

    for r in result.rows:
        lines.append(
            f"{r.date:<{col_widths['date']}}  "
            f"{r.project:<{col_widths['project']}}  "
            f"{r.email:<{col_widths['email']}}  "
            f"{r.agent_id:<{col_widths['agent_id']}}  "
            f"{r.scope:<{col_widths['scope']}}  "
            f"{r.input_tokens:>{col_widths['input_tokens']},}  "
            f"{r.output_tokens:>{col_widths['output_tokens']},}  "
            f"{r.total_tokens:>{col_widths['total_tokens']},}  "
            f"{r.session_count:>{col_widths['sessions']}}  "
            f"{r.cost:>{col_widths['cost']}.4f}"
        )

    lines.append(separator)
    s = result.summary
    lines.append(
        f"区间: {result.start_date} ~ {result.end_date}  "
        f"总计: {s['total_tokens']:,} tokens  "
        f"费用: ¥{s['total_cost']:.4f}  "
        f"项目数: {s['unique_projects']}  "
        f"邮箱数: {s['unique_emails']}  "
        f"agent数: {s['unique_agents']}"
    )
    return "\n".join(lines)


def _parse_date(value: str) -> date:
    """解析用户输入的日期字符串为 date 对象。"""
    return datetime.strptime(value, "%Y-%m-%d").date()


def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="billing.cli.daily_refresh",
        description="按 (date, project, email, agent_id, scope) 维度离线查询每用户每 agent 的 token 消耗。",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
示例:
  python -m billing.cli.daily_refresh
  python -m billing.cli.daily_refresh --start 2026-06-01 --end 2026-06-08
  python -m billing.cli.daily_refresh --format json
  python -m billing.cli.daily_refresh --format csv
  python -m billing.cli.daily_refresh --project topqa
  python -m billing.cli.daily_refresh --email someone@example.com
  python -m billing.cli.daily_refresh --scope remote_worker
  python -m billing.cli.daily_refresh --from-logs --write-daily
""",
    )

    parser.add_argument(
        "--start",
        type=_parse_date,
        default=None,
        help="起始日期 YYYY-MM-DD（默认：end 的前一天）",
    )
    parser.add_argument(
        "--end",
        type=_parse_date,
        default=None,
        help="结束日期 YYYY-MM-DD（默认：今天）",
    )
    parser.add_argument(
        "--format",
        choices=["table", "json", "csv"],
        default="table",
        help="输出格式（默认: table）",
    )
    parser.add_argument(
        "--scope",
        default=None,
        help="按 scope 过滤（loop_agent / title_agent / remote_worker / webhook_agent）",
    )
    parser.add_argument("--project", default=None, dest="project_filter", help="按 project 模糊过滤")
    parser.add_argument("--email", default=None, dest="email_filter", help="按 email 模糊过滤")
    parser.add_argument("--agent-id", default=None, dest="agent_id_filter", help="按 agent_id 精确过滤")
    parser.add_argument(
        "--sessions-table", default=DEFAULT_SESSIONS_TABLE,
        help=(
            f"sessions 表名（仅在 log.project 为空的历史行兜底时查询，默认: {DEFAULT_SESSIONS_TABLE}）"
        ),
    )
    parser.add_argument(
        "--sessions-schema", default=DEFAULT_SESSIONS_SCHEMA,
        help=f"sessions schema（默认: {DEFAULT_SESSIONS_SCHEMA}）",
    )
    parser.add_argument(
        "--from-logs", action="store_true",
        help="从 token_usage_log 明细聚合查询（用于交叉验证 daily 表数据）",
    )
    parser.add_argument(
        "--write-daily", action="store_true",
        help="从 log 表覆盖式重算并写入 daily 表（仅在 --from-logs 生效，用于修复 daily 数据异常）",
    )
    parser.add_argument("--verbose", "-v", action="store_true", help="打印 DEBUG 日志")
    parser.add_argument("--output", "-o", default=None, help="输出到文件（默认 stdout）")
    return parser


def _init_engine_from_env() -> None:
    """从环境变量 PGDB_URL 初始化数据库引擎。"""
    db_url = os.environ.get(ENV_PGDB_URL)
    if not db_url:
        raise RuntimeError(
            f"环境变量 {ENV_PGDB_URL} 未设置，"
            f"请设置后重试，如: PGDB_URL=\"postgresql://user:pass@host:port/db\""
        )

    if get_engine() is not None:
        return  # 外部已初始化

    engine = create_engine(
        db_url,
        pool_size=2,
        max_overflow=4,
        pool_pre_ping=True,
        pool_recycle=3600,
    )
    configure_engine(engine)
    logger.info("已从 %s 初始化数据库引擎", ENV_PGDB_URL)


def main(argv: list[str] | None = None) -> int:
    parser = _build_arg_parser()
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.DEBUG if getattr(args, "verbose", False) else logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    try:
        _init_engine_from_env()
    except RuntimeError as exc:
        logger.error(str(exc))
        return 1

    configure_sessions_table(args.sessions_table, schema=args.sessions_schema)

    today = log_today()
    # 默认刷新 [昨天, 今天]（东8区）：凌晨 cron 场景下覆盖昨日全天 + 今日已产生的数据。
    # 仅传一端时，缺失的 start 回退为 end 的前一天、缺失的 end 回退为今天。
    end_date = args.end or today
    start_date = args.start or (end_date - timedelta(days=1))

    if start_date > end_date:
        logger.error("起始日期必须 <= 结束日期: %s > %s", start_date, end_date)
        return 1

    logger.info(
        "query start start=%s end=%s scope=%s project=%s email=%s agent_id=%s",
        start_date, end_date, args.scope,
        args.project_filter, args.email_filter, args.agent_id_filter,
    )

    if args.write_daily and not args.from_logs:
        logger.warning(
            "--write-daily 仅在 --from-logs 模式下生效，当前为 daily 模式，忽略该参数"
        )

    try:
        if args.from_logs:
            logger.info("模式: 从 token_usage_log 明细聚合查询")
            result = query_log_audit_cost(
                start_date=start_date,
                end_date=end_date,
                scope=args.scope,
                project_filter=args.project_filter,
                email_filter=args.email_filter,
                agent_id_filter=args.agent_id_filter,
            )
            if args.write_daily:
                logger.info(
                    "--write-daily 已启用：覆盖式重算区间 %s ~ %s 的 daily 表",
                    start_date, end_date,
                )
                rows_written = refresh_daily_backfilled_cost(start_date, end_date)
                logger.info("write_daily 完成: 写入 %d 行", rows_written)
        else:
            logger.info("模式: 从 token_usage_daily 查询")
            result = query_daily_backfilled_cost(
                start_date=start_date,
                end_date=end_date,
                scope=args.scope,
                project_filter=args.project_filter,
                email_filter=args.email_filter,
                agent_id_filter=args.agent_id_filter,
            )
    except Exception as exc:
        logger.exception("查询失败: %s", exc)
        return 1

    # --write-daily 模式下仅 --verbose 时输出详细统计，否则只输出写入结果日志
    if args.write_daily and not args.verbose:
        return 0

    if args.format == "json":
        output = result.to_json()
    elif args.format == "csv":
        output = result.to_csv()
    else:
        output = _format_table(result)

    if args.output:
        with open(args.output, "w", encoding="utf-8") as f:
            f.write(output)
            f.write("\n")
        logger.info("结果已写入 %s，共 %d 行", args.output, result.total_rows)
    else:
        print(output)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
