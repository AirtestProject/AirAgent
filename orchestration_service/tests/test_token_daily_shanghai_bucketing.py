# coding=utf-8
"""token_usage_daily 按东8区（Asia/Shanghai）自然日分桶的测试。

覆盖：
  - ``build_log_date_expr`` 采 Postgres ``at time zone 'Asia/Shanghai'`` 切日（而非 UTC）；
  - ``log_date_floor`` 把 UTC 时刻换算到上海日历日（跨午夜边界）；
  - ``log_today`` 返回东8区今日（与分桶口径一致）。
"""

from __future__ import annotations

import os
import sys

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo

import pytest
from sqlalchemy.dialects import postgresql

from billing.time import (
    log_date_floor,
    log_today,
)
from billing.db.repository import build_log_date_expr


_SH = ZoneInfo("Asia/Shanghai")


def test_build_log_date_expr_postgres_uses_shanghai():
    """Postgres 分支应生成 ``(created_at AT TIME ZONE 'Asia/Shanghai')::date``，而非 UTC。"""
    expr = build_log_date_expr("postgresql")
    compiled = expr.compile(dialect=postgresql.dialect())
    sql = str(compiled).lower()
    assert "timezone" in sql
    assert "date(" in sql
    # 时区以 bind 参数传入（与原有 ``timezone("UTC", ...)`` 一致），断言其值为东8区而非 UTC。
    param_values = [str(v).lower() for v in (compiled.params or {}).values()]
    assert "asia/shanghai" in param_values
    assert "utc" not in param_values


def test_build_log_date_expr_sqlite_falls_back():
    """SQLite 分支兜底取日期字符串前缀（生产走 Postgres，此处仅防回归）。"""
    expr = build_log_date_expr("sqlite")
    assert expr is not None


def test_log_date_floor_crosses_utc_midnight_to_shanghai():
    """UTC 前一天晚间的记录应归入上海后一天的日历日。"""
    # 2026-08-28 21:00 UTC == 2026-08-29 05:00+08
    assert log_date_floor(datetime(2026, 8, 28, 21, 0, tzinfo=timezone.utc)) == date(2026, 8, 29)
    # 2026-08-29 00:30 UTC == 2026-08-29 08:30+08，同日
    assert log_date_floor(datetime(2026, 8, 29, 0, 30, tzinfo=timezone.utc)) == date(2026, 8, 29)
    # 原本按 UTC 就是 08-29、上海也是 08-29 的中间时刻
    assert log_date_floor(datetime(2026, 8, 29, 12, 0, tzinfo=timezone.utc)) == date(2026, 8, 29)


def test_log_date_floor_naive_treated_as_utc_then_shanghai():
    """无时区的 datetime 视为 UTC（落库口径），再换算到上海日历日。"""
    assert log_date_floor(datetime(2026, 8, 28, 21, 0)) == date(2026, 8, 29)


def test_log_date_floor_shanghai_tz_input_idempotent():
    """已带上海时区的时间返回其自身日历日。"""
    assert (
        log_date_floor(datetime(2026, 8, 29, 0, 10, tzinfo=_SH))
        == date(2026, 8, 29)
    )


def test_log_today_matches_shanghai_date():
    """log_today 应与独立计算的东8区今日一致（验证口径接线）。"""
    assert log_today() == datetime.now(timezone.utc).astimezone(_SH).date()


if __name__ == "__main__":
    raise SystemExit(pytest.main([__file__, "-v"]))
