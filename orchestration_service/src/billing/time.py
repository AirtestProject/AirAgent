# coding=utf-8
"""计费时间叶子模块：东八区时区与日期/分钟换算的唯一来源。

计费侧（选档、日分桶、离线刷新默认区间）统一引用本模块，避免各处重复定义时区。
时区固定为 ``Asia/Shanghai``，不引入配置项；运行环境缺 tzdata 时回退固定 ``+08:00``
（上海无夏令时，两者等价）。

与共享日历 ``utils.holiday_calendar`` 的关系：该模块是 HITL 与计费共用的共享叶子，
其东八区常量保持自身定义以避免 ``hitl → billing`` 依赖，两处口径相同、均为固定东八区。
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

try:  # pragma: no cover - 取决于运行环境是否带 tzdata
    from zoneinfo import ZoneInfo

    BILLING_TZ = ZoneInfo("Asia/Shanghai")
except Exception:  # noqa: BLE001 - 缺 tzdata 时回退固定偏移
    BILLING_TZ = timezone(timedelta(hours=8), name="Asia/Shanghai")

# SQL 里 ``at time zone`` 使用的时区名（PostgreSQL 分桶表达式用）。
BILLING_TZ_NAME = "Asia/Shanghai"


def to_billing_local(request_time: int | float | datetime) -> datetime:
    """把请求时间换算为计费时区（Asia/Shanghai）的本地时间。

    Args:
        request_time: 请求时间。Unix 秒（int/float，UTC）或 datetime（无时区视为 UTC）。

    Returns:
        datetime: Asia/Shanghai 时区的 aware datetime。
    """
    if isinstance(request_time, datetime):
        dt = request_time
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(BILLING_TZ)
    return datetime.fromtimestamp(float(request_time), BILLING_TZ)


def request_time_minutes(request_time: int | float | datetime) -> int:
    """把请求时间换算为计费时区的当日分钟数（0~1439）。

    Args:
        request_time: 请求时间。Unix 秒（int/float，UTC）或 datetime（无时区视为 UTC）。

    Returns:
        int: 当日分钟数（0~1439；23:59:59 为 1439）。
    """
    local = to_billing_local(request_time)
    return local.hour * 60 + local.minute


def request_time_weekday_and_minutes(
    request_time: int | float | datetime,
) -> tuple[int, int]:
    """把请求时间换算为计费时区的 ``(ISO 星期, 当日分钟数)``。

    星期+时段计费需要同时用到两者，合并为一次时区换算，避免重复转换。

    Args:
        request_time: 请求时间。Unix 秒（int/float，UTC）或 datetime（无时区视为 UTC）。

    Returns:
        tuple[int, int]: ``(ISO 星期 1~7，当日分钟数 0~1439)``。
    """
    local = to_billing_local(request_time)
    return local.isoweekday(), local.hour * 60 + local.minute


def log_today() -> date:
    """返回计费时区（Asia/Shanghai）的今日日期，用于刷新区间边界。

    与 daily 分桶时区保持一致，否则凌晨时段（北京时间已跨天、UTC 未跨天）会差一天。
    """
    return datetime.now(timezone.utc).astimezone(BILLING_TZ).date()


def log_date_floor(dt: object) -> date:
    """把 UTC datetime/字符串截断到计费时区的日历日，兼容不同方言返回类型。

    daily 聚合按计费时区自然日切账，因此刷新起始日也按同一口径截断。

    Args:
        dt: ``datetime``（无时区视为 UTC）、``date``，或 SQLite 返回的 ISO 字符串。

    Returns:
        date: 计费时区下的日历日。
    """
    if isinstance(dt, datetime):
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(BILLING_TZ).date()
    if isinstance(dt, date):
        return dt
    # SQLite 的 datetime 列以 ISO 字符串返回；仅能按字符串前缀取日期（本地测试兜底）。
    text = str(dt)
    try:
        return datetime.fromisoformat(text).date()
    except ValueError:
        return date.fromisoformat(text.split(" ")[0])


__all__ = [
    "BILLING_TZ",
    "BILLING_TZ_NAME",
    "to_billing_local",
    "request_time_minutes",
    "request_time_weekday_and_minutes",
    "log_today",
    "log_date_floor",
]
