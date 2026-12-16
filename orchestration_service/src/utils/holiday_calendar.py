# coding=utf-8
"""HITL 与计费共用的本地日历。

配置在模块导入时加载一次，运行中的日期判定只读内存，不访问网络或文件。
配置中的 workdays / holidays 覆盖周末规则；文件更新后需重启进程。
日期获取、API 适配和年度安排维护由部署方在进程外完成。

本模块同时负责 YAML 加载与校验，仅接受 holidays / workdays 两个日期列表。
文件缺失、不可读或校验失败时告警并整体回退为空日历，不阻断 HITL 主流程。

时间戳按 Asia/Shanghai 换算，与 billing.time.BILLING_TZ 保持相同口径，
但不依赖计费模块，避免 HITL 对计费产生传递依赖。
"""

from __future__ import annotations

from settings import get_settings
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import yaml
from agno.utils.log import log_warning
from pydantic import (
    BaseModel,
    ConfigDict,
    ValidationError,
    field_validator,
    model_validator,
)

try:
    _TZ_SHANGHAI = ZoneInfo("Asia/Shanghai")
except ZoneInfoNotFoundError:
    _TZ_SHANGHAI = timezone(timedelta(hours=8))

CONFIG_PATH_ENV = "HOLIDAY_CALENDAR_CONFIG_PATH"
DEFAULT_CONFIG_PATH = (
    Path(__file__).resolve().parent.parent / "config" / "holiday_calendar.yaml"
)
_MAX_ADVANCE_ITER = 10_000


class HolidayCalendarConfig(BaseModel):
    """校验后的日历快照；日期集合互斥且不可变。"""

    model_config = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)

    holidays: frozenset[date] = frozenset()
    workdays: frozenset[date] = frozenset()

    @field_validator("holidays", "workdays", mode="before")
    @classmethod
    def _parse_dates(cls, value: Any) -> frozenset[date]:
        """把 YYYYMMDD 日期列表转为集合；任一非法条目使整份配置无效。"""
        if not isinstance(value, list):
            raise ValueError("应为 YYYYMMDD 日期列表")
        days: set[date] = set()
        for entry in value:
            if isinstance(entry, bool) or not isinstance(entry, (str, int)):
                raise ValueError("日期必须为 YYYYMMDD 字符串或整数")
            text = str(entry).strip()
            if len(text) != 8 or not text.isdigit():
                raise ValueError(f"日期 {entry!r} 必须使用 YYYYMMDD 格式")
            days.add(datetime.strptime(text, "%Y%m%d").date())
        return frozenset(days)

    @model_validator(mode="after")
    def _check_conflicts(self) -> HolidayCalendarConfig:
        """拒绝同一日期既放假又上班的冲突配置。"""
        if self.holidays & self.workdays:
            raise ValueError("holidays 与 workdays 不能包含同一日期")
        return self


def load_holiday_calendar_config(
    path: str | Path | None = None,
) -> HolidayCalendarConfig:
    """读取并校验一份日历文件；失败时告警并返回空日历。

    Args:
        path: 显式文件路径；未提供时使用配置中的 holiday_calendar_file。
            来自应用 YAML 的相对路径已由加载器按配置文件所在目录解析，
            来自 HOLIDAY_CALENDAR_CONFIG_PATH 的相对路径按进程工作目录解析；
            未配置时使用按源码位置解析的默认文件。

    Returns:
        不可变的日历快照；空文件等价于没有例外日期，加载失败则整体回退为空日历。
        本函数不缓存结果，业务模块在导入时调用一次。
    """
    config_path = (
        Path(path)
        if path is not None
        else Path(get_settings().holiday_calendar_file or DEFAULT_CONFIG_PATH)
    )
    try:
        raw = yaml.safe_load(config_path.read_text(encoding="utf-8"))
        return HolidayCalendarConfig.model_validate({} if raw is None else raw)
    except (OSError, UnicodeError, yaml.YAMLError, ValidationError) as exc:
        log_warning(
            f"节假日日历配置不可用 {config_path}，本进程仅按周末规则判定: {exc}"
        )
        return HolidayCalendarConfig()


_CONFIG = load_holiday_calendar_config()


def is_holiday(day: date) -> bool:
    """返回指定日历日期是否放假，而非是否属于严格意义的法定节假日。

    Args:
        day: Asia/Shanghai 口径的日历日期。

    Returns:
        配置为上班日返回 False，配置为放假日返回 True，其余日期按周末规则判定。
    """
    if day in _CONFIG.workdays:
        return False
    if day in _CONFIG.holidays:
        return True
    return day.weekday() >= 5


def calendar_advance(now_ts: float, max_wait_seconds: int) -> float:
    """先按自然时间计算截止时刻，仅在落点放假时顺延至工作日。

    不冻结等待窗口内的假期计时；顺延按整天进行，保留自然落点的钟点。
    因此假日 16:00 触发、等待 10 分钟，截止时刻为下一个工作日 16:10，
    而不是逐日冻结计时可能得到的次日 00:10。

    Args:
        now_ts: 当前墙钟时间戳，单位为秒。
        max_wait_seconds: HITL 自然等待时长，单位为秒。

    Returns:
        换算后的绝对截止时间戳；达到防御性迭代上限时返回已推进的位置。
    """
    end = now_ts + max_wait_seconds
    for _ in range(_MAX_ADVANCE_ITER):
        if not is_holiday(datetime.fromtimestamp(end, _TZ_SHANGHAI).date()):
            return end
        end += 86400.0
    return end


__all__ = [
    "CONFIG_PATH_ENV",
    "DEFAULT_CONFIG_PATH",
    "HolidayCalendarConfig",
    "calendar_advance",
    "is_holiday",
    "load_holiday_calendar_config",
]
