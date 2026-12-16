# coding=utf-8
"""本地日历判定与 HITL 截止落点顺延的回归测试。"""

from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock

import httpx
import pytest

from utils import holiday_calendar as calendar
from utils.holiday_calendar import load_holiday_calendar_config

_SHANGHAI = timezone(timedelta(hours=8))


def _timestamp(text: str) -> float:
    """把测试中的东八区钟面时间转为墙钟时间戳。"""
    return datetime.fromisoformat(text).replace(tzinfo=_SHANGHAI).timestamp()


@pytest.fixture(autouse=True)
def configured_calendar(tmp_path, monkeypatch):
    """给所有用例加载同一份独立文件，不依赖部署方的年度安排。"""
    path = tmp_path / "holiday_calendar.yaml"
    path.write_text(
        'holidays: ["20260925", "20261001", "20261002", '
        '"20261005", "20261006", "20261007", "20270101"]\n'
        'workdays: ["20261010"]\n',
        encoding="utf-8",
    )
    monkeypatch.setattr(calendar, "_CONFIG", load_holiday_calendar_config(path))
    return path


@pytest.mark.parametrize(
    ("day", "expected"),
    [
        ("2026-10-01", True),
        ("2026-10-05", True),
        ("2026-10-10", False),
        ("2026-07-01", False),
        ("2026-07-04", True),
        ("2026-07-05", True),
        ("2035-06-13", False),
        ("2035-06-16", True),
    ],
)
def test_configured_dates_override_weekends(day, expected):
    """显式日期覆盖周末规则，未配置的日期和年份仍按星期判定。"""
    assert calendar.is_holiday(date.fromisoformat(day)) is expected


@pytest.mark.parametrize(
    ("start", "wait_seconds", "expected"),
    [
        ("2026-07-03T12:00", 86400, "2026-07-06T12:00"),
        ("2026-09-30T20:00", 5 * 3600, "2026-10-08T01:00"),
        ("2026-10-09T18:00", 6 * 3600, "2026-10-10T00:00"),
        ("2026-10-02T12:00", 86400, "2026-10-08T12:00"),
        ("2026-09-25T16:00", 600, "2026-09-28T16:10"),
        ("2026-07-04T16:00", 86400, "2026-07-06T16:00"),
        ("2026-07-01T10:00", 4 * 3600, "2026-07-01T14:00"),
        ("2026-07-01T10:00", 0, "2026-07-01T10:00"),
        ("2026-07-01T10:00", -5, "2026-07-01T09:59:55"),
        ("2026-12-31T20:00", 5 * 3600, "2027-01-04T01:00"),
        ("2026-09-24T16:00", 4 * 86400, "2026-09-28T16:00"),
    ],
)
def test_deadline_only_advances_holiday_landing(start, wait_seconds, expected):
    """仅顺延自然落点，覆盖长假、补班、跨年与窗口内部不冻结的原有语义。"""
    assert calendar.calendar_advance(
        _timestamp(start), wait_seconds
    ) == pytest.approx(_timestamp(expected))


def test_deadline_uses_shanghai_date():
    """UTC 周日 16:00 已是上海周一，不应继续顺延。"""
    start = datetime(2026, 7, 5, 16, tzinfo=timezone.utc).timestamp()
    assert calendar.calendar_advance(start, 0) == start


def test_queries_do_not_read_files_or_request_network(configured_calendar, monkeypatch):
    """文件修改不热更新，查询期间不读文件也不发起日历请求。"""
    configured_calendar.write_text("holidays: []\nworkdays: []\n", encoding="utf-8")
    forbidden = Mock(side_effect=AssertionError("查询期间不应进行 I/O"))
    monkeypatch.setattr(Path, "read_text", forbidden)
    monkeypatch.setattr(httpx, "AsyncClient", forbidden)
    monkeypatch.setattr(httpx, "Client", forbidden)

    assert calendar.is_holiday(date(2026, 10, 1)) is True
    assert calendar.calendar_advance(
        _timestamp("2026-09-30T20:00"), 5 * 3600
    ) == pytest.approx(_timestamp("2026-10-08T01:00"))
    forbidden.assert_not_called()


def test_iteration_limit_prevents_infinite_advance(monkeypatch):
    """异常的连续放假判定仍受迭代上限保护。"""
    monkeypatch.setattr(calendar, "is_holiday", lambda day: True)
    monkeypatch.setattr(calendar, "_MAX_ADVANCE_ITER", 3)
    start = _timestamp("2026-07-01T10:00")
    assert calendar.calendar_advance(start, 0) == start + 3 * 86400
