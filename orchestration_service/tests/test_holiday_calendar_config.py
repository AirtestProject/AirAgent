# coding=utf-8
"""本地日历文件的路径、严格校验及失败回退测试。"""

import os
import subprocess
import sys
from datetime import date
from unittest.mock import Mock

import pytest
import yaml
from pydantic import ValidationError

from utils import holiday_calendar as config_module
from utils.holiday_calendar import (
    CONFIG_PATH_ENV,
    DEFAULT_CONFIG_PATH,
    HolidayCalendarConfig,
    load_holiday_calendar_config,
)


def test_load_dates_and_deduplicate(tmp_path, monkeypatch):
    """接受引号字符串及 YAML 整数日期；合法文件不产生降级告警。"""
    path = tmp_path / "calendar.yaml"
    path.write_text(
        'holidays: ["20261001", 20261002, "20261001"]\n'
        'workdays: ["20261010"]\n',
        encoding="utf-8",
    )
    warning = Mock()
    monkeypatch.setattr(config_module, "log_warning", warning)
    config = load_holiday_calendar_config(path)
    assert config.holidays == {date(2026, 10, 1), date(2026, 10, 2)}
    assert config.workdays == {date(2026, 10, 10)}
    warning.assert_not_called()


def test_config_is_immutable():
    """日历快照及日期集合均不可变。"""
    config = HolidayCalendarConfig()
    assert isinstance(config.holidays, frozenset)
    with pytest.raises(ValidationError):
        config.holidays = frozenset()


def test_path_precedence(tmp_path, monkeypatch):
    """显式路径优先于环境变量；省略路径时读取环境变量指定的文件。"""
    path = tmp_path / "calendar.yaml"
    path.write_text('holidays: ["20260101"]\n', encoding="utf-8")
    monkeypatch.setenv(CONFIG_PATH_ENV, str(path))
    assert load_holiday_calendar_config().holidays == {date(2026, 1, 1)}
    explicit = tmp_path / "explicit.yaml"
    explicit.write_text('workdays: ["20261010"]\n', encoding="utf-8")
    assert load_holiday_calendar_config(explicit).holidays == frozenset()
    assert load_holiday_calendar_config(explicit).workdays == {date(2026, 10, 10)}


def test_relative_env_path(tmp_path, monkeypatch):
    """环境变量中的相对路径按进程工作目录解析。"""
    monkeypatch.chdir(tmp_path)
    (tmp_path / "calendar.yaml").write_text(
        'holidays: ["20260101"]\n', encoding="utf-8"
    )
    monkeypatch.setenv(CONFIG_PATH_ENV, "calendar.yaml")
    assert load_holiday_calendar_config().holidays == {date(2026, 1, 1)}


def test_default_path_independent_of_working_directory(tmp_path, monkeypatch):
    """默认文件按源码位置解析，不依赖工作目录或其中维护的具体日期。"""
    expected = load_holiday_calendar_config(DEFAULT_CONFIG_PATH)
    monkeypatch.delenv(CONFIG_PATH_ENV, raising=False)
    monkeypatch.chdir(tmp_path)
    assert DEFAULT_CONFIG_PATH.is_file()
    assert load_holiday_calendar_config() == expected


def test_fresh_process_loads_calendar_from_env(tmp_path):
    """新进程导入日历时即读取挂载文件，HITL 与计费共用同一快照。"""
    path = tmp_path / "calendar.yaml"
    path.write_text(
        'holidays: ["20261001"]\nworkdays: ["20261010"]\n', encoding="utf-8"
    )
    env = {
        **os.environ,
        CONFIG_PATH_ENV: str(path),
        "PYTHONPATH": str(DEFAULT_CONFIG_PATH.parent.parent),
        "PYTHONDONTWRITEBYTECODE": "1",
    }
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "from datetime import date; "
            "from utils.holiday_calendar import is_holiday; "
            "from billing.pricing.day_type import classify_day; "
            "assert is_holiday(date(2026, 10, 1)); "
            "assert not is_holiday(date(2026, 10, 10)); "
            "assert classify_day(date(2026, 10, 1)) == 'statutory_holiday'; "
            "assert classify_day(date(2026, 10, 10)) == 'weekend'",
        ],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.parametrize("contents", ["", "{}", "holidays: []\nworkdays: []\n"])
def test_empty_config_is_normal(tmp_path, monkeypatch, contents):
    """没有例外日期是正常配置，不应告警。"""
    path = tmp_path / "calendar.yaml"
    path.write_text(contents, encoding="utf-8")
    warning = Mock()
    monkeypatch.setattr(config_module, "log_warning", warning)
    assert load_holiday_calendar_config(path) == HolidayCalendarConfig()
    warning.assert_not_called()


@pytest.mark.parametrize(
    "raw",
    [
        [],
        False,
        {"holiday": ["20261001"]},
        {"api": {"enable": True}, "holidays": ["20261001"]},
        {"holidays": "20261001"},
        {"holidays": None},
        {"holidays": ["20261001", "2026-10-02"]},
        {"holidays": ["20261001", "20260230"]},
        {"holidays": ["20261001", True]},
        {"holidays": ["20261001", None]},
        {"holidays": ["20261001", 20261002.0]},
        {"holidays": ["20261001", {"date": "20261002"}]},
        {"holidays": ["20261001"], "workdays": {"20261010": True}},
        {"holidays": ["20261001"], "workdays": ["20261001"]},
    ],
)
def test_invalid_config_rejects_whole_snapshot(tmp_path, monkeypatch, raw):
    """未知字段、非法日期和冲突日期均告警一次，避免错误配置部分生效。"""
    path = tmp_path / "calendar.yaml"
    path.write_text(yaml.safe_dump(raw), encoding="utf-8")
    warning = Mock()
    monkeypatch.setattr(config_module, "log_warning", warning)
    assert load_holiday_calendar_config(path) == HolidayCalendarConfig()
    warning.assert_called_once()


@pytest.mark.parametrize("failure", ["missing", "yaml", "encoding", "directory"])
def test_unreadable_file_returns_empty_calendar(tmp_path, monkeypatch, failure):
    """文件缺失、非法 YAML、非法编码及不可读路径不阻断主流程。"""
    path = tmp_path / "calendar.yaml"
    if failure == "yaml":
        path.write_text("holidays: [unclosed", encoding="utf-8")
    elif failure == "encoding":
        path.write_bytes(b"\xff")
    elif failure == "directory":
        path.mkdir()
    warning = Mock()
    monkeypatch.setattr(config_module, "log_warning", warning)
    assert load_holiday_calendar_config(path) == HolidayCalendarConfig()
    warning.assert_called_once()
