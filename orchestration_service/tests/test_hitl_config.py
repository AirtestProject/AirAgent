# coding=utf-8
"""HITL 共享等待时间配置测试。"""

import pytest

from digital_worker.hitl.config import (
    DEFAULT_HITL_MAX_WAIT_SECONDS,
    read_hitl_max_wait_seconds,
)


def test_hitl_max_wait_defaults_to_24_hours(monkeypatch):
    """环境变量未设置时返回默认 24 小时。"""
    monkeypatch.delenv("HITL_MAX_WAIT_SECONDS", raising=False)

    assert read_hitl_max_wait_seconds() == DEFAULT_HITL_MAX_WAIT_SECONDS


def test_hitl_max_wait_reads_environment(monkeypatch):
    """直连与编排共享的读取器应使用环境变量值。"""
    monkeypatch.setenv("HITL_MAX_WAIT_SECONDS", "7200")

    assert read_hitl_max_wait_seconds() == 7200


def test_hitl_max_wait_invalid_value_fails_at_startup(monkeypatch):
    """统一采用进程启动期的报错策略，直连与编排不再各自回退。"""
    monkeypatch.setenv("HITL_MAX_WAIT_SECONDS", "invalid")

    with pytest.raises(ValueError, match="hitl.max_wait_seconds"):
        read_hitl_max_wait_seconds()
