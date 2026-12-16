# coding=utf-8
"""数字员工 HITL 等待策略的共享配置读取。"""

from __future__ import annotations

from settings import get_settings
from settings.schema import HitlSettings


DEFAULT_HITL_MAX_WAIT_SECONDS = HitlSettings().max_wait_seconds


def read_hitl_max_wait_seconds() -> int:
    """读取数字员工 HITL 最大等待时间。

    Returns:
        最大等待秒数，与进程其他 HITL 读取点共享配置。
    """
    return get_settings().hitl.max_wait_seconds
