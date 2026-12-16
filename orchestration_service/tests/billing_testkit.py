# coding=utf-8
"""计费测试共用装配：把测试引擎注册给 ``billing.db`` 并重置单例。

引擎单例（``billing.db.engine._engine``）与建表缓存
（``billing.db.migrations._tables_created_for``）是进程级状态：测试必须显式重置，
否则上一个用例的引擎 / 已建表标记会串到下一个用例。

只服务测试，不属于生产 API。
"""

from __future__ import annotations

from typing import Any


def configure_test_engine(engine: Any) -> None:
    """重置计费引擎单例，并把给定引擎注册给计费存储（含幂等建表与迁移）。"""
    from billing.db import engine as engine_module
    from billing.db import migrations as migrations_module

    engine_module._engine = None
    migrations_module._tables_created_for.clear()
    engine_module.configure_engine(engine)


def reset_test_engine() -> None:
    """清空计费引擎单例与建表缓存，避免状态跨用例泄漏。"""
    from billing.db import engine as engine_module
    from billing.db import migrations as migrations_module

    engine_module._engine = None
    migrations_module._tables_created_for.clear()