# coding=utf-8
"""pytest 全局夹具。

``agno.os.event_streams.get_event_stream()`` 的默认实现 ``InMemoryEventStream``
在**构造时**惰性捕获 ``agno.os.managers`` 上的 ``event_buffer`` /
``sse_subscriber_manager`` 单例，并把实例缓存在模块级全局里。用例若
monkeypatch 这两个单例（或安装自定义事件流），缓存下来的旧实例会让补丁失效，
且会把上一个用例的替身泄漏给后续用例（顺序相关的假失败）。

因此每个用例开始前把全局事件流重置为"未创建"：下一次 ``get_event_stream()``
会用**当前**单例重新包装，与生产上"启动早期安装、之后全程复用"的语义一致。

测试环境补齐（仅测试进程）：``sandbox.sandbox_config.preload_sandbox_configs()``
在导入期校验 profile 的 ``server`` 必须可解析为 http(s)，而计费/多模态测试并不连接
沙箱、也不读部署配置。这里用 ``setdefault`` 给出 dummy URL：真实环境已注入
``SANDBOX_SERVER`` / ``SANDBOX_SELF_SERVER`` 时不覆盖，生产沙箱配置不受影响。

``WEB_PLATFORM_BASE_URL`` 同理：传输层不再内置默认域名（平台地址是部署配置），
但绝大多数用例并不关心具体地址。给它一个不可路由的占位地址，真实环境已注入时不覆盖；
需要断言"未配置即报错"的用例自行 ``delenv``。
"""

from __future__ import annotations

import os

import pytest
import pytest_asyncio

# 仅测试环境：为沙箱 profile 提供可解析的 dummy server，避免导入期配置校验失败。
# 必须在被测模块 import（触发 preload）之前执行，因此放在 conftest 顶层。
os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.invalid")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox-self.invalid")
# 平台地址是部署配置（传输层无默认值）；用例一律把 httpx 换成替身，不会真的连它。
os.environ.setdefault("WEB_PLATFORM_BASE_URL", "http://qa-platform.invalid")

# 测试夹具扩展（公开导出副本中可能没有对应文件）。
try:
    from test_memory_fixtures import *  # noqa: F401,F403
except ModuleNotFoundError:
    pass


@pytest.fixture(autouse=True)
def _configured_extensions(monkeypatch, _reset_application_settings):
    """和部署入口一样显式装配测试配置；用空配置验证公共行为时不导入私有包。"""
    from extensions import (
        events, execution, lifecycle, main_agent_tools, projections, resources, workers,
    )
    from channel import reset_adapters
    from extensions.bootstrap import install_configured_extensions
    from mixin.response_stream_mixin import ResponseStreamMixin

    modules = (events, execution, lifecycle, main_agent_tools, workers, resources)
    monkeypatch.setattr(ResponseStreamMixin, "_hooks_frozen", False)
    monkeypatch.setattr(
        ResponseStreamMixin, "response_stream_hook_factories",
        ResponseStreamMixin.response_stream_hook_factories,
    )
    for module in modules:
        module.reset()
    projections.reset()
    reset_adapters()
    install_configured_extensions()
    # 安装只读取一次配置；清掉缓存后，测试内修改环境变量或 APP_CONFIG_FILE 才能
    # 被后续 get_settings() 重新读取，避免用例被装配顺序影响。
    from settings import reset_settings

    reset_settings()
    yield
    for module in modules:
        module.reset()
    projections.reset()
    reset_adapters()


@pytest.fixture(autouse=True)
def _reset_application_settings():
    """每个用例前后清除配置单例，隔离环境变量与 YAML 修改。"""
    from settings import reset_settings

    reset_settings()
    yield
    reset_settings()


@pytest_asyncio.fixture
async def redis_store():
    """显式启用专用临时实例，只清理本功能测试键，不触碰业务 Redis。"""
    from urllib.parse import urlsplit
    from redis.asyncio import Redis

    url = os.environ.get("LIFECYCLE_TEST_REDIS_URL")
    if not url:
        pytest.skip("需要显式配置临时 Redis")
    target = urlsplit(url)
    assert target.hostname in {"127.0.0.1", "localhost"} and target.port == 19643
    client = Redis.from_url(url, socket_connect_timeout=2, socket_timeout=2)
    directory = (await client.config_get("dir"))["dir"]
    if isinstance(directory, bytes):
        directory = directory.decode()
    assert directory.replace("\\", "/").endswith("/src/tmp")
    patterns = (
        "hitl:pending:test-lifecycle-*",
        "hitl:resume:test-lifecycle-*",
        "hitl:by_workflow:test-lifecycle-*", "hitl:cancel:test-lifecycle-*",
    )
    for pattern in patterns:
        keys = [key async for key in client.scan_iter(match=pattern)]
        if keys:
            await client.delete(*keys)
    try:
        yield client
    finally:
        await client.aclose()


@pytest.fixture(autouse=True)
def _isolate_cancellation_state(monkeypatch):
    """隔离复用测试运行标识的取消状态，避免取消用例污染后续执行。"""
    import agno.run.cancel as cancellation
    from agno.run.cancellation_management import InMemoryRunCancellationManager
    import utils.cancel_registry as registry

    monkeypatch.setattr(
        cancellation, "_cancellation_manager", InMemoryRunCancellationManager(),
    )
    monkeypatch.setattr(cancellation, "_cancellation_manager_explicitly_set", False)
    monkeypatch.setattr(registry, "_registry", registry.ParentChildRunRegistry())


@pytest.fixture(autouse=True)
def _reset_global_event_stream():
    """每个用例前清空全局事件流缓存，避免替身跨用例泄漏。"""
    import agno.os.event_streams as event_streams

    previous = event_streams._event_stream
    event_streams._event_stream = None
    yield
    event_streams._event_stream = previous


@pytest.fixture(autouse=True)
def _reset_billing_usage_registry():
    """每个用例前后清空 billing 的进程内 run 账本。

    账本按 run_id 存在进程内，用例复用 ``wf-1`` 这类固定 id 时若不重置，
    上一个用例的记录会串到下一个用例的结算结果里。
    """
    from billing.usage import staging

    staging.reset_usage_registry()
    yield
    staging.reset_usage_registry()


@pytest.fixture(autouse=True)
def _reset_remote_target_cache():
    """每个用例前后清空远端目标探测缓存。

    探测结果按 endpoint 缓存在进程内，而解析用例大量复用 ``http://remote`` 这类
    固定 endpoint：不重置会把上一个用例探测出的类型串给下一个用例。
    """
    from digital_worker.resolver import reset_remote_target_cache

    reset_remote_target_cache()
    yield
    reset_remote_target_cache()
