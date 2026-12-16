# coding=utf-8
"""项目全局 Redis 客户端工厂（``utils/redis_client``）的单元测试。

覆盖：配置解析、未配置时的 None 降级、独立实例的连接池参数、共享单例按 URL 缓存、
构造失败降级，以及"业务模块不再从事件缓冲借 Redis 句柄"的回归防护。
"""

from __future__ import annotations

from unittest.mock import patch

import pytest
import redis
import redis.asyncio as aioredis

import utils.redis_client as rc


@pytest.fixture(autouse=True)
def _isolate_shared_client_cache():
    """隔离共享单例缓存，避免用例间因同 URL 互相命中而串扰。"""
    with patch.dict(rc._shared_sync_clients, clear=True), patch.dict(
        rc._shared_async_clients, clear=True
    ):
        yield


@pytest.fixture
def configured_redis_url(monkeypatch) -> str:
    """把活动配置的 Redis URL 指向本地地址（不建立真实连接）。"""
    from configuration import get_active_config

    url = "redis://localhost:6379/0"
    monkeypatch.setattr(get_active_config(), "event_buffer_redis_url", url)
    return url


@pytest.fixture
def unconfigured_redis_url(monkeypatch) -> None:
    """显式把活动配置的 Redis URL 置空，模拟未启用 Redis。"""
    from configuration import get_active_config

    monkeypatch.setattr(get_active_config(), "event_buffer_redis_url", None)


def test_url_unconfigured_returns_none(unconfigured_redis_url):
    """未配置 EVENT_BUFFER_REDIS_URL 时，URL 与可用性判定都为空。"""
    assert rc.get_redis_url() is None
    assert rc.is_redis_configured() is False


def test_url_reads_active_config(configured_redis_url):
    """URL 与可用性判定来自活动配置。"""
    assert rc.get_redis_url() == configured_redis_url
    assert rc.is_redis_configured() is True


def test_create_clients_unconfigured_returns_none(unconfigured_redis_url):
    """未配置 Redis 时，显式创建也返回 None（调用方走降级分支）。"""
    assert rc.create_sync_redis_client() is None
    assert rc.create_async_redis_client() is None


def test_shared_getters_unconfigured_returns_none(unconfigured_redis_url):
    """未配置 Redis 时，共享 getter 返回 None。"""
    assert rc.get_sync_redis_client() is None
    assert rc.get_async_redis_client() is None


def test_create_sync_client_single_node_options():
    """同步客户端走单机模式，decode_responses=False 与事件缓冲保持一致。"""
    client = rc.create_sync_redis_client("redis://localhost:6379/0")
    assert isinstance(client, redis.Redis)
    kw = client.connection_pool.connection_kwargs
    assert kw["decode_responses"] is False
    assert kw["health_check_interval"] == rc.DEFAULT_HEALTH_CHECK_INTERVAL
    assert kw["host"] == "localhost"
    assert kw["port"] == 6379


def test_create_async_client_applies_pool_options():
    """异步客户端透传连接池容量与超时参数。"""
    client = rc.create_async_redis_client(
        "redis://localhost:6379/0",
        max_connections=8,
        socket_timeout=90.0,
        socket_connect_timeout=10.0,
        socket_keepalive=True,
    )
    assert isinstance(client, aioredis.Redis)
    pool = client.connection_pool
    assert pool.max_connections == 8
    kw = pool.connection_kwargs
    assert kw["socket_timeout"] == 90.0
    assert kw["socket_connect_timeout"] == 10.0
    assert kw["socket_keepalive"] is True


def test_create_async_client_omits_unspecified_options():
    """未指定可选项时不写入 None，避免覆盖 redis-py 默认值。"""
    client = rc.create_async_redis_client("redis://localhost:6379/0")
    assert isinstance(client, aioredis.Redis)
    kw = client.connection_pool.connection_kwargs
    assert "socket_timeout" not in kw
    assert "socket_connect_timeout" not in kw
    assert "socket_keepalive" not in kw
    assert kw["host"] == "localhost"


def test_shared_clients_cached_per_url(configured_redis_url):
    """共享 getter 按 URL 缓存：同 URL 复用同一实例，配置变更后换新实例。"""
    from configuration import get_active_config

    sync_first = rc.get_sync_redis_client()
    async_first = rc.get_async_redis_client()
    assert sync_first is not None and async_first is not None
    assert rc.get_sync_redis_client() is sync_first
    assert rc.get_async_redis_client() is async_first

    # 配置换成另一个 URL（不同 db）后不再复用旧实例
    other_url = "redis://localhost:6379/1"
    with patch.object(get_active_config(), "event_buffer_redis_url", other_url):
        assert rc.get_async_redis_client() is not async_first


def test_shared_getter_degrades_on_creation_failure(configured_redis_url):
    """客户端构造失败只降级为 None，不向上抛异常中断主流程。"""
    with patch.object(
        rc, "create_async_redis_client", side_effect=ValueError("bad url")
    ):
        assert rc.get_async_redis_client() is None


def test_shared_getter_caches_creation_failure(configured_redis_url):
    """构造失败的结果也按 URL 缓存（负缓存），不每次调用都重试并刷告警。"""
    with patch.object(
        rc, "create_async_redis_client", side_effect=ValueError("bad url")
    ) as create:
        assert rc.get_async_redis_client() is None
        assert rc.get_async_redis_client() is None
    assert create.call_count == 1


def test_explicit_params_win_over_url_query():
    """显式连接参数优先于 URL 查询串（from_url 的 querystring 优先级更高）。

    这是调用方显式超时/容量配置的安全不变量：部署方在
    ``EVENT_BUFFER_REDIS_URL`` 里写了同名参数也不能反杀调用方的强制值。
    """
    client = rc.create_async_redis_client(
        "redis://localhost:6379/0"
        "?socket_timeout=3&socket_keepalive=no&max_connections=100&client_name=qa",
        max_connections=8,
        socket_timeout=90.0,
        socket_connect_timeout=10.0,
        socket_keepalive=True,
    )
    assert client is not None
    pool = client.connection_pool
    kw = pool.connection_kwargs
    assert kw["socket_timeout"] == 90.0
    assert kw["socket_connect_timeout"] == 10.0
    assert kw["socket_keepalive"] is True
    assert pool.max_connections == 8
    # 与显式参数不同名的查询参数仍按 redis-py 语义生效
    assert kw["client_name"] == "qa"


def test_url_query_params_kept_when_not_overridden():
    """未显式传入的参数不受影响：URL 查询串照常生效。"""
    client = rc.create_async_redis_client("redis://localhost:6379/0?socket_timeout=7")
    assert client is not None
    assert client.connection_pool.connection_kwargs["socket_timeout"] == 7.0


def test_create_event_buffer_rejects_empty_url():
    """空 URL 属调用方参数错误，显式抛 ValueError 而非静默建出坏缓冲。"""
    from redis_event_buffer import create_redis_event_buffer

    with pytest.raises(ValueError):
        create_redis_event_buffer("")


@pytest.mark.asyncio
async def test_business_modules_ignore_event_buffer_handles(
    unconfigured_redis_url, monkeypatch
):
    """回归防护：event_buffer 上挂着 ``.r`` / ``.ar`` 也不再被业务模块采用。

    旧实现从 ``agno.os.managers.event_buffer`` 借句柄取客户端；现在一律走全局工厂，
    故即便缓冲暴露了句柄，未配置 Redis 时业务模块仍应判定为"Redis 不可用"。
    """
    from agno.os import managers

    from digital_worker.hitl.registry import HitlRegistry

    sentinel = object()
    fake_buffer = type("FakeBuffer", (), {"r": sentinel, "ar": sentinel})()
    monkeypatch.setattr(managers, "event_buffer", fake_buffer, raising=False)

    assert HitlRegistry()._get_async_redis() is None
