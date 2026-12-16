# coding=utf-8
"""``utils/continue_lock`` 的单元测试。

不依赖真实 Redis，用最小内存 fake 验证抢锁/释放/owner 校验/TTL/重抢语义。
"""

from __future__ import annotations

import time
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

import utils.continue_lock as lock_mod
from utils.continue_lock import (
    get_continue_lock_owner,
    make_continue_lock_owner,
    release_continue_lock,
    try_acquire_continue_lock,
)


class _FakeRedis:
    """最小内存 Redis，覆盖 continue 锁用到的 set(nx,ex)/get/eval 语义。"""

    def __init__(self) -> None:
        self.strings: dict[str, str] = {}
        self.expiry: dict[str, float] = {}

    async def set(self, key, value, nx: bool = False, ex=None):
        # 模拟 TTL 过期：过期视为 key 不存在
        if key in self.strings and self.expiry.get(key, float("inf")) > time.time():
            if nx:
                return None
        elif key in self.strings and self.expiry.get(key, 0) <= time.time():
            # 已过期，清理
            self.strings.pop(key, None)
            self.expiry.pop(key, None)
        if nx and key in self.strings:
            return None
        self.strings[key] = str(value)
        if ex is not None:
            self.expiry[key] = time.time() + ex
        return True

    async def get(self, key):
        if key in self.strings and self.expiry.get(key, float("inf")) <= time.time():
            self.strings.pop(key, None)
            self.expiry.pop(key, None)
            return None
        return self.strings.get(key)

    async def eval(self, script, num_keys, *args):
        key, owner = args[0], args[1]
        if self.strings.get(key) != owner:
            return 0
        del self.strings[key]
        self.expiry.pop(key, None)
        return 1


@pytest.fixture
def fake_redis(monkeypatch) -> _FakeRedis:
    """注入 _FakeRedis 替换 continue_lock 使用的全局 Redis 工厂 getter。"""
    fake = _FakeRedis()
    monkeypatch.setattr(lock_mod, "get_async_redis_client", lambda: fake)
    return fake


@pytest.mark.asyncio
async def test_acquire_success_then_second_fails(fake_redis):
    """抢锁成功后，他人再抢同一 run_id 应失败。"""
    owner_a = make_continue_lock_owner()
    owner_b = make_continue_lock_owner()

    assert await try_acquire_continue_lock("run-1", owner_a) is True
    assert await try_acquire_continue_lock("run-1", owner_b) is False
    assert await get_continue_lock_owner("run-1") == owner_a


@pytest.mark.asyncio
async def test_release_only_by_owner(fake_redis):
    """非 owner 释放应失败（返回 False），owner 释放才成功。"""
    owner_a = make_continue_lock_owner()
    owner_b = make_continue_lock_owner()
    await try_acquire_continue_lock("run-1", owner_a)

    # 非 owner 释放：no-op
    assert await release_continue_lock("run-1", owner_b) is False
    assert await get_continue_lock_owner("run-1") == owner_a

    # owner 释放：成功
    assert await release_continue_lock("run-1", owner_a) is True
    assert await get_continue_lock_owner("run-1") is None


@pytest.mark.asyncio
async def test_release_then_reacquire(fake_redis):
    """释放后他人可重新抢锁。"""
    owner_a = make_continue_lock_owner()
    owner_b = make_continue_lock_owner()
    await try_acquire_continue_lock("run-1", owner_a)
    await release_continue_lock("run-1", owner_a)

    assert await try_acquire_continue_lock("run-1", owner_b) is True
    assert await get_continue_lock_owner("run-1") == owner_b


@pytest.mark.asyncio
async def test_ttl_expiry_allows_reacquire(fake_redis, monkeypatch):
    """TTL 过期后锁自动释放，他人可抢。"""
    # 用极短 TTL 加速过期
    monkeypatch.setattr(
        lock_mod,
        "get_active_config",
        lambda: type("C", (), {"continue_lock_ttl_seconds": 1})(),
    )
    owner_a = make_continue_lock_owner()
    owner_b = make_continue_lock_owner()
    assert await try_acquire_continue_lock("run-1", owner_a, ttl=1) is True

    # 等待 TTL 过期
    fake_redis.expiry["hitl:continue:run-1"] = time.time() - 1
    assert await try_acquire_continue_lock("run-1", owner_b) is True
    assert await get_continue_lock_owner("run-1") == owner_b


@pytest.mark.asyncio
async def test_different_run_ids_independent(fake_redis):
    """不同 run_id 的锁互不影响。"""
    owner = make_continue_lock_owner()
    assert await try_acquire_continue_lock("run-1", owner) is True
    assert await try_acquire_continue_lock("run-2", owner) is True
    await release_continue_lock("run-1", owner)
    assert await get_continue_lock_owner("run-1") is None
    assert await get_continue_lock_owner("run-2") == owner


def test_owner_uniqueness():
    """同一进程多次生成 owner 应各不相同（uuid 区分）。"""
    owners = {make_continue_lock_owner() for _ in range(10)}
    assert len(owners) == 10


@pytest.mark.asyncio
async def test_acquire_uses_configured_ttl(monkeypatch):
    """普通续跑和历史快照恢复统一使用工作流配置中的锁有效期。"""
    client = SimpleNamespace(set=AsyncMock(return_value=True))
    monkeypatch.setattr(lock_mod, "get_async_redis_client", lambda: client)
    monkeypatch.setattr(
        lock_mod, "get_active_config",
        lambda: SimpleNamespace(continue_lock_ttl_seconds=1234),
    )

    assert await try_acquire_continue_lock("run-1", "owner")

    client.set.assert_awaited_once_with(
        "hitl:continue:run-1", "owner", nx=True, ex=1234,
    )


@pytest.mark.asyncio
async def test_redis_errors_do_not_allow_unprotected_continue(monkeypatch):
    """已配置 Redis 但操作失败时拒绝续跑，避免跨 Pod 重复执行。"""
    client = SimpleNamespace(
        set=AsyncMock(side_effect=ConnectionError("unavailable")),
        get=AsyncMock(side_effect=ConnectionError("unavailable")),
        eval=AsyncMock(side_effect=ConnectionError("unavailable")),
    )
    monkeypatch.setattr(lock_mod, "get_async_redis_client", lambda: client)

    assert not await try_acquire_continue_lock("run-1", "owner")
    assert await get_continue_lock_owner("run-1") is None
    assert not await release_continue_lock("run-1", "owner")


@pytest.mark.asyncio
async def test_unconfigured_redis_preserves_local_debug_mode(monkeypatch):
    """未配置 Redis 时保留本地调试放行语义，不伪造锁归属。"""
    monkeypatch.setattr(lock_mod, "get_async_redis_client", lambda: None)

    assert await try_acquire_continue_lock("run-1", "owner")
    assert await get_continue_lock_owner("run-1") is None
    assert await release_continue_lock("run-1", "owner")
