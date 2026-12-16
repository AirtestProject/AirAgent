# coding=utf-8
"""skill 预置 in-flight 去重注册表测试。

覆盖 Redis 锁分支（``SET NX EX`` 原子抢占、重复抢占返回进行中 task_id、
compare-and-delete 只释放本任务的锁）与无 Redis 时进程内降级分支。
"""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

import digital_worker.provisioning as dwi


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["completed", "error", "cancelled"])
async def test_provisioning_releases_ownership_on_every_exit(monkeypatch, outcome):
    """预置任务无论成功、异常或被取消，均释放原任务持有的锁。"""
    release = AsyncMock()
    worker = SimpleNamespace(provision=AsyncMock(return_value={}))
    if outcome == "error":
        worker.provision.side_effect = RuntimeError("provision failed")
    elif outcome == "cancelled":
        worker.provision.side_effect = asyncio.CancelledError()
    monkeypatch.setattr(dwi, "release", release)
    arguments = {
        "digital_worker_id": "worker-1", "task_id": "task-1",
        "skills": [], "cli": "claudecode", "wrapper": worker,
    }

    if outcome == "cancelled":
        with pytest.raises(asyncio.CancelledError):
            await dwi.provision_worker(**arguments)
    else:
        await dwi.provision_worker(**arguments)

    release.assert_awaited_once_with("worker-1", "task-1")


class _FakeAsyncRedis:
    """最小化 async Redis 客户端替身：SET NX EX / GET / EVAL(compare-and-delete)。

    行为对齐 redis.asyncio：``set(nx=True)`` 键已存在返回 None，否则写入返回 True；
    ``get`` 返回 bytes 或 None；``eval`` 执行 compare-and-delete。
    """

    def __init__(self) -> None:
        self.store: dict[str, str] = {}

    async def set(self, key, value, *, nx=False, ex=None):
        if nx and key in self.store:
            return None
        self.store[key] = value
        return True

    async def get(self, key):
        return self.store.get(key)

    async def eval(self, script, numkeys, key, arg):
        if self.store.get(key) == arg:
            del self.store[key]
            return 1
        return 0


@pytest.fixture
def fake_redis():
    """把 ``get_async_redis_client`` 指向伪客户端，使去重走 Redis 分支。"""
    client = _FakeAsyncRedis()
    with patch.object(dwi, "get_async_redis_client", return_value=client):
        yield client


@pytest.fixture(autouse=True)
def _clear_inflight():
    """每个用例前后清空进程内注册表，避免用例间串扰。"""
    dwi._inflight.clear()
    yield
    dwi._inflight.clear()


@pytest.mark.asyncio
async def test_acquire_then_release(fake_redis):
    """Redis 分支：首次抢占成功，释放后锁消失。"""
    acquired, in_flight = await dwi.acquire("dw-1", "task-a")
    assert (acquired, in_flight) == (True, "")
    assert fake_redis.store  # 锁已写入 Redis

    await dwi.release("dw-1", "task-a")
    assert not fake_redis.store  # 释放后 Redis 中锁已删


@pytest.mark.asyncio
async def test_duplicate_acquire_returns_inflight_task_id(fake_redis):
    """Redis 分支：重复抢占返回 False 与进行中任务 task_id。"""
    acquired, _ = await dwi.acquire("dw-1", "task-a")
    assert acquired is True

    acquired, in_flight = await dwi.acquire("dw-1", "task-b")
    assert acquired is False
    assert in_flight == "task-a"  # 返回进行中任务的 task_id


@pytest.mark.asyncio
async def test_acquire_isolated_per_digital_worker(fake_redis):
    """去重按 digital_worker_id 隔离：不同 id 互不影响。"""
    assert (await dwi.acquire("dw-1", "task-a")) == (True, "")
    acquired, in_flight = await dwi.acquire("dw-2", "task-b")
    assert (acquired, in_flight) == (True, "")


@pytest.mark.asyncio
async def test_release_only_deletes_own_task(fake_redis):
    """compare-and-delete：释放不属于本任务的锁时不删除（防延迟释放误删新任务锁）。"""
    await dwi.acquire("dw-1", "task-a")
    # 模拟 task-a 完成后 task-b 已重新取锁：直接替换 Redis 里的锁值
    fake_redis.store[dwi._lock_key("dw-1")] = "task-b"

    await dwi.release("dw-1", "task-a")  # 旧任务延迟释放
    assert fake_redis.store[dwi._lock_key("dw-1")] == "task-b"  # 新任务的锁应保留

    await dwi.release("dw-1", "task-b")  # 新任务自己释放
    assert not fake_redis.store


@pytest.mark.asyncio
async def test_acquire_falls_back_to_inmemory_without_redis():
    """无 Redis（客户端解析为 None）时降级为进程内去重。"""
    with patch.object(dwi, "get_async_redis_client", return_value=None):
        assert (await dwi.acquire("dw-1", "task-a")) == (True, "")
        acquired, in_flight = await dwi.acquire("dw-1", "task-b")
        assert acquired is False
        assert in_flight == "task-a"
        # 不同 id 不受影响
        assert (await dwi.acquire("dw-2", "task-c")) == (True, "")

        await dwi.release("dw-1", "task-a")
        assert dwi._inflight.get("dw-1") is None


@pytest.mark.asyncio
async def test_inmemory_late_release_preserves_new_owner(monkeypatch):
    """旧任务重复释放不能删除本地降级模式下新任务的锁。"""
    monkeypatch.setattr(dwi, "get_async_redis_client", lambda: None)
    assert await dwi.acquire("dw-1", "task-a") == (True, "")
    await dwi.release("dw-1", "task-a")
    assert await dwi.acquire("dw-1", "task-b") == (True, "")

    await dwi.release("dw-1", "task-a")

    assert await dwi.acquire("dw-1", "task-c") == (False, "task-b")
    await dwi.release("dw-1", "task-b")
    assert await dwi.acquire("dw-1", "task-c") == (True, "")
