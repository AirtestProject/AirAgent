# coding=utf-8
"""会话占用标记单测（``utils.session_activity``）与 workflow 挂接点。

覆盖：登记 / 查询 / 注销 / 暂停态保留与暂停 TTL / 心跳节流 / 原子占位（仅空闲时成功）/
Redis 异常时的保守读与本地回退 / 无 Redis 的进程内回退 / run 生命周期三处挂接点
（登记、心跳、注销）。
"""

from __future__ import annotations

import os
import sys
from typing import Any

import pytest
from agno.run.base import RunStatus

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

from utils import session_activity  # noqa: E402

SESSION = "sess-activity"
RUN = "run-1"


@pytest.fixture(autouse=True)
def clean_state():
    """每个用例前后清空模块级状态（进程内表与反向索引都是模块级全局）。"""
    _clear()
    yield
    _clear()


def _clear() -> None:
    session_activity._run_sessions.clear()
    session_activity._local_sessions.clear()
    session_activity._last_touch_at.clear()


class _FakeRedis:
    """最小 Redis 替身：只实现本模块用到的 Hash 命令与两段 Lua 的等价语义。"""

    def __init__(self) -> None:
        self.hashes: dict[str, dict[str, str]] = {}
        self.ttls: dict[str, int] = {}
        self.calls: list[tuple[str, Any]] = []
        self.fail: Exception | None = None

    def _check(self) -> None:
        if self.fail is not None:
            raise self.fail

    def hlen(self, key: str) -> int:
        self._check()
        self.calls.append(("hlen", key))
        return len(self.hashes.get(key, {}))

    def hset(self, key: str, field: str, value: str) -> int:
        self._check()
        self.calls.append(("hset", (key, field, value)))
        bucket = self.hashes.setdefault(key, {})
        created = 0 if field in bucket else 1
        bucket[field] = value
        return created

    def hkeys(self, key: str) -> list[str]:
        self._check()
        return list(self.hashes.get(key, {}).keys())

    def expire(self, key: str, ttl: int) -> bool:
        self._check()
        self.calls.append(("expire", (key, ttl)))
        if key not in self.hashes:
            return False
        self.ttls[key] = ttl
        return True

    def eval(self, script: str, numkeys: int, key: str, *args: Any) -> int:
        self._check()
        self.calls.append(("eval", (key, args)))
        bucket = self.hashes.setdefault(key, {})
        if "HDEL" in script:
            run_id, paused_ttl, active_ttl, paused_state = args
            bucket.pop(str(run_id), None)
            if not bucket:
                return 0
            ttl = paused_ttl if paused_state in bucket.values() else active_ttl
            self.ttls[key] = int(ttl)
            return len(bucket)
        run_id, state, ttl = args
        if bucket:
            return 0
        bucket[str(run_id)] = str(state)
        self.ttls[key] = int(ttl)
        return 1


@pytest.fixture
def fake_redis(monkeypatch):
    client = _FakeRedis()
    monkeypatch.setattr(session_activity, "_get_redis", lambda: client)
    return client


@pytest.fixture
def no_redis(monkeypatch):
    monkeypatch.setattr(session_activity, "_get_redis", lambda: None)


# ---------------------------------------------------------------------------
# 进程内回退（无 Redis）
# ---------------------------------------------------------------------------


def test_in_process_mark_and_release(no_redis):
    """无 Redis 时登记即可查、注销即空闲。"""
    assert session_activity.is_active(SESSION) is False

    assert session_activity.mark_active(SESSION, RUN) is True
    assert session_activity.is_active(SESSION) is True
    assert session_activity.active_run_ids(SESSION) == (RUN,)

    session_activity.release_active(RUN)

    assert session_activity.is_active(SESSION) is False


def test_in_process_only_if_idle_blocks_when_occupied(no_redis):
    """``only_if_idle`` 在会话已被占用时拒绝登记（唤醒的并发闸门）。"""
    assert session_activity.mark_active(SESSION, RUN) is True

    assert session_activity.mark_active(SESSION, "run-2", only_if_idle=True) is False
    assert session_activity.active_run_ids(SESSION) == (RUN,)


def test_in_process_reserve_succeeds_when_idle(no_redis):
    """会话空闲时原子占位成功。"""
    assert session_activity.mark_active(SESSION, RUN, only_if_idle=True) is True
    assert session_activity.is_active(SESSION) is True


def test_paused_release_keeps_session_occupied(no_redis):
    """以 ``paused`` 注销时保留占用：会话仍在等待人工介入，不算结束。"""
    session_activity.mark_active(SESSION, RUN)

    session_activity.release_active(RUN, paused=True)

    assert session_activity.is_active(SESSION) is True
    # 暂停态下再次原子占位仍应失败（会话未结束）。
    assert session_activity.mark_active(SESSION, "run-2", only_if_idle=True) is False
    # 续跑（重新登记为活跃）后仍被占用。
    assert session_activity.mark_active(SESSION, RUN) is True
    assert session_activity.is_active(SESSION) is True


def test_release_unknown_run_is_noop(no_redis):
    """未知 run（未登记 / 已注销）的注销与心跳都是 no-op，不抛异常。"""
    session_activity.release_active("unknown-run")
    session_activity.touch_active("unknown-run")

    assert session_activity.is_active(SESSION) is False


def test_missing_identifiers_are_rejected(no_redis):
    """缺少 session_id / run_id 时登记失败且不产生占用。"""
    assert session_activity.mark_active(None, RUN) is False
    assert session_activity.mark_active(SESSION, None) is False
    assert session_activity.is_active("") is False
    assert session_activity.is_active(None) is False


# ---------------------------------------------------------------------------
# Redis 路径
# ---------------------------------------------------------------------------


def test_redis_mark_writes_member_with_ttl(fake_redis):
    """Redis 路径：登记写入成员并设置活跃 TTL。"""
    assert session_activity.mark_active(SESSION, RUN) is True

    key = session_activity._key(SESSION)
    assert fake_redis.hashes[key] == {RUN: session_activity.STATE_ACTIVE}
    assert fake_redis.ttls[key] == session_activity._active_ttl()
    assert session_activity.is_active(SESSION) is True


def test_redis_reserve_uses_atomic_script(fake_redis):
    """``only_if_idle`` 走 Lua 原子占位：已占用时返回 False 且不写入。"""
    key = session_activity._key(SESSION)
    fake_redis.hashes[key] = {"other-run": session_activity.STATE_ACTIVE}

    assert session_activity.mark_active(SESSION, RUN, only_if_idle=True) is False
    assert RUN not in fake_redis.hashes[key]
    # 占位失败必须回滚本地表，避免"本地忙 / Redis 空闲"的偏差。
    assert session_activity._session_of(RUN) is None


def test_redis_release_recomputes_ttl(fake_redis):
    """注销后按剩余成员状态重算 TTL：仍有活跃成员则用活跃 TTL。"""
    key = session_activity._key(SESSION)
    session_activity.mark_active(SESSION, RUN)
    session_activity.mark_active(SESSION, "run-2")
    fake_redis.ttls[key] = 1

    session_activity.release_active(RUN)

    assert fake_redis.hashes[key] == {"run-2": session_activity.STATE_ACTIVE}
    assert fake_redis.ttls[key] == session_activity._active_ttl()


def test_redis_paused_release_keeps_member_with_paused_ttl(fake_redis):
    """暂停注销：成员保留为 paused 且换成暂停 TTL。"""
    key = session_activity._key(SESSION)
    session_activity.mark_active(SESSION, RUN)

    session_activity.release_active(RUN, paused=True)

    assert fake_redis.hashes[key] == {RUN: session_activity.STATE_PAUSED}
    assert fake_redis.ttls[key] == session_activity._paused_ttl()
    assert session_activity.is_active(SESSION) is True


def test_redis_touch_refreshes_and_is_throttled(fake_redis):
    """心跳刷新 TTL 且按间隔节流（事件流逐事件调用不能每次都打 Redis）。"""
    session_activity.mark_active(SESSION, RUN)
    fake_redis.calls.clear()

    session_activity.touch_active(RUN)
    session_activity.touch_active(RUN)

    expirations = [call for call in fake_redis.calls if call[0] == "expire"]
    assert len(expirations) == 1


def test_redis_read_failure_is_conservative(monkeypatch):
    """Redis 查询失败按"占用"返回（误判空闲会起并发 run，代价更大）。"""
    client = _FakeRedis()
    client.fail = RuntimeError("redis down")
    monkeypatch.setattr(session_activity, "_get_redis", lambda: client)

    assert session_activity.is_active(SESSION) is True


def test_redis_write_failure_keeps_local_member(no_redis, monkeypatch):
    """Redis 写失败时进程内表仍保留成员：登记返回 False，但本进程不会误判空闲。"""
    client = _FakeRedis()
    client.fail = RuntimeError("redis down")
    monkeypatch.setattr(session_activity, "_get_redis", lambda: client)

    assert session_activity.mark_active(SESSION, RUN) is False
    assert session_activity.is_active(SESSION) is True


# ---------------------------------------------------------------------------
# workflow 挂接点
# ---------------------------------------------------------------------------


def _stub_workflow(monkeypatch):
    """构造只带挂接点依赖的 workflow 替身，并记录 session_activity 调用。"""
    from workflow.orchestration_workflow import OrchestrationWorkflow

    calls: list[tuple[str, Any]] = []

    def _mark(session_id, run_id, **kwargs):
        calls.append(("mark", (session_id, run_id, kwargs)))
        return True

    def _release(run_id, **kwargs):
        calls.append(("release", (run_id, kwargs)))

    def _touch(run_id):
        calls.append(("touch", run_id))

    monkeypatch.setattr(session_activity, "mark_active", _mark)
    monkeypatch.setattr(session_activity, "release_active", _release)
    monkeypatch.setattr(session_activity, "touch_active", _touch)

    class _Manager:
        async def register_workflow_run(self, **kwargs):
            return None

        def touch_workflow_run(self, run_id):
            return None

        async def unregister_workflow_run(self, run_id, status):
            return None

    workflow = object.__new__(OrchestrationWorkflow)
    workflow._graceful_shutdown_manager = _Manager()
    return workflow, calls


@pytest.mark.asyncio
async def test_workflow_hooks_mirror_into_session_activity(monkeypatch):
    """run 登记 / 心跳 / 注销三处挂接点分别登记、刷新、注销会话占用标记。"""
    workflow, calls = _stub_workflow(monkeypatch)

    await workflow._aregister_workflow_run(RUN, session_id=SESSION, register_reason="start")
    workflow._touch_workflow_run(RUN)
    await workflow._aunregister_workflow_run(RUN, RunStatus.completed)

    assert calls[0] == ("mark", (SESSION, RUN, {}))
    assert ("touch", RUN) in calls
    assert ("release", (RUN, {"paused": False})) in calls


@pytest.mark.asyncio
async def test_workflow_unregister_marks_paused_as_paused(monkeypatch):
    """以 ``paused`` 归还执行权时按暂停态注销（会话不算结束）。"""
    workflow, calls = _stub_workflow(monkeypatch)

    await workflow._aregister_workflow_run(RUN, session_id=SESSION, register_reason="resume")
    await workflow._aunregister_workflow_run(RUN, RunStatus.paused)

    assert calls[-1] == ("release", (RUN, {"paused": True}))
