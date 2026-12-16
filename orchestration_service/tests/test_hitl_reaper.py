# coding=utf-8
"""HITL 兜底 reaper 单元测试。

覆盖：
1. ``_scan_and_reap`` 不取消未超时的 workflow（deadline_at 未到）。
2. ``_scan_and_reap`` 取消超时 workflow（deadline_at 到达），投递 timeout signal。
3. cancel 失败时不影响其他 workflow 的处理。
4. ``start_hitl_reaper`` 始终启动，不再由 ``HITL_CROSS_PROCESS_MODE`` 决定。
5. reaper 投递 timeout signal + 调用 acancel_run（不只写 token）。
6. timeout 可覆盖未 claim 的 resume，不能覆盖已生效的 cancel。
"""

from __future__ import annotations

import asyncio
import time
from typing import Any

import pytest

from digital_worker.hitl.snapshot import HitlSnapshot
from digital_worker.hitl import reaper as hitl_reaper


# --------------------------------------------------------------------
# _FakeRedis（共用，需要支持 scan 命令）
# --------------------------------------------------------------------


class _FakeRedis:
    """异步风格的 Redis fake，对齐 ``redis.asyncio`` 客户端接口。

    HitlRegistry 改为全异步后，所有 Redis 方法都是 ``async def``，
    ``scan_iter`` 是 async generator。本 fake 同步对齐该形态，
    使 reaper 测试在 ``async for`` / ``await`` 下真实覆盖异步路径。
    """

    def __init__(self) -> None:
        self.hashes: dict[str, dict[str, str]] = {}
        self.strings: dict[str, str] = {}
        self.sets: dict[str, set[str]] = {}
        self.set_calls: list[tuple[str, str, bool, int | None]] = []

    def pipeline(self):
        client = self

        class _Pipe:
            def __init__(self) -> None:
                self.cmds: list[tuple] = []

            def hset(self, key, mapping):
                self.cmds.append(("hset", key, mapping))
                return self

            def expire(self, key, ttl):
                return self

            def sadd(self, key, member):
                self.cmds.append(("sadd", key, member))
                return self

            def delete(self, key):
                self.cmds.append(("delete", key))
                return self

            def srem(self, key, member):
                self.cmds.append(("srem", key, member))
                return self

            async def execute(self):
                results = []
                for cmd in self.cmds:
                    # 各命令在 fake 上是 async def，需 await 取真实返回值
                    results.append(await getattr(client, cmd[0])(*cmd[1:]))
                self.cmds.clear()
                return results

        return _Pipe()

    async def hset(self, key, mapping=None, **kwargs):
        if mapping is None:
            mapping = kwargs
        existing = self.hashes.setdefault(key, {})
        for k, v in mapping.items():
            existing[k] = str(v)
        return 1

    async def hget(self, key, field):
        return self.hashes.get(key, {}).get(field)

    async def hgetall(self, key):
        return dict(self.hashes.get(key, {}))

    async def set(self, key, value, nx: bool = False, ex=None):
        self.set_calls.append((key, str(value), nx, ex))
        if nx and key in self.strings:
            return None
        self.strings[key] = str(value)
        return True

    async def get(self, key):
        return self.strings.get(key)

    async def getdel(self, key):
        return self.strings.pop(key, None)

    async def exists(self, key):
        return 1 if (key in self.strings or key in self.hashes or key in self.sets) else 0

    async def sadd(self, key, member):
        s = self.sets.setdefault(key, set())
        before = len(s)
        s.add(member)
        return len(s) - before

    async def srem(self, key, member):
        s = self.sets.get(key, set())
        if member not in s:
            return 0
        s.discard(member)
        if not s:
            self.sets.pop(key, None)
        return 1

    async def smembers(self, key):
        return set(self.sets.get(key, set()))

    async def scard(self, key):
        return len(self.sets.get(key, set()))

    async def expire(self, key, ttl):
        return 1 if key in self.hashes else 0

    async def delete(self, key):
        deleted = 0
        for store in (self.hashes, self.strings, self.sets):
            if key in store:
                del store[key]
                deleted = 1
        return deleted

    async def eval(self, script, num_keys, *args):
        # 数字员工 signal enqueue 脚本
        if "new_state" in script:
            return self._eval_enqueue(script, num_keys, args)
        key, owner = args[0], args[1]
        if self.strings.get(key) != owner:
            return 0
        if "DEL" in script:
            del self.strings[key]
            return 1
        if "EXPIRE" in script:
            return 1
        return 0

    def _eval_enqueue(self, script, num_keys, args):
        # KEYS[1]=pending, KEYS[2]=resume 邮箱
        pending, mailbox = args[0], args[1]
        (
            stype,
            signal_id,
            _envelope,
            new_state,
            now_ts,
            deadline_at,
            mailbox_value,
            _mailbox_ttl,
            _reason,
        ) = args[2:11]
        if pending not in self.hashes:
            return "missing"
        cur_state = self.hashes[pending].get("signal_state", "waiting")

        def _do():
            self.hashes[pending]["signal_state"] = new_state
            self.hashes[pending]["signal_id"] = signal_id

        if stype == "resume":
            if cur_state == "resume_queued":
                return "dup"
            if cur_state != "waiting":
                return "noop_resume"
            _do()
            # 与真实 Lua 一致：邮箱副本仅在首次转换成功时原子写入，dup 不覆盖
            if mailbox_value:
                self.strings[mailbox] = mailbox_value
            return "ok"
        if stype == "cancel":
            if cur_state in ("cancel_queued", "consumed"):
                return "noop_cancel"
            _do()
            return "ok"
        if stype == "timeout":
            if cur_state in ("cancel_queued", "consumed"):
                return "noop_timeout"
            dl = float(deadline_at) if deadline_at else 0.0
            now = float(now_ts) if now_ts else 0.0
            # 与真实 Lua 一致：resume_queued 需额外 claim 宽限期 30s
            if cur_state == "resume_queued":
                dl = dl + 30.0
            if dl > 0 and now < dl:
                return "noop_timeout"
            _do()
            return "ok"
        return "noop_" + stype

    # --------- scan：reaper 专用 ---------
    async def scan(self, cursor: int = 0, match: str | None = None, count: int | None = None):
        """简化的 scan 实现：一次性返回所有匹配 key（cursor 始终回 0）。"""
        import fnmatch

        all_keys: list[str] = (
            list(self.hashes.keys()) + list(self.strings.keys()) + list(self.sets.keys())
        )
        if match:
            all_keys = [k for k in all_keys if fnmatch.fnmatchcase(k, match)]
        return (0, all_keys)

    async def scan_iter(self, match: str | None = None, count: int | None = None):
        """async generator，对齐 redis.asyncio 客户端的 scan_iter 语义。"""
        import fnmatch

        all_keys: list[str] = (
            list(self.hashes.keys()) + list(self.strings.keys()) + list(self.sets.keys())
        )
        for k in all_keys:
            if match is None or fnmatch.fnmatchcase(k, match):
                yield k


@pytest.fixture
def fake_redis(monkeypatch) -> _FakeRedis:
    import digital_worker.hitl.registry as mod

    fake = _FakeRedis()
    monkeypatch.setattr(hitl_reaper, "get_async_redis_client", lambda: fake)
    # 改用 async 客户端后，reaper / registry 都走 _get_async_redis
    monkeypatch.setattr(mod.HitlRegistry, "_get_async_redis", lambda self: fake)
    mod._REGISTRY = None
    return fake


@pytest.fixture
def registry(fake_redis):
    import digital_worker.hitl.registry as mod

    return mod.get_hitl_registry()


def _build_snapshot(
    *,
    hitl_id: str,
    workflow_run_id: str,
    created_at: float,
    max_wait_seconds: int | None = 24 * 3600,
) -> HitlSnapshot:
    return HitlSnapshot(
        hitl_id=hitl_id,
        workflow_run_id=workflow_run_id,
        session_id="sess",
        user_id="u",
        agent_id="agent_alpha",
        kind="agent",
        endpoint="https://x/agents/alpha",
        remote_id="alpha",
        remote_run_id="r",
        step_id="direct",
        created_at=created_at,
        max_wait_seconds=max_wait_seconds,
    )


# --------------------------------------------------------------------
# tests
# --------------------------------------------------------------------


@pytest.mark.asyncio
async def test_reaper_does_not_cancel_fresh_paused(registry, fake_redis):
    """新鲜 paused（age < max_wait）不应被 reaper 取消。"""

    now = 1000000.0
    # 创建 5 分钟前 paused 的 snapshot，max_wait=24h
    snap = _build_snapshot(
        hitl_id="hitl_fresh",
        workflow_run_id="wf_fresh",
        created_at=now - 300,
    )
    await registry.persist_pending("hitl_fresh", snap)

    cancelled_calls: list[str] = []

    async def _fake_cancel(workflow_run_id: str) -> None:
        cancelled_calls.append(workflow_run_id)

    cancelled = await hitl_reaper._scan_and_reap(
        cancel_workflow_fn=_fake_cancel,
        now=now,
    )
    assert cancelled == []
    assert cancelled_calls == []


@pytest.mark.asyncio
async def test_reaper_cancels_expired_paused(registry, fake_redis):
    """超时 paused（age > max_wait）被 reaper cancel。"""

    now = 1000000.0
    # 25h 前 paused（默认 max_wait=24h）
    snap = _build_snapshot(
        hitl_id="hitl_expired",
        workflow_run_id="wf_expired",
        created_at=now - 25 * 3600,
    )
    await registry.persist_pending("hitl_expired", snap)

    from utils.cancel_user_context import get_cancel_session_id

    cancelled_calls: list[tuple[str, str | None]] = []

    async def _fake_cancel(workflow_run_id: str) -> None:
        cancelled_calls.append((workflow_run_id, get_cancel_session_id()))

    cancelled = await hitl_reaper._scan_and_reap(
        cancel_workflow_fn=_fake_cancel,
        now=now,
    )
    assert cancelled == ["wf_expired"]
    assert cancelled_calls == [("wf_expired", "sess")]
    assert get_cancel_session_id() is None


@pytest.mark.asyncio
async def test_reaper_binds_hitl_timeout_reason(registry, fake_redis):
    """reaper 触发 cancel 时绑定 cancel reason="hitl timeout"。

    使 acancel_run → _handle_run_cancelled 上报 cancelled 时携带超时原因，
    便于后端区分"超时取消"与"用户主动取消"。
    """
    from utils.cancel_user_context import get_cancel_reason

    now = 1000000.0
    # 25h 前 paused（默认 max_wait=24h）
    snap = _build_snapshot(
        hitl_id="hitl_reason",
        workflow_run_id="wf_reason",
        created_at=now - 25 * 3600,
    )
    await registry.persist_pending("hitl_reason", snap)

    captured_reasons: list[str | None] = []

    async def _fake_cancel(workflow_run_id: str) -> None:
        captured_reasons.append(get_cancel_reason())

    cancelled = await hitl_reaper._scan_and_reap(
        cancel_workflow_fn=_fake_cancel,
        now=now,
    )
    assert cancelled == ["wf_reason"]
    assert captured_reasons == ["hitl timeout"]
    # 上下文在 cancel 结束后已恢复
    assert get_cancel_reason() is None


@pytest.mark.asyncio
async def test_reaper_uses_snapshot_wait_limit_after_creator_process_crashes(
    registry, fake_redis
):
    """其他进程的 reaper 应按快照策略接管清理，不使用自身配置。"""

    now = 1000000.0
    short_wait = _build_snapshot(
        hitl_id="hitl_short",
        workflow_run_id="wf_short",
        created_at=now - 120,
        max_wait_seconds=60,
    )
    long_wait = _build_snapshot(
        hitl_id="hitl_long",
        workflow_run_id="wf_long",
        created_at=now - 120,
        max_wait_seconds=3600,
    )
    await registry.persist_pending("hitl_short", short_wait)
    await registry.persist_pending("hitl_long", long_wait)

    cancelled_calls: list[str] = []

    async def _fake_cancel(workflow_run_id: str) -> None:
        cancelled_calls.append(workflow_run_id)

    cancelled = await hitl_reaper._scan_and_reap(
        cancel_workflow_fn=_fake_cancel,
        now=now,
    )

    assert cancelled == ["wf_short"]
    assert cancelled_calls == ["wf_short"]


@pytest.mark.asyncio
async def test_reaper_legacy_snapshot_uses_default_wait(registry, fake_redis):
    """升级前没有等待上限的快照按统一默认值清理，避免永久失去监控。"""

    now = 1000000.0
    snap = _build_snapshot(
        hitl_id="hitl_legacy",
        workflow_run_id="wf_legacy",
        created_at=now - 25 * 3600,
        max_wait_seconds=None,
    )
    await registry.persist_pending("hitl_legacy", snap)

    cancelled_calls: list[str] = []

    async def _fake_cancel(workflow_run_id: str) -> None:
        cancelled_calls.append(workflow_run_id)

    cancelled = await hitl_reaper._scan_and_reap(
        cancel_workflow_fn=_fake_cancel,
        now=now,
    )

    assert cancelled == ["wf_legacy"]
    assert cancelled_calls == ["wf_legacy"]


@pytest.mark.asyncio
async def test_reaper_handles_cancel_failure_gracefully(registry, fake_redis):
    """单个 cancel 失败不影响其他 workflow。"""

    now = 1000000.0
    snap1 = _build_snapshot(
        hitl_id="hitl_fail",
        workflow_run_id="wf_fail",
        created_at=now - 25 * 3600,
    )
    snap2 = _build_snapshot(
        hitl_id="hitl_ok",
        workflow_run_id="wf_ok",
        created_at=now - 25 * 3600,
    )
    await registry.persist_pending("hitl_fail", snap1)
    await registry.persist_pending("hitl_ok", snap2)

    cancelled_calls: list[str] = []

    async def _flaky_cancel(workflow_run_id: str) -> None:
        if workflow_run_id == "wf_fail":
            raise RuntimeError("cancel failed")
        cancelled_calls.append(workflow_run_id)

    cancelled = await hitl_reaper._scan_and_reap(
        cancel_workflow_fn=_flaky_cancel,
        now=now,
    )
    # wf_fail 抛异常，不进入 cancelled 列表；wf_ok 正常进入
    assert "wf_ok" in cancelled
    assert "wf_fail" not in cancelled
    assert cancelled_calls == ["wf_ok"]
    assert (await registry.load_pending("hitl_fail")).signal_state == "timeout_queued"


@pytest.mark.asyncio
async def test_reaper_always_starts(monkeypatch):
    """数字员工 Redis signal 协议下 reaper 始终启动。"""

    async def _fake_cancel(_):
        return None

    task = hitl_reaper.start_hitl_reaper(cancel_workflow_fn=_fake_cancel)
    try:
        assert task is not None
    finally:
        if task is not None:
            task.cancel()
            try:
                await task
            except (asyncio.CancelledError, Exception):  # noqa: BLE001
                pass


@pytest.mark.asyncio
async def test_reaper_no_redis_returns_empty(monkeypatch):
    """Redis 不可用时 _scan_and_reap 返回空列表，不抛异常。"""
    from digital_worker.hitl import registry as mod
    monkeypatch.setattr(hitl_reaper, "get_async_redis_client", lambda: None)

    monkeypatch.setattr(mod.HitlRegistry, "_get_async_redis", lambda self: None)
    mod._REGISTRY = None

    async def _fake_cancel(_):
        return None

    cancelled = await hitl_reaper._scan_and_reap(
        cancel_workflow_fn=_fake_cancel,
    )
    assert cancelled == []


@pytest.mark.asyncio
async def test_reaper_enqueues_timeout_signal_and_cancels_workflow(registry, fake_redis):
    """reaper 投递超时信号，由工作流取消回调收尾全部 HITL 临时键。"""

    now = 2000000.0
    # deadline 已过
    snap = _build_snapshot(
        hitl_id="hitl_to",
        workflow_run_id="wf_to",
        created_at=now - 100,
    )
    snap.signal_state = "waiting"
    snap.signal_id = ""
    snap.deadline_at = now - 10
    await registry.persist_pending("hitl_to", snap)

    cancel_calls: list[str] = []

    async def _fake_cancel(workflow_run_id: str) -> None:
        cancel_calls.append(workflow_run_id)
        await registry.finalize_cancelled_workflow(workflow_run_id)

    cancelled = await hitl_reaper._scan_and_reap(
        cancel_workflow_fn=_fake_cancel,
        now=now,
    )
    assert cancelled == ["wf_to"]
    assert cancel_calls == ["wf_to"]
    assert "hitl:pending:hitl_to" not in fake_redis.hashes
    assert "hitl:by_workflow:wf_to" not in fake_redis.sets


@pytest.mark.asyncio
@pytest.mark.parametrize("route", ["direct", "orchestrated"])
async def test_reaper_does_not_finalize_from_callback_return(
    registry, monkeypatch, route,
):
    """取消回调返回不赋予巡检器删除尚未领取信号的权限。"""
    from unittest.mock import AsyncMock

    snapshot = _build_snapshot(
        hitl_id="hitl-retained", workflow_run_id="wf-retained",
        created_at=1.0, max_wait_seconds=60,
    )
    snapshot.route = route
    snapshot.deadline_at = 61.0
    await registry.persist_pending(snapshot.hitl_id, snapshot)
    finalize = AsyncMock()
    monkeypatch.setattr(registry, "finalize_cancelled_workflow", finalize)

    result = await hitl_reaper._scan_and_reap(
        cancel_workflow_fn=AsyncMock(return_value=False), now=100.0,
    )

    assert result == ["wf-retained"]
    finalize.assert_not_awaited()
    pending = await registry.load_pending(snapshot.hitl_id)
    assert pending.signal_state == "timeout_queued"
    assert await registry.list_pending_by_workflow("wf-retained") == [snapshot.hitl_id]


@pytest.mark.asyncio
async def test_reaper_does_not_report_timeout_for_existing_cancel(registry, fake_redis):
    """已有 cancel signal 时 timeout 为 noop，reaper 不得改报 HITL 超时。"""

    now = 2000000.0
    snap = _build_snapshot(
        hitl_id="hitl_tc",
        workflow_run_id="wf_tc",
        created_at=now - 100,
    )
    snap.signal_state = "cancel_queued"
    snap.signal_id = "existing-cancel-sid"
    snap.deadline_at = now - 10
    await registry.persist_pending("hitl_tc", snap)

    cancel_calls: list[str] = []

    async def _fake_cancel(workflow_run_id: str) -> None:
        cancel_calls.append(workflow_run_id)

    cancelled = await hitl_reaper._scan_and_reap(
        cancel_workflow_fn=_fake_cancel,
        now=now,
    )
    assert cancelled == []
    assert cancel_calls == []
    pending = fake_redis.hashes["hitl:pending:hitl_tc"]
    assert (pending["signal_state"], pending["signal_id"]) == (
        "cancel_queued",
        "existing-cancel-sid",
    )


@pytest.mark.asyncio
async def test_reaper_does_not_cancel_consumed_resume(registry, fake_redis):
    """用户响应已 claim 后，即使 pending 暂未清理也不得判定为 HITL 超时。"""

    now = 2000000.0
    snap = _build_snapshot(
        hitl_id="hitl_consumed",
        workflow_run_id="wf_consumed",
        created_at=now - 100,
    )
    snap.signal_state = "consumed"
    snap.signal_id = "resume-sid"
    snap.deadline_at = now - 10
    await registry.persist_pending("hitl_consumed", snap)

    cancel_calls: list[str] = []

    async def _fake_cancel(workflow_run_id: str) -> None:
        cancel_calls.append(workflow_run_id)

    cancelled = await hitl_reaper._scan_and_reap(
        cancel_workflow_fn=_fake_cancel,
        now=now,
    )
    assert cancelled == []
    assert cancel_calls == []
    assert "hitl:pending:hitl_consumed" in fake_redis.hashes


@pytest.mark.asyncio
async def test_reaper_does_not_cancel_when_pending_disappears_during_scan(
    registry, fake_redis, monkeypatch
):
    """consumer 在扫描期间完成清理时，missing timeout 不得触发 workflow cancel。"""

    now = 2000000.0
    snap = _build_snapshot(
        hitl_id="hitl_cleaned",
        workflow_run_id="wf_cleaned",
        created_at=now - 100,
    )
    snap.deadline_at = now - 10
    await registry.persist_pending("hitl_cleaned", snap)

    async def _cleanup_before_enqueue(*args, **kwargs):
        await registry.cleanup_hitl("hitl_cleaned")
        return "missing"

    monkeypatch.setattr(registry, "enqueue_hitl_signal", _cleanup_before_enqueue)
    cancel_calls: list[str] = []

    async def _fake_cancel(workflow_run_id: str) -> None:
        cancel_calls.append(workflow_run_id)

    cancelled = await hitl_reaper._scan_and_reap(
        cancel_workflow_fn=_fake_cancel,
        now=now,
    )
    assert cancelled == []
    assert cancel_calls == []


@pytest.mark.asyncio
async def test_reaper_timeout_overrides_unclaimed_resume(registry, fake_redis):
    """超过 deadline + resume claim 宽限期后，timeout 可覆盖未 claim 的 resume。"""

    now = 2000000.0
    snap = _build_snapshot(
        hitl_id="hitl_tr",
        workflow_run_id="wf_tr",
        created_at=now - 100,
    )
    snap.signal_state = "resume_queued"
    snap.signal_id = "resume-sid"
    snap.deadline_at = now - 100  # 超过宽限期（deadline + 30s）
    await registry.persist_pending("hitl_tr", snap)

    observed_states: list[tuple[str, str]] = []

    async def _fake_cancel(workflow_run_id: str) -> None:
        pending = fake_redis.hashes["hitl:pending:hitl_tr"]
        observed_states.append((pending["signal_state"], pending["signal_id"]))

    await hitl_reaper._scan_and_reap(cancel_workflow_fn=_fake_cancel, now=now)
    assert observed_states[0][0] == "timeout_queued"
    assert observed_states[0][1] != "resume-sid"
    assert (await registry.load_pending("hitl_tr")).signal_state == "timeout_queued"


@pytest.mark.asyncio
async def test_reaper_respects_resume_claim_grace(registry, fake_redis):
    """deadline 已过但未超过 resume claim 宽限期时，reaper 不得取消 workflow。

    resume_queued 表示用户已响应、等待 owner 轮询投递；owner 轮询周期 2s + 抖动，
    若 deadline 一到就覆盖，会把按时响应误判为超时、用户输入丢失。宽限期（30s）
    内 reaper 应跳过；宽限期后仍未 claim（owner 死亡）才允许超时收尾。
    """

    now = 2000000.0
    snap = _build_snapshot(
        hitl_id="hitl_tr_grace",
        workflow_run_id="wf_tr_grace",
        created_at=now - 100,
    )
    snap.signal_state = "resume_queued"
    snap.signal_id = "resume-sid-grace"
    snap.deadline_at = now - 10  # deadline 已过，但在 30s 宽限期内
    await registry.persist_pending("hitl_tr_grace", snap)

    cancelled: list[str] = []

    async def _fake_cancel(workflow_run_id: str) -> None:
        cancelled.append(workflow_run_id)

    await hitl_reaper._scan_and_reap(cancel_workflow_fn=_fake_cancel, now=now)
    # 宽限期内：timeout 为 noop，不得取消 workflow，resume 状态保留
    assert cancelled == []
    assert fake_redis.hashes["hitl:pending:hitl_tr_grace"]["signal_state"] == "resume_queued"


@pytest.mark.asyncio
async def test_reaper_distributed_lock_allows_only_one_scan(registry, fake_redis):
    """多 pod 并发巡检时仅锁 owner 执行，完成后按 owner 释放锁。"""

    now = 3000000.0
    snap = _build_snapshot(
        hitl_id="hitl_lock",
        workflow_run_id="wf_lock",
        created_at=now - 100,
    )
    snap.deadline_at = now - 10
    await registry.persist_pending("hitl_lock", snap)

    cancel_started = asyncio.Event()
    allow_cancel = asyncio.Event()
    cancel_calls: list[str] = []

    async def _blocking_cancel(workflow_run_id: str) -> None:
        cancel_calls.append(workflow_run_id)
        cancel_started.set()
        await allow_cancel.wait()

    owner_scan = asyncio.create_task(
        hitl_reaper._scan_and_reap(
            cancel_workflow_fn=_blocking_cancel,
            now=now,
        )
    )
    await asyncio.wait_for(cancel_started.wait(), timeout=1)

    competing = await hitl_reaper._scan_and_reap(
        cancel_workflow_fn=_blocking_cancel,
        now=now,
    )
    assert competing == []
    assert cancel_calls == ["wf_lock"]

    lock_calls = [call for call in fake_redis.set_calls if call[0] == "hitl:reaper:lock"]
    assert lock_calls
    assert lock_calls[0][2] is True
    assert lock_calls[0][3] > 0

    allow_cancel.set()
    assert await owner_scan == ["wf_lock"]
    assert "hitl:reaper:lock" not in fake_redis.strings
