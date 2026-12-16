# coding=utf-8
"""HITL 超时顺延后的 Redis TTL 对齐单元测试（Task 3.4）。

覆盖 spec 场景：
- 长假期场景下 pending 不先于 deadline 过期：``persist_pending`` 的 pending / by_workflow
  Set TTL 以换算后的 deadline 推导（``max(25h, deadline_at - now + 1h)``），而非自然时长。
- ``refresh_pending_ttl`` 传入 deadline 时按同基准刷新 pending TTL。
- SSE buffer paused 态覆盖跨假期等待：``set_run_completed`` 支持传入 retention，
  paused 态 TTL 取 ``max(默认1天, retention)``；重复写 paused 终态只延长、不缩短
  既有 TTL。

本模块不依赖数字员工，无需沙箱环境变量。
"""

from __future__ import annotations

import asyncio
import math
import threading
from time import time

import pytest

from digital_worker.hitl.registry import get_hitl_registry
from digital_worker.hitl.snapshot import HitlSnapshot


# 常量对齐 hitl_registry：_REDIS_PENDING_TTL_SECONDS = 24h + 1h = 25h。
_REDIS_PENDING_TTL_SECONDS = 25 * 3600


# --------------------------------------------------------------------
# 最小 async Redis fake（支持 pipeline/hgetall/smembers/expire）
# --------------------------------------------------------------------
class _FakeAsyncRedis:
    """hitl_registry 方法所需的最小 async client 假体，记录 pipeline 与刷新 TTL。"""

    def __init__(self) -> None:
        self.hashes: dict[str, dict[str, str]] = {}
        self.sets: dict[str, set[str]] = {}
        self.expired: list[tuple[str, int]] = []  # (key, ttl)
        self.refreshed_ttls: list[int] = []  # refresh_pending_ttl 传入的 ttl

    def pipeline(self):
        parent = self

        class _Pipe:
            def __init__(self) -> None:
                self.cmds: list[tuple] = []

            def hset(self, key, mapping):
                self.cmds.append(("hset", key, mapping))
                return self

            def expire(self, key, ttl):
                self.cmds.append(("expire", key, ttl))
                return self

            def sadd(self, key, member):
                self.cmds.append(("sadd", key, member))
                return self

            async def execute(self):
                for op, key, val in self.cmds:
                    if op == "hset":
                        parent.hashes.setdefault(key, {}).update(val)
                    elif op == "expire":
                        parent.expired.append((key, int(val)))
                    elif op == "sadd":
                        parent.sets.setdefault(key, set()).add(val)
                return []

        return _Pipe()

    async def hgetall(self, key):
        return dict(self.hashes.get(key, {}))

    async def smembers(self, key):
        return set(self.sets.get(key, set()))

    async def expire(self, key, ttl):
        self.refreshed_ttls.append(int(ttl))
        return 1 if key in self.hashes else 0


# --------------------------------------------------------------------
# persist_pending：pending / by_workflow Set TTL 以 deadline 推导
# --------------------------------------------------------------------
class TestPersistPendingTtl:
    def _registry(self, fake):
        import digital_worker.hitl.registry as mod

        mod._REGISTRY = None
        return get_hitl_registry()

    @pytest.fixture(autouse=True)
    def _setup(self, monkeypatch):
        import digital_worker.hitl.registry as mod

        fake = _FakeAsyncRedis()
        monkeypatch.setattr(mod.HitlRegistry, "_get_async_redis", lambda self: fake)
        self.fake = fake
        self.registry = self._registry(fake)
        yield

    def _snap(self, *, deadline_at: float) -> HitlSnapshot:
        return HitlSnapshot(
            hitl_id="hitl_a",
            workflow_run_id="wf_a",
            session_id="s",
            user_id="u",
            agent_id="agent_alpha",
            kind="agent",
            endpoint="https://x/agents/alpha",
            remote_id="alpha",
            remote_run_id="r",
            step_id="direct",
            max_wait_seconds=24 * 3600,
            deadline_at=deadline_at,
        )

    @pytest.mark.asyncio
    async def test_pending_ttl_extended_by_deadline(self):
        """长假期：deadline 落在未来 3 天，pending / workflow TTL 覆盖到 deadline 之后。"""
        far = time() + 3 * 86400
        await self.registry.persist_pending("hitl_a", self._snap(deadline_at=far))
        # persist_pending 对 pending_key 与 workflow_key 各 expire 一次，TTL 相同且 > 25h。
        assert self.fake.expired != []
        ttls = [ttl for _, ttl in self.fake.expired]
        assert all(ttl > _REDIS_PENDING_TTL_SECONDS for ttl in ttls)
        # ≈ 未来 3 天 + 1h 收尾窗口（允许 ±1s 取整误差）。
        expected = int(far - time()) + 3600
        assert all(abs(ttl - expected) <= 2 for ttl in ttls)

    @pytest.mark.asyncio
    async def test_pending_ttl_fallback_when_no_deadline(self):
        """deadline 缺失（0）或已过期时回退 25h 兜底。"""
        # deadline 为 0（旧 snapshot / 未设置）。
        await self.registry.persist_pending("hitl_a", self._snap(deadline_at=0.0))
        assert self.fake.expired != []
        assert all(ttl == _REDIS_PENDING_TTL_SECONDS for _, ttl in self.fake.expired)


# --------------------------------------------------------------------
# refresh_pending_ttl：传入 deadline 时按同基准刷新 pending TTL
# --------------------------------------------------------------------
class TestRefreshPendingTtl:
    @pytest.fixture(autouse=True)
    def _setup(self, monkeypatch):
        import digital_worker.hitl.registry as mod

        fake = _FakeAsyncRedis()
        monkeypatch.setattr(mod.HitlRegistry, "_get_async_redis", lambda self: fake)
        mod._REGISTRY = None
        self.fake = fake
        self.registry = get_hitl_registry()
        yield

    @pytest.mark.asyncio
    async def test_refresh_pending_ttl_deadline_extends_ttl(self):
        far = time() + 3 * 86400
        self.fake.hashes["hitl:pending:hitl_a"] = {"signal_state": "waiting"}
        assert await self.registry.refresh_pending_ttl("hitl_a", deadline_at=far) is True
        assert self.fake.refreshed_ttls != []
        assert all(ttl > _REDIS_PENDING_TTL_SECONDS for ttl in self.fake.refreshed_ttls)

    @pytest.mark.asyncio
    async def test_refresh_pending_ttl_no_deadline_uses_default(self):
        self.fake.hashes["hitl:pending:hitl_a"] = {"signal_state": "waiting"}
        assert await self.registry.refresh_pending_ttl("hitl_a") is True
        assert self.fake.refreshed_ttls != []
        assert all(ttl == _REDIS_PENDING_TTL_SECONDS for ttl in self.fake.refreshed_ttls)


# --------------------------------------------------------------------
# set_run_completed：paused 态 TTL 覆盖跨假期等待（支持 retention 覆盖）
# --------------------------------------------------------------------
def _apply_run_completed_script(redis, keys, args) -> int:
    """模拟 ``_SET_RUN_COMPLETED_LUA_SCRIPT`` 的原子语义（假体不执行 Lua）。

    生产实现把"判断 meta 是否存在 + HSET 状态 + XADD 哨兵 + 比较并续期 TTL"放在单次
    Lua 内，由 Redis 串行执行；这里用同一把锁复刻"脚本之间不交错"，使并发用例能验证
    "只延长不缩短"的最终结果。
    """
    with redis.lock:
        meta_key, stream_key = keys
        status, completed_at, ttl, _max_events, sentinel_kind, extend_only = args
        ttl = int(ttl)
        if meta_key not in redis.hashes:
            return 0
        redis.commands.append(
            ("hset", meta_key, {"status": status, "completed_at": completed_at})
        )
        redis.hashes.setdefault(meta_key, {}).update(
            {"status": status, "completed_at": completed_at}
        )
        redis.commands.append(("xadd", stream_key, {"kind": sentinel_kind}))
        for key in (meta_key, stream_key):
            if not int(extend_only):
                should_expire = True
            else:
                remain = redis.ttls.get(key)
                if remain is None:
                    remain = -1 if key in redis.hashes else -2
                # 与 Lua 一致：负值（无 TTL / key 不存在）必须写入，其余按秒向上取整比较。
                should_expire = remain < 0 or math.ceil(remain / 1000) < ttl
            if should_expire:
                redis.commands.append(("expire", key, ttl))
                redis.expired.append((key, ttl))
                redis.ttls[key] = ttl * 1000
        return 1


class _FakeSyncRedis:
    """RedisEventsBuffer 同步 ``self.r`` 的最小假体。

    ``registered=False`` 模拟"从未进入事件流的 run"（meta key 不存在）：终态写入的
    守卫必须跳过，不得凭空建 key。``register_script`` 返回的调用会直接执行上面的
    脚本模拟函数（真实 redis-py 会执行 Lua）。
    """

    def __init__(self, registered: bool = True) -> None:
        self.hashes: dict[str, dict[str, str]] = {}
        self.expired: list[tuple[str, int]] = []
        self.commands: list[tuple] = []  # 按执行顺序的 (op, key, value)
        # 各 key 的现有剩余 TTL（毫秒）；未配置时按 key 是否存在返回 -1/-2。
        self.ttls: dict[str, int] = {}
        # 模拟 Redis 单线程执行脚本：并发用例的脚本调用不得交错。
        self.lock = threading.Lock()
        if registered:
            # register_run（框架预登记 / 文件内 _make_buffer 的使用前提）会建出 meta key
            self.hashes["agno:run:r1"] = {"status": "running"}

    def register_script(self, script):
        def _call(keys=None, args=None, **kwargs):
            return _apply_run_completed_script(self, list(keys or []), list(args or []))

        return _call


class _FakeAsyncRedisForTerminal:
    """异步终态写入（``aset_run_completed``）所需的最小 async client 假体。"""

    def __init__(self, registered: bool = True) -> None:
        self.commands: list[tuple] = []
        self.expired: list[tuple[str, int]] = []
        self.hashes: dict[str, dict[str, str]] = {}
        self.ttls: dict[str, int] = {}
        # 与同步假体同一把锁：模拟 Redis 串行执行脚本。
        self.lock = threading.Lock()
        if registered:
            self.hashes["agno:run:r1"] = {"status": "running"}

    def register_script(self, script):
        async def _call(keys=None, args=None, **kwargs):
            return _apply_run_completed_script(self, list(keys or []), list(args or []))

        return _call


def _make_buffer(redis, retention_sec: int, *, async_client=None):
    """绕过 __init__ 构造最小 RedisEventsBuffer，仅填充终态写入所需属性。"""
    from agno.run.base import RunStatus
    from redis_event_buffer import RedisEventsBuffer

    buf = object.__new__(RedisEventsBuffer)
    buf.r = redis
    buf.ar = async_client
    buf.retention_sec = retention_sec
    buf.completed_ttl = 60
    # 哨兵 XADD 的 MAXLEN：真实实现取缓冲的 max_events_per_run
    buf.max_events_per_run = 1000
    buf._last_index_cache = {}
    # 真实 __init__ 会 register_script；假体返回直接执行脚本模拟函数的调用。
    buf._set_run_completed_script = redis.register_script("")
    buf._async_set_run_completed_script = (
        async_client.register_script("") if async_client is not None else None
    )
    return buf, RunStatus


class TestSetRunCompletedRetention:
    def test_paused_default_uses_retention_sec(self):
        from agno.run.base import RunStatus

        redis = _FakeSyncRedis()
        buf, _ = _make_buffer(redis, retention_sec=86400)
        buf.set_run_completed("r1", RunStatus.paused)
        ttls = [ttl for _, ttl in redis.expired]
        assert ttls == [86400, 86400]  # meta_key + stream_key

    def test_paused_retention_override_extends(self):
        """跨假期等待：paused 态 TTL 取 max(默认1天, deadline 相关时长)。"""
        from agno.run.base import RunStatus

        redis = _FakeSyncRedis()
        buf, _ = _make_buffer(redis, retention_sec=86400)
        # 模拟 deadline 相关时长（未来 3 天 + 缓冲）。
        long_retention = int(time() + 3 * 86400)
        buf.set_run_completed("r1", RunStatus.paused, retention=long_retention)
        ttls = [ttl for _, ttl in redis.expired]
        assert ttls == [long_retention, long_retention]

    def test_paused_retention_not_shorter_than_default(self):
        """retention 传入更短值（< 1 天）时仍保持默认 1 天。"""
        from agno.run.base import RunStatus

        redis = _FakeSyncRedis()
        buf, _ = _make_buffer(redis, retention_sec=86400)
        buf.set_run_completed("r1", RunStatus.paused, retention=100)
        ttls = [ttl for _, ttl in redis.expired]
        assert ttls == [86400, 86400]

    def test_paused_duplicate_write_does_not_shorten_retention(self):
        """重复写 paused 终态只延长不缩短：已按 HITL deadline 延长的 7 天窗口不能被重置为 26h。"""
        from agno.run.base import RunStatus

        redis = _FakeSyncRedis()
        redis.ttls["agno:run:r1"] = 7 * 86400 * 1000
        redis.ttls["agno:events:r1"] = 7 * 86400 * 1000
        buf, _ = _make_buffer(redis, retention_sec=26 * 3600)
        buf.set_run_completed("r1", RunStatus.paused)
        # 状态与哨兵照常写（幂等收尾），但 TTL 已更长，不再发 EXPIRE。
        assert [op for op, *_ in redis.commands] == ["hset", "xadd"]
        assert redis.expired == []

    def test_paused_duplicate_write_extends_only_shorter_key(self):
        """两个 key 独立判断：只给剩余 TTL 更短的那个 key 续到目标值。"""
        from agno.run.base import RunStatus

        redis = _FakeSyncRedis()
        redis.ttls["agno:run:r1"] = 7 * 86400 * 1000
        redis.ttls["agno:events:r1"] = 60_000
        buf, _ = _make_buffer(redis, retention_sec=26 * 3600)
        buf.set_run_completed("r1", RunStatus.paused)
        assert redis.expired == [("agno:events:r1", 26 * 3600)]

    def test_concurrent_paused_writes_keep_longest_ttl(self):
        """并发写 paused 终态最终取最大 TTL，短 retention 不能覆盖更长窗口。

        旧实现先 PTTL 再 pipeline EXPIRE：两个收尾都读到约 25h，各自决定写 7 天 / 26h，
        较短者后落地就把 7 天缩短。TTL 比较与设置放进 Redis 侧原子脚本后，无论落地顺序
        如何，结果都 ≥ 各次目标值的最大值。
        """
        from agno.run.base import RunStatus

        redis = _FakeSyncRedis()
        redis.ttls["agno:run:r1"] = 25 * 3600 * 1000
        redis.ttls["agno:events:r1"] = 25 * 3600 * 1000
        buf, _ = _make_buffer(redis, retention_sec=26 * 3600)
        long_retention = 7 * 86400
        barrier = threading.Barrier(2)
        errors: list[BaseException] = []

        def _write(retention: int | None) -> None:
            try:
                barrier.wait(timeout=5)
                buf.set_run_completed("r1", RunStatus.paused, retention=retention)
            except BaseException as exc:  # noqa: BLE001 - 线程异常回传给断言
                errors.append(exc)

        threads = [
            threading.Thread(target=_write, args=(long_retention,)),
            threading.Thread(target=_write, args=(None,)),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=5)

        assert not errors
        assert redis.ttls["agno:run:r1"] >= long_retention * 1000
        assert redis.ttls["agno:events:r1"] >= long_retention * 1000

    def test_completed_uses_completed_ttl(self):
        from agno.run.base import RunStatus

        redis = _FakeSyncRedis()
        buf, _ = _make_buffer(redis, retention_sec=86400)
        buf.set_run_completed("r1", RunStatus.completed)
        ttls = [ttl for _, ttl in redis.expired]
        assert ttls == [60, 60]

    def test_terminal_write_writes_sentinel_before_expire(self):
        """终态写入必须含哨兵，且哨兵 XADD 排在 expire 之前。

        顺序不是风格问题：run 还没写过任何事件时 Stream key 并不存在，先 expire 会
        落空，随后哨兵把 key 建出来却带不上 TTL（永久泄漏）。
        """
        from agno.run.base import RunStatus

        redis = _FakeSyncRedis()
        buf, _ = _make_buffer(redis, retention_sec=86400)
        buf.set_run_completed("r1", RunStatus.completed)
        assert [op for op, *_ in redis.commands] == ["hset", "xadd", "expire", "expire"]
        _, xadd_key, xadd_fields = redis.commands[1]
        assert xadd_key == "agno:events:r1"
        assert xadd_fields == {"kind": "__sentinel__"}

    def test_unregistered_run_is_skipped(self):
        """未登记的 run 不写任何 key：框架 ``_apersist_errored_run_stream`` 对非流式
        run 也会调到这里，凭空建出 status=error 会把 ``/resume`` 从 DB 回放劫持到
        "缓冲回放 0 事件"。"""
        from agno.run.base import RunStatus

        redis = _FakeSyncRedis(registered=False)
        buf, _ = _make_buffer(redis, retention_sec=86400)
        buf.set_run_completed("r1", RunStatus.error)
        assert redis.commands == []
        assert redis.expired == []
        assert redis.hashes == {}


class TestAsyncSetRunCompleted:
    def test_async_terminal_write_writes_status_sentinel_and_ttl(self):
        """异步终态写入（适配器 ``complete_run`` 的落地路径）同样是状态+哨兵+TTL。"""
        from agno.run.base import RunStatus

        redis = _FakeAsyncRedisForTerminal()
        buf, _ = _make_buffer(redis, retention_sec=86400, async_client=redis)
        asyncio.run(buf.aset_run_completed("r1", RunStatus.cancelled))
        assert [op for op, *_ in redis.commands] == ["hset", "xadd", "expire", "expire"]
        assert redis.commands[0][2]["status"] == RunStatus.cancelled.value
        assert redis.commands[1][2] == {"kind": "__sentinel__"}
        assert [ttl for _, ttl in redis.expired] == [60, 60]

    def test_async_paused_retention_extends_stream_ttl(self):
        from agno.run.base import RunStatus

        redis = _FakeAsyncRedisForTerminal()
        buf, _ = _make_buffer(redis, retention_sec=86400, async_client=redis)
        asyncio.run(buf.aset_run_completed("r1", RunStatus.paused, retention=7200))
        assert [ttl for _, ttl in redis.expired] == [86400, 86400]

    def test_async_paused_duplicate_write_does_not_shorten_retention(self):
        """异步终态写入同样只延长不缩短既有 paused TTL。"""
        from agno.run.base import RunStatus

        redis = _FakeAsyncRedisForTerminal()
        redis.ttls["agno:run:r1"] = 7 * 86400 * 1000
        redis.ttls["agno:events:r1"] = 7 * 86400 * 1000
        buf, _ = _make_buffer(redis, retention_sec=26 * 3600, async_client=redis)
        asyncio.run(buf.aset_run_completed("r1", RunStatus.paused))
        assert redis.expired == []
        # 状态与哨兵照常写，只跳过 EXPIRE。
        assert [op for op, *_ in redis.commands] == ["hset", "xadd"]

    def test_async_unregistered_run_is_skipped(self):
        """异步终态写入同样跳过未登记的 run（与 ``aset_run_status`` 守卫语义一致）。"""
        from agno.run.base import RunStatus

        redis = _FakeAsyncRedisForTerminal(registered=False)
        buf, _ = _make_buffer(redis, retention_sec=86400, async_client=redis)
        asyncio.run(buf.aset_run_completed("r1", RunStatus.error))
        assert redis.commands == []
        assert redis.expired == []
        assert redis.hashes == {}
