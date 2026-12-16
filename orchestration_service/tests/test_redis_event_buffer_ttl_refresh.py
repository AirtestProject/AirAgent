"""add_event 活跃状态滑动刷新 Redis TTL 的回归测试。

背景 bug：此前 ``agno:events:{run_id}`` / ``agno:run:{run_id}`` 的兜底 TTL 只在
首条事件创建 key 时设置一次（25h 固定倒计时），新增事件不刷新，超长 run 会
中途 key 过期丢事件回放。修复后活跃状态（running / paused / 新建）每次写入
滑动刷新 TTL（只延长不缩短），终态不刷新（保留 set_run_completed 的短 TTL）。

Lua 主路径的刷新逻辑在 Redis 内原子执行，无法用假体单测；本文件覆盖与其
语义一致的 legacy（跨 slot 降级）路径和 :meth:`RedisEventsBuffer._refresh_ttl`。
"""

import os
import sys

import pytest
from agno.run.base import RunStatus

# 让测试可独立运行：把 src/ 加入 sys.path
_SRC_DIR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src"
)
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

from redis_event_buffer import RedisEventsBuffer  # noqa: E402


class _FakeEvent:
    """最小事件对象：legacy 写入路径只依赖 ``to_dict()``。"""

    def __init__(self, payload: dict) -> None:
        self._payload = payload

    def to_dict(self) -> dict:
        return dict(self._payload)


class _FakePipeline:
    def __init__(self, redis: "_FakeRedis") -> None:
        self._redis = redis
        self._cmds: list[tuple] = []

    def hsetnx(self, key, field, value):
        self._cmds.append(("hsetnx", key, field, value))
        return self

    def hset(self, key, *args, mapping=None, **kwargs):
        self._cmds.append(("hset", key, args, mapping))
        return self

    def hincrby(self, key, field, amount):
        self._cmds.append(("hincrby", key, field, amount))
        return self

    def pttl(self, key):
        self._cmds.append(("pttl", key))
        return self

    def expire(self, key, ttl):
        self._cmds.append(("expire", key, ttl))
        return self

    def execute(self):
        results = []
        for cmd in self._cmds:
            results.append(self._redis._apply(cmd))
        self._cmds = []
        return results


class _FakeRedis:
    """支持 legacy 写入路径所需命令的最小 Redis 假体。"""

    def __init__(self, status: str | None = None, pttls: list[int] | None = None) -> None:
        self.hashes: dict[str, dict[str, str]] = {}
        self.streams: dict[str, list] = {}
        self.expired: list[tuple[str, int]] = []
        self._pttls = list(pttls or [])
        if status is not None:
            self.hashes["agno:run:r1"] = {"status": status}

    def hget(self, key, field):
        v = self.hashes.get(key, {}).get(field)
        return v.encode() if isinstance(v, str) else v

    def hsetnx(self, key, field, value):
        return self._apply(("hsetnx", key, field, value))

    def xadd(self, key, fields, maxlen=None, approximate=False):
        self.streams.setdefault(key, []).append(fields)
        return b"1-0"

    def pipeline(self):
        return _FakePipeline(self)

    def _apply(self, cmd: tuple):
        op = cmd[0]
        if op == "hsetnx":
            _, key, field, value = cmd
            h = self.hashes.setdefault(key, {})
            if field in h:
                return 0
            h[field] = str(value)
            return 1
        if op == "hset":
            _, key, args, mapping = cmd
            h = self.hashes.setdefault(key, {})
            if mapping:
                h.update({k: str(v) for k, v in mapping.items()})
            elif args:
                h[str(args[0])] = str(args[1])
            return 1
        if op == "hincrby":
            _, key, field, amount = cmd
            h = self.hashes.setdefault(key, {})
            new = int(h.get(field, "0")) + amount
            h[field] = str(new)
            return new
        if op == "pttl":
            if self._pttls:
                return self._pttls.pop(0)
            for expired_key, ttl in reversed(self.expired):
                if expired_key == cmd[1]:
                    return ttl * 1000
            return -1 if cmd[1] in self.hashes or cmd[1] in self.streams else -2
        if op == "expire":
            _, key, ttl = cmd
            self.expired.append((key, int(ttl)))
            return 1
        raise AssertionError(f"unsupported cmd {op}")


def _make_buffer(fake: _FakeRedis) -> RedisEventsBuffer:
    """绕过 __init__ 构造最小 buffer，仅填充 legacy 路径所需属性。"""
    buf = object.__new__(RedisEventsBuffer)
    buf.r = fake
    buf.ar = None
    buf.max_events_per_run = 10_000_000
    buf.max_ttl = 25 * 3600
    buf.retention_sec = 26 * 3600
    buf.completed_ttl = 60
    buf.max_event_bytes = 256 * 1024
    # add_event 路径经 _cache_last_index 用到 OrderedDict 语义（move_to_end）
    from collections import OrderedDict
    buf._last_index_cache = OrderedDict()
    buf._last_index_cache_max = 200_000
    return buf


_EVENT = {"run_id": "r1", "session_id": "s1", "event": "RunContent", "content": "x"}


def _run_legacy(status: str | None, pttls: list[int] | None = None):
    fake = _FakeRedis(status=status, pttls=pttls)
    buf = _make_buffer(fake)
    idx = buf._add_event_legacy(
        "r1", _FakeEvent(_EVENT), "agno:run:r1", "agno:events:r1"
    )
    return fake, idx


class TestLegacyPathTtlRefresh:
    @pytest.mark.parametrize("failure_stage", ["serialization", "xadd"])
    def test_first_write_failure_keeps_meta_ttl(self, monkeypatch, failure_stage):
        """首次事件序列化或写入失败时，已创建的元数据仍有兜底过期时间。"""
        fake = _FakeRedis()
        buf = _make_buffer(fake)
        event = _FakeEvent(_EVENT)

        def fail(*args, **kwargs):
            """模拟事件处理失败，阻止执行写入后的 TTL 刷新。"""
            raise RuntimeError("simulated first write failure")

        if failure_stage == "serialization":
            monkeypatch.setattr(event, "to_dict", fail)
        else:
            monkeypatch.setattr(fake, "xadd", fail)

        buf._add_event_legacy("r1", event, "agno:run:r1", "agno:events:r1")

        assert "agno:run:r1" in fake.hashes
        assert fake.streams == {}
        assert fake.expired == [("agno:run:r1", buf.max_ttl)]

    def test_new_run_sets_fallback_ttl_on_both_keys(self):
        """新建 key：两个 key 都写入 max_ttl 兜底 TTL。"""
        fake, idx = _run_legacy(status=None)
        assert idx == 0
        assert sorted(fake.expired) == sorted(
            [("agno:run:r1", 25 * 3600), ("agno:events:r1", 25 * 3600)]
        )

    def test_running_status_refreshes_ttl(self):
        """running 态新增事件滑动刷新 TTL（剩余不足 → 发 EXPIRE）。"""
        fake, _ = _run_legacy(
            status=RunStatus.running.value,
            pttls=[60_000, 60_000],  # 两个 key 剩余都远小于 max_ttl
        )
        assert fake.expired == [("agno:run:r1", 25 * 3600), ("agno:events:r1", 25 * 3600)]

    def test_paused_status_refreshes_ttl(self):
        """paused 态收到事件（续跑）同样刷新 TTL。"""
        fake, _ = _run_legacy(status=RunStatus.paused.value, pttls=[60_000, 60_000])
        assert fake.expired == [("agno:run:r1", 25 * 3600), ("agno:events:r1", 25 * 3600)]

    def test_terminal_status_not_refreshed(self):
        """终态 key 不刷新：保留 set_run_completed 写入的短 TTL，防止被迟到事件复活。"""
        for terminal in (
            RunStatus.completed.value,
            RunStatus.cancelled.value,
            RunStatus.error.value,
        ):
            fake, _ = _run_legacy(status=terminal, pttls=[10, 10])
            assert fake.expired == [], f"terminal {terminal} must not refresh TTL"

    def test_fresh_ttl_not_extended(self):
        """抑制重复刷新：剩余 TTL 落后目标不超过 60 秒时跳过 EXPIRE，避免高频写放大。"""
        floor = 25 * 3600 * 1000 - 60_000
        fake, _ = _run_legacy(
            status=RunStatus.running.value,
            pttls=[floor + 1, floor + 1],
        )
        assert fake.expired == []


class TestRefreshTtlHelper:
    def test_missing_ttl_writes_fallback(self):
        """PTTL 返回 -1/-2（无 TTL / key 不存在）时写入兜底 TTL（自愈）。"""
        fake = _FakeRedis(pttls=[-1, -2])
        buf = _make_buffer(fake)
        buf._refresh_ttl("agno:run:r1", "agno:events:r1")
        assert fake.expired == [("agno:run:r1", 25 * 3600), ("agno:events:r1", 25 * 3600)]

    def test_only_expired_when_below_floor(self):
        """两个 key 独立判断：仅落后的那个被刷新。"""
        floor = 25 * 3600 * 1000 - 60_000
        fake = _FakeRedis(pttls=[floor + 1000, 1000])
        buf = _make_buffer(fake)
        buf._refresh_ttl("agno:run:r1", "agno:events:r1")
        assert fake.expired == [("agno:events:r1", 25 * 3600)]

    def test_longer_remaining_not_shortened(self):
        """只延长不缩短：paused 态调用方传入的更长 retention 不被覆盖。"""
        fake = _FakeRedis(pttls=[48 * 3600 * 1000, 48 * 3600 * 1000])
        buf = _make_buffer(fake)
        buf._refresh_ttl("agno:run:r1", "agno:events:r1")
        assert fake.expired == []
