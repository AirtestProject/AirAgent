# coding=utf-8
"""远端回传的会话状态不外流：event_buffer 侧的兜底摘除（「远端回传的会话状态不外流」）。

覆盖：
- ``_drop_session_state`` 的字段级语义（只摘该字段、其余字段一字不动、字段缺失无副作用）；
- 三条写入路径（Lua 主路径 / legacy 降级路径 / 异步路径）写入 Redis 的载荷都不含该字段；
- SSE 格式化（``agno.os.utils.format_sse_event_with_index``，事件流统一的格式化入口）
  同样不推送该字段。

本文件覆盖 event_buffer 这一层兜底：即便事件对象上仍带着该字段，
也不会进 Redis Stream / 落库副本 / SSE 推送。
"""

import json
import os
import sys

import pytest
from agno.os.utils import format_sse_event_with_index
from agno.run.agent import RunCompletedEvent

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

from redis_event_buffer import (  # noqa: E402
    RedisEventsBuffer,
    _drop_session_state,
)

_SESSION_STATE = {
    "_session_agents": {"main": "instance"},
    "l3_config": {"access_token": "secret-token"},
    "_l3_worker_report": {"v": 1, "call": "wf/step_1", "refs": []},
}
_EVENT = {
    "run_id": "r1",
    "session_id": "s1",
    "event": "RunCompleted",
    "content": "done",
    "session_state": dict(_SESSION_STATE),
}


class _FakeEvent:
    """最小事件对象：写入路径只依赖 ``to_dict()``。"""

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

    def expire(self, key, ttl):
        self._cmds.append(("expire", key, ttl))
        return self

    def execute(self):
        results = [self._redis._apply(cmd) for cmd in self._cmds]
        self._cmds = []
        return results


class _FakeRedis:
    """支持 legacy 写入路径所需命令的最小 Redis 假体（含 xadd 载荷捕获）。"""

    def __init__(self) -> None:
        self.hashes: dict[str, dict[str, str]] = {}
        self.streams: dict[str, list] = {}

    def hget(self, key, field):
        value = self.hashes.get(key, {}).get(field)
        return value.encode() if isinstance(value, str) else value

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
            target = self.hashes.setdefault(key, {})
            if field in target:
                return 0
            target[field] = str(value)
            return 1
        if op == "hset":
            _, key, args, mapping = cmd
            target = self.hashes.setdefault(key, {})
            if mapping:
                target.update({k: str(v) for k, v in mapping.items()})
            elif args:
                target[str(args[0])] = str(args[1])
            return 1
        if op == "hincrby":
            _, key, field, amount = cmd
            target = self.hashes.setdefault(key, {})
            new = int(target.get(field, "0")) + amount
            target[field] = str(new)
            return new
        if op == "expire":
            return 1
        raise AssertionError(f"unsupported cmd {op}")


def _make_buffer(fake: _FakeRedis) -> RedisEventsBuffer:
    """绕过 ``__init__`` 构造最小 buffer（只需写入路径用到的属性）。"""
    from collections import OrderedDict

    buf = object.__new__(RedisEventsBuffer)
    buf.r = fake
    buf.ar = None
    buf.max_events_per_run = 10_000_000
    buf.max_ttl = 25 * 3600
    buf.retention_sec = 26 * 3600
    buf.completed_ttl = 60
    buf.max_event_bytes = 256 * 1024
    buf._last_index_cache = OrderedDict()
    buf._last_index_cache_max = 200_000
    return buf


def _stored_payload(fake: _FakeRedis) -> dict:
    fields = fake.streams["agno:events:r1"][-1]
    return json.loads(fields["data"])


def _without_session_state() -> dict:
    """同一条事件、去掉 ``session_state`` 的对照载荷（写入结果必须逐字节一致）。"""
    payload = dict(_EVENT)
    payload.pop("session_state")
    return payload


# ── 字段级语义 ──


def test_drop_is_field_level_and_keeps_other_fields():
    """只摘 ``session_state``：事件类型、身份字段、内容原样保留。"""
    payload = _drop_session_state(dict(_EVENT))

    assert "session_state" not in payload
    assert payload == {
        "run_id": "r1",
        "session_id": "s1",
        "event": "RunCompleted",
        "content": "done",
    }


def test_drop_without_field_is_a_noop():
    """字段不存在时原样返回（不新增键、不改值）。"""
    payload = {"event": "RunContent", "content": "x"}

    assert _drop_session_state(payload) is payload
    assert payload == {"event": "RunContent", "content": "x"}


def test_drop_never_raises_on_unwritable_payload(monkeypatch):
    """摘除实现异常只记告警（宁可外流一次，不可中断事件写入）。"""
    warnings: list[str] = []
    monkeypatch.setattr("redis_event_buffer.log_warning", warnings.append)

    class _Unwritable(dict):
        def pop(self, *args, **kwargs):  # noqa: D102 - 故意抛错
            raise RuntimeError("boom")

    payload = _Unwritable(_EVENT)
    assert _drop_session_state(payload) is payload
    assert any("Failed to drop session_state" in message for message in warnings)


# ── 三条写入路径 ──


def test_legacy_write_path_drops_session_state(monkeypatch):
    """legacy（跨 slot 降级）路径写入的载荷不含该字段，且与"事件本就不带该字段"逐字节一致。"""
    fake = _FakeRedis()
    buf = _make_buffer(fake)
    buf._add_event_legacy("r1", _FakeEvent(dict(_EVENT)), "agno:run:r1", "agno:events:r1")
    with_field = _stored_payload(fake)
    assert "session_state" not in with_field
    assert "secret-token" not in json.dumps(with_field, ensure_ascii=False)

    plain = _FakeRedis()
    _make_buffer(plain)._add_event_legacy(
        "r1", _FakeEvent(_without_session_state()), "agno:run:r1", "agno:events:r1"
    )
    assert with_field == _stored_payload(plain)


def test_main_write_path_drops_session_state(monkeypatch):
    """Lua 主路径写入的载荷不含该字段（身份与业务字段逐字节不变）。"""
    captured: dict = {}

    def _capture(event_payload: dict) -> dict:
        fake = _FakeRedis()
        buf = _make_buffer(fake)

        def _script(*, keys, args):
            captured["args"] = args
            return 1

        monkeypatch.setattr(buf, "_add_event_script", _script, raising=False)
        buf.add_event("r1", _FakeEvent(event_payload))
        return json.loads(captured["args"][-1])

    with_field = _capture(dict(_EVENT))
    assert "session_state" not in with_field
    assert "secret-token" not in json.dumps(with_field, ensure_ascii=False)
    assert with_field == _capture(_without_session_state())


@pytest.mark.asyncio
async def test_async_write_path_drops_session_state(monkeypatch):
    """异步路径写入的载荷不含该字段（身份与业务字段逐字节不变）。"""
    captured: dict = {}

    async def _capture(event_payload: dict) -> dict:
        fake = _FakeRedis()
        buf = _make_buffer(fake)
        buf.ar = object()

        async def _script(*, keys, args):
            captured["args"] = args
            return 1

        monkeypatch.setattr(buf, "_async_add_event_script", _script, raising=False)
        await buf.add_event_async("r1", _FakeEvent(event_payload))
        return json.loads(captured["args"][-1])

    with_field = await _capture(dict(_EVENT))
    assert "session_state" not in with_field
    assert with_field == await _capture(_without_session_state())


def test_sse_formatting_never_carries_session_state():
    """SSE 推送同样不带该字段（采集侧已置 None，``to_dict()`` 过滤 None 值）。"""
    event = RunCompletedEvent(
        run_id="r1",
        agent_id="a1",
        session_id="s1",
        content="done",
        session_state=dict(_SESSION_STATE),
    )
    assert "session_state" in event.to_dict()

    event.session_state = None  # 采集侧读取后的摘除动作
    sse = format_sse_event_with_index(event, event_index=3, run_id="r1")

    assert "session_state" not in sse
    assert "secret-token" not in sse
    assert '"event_index":3' in sse
