# coding=utf-8
"""数字员工 HITL Redis signal 快路径协议单元测试（Task 1.8）。

覆盖：
- 合法/非法状态转换（resume/cancel/timeout 覆盖规则）。
- 重复 resume 幂等不再入队。
- cancel/timeout 覆盖未 claim 的 resume/timeout。
- 陈旧 signal claim 失败。
- 脚本重复执行幂等与 pending 清理。
"""

from __future__ import annotations

import asyncio
import json
from typing import Any

import pytest

from digital_worker.hitl.snapshot import HitlSnapshot


# --------------------------------------------------------------------
# _FakeRedis：实现 signal 协议所需的 eval/hset/hget 等
# --------------------------------------------------------------------


class _FakeRedis:
    """异步风格 Redis fake，对齐 ``redis.asyncio`` 接口并模拟 signal Lua 脚本。"""

    def __init__(self) -> None:
        self.hashes: dict[str, dict[str, str]] = {}
        self.sets: dict[str, set[str]] = {}
        self.strings: dict[str, str] = {}

    # ---- hash ----
    async def hset(self, key, mapping=None, **kwargs):
        if mapping is None:
            mapping = kwargs
        existing = self.hashes.setdefault(key, {})
        for k, v in mapping.items():
            existing[str(k)] = str(v)
        return 1

    async def hget(self, key, field):
        return self.hashes.get(key, {}).get(field)

    async def hmget(self, key, fields):
        return [self.hashes.get(key, {}).get(field) for field in fields]

    async def hgetall(self, key):
        return dict(self.hashes.get(key, {}))

    # ---- string ----
    async def set(self, key, value, nx: bool = False, ex=None):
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

    # ---- set ----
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

    # ---- eval：模拟 signal Lua 脚本 ----
    async def eval(self, script, num_keys, *args):
        if "new_state" in script:
            return self._eval_enqueue(script, num_keys, args)
        if "cur_state == ARGV[1]" in script and "consumed" in script:
            return self._eval_claim(script, num_keys, args)
        # 其他 Lua（release/renew lock）兜底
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

        def _do_enqueue():
            self.hashes[pending]["signal_state"] = new_state
            self.hashes[pending]["signal_id"] = signal_id

        if stype == "resume":
            if cur_state == "resume_queued":
                return "dup"
            if cur_state != "waiting":
                return "noop_resume"
            _do_enqueue()
            # 与真实 Lua 一致：邮箱副本仅在首次转换成功时原子写入，dup 不覆盖
            if mailbox_value:
                self.strings[mailbox] = mailbox_value
            return "ok"
        if stype == "cancel":
            if cur_state in ("cancel_queued", "consumed"):
                return "noop_cancel"
            _do_enqueue()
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
            _do_enqueue()
            return "ok"
        return "noop_" + stype

    def _eval_claim(self, script, num_keys, args):
        pending = args[0]
        expected_state, expected_sid = args[1], args[2]
        if pending not in self.hashes:
            return 0
        cur_state = self.hashes[pending].get("signal_state", "waiting")
        cur_sid = self.hashes[pending].get("signal_id", "")
        if cur_state == expected_state and cur_sid == expected_sid:
            self.hashes[pending]["signal_state"] = "consumed"
            return 1
        return 0

    def pipeline(self):
        client = self

        class _Pipe:
            def __init__(self) -> None:
                self.cmds: list[tuple] = []

            def hset(self, key, mapping):
                self.cmds.append(("hset", key, mapping))
                return self

            def hget(self, key, field):
                self.cmds.append(("hget", key, field))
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
                    fn = getattr(client, cmd[0])
                    res = fn(*cmd[1:])
                    if asyncio.iscoroutine(res):
                        res = await res
                    results.append(res)
                self.cmds.clear()
                return results

        return _Pipe()


@pytest.fixture
def fake_redis(monkeypatch) -> _FakeRedis:
    import digital_worker.hitl.registry as mod

    fake = _FakeRedis()
    monkeypatch.setattr(mod.HitlRegistry, "_get_async_redis", lambda self: fake)
    mod._REGISTRY = None
    return fake


@pytest.fixture
def registry(fake_redis):
    import digital_worker.hitl.registry as mod

    return mod.get_hitl_registry()


def _build_snapshot(
    *,
    hitl_id: str = "hitl_x",
    workflow_run_id: str = "wf_x",
    deadline_at: float = 0.0,
    signal_state: str = "waiting",
    signal_id: str = "",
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
        max_wait_seconds=24 * 3600,
        signal_state=signal_state,
        signal_id=signal_id,
        deadline_at=deadline_at,
    )


# --------------------------------------------------------------------
# 1.1 / 1.2 / 1.3: pending 字段与 signal key
# --------------------------------------------------------------------


@pytest.mark.asyncio
async def test_persist_pending_writes_signal_fields(registry, fake_redis):
    """persist_pending 写入 signal_state=waiting、空 signal_id、deadline_at。"""
    snap = _build_snapshot(hitl_id="hitl_a", deadline_at=1234567.0)
    ok = await registry.persist_pending("hitl_a", snap)
    assert ok is True
    pending = fake_redis.hashes["hitl:pending:hitl_a"]
    assert pending["signal_state"] == "waiting"
    assert pending["signal_id"] == ""
    assert float(pending["deadline_at"]) == 1234567.0


# --------------------------------------------------------------------
# 1.4 / 1.5: enqueue 状态转换
# --------------------------------------------------------------------


@pytest.mark.asyncio
async def test_enqueue_resume_first_time(registry, fake_redis):
    """首次 resume：waiting -> resume_queued，并原子写入邮箱。"""
    snap = _build_snapshot(hitl_id="hitl_r")
    await registry.persist_pending("hitl_r", snap)

    result = await registry.enqueue_hitl_signal(
        "hitl_r", signal_type="resume", payload={"user_inputs": [{"name": "a"}]}
    )
    assert result == "ok"
    pending = fake_redis.hashes["hitl:pending:hitl_r"]
    assert pending["signal_state"] == "resume_queued"
    assert pending["signal_id"] != ""
    assert "hitl:resume:hitl_r" in fake_redis.strings


@pytest.mark.asyncio
async def test_enqueue_duplicate_resume_idempotent(registry, fake_redis):
    """重复 resume：返回 dup，不覆盖首次状态与邮箱。"""
    snap = _build_snapshot(hitl_id="hitl_dup")
    await registry.persist_pending("hitl_dup", snap)
    assert await registry.enqueue_hitl_signal("hitl_dup", signal_type="resume", payload={}) == "ok"
    first_sid = fake_redis.hashes["hitl:pending:hitl_dup"]["signal_id"]
    assert await registry.enqueue_hitl_signal("hitl_dup", signal_type="resume", payload={}) == "dup"
    assert fake_redis.hashes["hitl:pending:hitl_dup"]["signal_id"] == first_sid


@pytest.mark.asyncio
async def test_enqueue_resume_writes_mailbox_with_signal_id(registry, fake_redis):
    """resume 入队时邮箱副本与首次转换原子写入，值内嵌本次 signal_id。"""
    snap = _build_snapshot(hitl_id="hitl_mb1")
    await registry.persist_pending("hitl_mb1", snap)
    payload = {"user_inputs": [{"name": "a"}]}
    assert await registry.enqueue_hitl_signal(
        "hitl_mb1", signal_type="resume", payload=payload
    ) == "ok"

    raw = await fake_redis.get("hitl:resume:hitl_mb1")
    assert raw is not None
    data = json.loads(raw)
    assert data["payload"] == payload
    # signal_id 与 pending 中登记的本次 signal 一致
    sid = fake_redis.hashes["hitl:pending:hitl_mb1"]["signal_id"]
    assert data["signal_id"] == sid


@pytest.mark.asyncio
async def test_duplicate_resume_does_not_overwrite_mailbox(registry, fake_redis):
    """重复 resume（dup）不得覆盖首次响应的邮箱副本。

    回归防护：端点曾在 enqueue 前无条件覆盖式写邮箱，携带不同 payload 的重复
    请求 B 会覆盖已接受请求 A 的副本，破坏"首次响应生效"的幂等语义。邮箱写入
    移入 enqueue Lua 后，dup 分支不再触碰邮箱。
    """
    snap = _build_snapshot(hitl_id="hitl_mb2")
    await registry.persist_pending("hitl_mb2", snap)
    payload_a = {"user_inputs": [{"name": "first"}]}
    payload_b = {"user_inputs": [{"name": "second"}]}
    assert await registry.enqueue_hitl_signal(
        "hitl_mb2", signal_type="resume", payload=payload_a
    ) == "ok"
    assert await registry.enqueue_hitl_signal(
        "hitl_mb2", signal_type="resume", payload=payload_b
    ) == "dup"

    data = json.loads(await fake_redis.get("hitl:resume:hitl_mb2"))
    assert data["payload"] == payload_a, "dup 不得覆盖首次响应副本"


@pytest.mark.asyncio
async def test_cancel_timeout_do_not_write_mailbox(registry, fake_redis):
    """cancel/timeout 入队不触碰 resume 邮箱。"""
    snap = _build_snapshot(hitl_id="hitl_mb3", deadline_at=1000.0)
    await registry.persist_pending("hitl_mb3", snap)
    assert await registry.enqueue_hitl_signal(
        "hitl_mb3", signal_type="cancel", reason="r"
    ) == "ok"
    assert await fake_redis.get("hitl:resume:hitl_mb3") is None


@pytest.mark.asyncio
async def test_cancel_overrides_resume(registry, fake_redis):
    """cancel 可覆盖未 claim 的 resume：状态与 signal_id 原子切换。"""
    snap = _build_snapshot(hitl_id="hitl_c")
    await registry.persist_pending("hitl_c", snap)
    assert await registry.enqueue_hitl_signal("hitl_c", signal_type="resume", payload={}) == "ok"
    resume_sid = fake_redis.hashes["hitl:pending:hitl_c"]["signal_id"]

    result = await registry.enqueue_hitl_signal(
        "hitl_c", signal_type="cancel", reason="user cancelled"
    )
    assert result == "ok"
    pending = fake_redis.hashes["hitl:pending:hitl_c"]
    assert pending["signal_state"] == "cancel_queued"
    assert pending["signal_id"] != resume_sid  # 新 signal_id


@pytest.mark.asyncio
async def test_duplicate_cancel_idempotent(registry, fake_redis):
    """已 cancel_queued 后再次 cancel 返回 noop_cancel，不重复入队。"""
    snap = _build_snapshot(hitl_id="hitl_dc")
    await registry.persist_pending("hitl_dc", snap)
    assert await registry.enqueue_hitl_signal("hitl_dc", signal_type="cancel", reason="r1") == "ok"
    first_sid = fake_redis.hashes["hitl:pending:hitl_dc"]["signal_id"]
    assert await registry.enqueue_hitl_signal("hitl_dc", signal_type="cancel", reason="r2") == "noop_cancel"
    assert fake_redis.hashes["hitl:pending:hitl_dc"]["signal_id"] == first_sid


@pytest.mark.asyncio
async def test_timeout_before_deadline_skipped(registry, fake_redis):
    """未到 deadline 的 timeout 被跳过（noop_timeout），不覆盖 resume。"""
    snap = _build_snapshot(hitl_id="hitl_t1", deadline_at=1000.0)
    await registry.persist_pending("hitl_t1", snap)
    assert await registry.enqueue_hitl_signal("hitl_t1", signal_type="resume", payload={}) == "ok"
    # now < deadline → 跳过
    result = await registry.enqueue_hitl_signal(
        "hitl_t1", signal_type="timeout", reason="hitl timeout",
        now_ts=500.0, deadline_at=1000.0,
    )
    assert result == "noop_timeout"
    # resume 仍在
    assert fake_redis.hashes["hitl:pending:hitl_t1"]["signal_state"] == "resume_queued"


@pytest.mark.asyncio
async def test_timeout_after_deadline_overrides_resume(registry, fake_redis):
    """超过 deadline + resume claim 宽限期后 timeout 覆盖未 claim 的 resume。"""
    snap = _build_snapshot(hitl_id="hitl_t2", deadline_at=1000.0)
    await registry.persist_pending("hitl_t2", snap)
    assert await registry.enqueue_hitl_signal("hitl_t2", signal_type="resume", payload={}) == "ok"
    result = await registry.enqueue_hitl_signal(
        "hitl_t2", signal_type="timeout", reason="hitl timeout",
        now_ts=1500.0, deadline_at=1000.0,
    )
    assert result == "ok"
    assert fake_redis.hashes["hitl:pending:hitl_t2"]["signal_state"] == "timeout_queued"


@pytest.mark.asyncio
async def test_timeout_within_resume_claim_grace_skipped(registry, fake_redis):
    """deadline 已过但未超过 resume claim 宽限期时，timeout 不得覆盖 resume。

    按时响应的用户输入在 owner 轮询投递前不得被 reaper 误判为超时；宽限期（30s）
    覆盖 owner 轮询窗口（2s + 抖动）与跨 pod 墙钟偏差。
    """
    snap = _build_snapshot(hitl_id="hitl_tg", deadline_at=1000.0)
    await registry.persist_pending("hitl_tg", snap)
    assert await registry.enqueue_hitl_signal("hitl_tg", signal_type="resume", payload={}) == "ok"
    # deadline=1000，now=1010：已过 deadline 但在 30s 宽限期内 → noop_timeout
    result = await registry.enqueue_hitl_signal(
        "hitl_tg", signal_type="timeout", reason="hitl timeout",
        now_ts=1010.0, deadline_at=1000.0,
    )
    assert result == "noop_timeout"
    # resume 仍在，未被覆盖
    assert fake_redis.hashes["hitl:pending:hitl_tg"]["signal_state"] == "resume_queued"


@pytest.mark.asyncio
async def test_timeout_cannot_override_cancel(registry, fake_redis):
    """cancel 是权威终态，timeout 不可覆盖已生效的 cancel。"""
    snap = _build_snapshot(hitl_id="hitl_t3", deadline_at=1000.0)
    await registry.persist_pending("hitl_t3", snap)
    assert await registry.enqueue_hitl_signal("hitl_t3", signal_type="cancel", reason="r") == "ok"
    result = await registry.enqueue_hitl_signal(
        "hitl_t3", signal_type="timeout", reason="hitl timeout",
        now_ts=1500.0, deadline_at=1000.0,
    )
    assert result == "noop_timeout"
    assert fake_redis.hashes["hitl:pending:hitl_t3"]["signal_state"] == "cancel_queued"


@pytest.mark.asyncio
async def test_timeout_without_deadline_applies_immediately(registry, fake_redis):
    """未传 deadline_at 时不校验 deadline：timeout 立即生效。

    契约收紧后不再回读 pending 里的 deadline_at（生产唯一投递方 reaper 总是显式
    传入），这里把行为固定下来，避免以后误以为"不传也会读快照"。
    """
    snapshot = _build_snapshot(hitl_id="hitl_no_deadline", deadline_at=0.0)
    await registry.persist_pending("hitl_no_deadline", snapshot)

    assert await registry.enqueue_hitl_signal(
        "hitl_no_deadline", signal_type="timeout", reason="hitl timeout", now_ts=1.0,
    ) == "ok"
    assert fake_redis.hashes["hitl:pending:hitl_no_deadline"]["signal_state"] == "timeout_queued"


@pytest.mark.asyncio
async def test_enqueue_missing_pending(registry, fake_redis):
    """pending 不存在返回 missing。"""
    result = await registry.enqueue_hitl_signal("hitl_none", signal_type="resume", payload={})
    assert result == "missing"
    # 不得创建 pending 或邮箱 key
    assert "hitl:pending:hitl_none" not in fake_redis.hashes
    assert "hitl:resume:hitl_none" not in fake_redis.strings


# --------------------------------------------------------------------
# 1.6: claim 陈旧 signal 失败
# --------------------------------------------------------------------


@pytest.mark.asyncio
async def test_claim_success(registry, fake_redis):
    """state 与 signal_id 匹配时 claim 成功，置 consumed。"""
    snap = _build_snapshot(hitl_id="hitl_cl")
    await registry.persist_pending("hitl_cl", snap)
    assert await registry.enqueue_hitl_signal("hitl_cl", signal_type="resume", payload={}) == "ok"
    sid = fake_redis.hashes["hitl:pending:hitl_cl"]["signal_id"]
    ok = await registry.claim_hitl_signal(
        "hitl_cl", expected_state="resume_queued", expected_signal_id=sid
    )
    assert ok is True
    assert fake_redis.hashes["hitl:pending:hitl_cl"]["signal_state"] == "consumed"


@pytest.mark.asyncio
async def test_claim_stale_after_cancel_override(registry, fake_redis):
    """resume 出队后被 cancel 覆盖：claim 旧 resume 失败。"""
    snap = _build_snapshot(hitl_id="hitl_stale")
    await registry.persist_pending("hitl_stale", snap)
    assert await registry.enqueue_hitl_signal("hitl_stale", signal_type="resume", payload={}) == "ok"
    resume_sid = fake_redis.hashes["hitl:pending:hitl_stale"]["signal_id"]
    # cancel 覆盖
    assert await registry.enqueue_hitl_signal("hitl_stale", signal_type="cancel", reason="r") == "ok"
    # 用旧 resume_sid claim 应失败
    ok = await registry.claim_hitl_signal(
        "hitl_stale", expected_state="resume_queued", expected_signal_id=resume_sid
    )
    assert ok is False


@pytest.mark.asyncio
async def test_claim_network_error_but_consumed_server_side(registry, fake_redis, monkeypatch):
    """claim 命令异常但服务端实际已生效（consumed+sid 吻合）→ 视为成功。

    半开连接场景：claim Lua 已在服务端执行成功，响应在死连接上丢失。若直接按
    失败丢弃，该 resume 永久丢失且后续 resume 因 state=consumed 全部被拒。
    回读状态消歧后应返回 True。
    """
    from redis.exceptions import ConnectionError as RedisConnectionError

    snap = _build_snapshot(hitl_id="hitl_cl_err")
    await registry.persist_pending("hitl_cl_err", snap)
    assert await registry.enqueue_hitl_signal(
        "hitl_cl_err", signal_type="resume", payload={}
    ) == "ok"
    sid = fake_redis.hashes["hitl:pending:hitl_cl_err"]["signal_id"]
    # 模拟首次 claim 已在服务端成功（状态已 consumed），但 eval 通道持续异常
    fake_redis.hashes["hitl:pending:hitl_cl_err"]["signal_state"] = "consumed"

    class _ClaimEvalDownFake(type(fake_redis)):
        async def eval(self, script, num_keys, *args):
            if "cur_state == ARGV[1]" in script:
                raise RedisConnectionError("simulated half-open disconnect")
            return await super().eval(script, num_keys, *args)

    # 直接替换当前 registry 实例使用的客户端（保留已写入的 hashes）
    broken = _ClaimEvalDownFake()
    broken.hashes = fake_redis.hashes
    monkeypatch.setattr(registry, "_get_async_redis", lambda: broken)

    ok = await registry.claim_hitl_signal(
        "hitl_cl_err", expected_state="resume_queued", expected_signal_id=sid
    )
    assert ok is True


@pytest.mark.asyncio
async def test_claim_network_error_retries_when_not_applied(registry, fake_redis, monkeypatch):
    """claim 命令异常且状态未变（命令未生效）→ 回读后重试一次成功。"""
    from redis.exceptions import ConnectionError as RedisConnectionError

    snap = _build_snapshot(hitl_id="hitl_cl_retry")
    await registry.persist_pending("hitl_cl_retry", snap)
    assert await registry.enqueue_hitl_signal(
        "hitl_cl_retry", signal_type="resume", payload={}
    ) == "ok"
    sid = fake_redis.hashes["hitl:pending:hitl_cl_retry"]["signal_id"]

    class _ClaimEvalFailOnceFake(type(fake_redis)):
        def __init__(self) -> None:
            super().__init__()
            self._claim_fail_left = 1

        async def eval(self, script, num_keys, *args):
            if "cur_state == ARGV[1]" in script and self._claim_fail_left > 0:
                self._claim_fail_left -= 1
                raise RedisConnectionError("simulated transient disconnect")
            return await super().eval(script, num_keys, *args)

    flaky = _ClaimEvalFailOnceFake()
    flaky.hashes = fake_redis.hashes
    flaky.strings = fake_redis.strings
    monkeypatch.setattr(registry, "_get_async_redis", lambda: flaky)

    ok = await registry.claim_hitl_signal(
        "hitl_cl_retry", expected_state="resume_queued", expected_signal_id=sid
    )
    assert ok is True
    assert fake_redis.hashes["hitl:pending:hitl_cl_retry"]["signal_state"] == "consumed"


# --------------------------------------------------------------------
# 1.7: 脚本重复执行幂等与清理
# --------------------------------------------------------------------


@pytest.mark.asyncio
async def test_enqueue_claim_idempotent_repeated(registry, fake_redis):
    """重复执行 enqueue(cancel) 与 claim 幂等，不报错。"""
    snap = _build_snapshot(hitl_id="hitl_idem")
    await registry.persist_pending("hitl_idem", snap)
    assert await registry.enqueue_hitl_signal("hitl_idem", signal_type="cancel", reason="r") == "ok"
    assert await registry.enqueue_hitl_signal("hitl_idem", signal_type="cancel", reason="r") == "noop_cancel"
    sid = fake_redis.hashes["hitl:pending:hitl_idem"]["signal_id"]
    assert await registry.claim_hitl_signal("hitl_idem", expected_state="cancel_queued", expected_signal_id=sid) is True
    # 再次 claim 已 consumed → 失败（幂等不重复消费）
    assert await registry.claim_hitl_signal("hitl_idem", expected_state="cancel_queued", expected_signal_id=sid) is False


@pytest.mark.asyncio
async def test_cleanup_hitl_removes_all_keys(registry, fake_redis):
    """consumer-owned cleanup 幂等删除 pending/resume/workflow index。"""
    snap = _build_snapshot(hitl_id="hitl_clean", workflow_run_id="wf_clean")
    await registry.persist_pending("hitl_clean", snap)
    assert await registry.enqueue_hitl_signal("hitl_clean", signal_type="resume", payload={}) == "ok"
    await registry.cleanup_hitl("hitl_clean")
    assert "hitl:pending:hitl_clean" not in fake_redis.hashes
    assert "hitl:resume:hitl_clean" not in fake_redis.strings
    assert "hitl_clean" not in fake_redis.sets.get("hitl:by_workflow:wf_clean", set())
    # 重复清理幂等
    await registry.cleanup_hitl("hitl_clean")


@pytest.mark.asyncio
async def test_cleanup_by_workflow_removes_hitl_keys_but_keeps_cancel_marker(
    registry, fake_redis
):
    """会话取消后批量清理 HITL key，并保留 TTL cancel 标记供跨 pod 感知。"""
    for hitl_id in ("hitl_wf_a", "hitl_wf_b"):
        snap = _build_snapshot(hitl_id=hitl_id, workflow_run_id="wf_cancelled")
        await registry.persist_pending(hitl_id, snap)
        assert await registry.enqueue_hitl_signal(
            hitl_id,
            signal_type="cancel",
            reason="user cancelled",
        ) == "ok"
    await registry.mark_workflow_cancelled("wf_cancelled")

    cleaned = await registry.finalize_cancelled_workflow("wf_cancelled")

    assert set(cleaned) == {"hitl_wf_a", "hitl_wf_b"}
    for hitl_id in cleaned:
        assert f"hitl:pending:{hitl_id}" not in fake_redis.hashes
        assert f"hitl:resume:{hitl_id}" not in fake_redis.strings
    assert "hitl:by_workflow:wf_cancelled" not in fake_redis.sets
    assert "hitl:cancel:wf_cancelled" in fake_redis.strings


@pytest.mark.asyncio
async def test_refresh_pending_ttl_keeps_pending(registry, fake_redis):
    """owner 心跳只刷新 pending 有效期，不再写无人读取的时间戳字段。"""
    hitl_id = "hitl_hb"
    await registry.persist_pending(hitl_id, _build_snapshot(hitl_id=hitl_id))

    assert await registry.refresh_pending_ttl(hitl_id) is True
    assert f"hitl:pending:{hitl_id}" in fake_redis.hashes
    assert fake_redis.hashes[f"hitl:pending:{hitl_id}"]["signal_state"] == "waiting"


@pytest.mark.asyncio
async def test_refresh_pending_ttl_does_not_resurrect_deleted_pending(registry, fake_redis):
    """pending 被清理后刷新返回 False，且不会创建空 hash（write-after-delete 防护）。

    修复缺陷：owner 在轮询判定后、心跳写入前的窗口内 pending 被 acancel_run /
    reaper / TTL 清理时，旧实现用无条件 ``HSET`` 会把已删除的 key 复活成只含
    ``last_heartbeat_at``、无 ``signal_state`` 的 hash——复活 key 让轮询永远读不到
    状态，owner 无限卡死（run events 无法落库）。现在只发 ``EXPIRE``：key 不存在
    返回 False 且不创建 key。
    """
    hitl_id = "hitl_hb_gone"
    await registry.persist_pending(hitl_id, _build_snapshot(hitl_id=hitl_id))
    assert f"hitl:pending:{hitl_id}" in fake_redis.hashes
    await registry.cleanup_hitl(hitl_id)
    assert f"hitl:pending:{hitl_id}" not in fake_redis.hashes

    result = await registry.refresh_pending_ttl(hitl_id)
    assert result is False
    # 关键：pending 没有被复活
    assert f"hitl:pending:{hitl_id}" not in fake_redis.hashes

