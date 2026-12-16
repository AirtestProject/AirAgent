# coding=utf-8
"""HITL signal 测试的进程内 Redis 替身，不模拟真实 TTL 或 Lua 原子性。"""

import asyncio


def evaluate_claim_settlement(hashes, strings, args):
    """按生产结算协议更新测试存储，供不同 Redis 替身共用。"""
    pending_key, cancelled_key, signal_id, workflow, expected_state = args
    if cancelled_key in strings:
        return "cancelled"
    pending = hashes.get(pending_key)
    if pending is None:
        return "missing"
    if pending.get("workflow_run_id") != workflow:
        return "invalid"
    state = pending.get("signal_state")
    if expected_state == "waiting":
        if state == "consumed" and pending.get("claim_settled") == "1":
            return "ok"
        if state != "waiting" or pending.get("signal_id"):
            return "stale"
        pending.update(
            signal_state="consumed", claim_settled="1", claim_lease_until="0",
        )
        return "ok"
    if not signal_id or pending.get("signal_id") != signal_id:
        return "stale"
    if state == "owner_lost":
        return "owner_lost"
    if state != "consumed":
        return "stale"
    pending.update(claim_settled="1", claim_lease_until="0")
    return "ok"


class FakeRedis:
    """模拟现有 signal 用例；严格模式拒绝未支持的脚本。"""

    def __init__(self, *, strict: bool = False) -> None:
        self.strict = strict
        self.hashes: dict[str, dict[str, str]] = {}
        self.sets: dict[str, set[str]] = {}
        self.strings: dict[str, str] = {}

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
        from digital_worker.hitl import signal_protocol as protocol

        if script == protocol.SETTLE_CLAIM_LUA:
            return evaluate_claim_settlement(self.hashes, self.strings, args)
        if self.strict:
            supported = {
                protocol.ENQUEUE_SIGNAL_LUA, protocol.CLAIM_SIGNAL_LUA,
                protocol.HANDOFF_CLAIM_LUA, protocol.RENEW_CLAIM_LUA,
            }
            assert script in supported, "未支持的 HITL 脚本，不允许静默成功"
            if script == protocol.RENEW_CLAIM_LUA:
                pending = self.hashes.get(args[0], {})
                if (pending.get("signal_state") != "consumed"
                        or pending.get("signal_id") != args[2]
                        or pending.get("claim_settled") == "1"):
                    return 0
                pending["claim_lease_until"] = str(
                    float(args[3]) + protocol.CLAIM_LEASE_SECONDS,
                )
                return 1
        if "KEYS[1] == KEYS[2]" in script:
            previous, current, workflow, mailbox, cancelled = args[:5]
            previous_id, workflow_id = args[5:]
            if current not in self.hashes:
                return "pending_missing"
            if self.hashes[current]["workflow_run_id"] != workflow_id:
                return "invalid"
            if cancelled in self.strings:
                return "workflow_cancelled"
            for key in (previous, mailbox):
                await self.delete(key)
            await self.srem(workflow, previous_id)
            return "ok"
        if "new_state" in script:
            return self._eval_enqueue(script, num_keys, args)
        if "cur_state == ARGV[1]" in script and "consumed" in script:
            return self._eval_claim(script, num_keys, args)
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
            reason,
        ) = args[2:11]
        if pending not in self.hashes:
            return "missing"
        cur_state = self.hashes[pending].get("signal_state", "waiting")

        def _do_enqueue():
            self.hashes[pending]["signal_state"] = new_state
            self.hashes[pending]["signal_id"] = signal_id
            self.hashes[pending]["signal_reason"] = reason if stype != "resume" else ""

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
            if cur_state not in ("waiting", "resume_queued", "timeout_queued"):
                return "noop_timeout"
            dl = float(deadline_at) if deadline_at else 0.0
            dl = max(dl, float(self.hashes[pending].get("deadline_at") or 0))
            now = float(now_ts) if now_ts else 0.0
            # 与真实 Lua 一致：resume_queued 需额外 claim 宽限期 30s
            if cur_state == "resume_queued":
                dl = dl + 30.0
            if dl > 0 and now < dl:
                return "noop_timeout"
            if cur_state == "timeout_queued":
                return "ok"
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
            if self.strict and expected_state == "resume_queued":
                from digital_worker.hitl.signal_protocol import CLAIM_LEASE_SECONDS

                self.hashes[pending]["claim_lease_until"] = str(
                    float(args[3]) + CLAIM_LEASE_SECONDS,
                )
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

            def exists(self, key):
                self.cmds.append(("exists", key))
                return self

            def set(self, key, value, **kwargs):
                self.cmds.append(("set", key, value))
                return self

            def smembers(self, key):
                self.cmds.append(("smembers", key))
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

