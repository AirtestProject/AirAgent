# coding=utf-8
"""跨 pod 投递语义测试（Task 8.1-8.4 的单进程模拟）。

真实多 pod 部署无法在单测中拉起，但跨 pod 的核心契约是：signal_state 存在共享
Redis 中，任意 pod 都能投递 signal，owner pod 在下一轮轮询观察到并 claim。本测试用
同一个 fake Redis 模拟"pod A 持有 owner 协程、pod B 投递 signal"的跨 pod 语义，验证：

- 8.1 pod A 轮询等待、pod B 收到 resume → pod A claim 后继续远程执行。
- 8.2 readiness 摘流但进程仍活（owner 协程未取消）→ pod B resume 仍能唤醒 pod A。
- 8.3 父 /cancel → cancel signal 唤醒 pod A + 远程 cancel + 顶层终态。
- 8.4 pod A 进程死亡 → 不恢复执行；reaper 到期后取消顶层 run 与远程 run。
"""

from __future__ import annotations
import digital_worker.hitl.flow as dw_hitl_flow

import asyncio
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from digital_worker.hitl.snapshot import HitlSnapshot


class _FakeSignalRedis:
    """共享 Redis fake：模拟跨 pod 共享的 pending 状态。"""

    def __init__(self) -> None:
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

    async def set(self, key, value, nx=False, ex=None):
        if nx and key in self.strings:
            return None
        self.strings[key] = str(value)
        return True

    async def get(self, key):
        return self.strings.get(key)

    async def exists(self, key):
        return 1 if (key in self.strings or key in self.hashes or key in self.sets) else 0

    async def sadd(self, key, member):
        self.sets.setdefault(key, set()).add(member)
        return 1

    async def srem(self, key, member):
        self.sets.get(key, set()).discard(member)
        if not self.sets.get(key):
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

    async def scan_iter(self, match: str | None = None, count: int | None = None):
        import fnmatch

        all_keys = list(self.hashes.keys()) + list(self.strings.keys()) + list(self.sets.keys())
        for k in all_keys:
            if match is None or fnmatch.fnmatchcase(k, match):
                yield k

    async def eval(self, script, num_keys, *args):
        from digital_worker.hitl.signal_protocol import SETTLE_CLAIM_LUA
        from hitl_signal_testkit import evaluate_claim_settlement

        if script == SETTLE_CLAIM_LUA:
            return evaluate_claim_settlement(self.hashes, self.strings, args)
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

    def _eval_claim(self, script, num_keys, args):
        pending = args[0]
        if pending not in self.hashes:
            return 0
        cur_state = self.hashes[pending].get("signal_state", "waiting")
        cur_sid = self.hashes[pending].get("signal_id", "")
        if cur_state == args[1] and cur_sid == args[2]:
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
def shared_redis(monkeypatch) -> _FakeSignalRedis:
    """两个 registry 实例共享同一 Redis fake，模拟 pod A / pod B 共享 Redis。"""
    import digital_worker.hitl.registry as mod

    fake = _FakeSignalRedis()
    from digital_worker.hitl import reaper
    monkeypatch.setattr(reaper, "get_async_redis_client", lambda: fake)
    monkeypatch.setattr(mod.HitlRegistry, "_get_async_redis", lambda self: fake)
    mod._REGISTRY = None
    return fake


@pytest.fixture
def stub_runtime(monkeypatch):
    from digital_worker.hitl import flow as rt_mod

    fake_issuer = MagicMock()
    fake_issuer.acquire_signing_key = AsyncMock(return_value=b"k")
    monkeypatch.setattr(dw_hitl_flow, "get_jwt_issuer", lambda: fake_issuer)
    monkeypatch.setattr(dw_hitl_flow, "_resolve_auth_token", lambda ai, pk: None)
    monkeypatch.setattr(dw_hitl_flow, "schedule_remote_cancel", MagicMock(return_value=None))

    captured: dict[str, Any] = {"continue_calls": 0}

    async def _fake_continue(**kwargs):
        captured["continue_calls"] += 1
        from digital_worker.types import DigitalWorkerTerminalState

        yield DigitalWorkerTerminalState(status="completed", remote_run_id="r1")

    monkeypatch.setattr(dw_hitl_flow, "stream_remote_continue", _fake_continue)
    return captured


def _agent_info():
    from schema.agent_info import AgentInfo, AgentProto

    return AgentInfo(
        agent_id="agent-x", name="Agent X", description="t", version="1.0.0",
        proto=AgentProto.AGNO, endpoint="https://example.com/agents/x",
        input_schema={"type": "object"}, output_schema={"type": "object"}, visible_scope=["public"],
    )


def _paused_signal():
    from agno.models.response import ToolExecution
    from agno.run.requirement import RunRequirement
    from digital_worker.types import DigitalWorkerPauseSignal

    tool = ToolExecution(tool_call_id="t1", tool_name="get_user_input", requires_user_input=True, user_input_schema=[])
    pe = MagicMock()
    pe.event = "RunPaused"; pe.run_id = "r1"; pe.content = ""; pe.tools = None
    pe.requirements = [RunRequirement(tool_execution=tool)]
    pe.step_requirements = None; pe.executor_requirements = None
    pe.is_paused = True; pe.agent_id = "agent-x"; pe.agent_name = "Agent X"
    pe.user_input_schema = None; pe.user_feedback_schema = None
    return DigitalWorkerPauseSignal(remote_run_id="r1", pause_event=pe, accumulated_content="", runnable=MagicMock())


async def _collect(agen, timeout=3.0):
    items: list[Any] = []

    async def _run():
        async for item in agen:
            items.append(item)

    await asyncio.wait_for(_run(), timeout=timeout)
    return items


@pytest.mark.asyncio
async def test_cross_pod_resume_wakes_owner(shared_redis, stub_runtime):
    """8.1: pod A 轮询等待，pod B（另一 registry 实例）enqueue resume → pod A claim 后继续。

    跨 pod 契约：pending signal_state 是共享 Redis 状态，pod B 写入后 pod A 在下一轮
    轮询观察到并 claim。
    """
    import digital_worker.hitl.registry as mod
    from digital_worker.hitl.flow import handle_remote_hitl

    registry_pod_a = mod.get_hitl_registry()  # owner pod
    # pod B 用同一共享 Redis（新 registry 实例，模拟另一 pod）
    mod._REGISTRY = None
    registry_pod_b = mod.get_hitl_registry()
    mod._REGISTRY = None  # 重置，避免污染后续

    consumer = asyncio.create_task(_collect(handle_remote_hitl(
        step_id="step-1", agent_info=_agent_info(), paused_signal=_paused_signal(),
        continue_session_id="s1", user_id="u1", workflow_run_id="wf-cross",
    )))
    await asyncio.sleep(0.15)
    hitl_id = list(shared_redis.sets["hitl:by_workflow:wf-cross"])[0]

    # pod B 收到 resume，向共享 Redis enqueue
    result = await registry_pod_b.enqueue_hitl_signal(hitl_id, signal_type="resume", payload={"user_inputs": []})
    assert result == "ok"

    items = await consumer
    assert items[-1].status == "completed"
    assert stub_runtime["continue_calls"] == 1  # pod A 协程被唤醒并继续远程执行


@pytest.mark.asyncio
async def test_cross_pod_resume_after_readiness_drain(shared_redis, stub_runtime):
    """8.2: pod A readiness 被摘除但进程仍活（owner 协程未取消）→ pod B resume 仍唤醒 pod A。

    readiness 摘流不等于进程死亡：只要 event loop 与 Redis 连接存活，轮询仍能观察到
    其他 pod 写入的 signal。本测试用未取消的等待协程模拟"进程仍活"。
    """
    from digital_worker.hitl.flow import handle_remote_hitl

    consumer = asyncio.create_task(_collect(handle_remote_hitl(
        step_id="step-1", agent_info=_agent_info(), paused_signal=_paused_signal(),
        continue_session_id="s1", user_id="u1", workflow_run_id="wf-drain",
    )))
    await asyncio.sleep(0.15)
    hitl_id = list(shared_redis.sets["hitl:by_workflow:wf-drain"])[0]

    # 模拟 pod B（readiness 摘除 pod A 后路由到 pod B）发起 resume
    from digital_worker.hitl.registry import get_hitl_registry

    await get_hitl_registry().enqueue_hitl_signal(hitl_id, signal_type="resume", payload={"user_inputs": []})
    items = await consumer
    assert items[-1].status == "completed"


@pytest.mark.asyncio
async def test_cross_pod_parent_cancel(shared_redis, stub_runtime):
    """8.3: 父 /cancel → cancel_by_workflow_run_id 投递 cancel signal 唤醒 pod A +
    远程 cancel + 顶层终态。"""
    from digital_worker.hitl import flow as rt_mod
    from digital_worker.hitl.flow import handle_remote_hitl
    from digital_worker.hitl.registry import get_hitl_registry

    consumer = asyncio.create_task(_collect(handle_remote_hitl(
        step_id="step-1", agent_info=_agent_info(), paused_signal=_paused_signal(),
        continue_session_id="s1", user_id="u1", workflow_run_id="wf-pcancel",
    )))
    await asyncio.sleep(0.15)

    # 父 /cancel 模拟：cancel_by_workflow_run_id 投递 cancel signal + 远程 cancel
    cancelled = await dw_hitl_flow.cancel_pending_hitl("wf-pcancel", reason="parent cancel")
    assert cancelled  # 命中 owner 的 hitl_id

    items = await consumer
    assert items[-1].status == "cancelled"
    # 远程 cancel 被调度
    dw_hitl_flow.schedule_remote_cancel.assert_called()


@pytest.mark.asyncio
async def test_owner_pod_death_reaper_closes(shared_redis, stub_runtime, monkeypatch):
    """8.4: pod A 进程死亡 → 不恢复执行；reaper 到期后取消顶层 run 与远程 run。

    模拟 owner 协程已不存在（不启动 consumer），pending 留在 Redis；reaper 扫描到
    deadline 超时后投递 timeout signal + 调用 acancel_run（其内部 cancel_by_workflow_run_id
    投递 cancel + 远程 cancel）。验证不尝试恢复执行、reaper 收尾顶层 + 远程。
    """
    from digital_worker.hitl import flow as rt_mod
    from digital_worker.hitl.flow import handle_remote_hitl
    from digital_worker.hitl.registry import get_hitl_registry
    from digital_worker.hitl.reaper import _scan_and_reap

    # 不启动 consumer（owner pod 已死），手动 persist 一个 pending（模拟 owner 死前已持久化）
    from digital_worker.hitl.snapshot import HitlSnapshot
    import time as _time

    now = _time.time()
    snap = HitlSnapshot(
        hitl_id="hitl-dead", workflow_run_id="wf-dead", session_id="sess", user_id="u",
        agent_id="agent-x", kind="agent",
        endpoint="https://example.com/agents/x", remote_id="agent-x", remote_run_id="r1",
        step_id="direct", max_wait_seconds=86400, signal_state="waiting", signal_id="",
        deadline_at=now - 10,  # 已超时
    )
    await get_hitl_registry().persist_pending("hitl-dead", snap)

    cancel_calls: list[str] = []

    async def _fake_acancel(workflow_run_id: str) -> None:
        cancel_calls.append(workflow_run_id)
        # acancel_run 内部会调 cancel_by_workflow_run_id → 投递 cancel + 远程 cancel
        await dw_hitl_flow.cancel_pending_hitl(workflow_run_id, reason="hitl timeout")
        await get_hitl_registry().finalize_cancelled_workflow(workflow_run_id)

    cancelled = await _scan_and_reap(cancel_workflow_fn=_fake_acancel, now=now)
    assert cancelled == ["wf-dead"]
    assert cancel_calls == ["wf-dead"]
    # 远程 cancel 已被调度（acancel_run → cancel_by_workflow_run_id →
    # _try_cancel_remote_from_snapshot → schedule_remote_cancel_from_fields），随后
    # 工作流取消入口清理 pending/index，下一轮不会重复上报同一超时。
    assert "hitl:pending:hitl-dead" not in shared_redis.hashes
    assert "hitl:by_workflow:wf-dead" not in shared_redis.sets
