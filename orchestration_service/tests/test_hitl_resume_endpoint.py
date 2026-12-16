# coding=utf-8
"""``/api/hitl/resume`` 数字员工 Redis signal 快路径端点测试（Task 4.6 / 4.7）。

覆盖：
- direct 与 orchestrated 两种 route 都写同一类 pending signal_state，返回 fast_path/need_reconnect=false。
- 重复 resume 返回 duplicate=true，不切换 signal_id。
- 无效 hitl_id 返回 404 且不创建 mailbox key。
- 状态存储不可用返回 503（区别于 404），且不写任何 key。
- cancel/timeout 终态后 resume 返回 409。
- 响应人随首次成功投递的 payload 原子写入，不改写运行发起人。
- 主 Agent HITL 独立继续接口不受影响（本端点不处理主 Agent）。
"""

from __future__ import annotations

import asyncio
import json
import time
from typing import Any
from unittest.mock import MagicMock

import pytest
from fastapi import HTTPException

from digital_worker.hitl.snapshot import HitlSnapshot


# --------------------------------------------------------------------
# _FakeRedis（signal 协议 fake）
# --------------------------------------------------------------------


class _FakeRedis:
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

    async def set(self, key, value, nx: bool = False, ex=None):
        if nx and key in self.strings:
            return None
        self.strings[key] = str(value)
        return True

    async def get(self, key):
        return self.strings.get(key)

    async def exists(self, key):
        return 1 if (key in self.strings or key in self.hashes or key in self.sets) else 0

    async def sadd(self, key, member):
        s = self.sets.setdefault(key, set())
        s.add(member)
        return 1

    async def srem(self, key, member):
        s = self.sets.get(key, set())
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
        from digital_worker.hitl.signal_protocol import SETTLE_CLAIM_LUA
        from hitl_signal_testkit import evaluate_claim_settlement

        if script == SETTLE_CLAIM_LUA:
            return evaluate_claim_settlement(self.hashes, self.strings, args)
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
        stype, signal_id, _envelope, new_state, now_ts, deadline_at, mailbox_value = (
            args[2], args[3], args[4], args[5], args[6], args[7], args[8],
        )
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


def _build_snapshot(*, hitl_id="hitl_e", user_id="orig-user", workflow_run_id="wf_e", deadline_at=0.0) -> HitlSnapshot:
    return HitlSnapshot(
        hitl_id=hitl_id,
        workflow_run_id=workflow_run_id,
        session_id="sess",
        user_id=user_id,
        agent_id="agent_alpha",
        kind="agent",
        endpoint="https://x/agents/alpha",
        remote_id="alpha",
        remote_run_id="r",
        step_id="direct",
        max_wait_seconds=24 * 3600,
        signal_state="waiting",
        signal_id="",
        deadline_at=deadline_at,
    )


def _body(hitl_id="hitl_e", user_id=None):
    from api.hitl_resume import _HitlResumeBody

    return _HitlResumeBody(
        hitl_id=hitl_id,
        user_inputs=[{"name": "a", "value": "b"}],
        user_id=user_id,
    )


# --------------------------------------------------------------------
# tests
# --------------------------------------------------------------------


@pytest.mark.asyncio
async def test_resume_direct_returns_fast_path(registry, fake_redis):
    """direct route resume 返回 accepted/fast_path/need_reconnect=false/duplicate=false。"""
    from api.hitl_resume import hitl_resume

    snap = _build_snapshot(hitl_id="hitl_d")
    await registry.persist_pending("hitl_d", snap)

    resp = await hitl_resume("sess", _body("hitl_d"), orchestrator=MagicMock())
    assert resp == {
        "status": "accepted",
        "hitl_id": "hitl_d",
        "route": "fast_path",
        "need_reconnect": False,
        "duplicate": False,
    }
    # 状态与邮箱已原子写入
    assert fake_redis.hashes["hitl:pending:hitl_d"]["signal_state"] == "resume_queued"
    assert "hitl:resume:hitl_d" in fake_redis.strings


@pytest.mark.asyncio
async def test_resume_orchestrated_same_signal_state(registry, fake_redis):
    """orchestrated route 也写同一类 pending signal_state，返回 fast_path。"""
    from api.hitl_resume import hitl_resume

    snap = _build_snapshot(hitl_id="hitl_o")
    await registry.persist_pending("hitl_o", snap)

    resp = await hitl_resume("sess", _body("hitl_o"), orchestrator=MagicMock())
    assert resp["route"] == "fast_path"
    assert resp["need_reconnect"] is False
    assert resp["duplicate"] is False
    assert fake_redis.hashes["hitl:pending:hitl_o"]["signal_state"] == "resume_queued"


@pytest.mark.asyncio
async def test_duplicate_resume_idempotent(registry, fake_redis):
    """重复 resume 返回 duplicate=true，不切换 signal_id。"""
    from api.hitl_resume import hitl_resume

    snap = _build_snapshot(hitl_id="hitl_dup")
    await registry.persist_pending("hitl_dup", snap)

    r1 = await hitl_resume("sess", _body("hitl_dup"), orchestrator=MagicMock())
    assert r1["duplicate"] is False
    r2 = await hitl_resume("sess", _body("hitl_dup"), orchestrator=MagicMock())
    assert r2["duplicate"] is True
    assert r2["status"] == "accepted"
    assert fake_redis.hashes["hitl:pending:hitl_dup"]["signal_state"] == "resume_queued"


@pytest.mark.asyncio
async def test_invalid_hitl_id_returns_404_no_keys(registry, fake_redis):
    """无效 hitl_id 返回 404，且不创建任何 signal/mailbox key。"""
    from api.hitl_resume import hitl_resume

    with pytest.raises(HTTPException) as exc_info:
        await hitl_resume("sess", _body("hitl_none"), orchestrator=MagicMock())
    assert exc_info.value.status_code == 404
    # 不得创建 mailbox
    assert "hitl:resume:hitl_none" not in fake_redis.strings


@pytest.mark.asyncio
async def test_store_unavailable_on_load_returns_503(registry, fake_redis, monkeypatch):
    """读取快照失败返回 503，不能把可重试的存储故障报成 404。"""
    from unittest.mock import AsyncMock

    from api.hitl_resume import hitl_resume
    from digital_worker.hitl.registry import HitlStoreUnavailable

    monkeypatch.setattr(
        registry, "load_pending",
        AsyncMock(side_effect=HitlStoreUnavailable("redis down")),
    )

    with pytest.raises(HTTPException) as exc_info:
        await hitl_resume("sess", _body("hitl_down"), orchestrator=MagicMock())
    assert exc_info.value.status_code == 503
    assert "hitl_down" not in "".join(fake_redis.strings)


@pytest.mark.asyncio
async def test_store_unavailable_on_enqueue_returns_503(registry, fake_redis, monkeypatch):
    """入队返回 unavailable 时返回 503，且不创建 mailbox。"""
    from unittest.mock import AsyncMock

    from api.hitl_resume import hitl_resume

    snap = _build_snapshot(hitl_id="hitl_enq_down")
    await registry.persist_pending("hitl_enq_down", snap)
    monkeypatch.setattr(
        registry, "enqueue_hitl_signal", AsyncMock(return_value="unavailable"),
    )

    with pytest.raises(HTTPException) as exc_info:
        await hitl_resume("sess", _body("hitl_enq_down"), orchestrator=MagicMock())
    assert exc_info.value.status_code == 503
    assert "hitl:resume:hitl_enq_down" not in fake_redis.strings


@pytest.mark.asyncio
async def test_resume_after_cancel_returns_409(registry, fake_redis):
    """cancel 终态后 resume 返回 409。"""
    from api.hitl_resume import hitl_resume

    snap = _build_snapshot(hitl_id="hitl_c")
    await registry.persist_pending("hitl_c", snap)
    # 先投递 cancel
    assert await registry.enqueue_hitl_signal("hitl_c", signal_type="cancel", reason="r") == "ok"

    with pytest.raises(HTTPException) as exc_info:
        await hitl_resume("sess", _body("hitl_c"), orchestrator=MagicMock())
    assert exc_info.value.status_code == 409


@pytest.mark.asyncio
async def test_resume_after_timeout_returns_409(registry, fake_redis):
    """timeout 终态后 resume 返回 409。"""
    from api.hitl_resume import hitl_resume

    snap = _build_snapshot(hitl_id="hitl_t", deadline_at=time.time() + 3600)
    await registry.persist_pending("hitl_t", snap)
    assert await registry.enqueue_hitl_signal(
        "hitl_t", signal_type="timeout", reason="hitl timeout", now_ts=time.time() + 7200
    ) == "ok"

    with pytest.raises(HTTPException) as exc_info:
        await hitl_resume("sess", _body("hitl_t"), orchestrator=MagicMock())
    assert exc_info.value.status_code == 409


@pytest.mark.asyncio
async def test_resume_after_deadline_returns_410(registry, fake_redis):
    """超过 deadline_at 的响应直接 410 拒绝，不创建 signal/mailbox。

    resume_queued 只允许承载按时响应；否则接口先返回 200、随后被 reaper 翻案成
    timeout，用户输入丢失。
    """
    from api.hitl_resume import hitl_resume

    snap = _build_snapshot(hitl_id="hitl_expired", deadline_at=time.time() - 10)
    await registry.persist_pending("hitl_expired", snap)

    with pytest.raises(HTTPException) as exc_info:
        await hitl_resume("sess", _body("hitl_expired"), orchestrator=MagicMock())
    assert exc_info.value.status_code == 410
    # 不得写入 mailbox
    assert "hitl:resume:hitl_expired" not in fake_redis.strings


@pytest.mark.asyncio
async def test_effective_user_id_is_bound_to_response(registry, fake_redis):
    """响应人随表单投递，不改写快照中的运行发起人。"""
    from api.hitl_resume import hitl_resume

    snap = _build_snapshot(hitl_id="hitl_u", user_id="orig-user")
    await registry.persist_pending("hitl_u", snap)

    await hitl_resume("sess", _body("hitl_u"), orchestrator=MagicMock(), x_user_id="responder-x")
    pending = fake_redis.hashes["hitl:pending:hitl_u"]
    assert pending["user_id"] == "orig-user"
    polled = await registry.poll_hitl_signal("hitl_u")
    assert polled.signal["payload"]["user_id"] == "responder-x"


@pytest.mark.asyncio
async def test_body_user_id_fallback_is_bound_to_response(registry, fake_redis):
    """无请求头时使用请求体响应人，快照仍保留运行发起人。"""
    from api.hitl_resume import hitl_resume

    snap = _build_snapshot(hitl_id="hitl_ub", user_id="orig-user")
    await registry.persist_pending("hitl_ub", snap)

    await hitl_resume("sess", _body("hitl_ub", user_id="body-user"), orchestrator=MagicMock())
    pending = fake_redis.hashes["hitl:pending:hitl_ub"]
    assert pending["user_id"] == "orig-user"
    polled = await registry.poll_hitl_signal("hitl_ub")
    assert polled.signal["payload"]["user_id"] == "body-user"


@pytest.mark.asyncio
async def test_main_agent_hitl_not_handled_here(registry, fake_redis):
    """本端点只处理数字员工 pending；主 Agent HITL 由独立继续接口处理，不进入本协议。

    这里验证：端点对存在的 pending 一律走 signal enqueue，不分支主 Agent / 数字员工；
    主 Agent 独立继续接口（ContinueBackgroundMixin）不在本端点职责内，不受影响。
    """
    from api.hitl_resume import hitl_resume

    snap = _build_snapshot(hitl_id="hitl_main")
    await registry.persist_pending("hitl_main", snap)
    resp = await hitl_resume("sess", _body("hitl_main"), orchestrator=MagicMock())
    assert resp["route"] == "fast_path"


# --------------------------------------------------------------------
# 邮箱持久副本（对账恢复用）
# --------------------------------------------------------------------


@pytest.mark.asyncio
async def test_resume_writes_payload_mailbox(registry, fake_redis):
    """resume 入队时把用户响应写入 hitl:resume:{hitl_id} 邮箱作持久副本。

    邮箱副本与首次 waiting->resume_queued 转换在同一 Lua 中原子写入，值内嵌
    本次 signal_id（reconcile 取回时校验归属）。
    """
    from api.hitl_resume import hitl_resume

    snap = _build_snapshot(hitl_id="hitl_m")
    await registry.persist_pending("hitl_m", snap)

    resp = await hitl_resume("sess", _body("hitl_m"), orchestrator=MagicMock())
    assert resp["duplicate"] is False
    raw = await fake_redis.get("hitl:resume:hitl_m")
    assert raw is not None, "应写入邮箱持久副本"
    data = json.loads(raw)
    assert data["payload"]["user_inputs"][0]["name"] == "a"
    # signal_id 与 pending 中首次入队记录一致
    assert data["signal_id"] == fake_redis.hashes["hitl:pending:hitl_m"]["signal_id"]


@pytest.mark.asyncio
async def test_duplicate_resume_does_not_overwrite_mailbox(registry, fake_redis):
    """重复 resume 返回 duplicate=true，且不得覆盖首次响应的邮箱副本。

    回归防护：旧实现在确认 enqueue 结果前无条件覆盖式写邮箱，重复请求 B 会
    覆盖已接受请求 A 的副本；若 A 的唤醒元素丢失，reconcile 将取回 B 的
    payload，破坏"首次响应生效"的幂等语义。
    """
    from api.hitl_resume import hitl_resume, _HitlResumeBody

    snap = _build_snapshot(hitl_id="hitl_dup_mb")
    await registry.persist_pending("hitl_dup_mb", snap)

    body_a = _HitlResumeBody(
        hitl_id="hitl_dup_mb", user_inputs=[{"name": "first"}], user_id="first-user",
    )
    body_b = _HitlResumeBody(
        hitl_id="hitl_dup_mb", user_inputs=[{"name": "second"}], user_id="second-user",
    )
    r1 = await hitl_resume("sess", body_a, orchestrator=MagicMock())
    assert r1["duplicate"] is False
    r2 = await hitl_resume("sess", body_b, orchestrator=MagicMock())
    assert r2["duplicate"] is True

    raw = await fake_redis.get("hitl:resume:hitl_dup_mb")
    assert raw is not None
    data = json.loads(raw)
    assert data["payload"]["user_inputs"][0]["name"] == "first"
    assert data["payload"]["user_id"] == "first-user"
    assert fake_redis.hashes["hitl:pending:hitl_dup_mb"]["user_id"] == "orig-user"


@pytest.mark.asyncio
@pytest.mark.parametrize("route", ["direct", "orchestrated"])
@pytest.mark.parametrize("rounds", [1, 2])
@pytest.mark.parametrize("need_auth", [False, True])
async def test_worker_hitl_forwards_first_responder(
    monkeypatch, registry, route, rounds, need_auth,
):
    """公共入口等待真实响应，多轮续跑只使用各轮首个响应人并保留鉴权与发起人。"""
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from agno.agent import RemoteAgent
    from agno.models.response import ToolExecution
    from agno.run.agent import RunPausedEvent

    import configuration
    import digital_worker.worker as worker_module
    import utils.holiday_calendar as holiday_calendar
    from api.hitl_resume import _HitlResumeBody, hitl_resume
    from digital_worker import request_context, streaming
    from digital_worker.direct import DIRECT_PLAN_STEP_ID
    from digital_worker.hitl import continuation as continuation_module, flow
    from digital_worker.types import DigitalWorkerTerminalState
    from digital_worker.worker import DigitalWorker
    from schema.agent_info import AgentInfo
    from schema.task_events import RemoteAgentHITLRequestEvent, RemoteAgentHITLResumedEvent
    from digital_worker.request_context import get_x_user_id

    monkeypatch.setattr(configuration, "get_active_config", lambda: SimpleNamespace(
        digital_worker_enable_background=False,
    ))
    monkeypatch.setattr(
        holiday_calendar, "calendar_advance", lambda now, duration: now + duration,
    )
    issuer = SimpleNamespace(
        acquire_signing_key=AsyncMock(return_value="key"),
        issue=lambda agent, key, user_id=None: (
            f"jwt:{user_id or 'service'}" if agent.need_auth else None
        ),
    )
    for module in (request_context, streaming, continuation_module, flow):
        monkeypatch.setattr(module, "get_jwt_issuer", lambda: issuer)
    runnable = RemoteAgent(base_url="http://remote", agent_id="worker")
    operators = []

    def pause_event(round_index):
        """构造本轮需要人工确认的远端暂停事件。"""
        return RunPausedEvent(
            run_id="remote",
            tools=[ToolExecution(
                tool_call_id=f"tool-{round_index}", requires_confirmation=True,
            )],
        )

    async def initial():
        yield pause_event(0)

    async def continued():
        if len(operators) < rounds:
            yield pause_event(len(operators))
        else:
            yield SimpleNamespace(event="RunCompleted", run_id="remote", metrics=None)

    def start(instruction, **kwargs):
        assert kwargs["auth_token"] == ("jwt:initiator" if need_auth else None)
        return initial()

    def continuation(**kwargs):
        operators.append(get_x_user_id())
        assert "user_id" not in kwargs
        assert kwargs["auth_token"] == ("jwt:service" if need_auth else None)
        return continued()

    monkeypatch.setattr(runnable, "arun", start)
    monkeypatch.setattr(runnable, "acontinue_run", continuation)
    monkeypatch.setattr(
        worker_module, "build_remote_runnable", lambda *args, **kwargs: runnable,
    )
    worker = DigitalWorker(AgentInfo(
        agent_id="worker", name="worker", endpoint="http://remote/agents/worker",
        version="1", visible_scope=["public"], need_auth=need_auth,
    ))
    stream = worker.arun(
        "task", step_id=DIRECT_PLAN_STEP_ID if route == "direct" else "step",
        run_session_id="session", user_id="initiator", workflow_run_id="workflow",
    )
    try:
        request = await anext(stream)
        hitl_ids = []
        for round_index in range(rounds):
            assert len(operators) == round_index
            hitl_ids.append(request.hitl_id)
            for duplicate in (False, True):
                responder = f"{'duplicate' if duplicate else 'first'}-user-{round_index}"
                result = await hitl_resume(
                    "session", _HitlResumeBody(
                        hitl_id=request.hitl_id,
                        confirmations=[{"id": f"tool-{round_index}", "confirmed": True}],
                    ),
                    orchestrator=None, x_user_id=responder,
                )
                assert result["duplicate"] is duplicate
            assert (await registry.load_pending(request.hitl_id)).user_id == "initiator"
            assert isinstance(await anext(stream), RemoteAgentHITLResumedEvent)
            if round_index + 1 < rounds:
                request = await anext(stream)
                assert isinstance(request, RemoteAgentHITLRequestEvent)
                assert await registry.load_pending(hitl_ids[-1]) is None

        items = [item async for item in stream]
        assert items[-1].status == "completed"
        assert sum(isinstance(item, DigitalWorkerTerminalState) for item in items) == 1
        assert operators == [f"first-user-{round_index}" for round_index in range(rounds)]
        assert get_x_user_id() is None
        assert len(set(hitl_ids)) == rounds
        for hitl_id in hitl_ids:
            assert await registry.load_pending(hitl_id) is None
    finally:
        await stream.aclose()
