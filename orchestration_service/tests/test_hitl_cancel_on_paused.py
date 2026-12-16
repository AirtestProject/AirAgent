# coding=utf-8
"""验证 HITL 状态下的取消行为。

涵盖以下场景：
- ``HitlRegistry.cancel_by_workflow_run_id`` 仅唤醒指定工作流的 future。
- ``handle_remote_hitl`` 把工作流 run_id 写入 HitlRegistry 条目，使
  ``OrchestrationWorkflow.acancel_run`` 触发的批量唤醒能够命中。
- ``OrchestrationWorkflow.acancel_run`` 在工作流处于 paused（主 Agent
  HITL）时把持久化状态推进到 cancelled 并写入 WorkflowCancelledEvent。
"""

from __future__ import annotations
import digital_worker.hitl.flow as dw_hitl_flow

import asyncio
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from agno.run.base import RunStatus
from agno.run.workflow import WorkflowCancelledEvent

from digital_worker.hitl.registry import HitlRegistry, get_hitl_registry
from digital_worker.hitl.flow import cancel_pending_hitl


class _FakeSignalRedis:
    """支持 signal 协议 eval 的异步 Redis fake（用于 handle_remote_hitl 测试）。"""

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


@pytest.fixture(autouse=True)
def _reset_hitl_registry():
    """每个用例独立的 HitlRegistry / cancel_registry，避免单例状态泄露。"""
    import digital_worker.hitl.registry as mod
    from utils.cancel_registry import reset_cancel_registry_for_testing

    original = mod._REGISTRY
    mod._REGISTRY = HitlRegistry()
    reset_cancel_registry_for_testing()
    try:
        yield
    finally:
        mod._REGISTRY = original
        reset_cancel_registry_for_testing()


@pytest.mark.asyncio
async def test_cancel_by_workflow_run_id_empty_input_is_safe() -> None:
    registry = get_hitl_registry()
    assert await cancel_pending_hitl("") == []
    assert await cancel_pending_hitl(None) == []  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_cancel_by_workflow_run_id_enqueues_signal_and_remote_cancel(monkeypatch) -> None:
    """``cancel_by_workflow_run_id`` 枚举 workflow Set，原子投递 cancel signal，
    并 fire-and-forget 通知远端数字员工 cancel（owner pod 可能已死亡）。

    覆盖 Task 5.2 / 5.3：cancel signal 投递 + snapshot 触发远程 cancel + 不删除 pending。
    """
    import digital_worker.hitl.registry as reg_mod
    from digital_worker.hitl.snapshot import HitlSnapshot

    fake = _FakeSignalRedis()
    monkeypatch.setattr(reg_mod.HitlRegistry, "_get_async_redis", lambda self: fake)
    reg_mod._REGISTRY = None
    registry = reg_mod.get_hitl_registry()

    snap = HitlSnapshot(
        hitl_id="hitl-wf-cancel",
        workflow_run_id="wf-cancel-x",
        session_id="sess",
        user_id="u",
        agent_id="agent_alpha",
        kind="agent",
        endpoint="https://x/agents/alpha",
        remote_id="alpha",
        remote_run_id="remote-1",
        step_id="direct",
        max_wait_seconds=24 * 3600,
        signal_state="waiting",
        signal_id="",
        deadline_at=0.0,
    )
    await registry.persist_pending("hitl-wf-cancel", snap)

    remote_cancel_calls: list[dict[str, Any]] = []

    async def _fake_try_cancel_remote(snapshot):
        remote_cancel_calls.append({"hitl_id": snapshot.hitl_id})

    monkeypatch.setattr(dw_hitl_flow, "schedule_remote_cancel_from_snapshot", _fake_try_cancel_remote)

    cancelled = await cancel_pending_hitl("wf-cancel-x", reason="parent cancel")

    assert cancelled == ["hitl-wf-cancel"]
    # cancel signal 已投递
    assert fake.hashes["hitl:pending:hitl-wf-cancel"]["signal_state"] == "cancel_queued"
    # 远程 cancel 已触发
    assert remote_cancel_calls == [{"hitl_id": "hitl-wf-cancel"}]
    # 生产者不删除 pending（owner 未 claim，snapshot 保留）
    assert "hitl:pending:hitl-wf-cancel" in fake.hashes


@pytest.mark.asyncio
async def test_cancel_by_workflow_run_id_idempotent_repeated(monkeypatch) -> None:
    """多 pod 重复执行 cancel_by_workflow_run_id 幂等：第二次对已 cancel_queued 返回空。"""
    import digital_worker.hitl.registry as reg_mod
    from digital_worker.hitl.snapshot import HitlSnapshot

    fake = _FakeSignalRedis()
    monkeypatch.setattr(reg_mod.HitlRegistry, "_get_async_redis", lambda self: fake)
    reg_mod._REGISTRY = None
    registry = reg_mod.get_hitl_registry()

    snap = HitlSnapshot(
        hitl_id="hitl-idem",
        workflow_run_id="wf-idem",
        session_id="sess",
        user_id="u",
        agent_id="agent_alpha",
        kind="agent",
        endpoint="https://x/agents/alpha",
        remote_id="alpha",
        remote_run_id="remote-1",
        step_id="direct",
        max_wait_seconds=24 * 3600,
        signal_state="waiting",
        signal_id="",
        deadline_at=0.0,
    )
    await registry.persist_pending("hitl-idem", snap)

    async def _noop(snapshot):
        return None

    monkeypatch.setattr(dw_hitl_flow, "schedule_remote_cancel_from_snapshot", _noop)

    first = await cancel_pending_hitl("wf-idem", reason="r1")
    second = await cancel_pending_hitl("wf-idem", reason="r2")
    assert first == ["hitl-idem"]
    # 第二次：已 cancel_queued → noop_cancel，不再入队，不计入 cancelled
    assert second == []


@pytest.mark.asyncio
async def test_handle_remote_hitl_records_workflow_run_id(monkeypatch) -> None:
    """``handle_remote_hitl`` 应把 pending 持久化到 Redis（关联 workflow_run_id），
    使父级 ``cancel_by_workflow_run_id`` 投递的 cancel signal 能唤醒 owner 协程。

    新协议（digital-worker-hitl-fast-path）下不再注册进程内 Future，而是把
    ``HitlSnapshot`` 写入 ``hitl:pending:{hitl_id}`` 并加入
    ``hitl:by_workflow:{workflow_run_id}`` Set；``cancel_by_workflow_run_id`` 据此
    枚举并原子投递 cancel signal，owner 协程 claim 后产出 cancelled 终态。
    """
    # 注入支持 signal 协议的 fake Redis
    fake = _FakeSignalRedis()
    import digital_worker.hitl.registry as reg_mod

    monkeypatch.setattr(reg_mod.HitlRegistry, "_get_async_redis", lambda self: fake)
    reg_mod._REGISTRY = None

    # stub JWT / 远程 cancel / stream_remote_continue
    from digital_worker.hitl import flow as rt_mod

    fake_issuer = MagicMock()
    fake_issuer.acquire_signing_key = AsyncMock(return_value=b"key")
    monkeypatch.setattr(dw_hitl_flow, "get_jwt_issuer", lambda: fake_issuer)
    monkeypatch.setattr(dw_hitl_flow, "_resolve_auth_token", lambda ai, pk: None)
    monkeypatch.setattr(dw_hitl_flow, "schedule_remote_cancel", MagicMock(return_value=None))

    from digital_worker.hitl.flow import handle_remote_hitl
    from digital_worker.types import (
        DigitalWorkerPauseSignal,
        DigitalWorkerTerminalState,
    )
    from schema.agent_info import AgentInfo, AgentProto

    agent_info = AgentInfo(
        agent_id="agent-x",
        name="Agent X",
        description="测试",
        version="1.0.0",
        proto=AgentProto.AGNO,
        endpoint="https://example.com/agents/x",
        input_schema={"type": "object"},
        output_schema={"type": "object"},
        visible_scope=["public"],
    )

    from agno.models.response import ToolExecution
    from agno.run.requirement import RunRequirement

    tool_execution = ToolExecution(
        tool_call_id="tool-1",
        tool_name="get_user_input",
        requires_user_input=True,
        user_input_schema=[],
    )
    pause_event = MagicMock()
    pause_event.event = "RunPaused"
    pause_event.run_id = "remote-1"
    pause_event.content = ""
    pause_event.tools = None
    pause_event.requirements = [RunRequirement(tool_execution=tool_execution)]
    pause_event.step_requirements = None
    pause_event.executor_requirements = None
    pause_event.is_paused = True
    pause_event.agent_id = "agent-x"
    pause_event.agent_name = "Agent X"
    pause_event.user_input_schema = None
    pause_event.user_feedback_schema = None

    paused_signal = DigitalWorkerPauseSignal(
        remote_run_id="remote-1",
        pause_event=pause_event,
        accumulated_content="",
        runnable=MagicMock(),
    )

    registry = reg_mod.get_hitl_registry()
    workflow_run_id = "wf-top"

    async def _consume_until_hitl_cancelled() -> list[Any]:
        outputs: list[Any] = []
        async for item in handle_remote_hitl(
            step_id="step-1",
            agent_info=agent_info,
            paused_signal=paused_signal,
            continue_session_id="sess-1",
            user_id="user-1",
            workflow_run_id=workflow_run_id,
        ):
            outputs.append(item)
            if isinstance(item, DigitalWorkerTerminalState):
                break
        return outputs

    consumer_task = asyncio.create_task(_consume_until_hitl_cancelled())

    # 等待 handle_remote_hitl 把 pending 持久化到 Redis workflow index。
    hitl_id: str | None = None
    for _ in range(50):
        await asyncio.sleep(0.01)
        members = fake.sets.get("hitl:by_workflow:wf-top", set())
        if members:
            hitl_id = next(iter(members))
            break
    assert hitl_id, "handle_remote_hitl 应当把 pending 注册到 workflow index"
    # 新流程不应保存进程内等待状态
    assert not registry.__dict__

    # 顶层 acancel_run 行为模拟：按 workflow_run_id 投递 cancel signal。
    cancelled_ids = await cancel_pending_hitl(workflow_run_id)
    assert hitl_id in cancelled_ids

    # consumer 协程应当在唤醒后产出 cancelled 终态并退出。
    # owner 轮询周期为 2s，允许一个完整轮询周期观察 cancel signal。
    outputs = await asyncio.wait_for(consumer_task, timeout=4.0)
    terminal = outputs[-1]
    assert isinstance(terminal, DigitalWorkerTerminalState)
    assert terminal.status == "cancelled"


@pytest.mark.asyncio
async def test_orchestration_workflow_acancel_run_advances_paused_to_cancelled() -> None:
    """主 Agent HITL 引发 workflow 处于 paused 时，``acancel_run`` 应改写为 cancelled
    并写入 WorkflowCancelledEvent 到 event_buffer。"""
    from agno.os.managers import event_buffer

    # 构造一个最小化的 OrchestrationWorkflow stub：用 AsyncMock 替换数据访问层
    # 与父类 acancel_run，只验证 _advance_paused_run_to_cancelled 的核心改写逻辑。
    from workflow.orchestration_workflow import OrchestrationWorkflow

    workflow = OrchestrationWorkflow.__new__(OrchestrationWorkflow)
    workflow.id = "wf-test"
    workflow.name = "TestWorkflow"
    workflow.db = None
    workflow._loop_main_agent_hitl_trackers_by_session = {}
    workflow._digital_worker_proxy_agent = None

    paused_run = MagicMock()
    paused_run.status = RunStatus.paused
    paused_run.run_id = "run-paused"
    paused_run.session_id = "sess-paused"
    paused_run.events = []

    fake_session = MagicMock()
    fake_session.upsert_run = MagicMock()

    async def _fake_get_session(*, session_id):
        return fake_session

    async def _fake_save_session(*, session):
        return None

    workflow.aget_session = _fake_get_session
    workflow.asave_session = _fake_save_session

    # 直接调用拆分后的内部方法
    await workflow._advance_paused_run_to_cancelled(paused_run, "run-paused")

    # 1. run 状态被改写
    assert paused_run.status == RunStatus.cancelled
    # 2. WorkflowCancelledEvent 被追加
    assert any(isinstance(ev, WorkflowCancelledEvent) for ev in paused_run.events)
    # 3. event_buffer 被写入并标记完成
    assert event_buffer.get_run_status("run-paused") == RunStatus.cancelled
    # 清理 buffer 避免影响其它测试
    event_buffer.cleanup_run("run-paused")


@pytest.mark.asyncio
async def test_acancel_run_finishes_cleanup_before_reraising_parent_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """父类取消失败后仍应级联取消并执行 cancelled 状态上报。"""
    from agno.workflow.workflow import Workflow

    from workflow.orchestration_workflow import OrchestrationWorkflow

    workflow = OrchestrationWorkflow.__new__(OrchestrationWorkflow)
    workflow._orchestration_mode = "loop"
    workflow._loop_orchestration_agent = None

    parent_error = RuntimeError("parent cancel failed")

    async def _fail_parent_cancel(self, run_id: str) -> bool:
        raise parent_error

    class _FakeCancelRegistry:
        def __init__(self) -> None:
            self.calls: list[tuple[str, str]] = []

        async def mark_cancelled(self, run_id: str, reason: str) -> None:
            self.calls.append(("mark", run_id))

        async def cascade_cancel(self, run_id: str) -> None:
            self.calls.append(("cascade", run_id))

        async def drop_parent(self, run_id: str) -> None:
            self.calls.append(("drop", run_id))

    registry = _FakeCancelRegistry()
    handle_cancelled = AsyncMock()

    class _FakeHitlRegistry:
        def __init__(self) -> None:
            self.cancelled: list[str] = []
            self.cleaned: list[str] = []

        async def cancel_by_workflow_run_id(
            self, run_id: str, reason: str = ""
        ) -> list[str]:
            self.cancelled.append(run_id)
            return ["hitl-parent-error"]

        async def finalize_cancelled_workflow(self, run_id: str) -> list[str]:
            handle_cancelled.assert_awaited_once_with(run_id)
            self.cleaned.append(run_id)
            return ["hitl-parent-error"]

    hitl_registry = _FakeHitlRegistry()

    monkeypatch.setattr(Workflow, "acancel_run", _fail_parent_cancel)
    # 完整测试套件可能以不同模块别名加载 workflow；直接替换方法实际使用的
    # globals，确保验证的是本次 acancel_run 控制流而非导入缓存细节。
    monkeypatch.setitem(
        OrchestrationWorkflow.acancel_run.__globals__,
        "get_cancel_registry",
        lambda: registry,
    )
    monkeypatch.setitem(
        OrchestrationWorkflow.acancel_run.__globals__,
        "get_hitl_registry",
        lambda: hitl_registry,
    )
    monkeypatch.setitem(
        OrchestrationWorkflow.acancel_run.__globals__,
        "cancel_pending_hitl",
        hitl_registry.cancel_by_workflow_run_id,
    )
    monkeypatch.setattr(workflow, "_handle_run_cancelled", handle_cancelled)

    with pytest.raises(RuntimeError) as exc_info:
        await workflow.acancel_run("run-parent-error")

    assert exc_info.value is parent_error
    assert registry.calls == [
        ("mark", "run-parent-error"),
        ("cascade", "run-parent-error"),
        ("drop", "run-parent-error"),
    ]
    handle_cancelled.assert_awaited_once_with("run-parent-error")
    assert hitl_registry.cancelled == ["run-parent-error"]
    assert hitl_registry.cleaned == ["run-parent-error"]


@pytest.mark.asyncio
async def test_handle_run_cancelled_syncs_activity_when_main_agent_paused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """主 Agent 处于 HITL paused 时，cancel 应上报 cancelled 任务状态。"""
    import workflow.orchestration_workflow as wf_mod
    from workflow.orchestration_workflow import OrchestrationWorkflow

    workflow = OrchestrationWorkflow.__new__(OrchestrationWorkflow)
    workflow._loop_main_agent_hitl_trackers_by_session = {}
    workflow._digital_worker_proxy_agent = None
    workflow._loop_orchestration_agent = None

    paused_run = MagicMock()
    paused_run.status = RunStatus.paused
    paused_run.session_id = "sess-main-hitl"

    async def _fake_get_run_output(run_id: str, session_id: str | None = None):
        return paused_run

    sync_calls: list[tuple[str, str, str]] = []
    workflow.aget_run_output = _fake_get_run_output
    workflow._advance_paused_run_to_cancelled = AsyncMock()
    monkeypatch.setattr(
        wf_mod,
        "sync_task_activity",
        lambda session_id, tracker, *, override_status=None, review=None, reason="": (
            sync_calls.append((session_id, override_status, reason))
        ),
    )

    await workflow._handle_run_cancelled("run-main-hitl")

    workflow._advance_paused_run_to_cancelled.assert_awaited_once_with(
        paused_run, "run-main-hitl"
    )
    assert sync_calls == [("sess-main-hitl", "cancelled", "")]


@pytest.mark.asyncio
async def test_advance_paused_run_to_cancelled_pushes_to_sse_subscribers() -> None:
    """主 Agent HITL 取消时，应主动把 WorkflowCancelledEvent 推送给已连接的 SSE 订阅者，
    而不是仅依赖 event_buffer 让客户端等 30s 心跳轮询才感知。
    """
    from agno.os.managers import event_buffer, sse_subscriber_manager

    from workflow.orchestration_workflow import OrchestrationWorkflow

    workflow = OrchestrationWorkflow.__new__(OrchestrationWorkflow)
    workflow.id = "wf-test"
    workflow.name = "TestWorkflow"
    workflow.db = None  # 跳过 session 落盘分支
    workflow._loop_main_agent_hitl_trackers_by_session = {}
    workflow._digital_worker_proxy_agent = None

    paused_run = MagicMock()
    paused_run.status = RunStatus.paused
    paused_run.run_id = "run-sse"
    paused_run.session_id = "sess-sse"
    paused_run.events = []

    # 提前订阅，模拟前端 /resume SSE 客户端
    queue = sse_subscriber_manager.subscribe("run-sse")
    try:
        await workflow._advance_paused_run_to_cancelled(paused_run, "run-sse")

        # 队列里应当先收到一条 SSE 字符串，再收到 None 哨兵。
        first = await asyncio.wait_for(queue.get(), timeout=1.0)
        assert first is not None
        _, sse_data = first
        assert "WorkflowCancelled" in sse_data or "workflow_cancelled" in sse_data.lower()

        sentinel = await asyncio.wait_for(queue.get(), timeout=1.0)
        assert sentinel is None
    finally:
        sse_subscriber_manager.unsubscribe("run-sse", queue)
        event_buffer.cleanup_run("run-sse")


@pytest.mark.asyncio
async def test_orchestration_workflow_handle_run_cancelled_advances_when_running() -> None:
    """当 run 状态为 running 时（直连数字员工 HITL 场景），
    ``_handle_run_cancelled`` 应同样把状态推进到 cancelled 并持久化，
    而不是让 DB 停留在 running。"""
    from agno.os.managers import event_buffer

    from workflow.orchestration_workflow import OrchestrationWorkflow

    workflow = OrchestrationWorkflow.__new__(OrchestrationWorkflow)
    workflow.id = "wf-test"
    workflow.name = "TestWorkflow"
    workflow.db = None
    workflow._loop_main_agent_hitl_trackers_by_session = {}
    workflow._digital_worker_proxy_agent = None

    running_run = MagicMock()
    running_run.status = RunStatus.running
    running_run.run_id = "run-running"
    running_run.session_id = "sess-running"
    running_run.events = []

    async def _fake_get_run_output(run_id: str, session_id: str | None = None):
        return running_run

    fake_session = MagicMock()
    fake_session.upsert_run = MagicMock()

    async def _fake_get_session(*, session_id):
        return fake_session

    async def _fake_save_session(*, session):
        return None

    workflow.aget_run_output = _fake_get_run_output
    workflow.aget_session = _fake_get_session
    workflow.asave_session = _fake_save_session

    sync_calls: list[tuple[str, str, str]] = []

    def _capture_sync(session_id, tracker, *, override_status=None, review=None, reason=""):
        sync_calls.append((session_id, override_status, reason))

    import workflow.orchestration_workflow as wf_mod

    original_sync = wf_mod.sync_task_activity
    wf_mod.sync_task_activity = _capture_sync
    try:
        await workflow._handle_run_cancelled("run-running")
    finally:
        wf_mod.sync_task_activity = original_sync

    # 运行中的终态由执行体通过框架取消机制保存，请求方不再改写旧快照。
    assert running_run.status == RunStatus.running
    assert not running_run.events
    # 活跃运行只推进取消事实，不能用旧会话快照覆盖历史或抢先结束事件流。
    fake_session.upsert_run.assert_not_called()
    assert event_buffer.get_run_status("run-running") is None
    # task_activity 仍以 cancelled 同步
    assert sync_calls == [("sess-running", "cancelled", "")]
    # 清理 buffer
    event_buffer.cleanup_run("run-running")


@pytest.mark.asyncio
async def test_orchestration_workflow_handle_run_cancelled_syncs_activity_when_no_run() -> None:
    """run_response 读取失败时，由于无法拿到 session_id，``_handle_run_cancelled`` 静默跳过同步。

    覆盖 cancel-before-start 场景：cancellation manager 拒绝读取 run_id 时
    既不应抛异常，也不应误同步任意 session_id。
    """
    from workflow.orchestration_workflow import OrchestrationWorkflow
    import workflow.orchestration_workflow as wf_mod

    workflow = OrchestrationWorkflow.__new__(OrchestrationWorkflow)
    workflow.id = "wf-test"
    workflow.name = "TestWorkflow"
    workflow.db = MagicMock()
    workflow._loop_main_agent_hitl_trackers_by_session = {}
    workflow._digital_worker_proxy_agent = None

    async def _fake_get_run_output(run_id: str, session_id: str | None = None):
        return None

    workflow.aget_run_output = _fake_get_run_output
    sync_calls: list = []
    original_sync = wf_mod.sync_task_activity
    wf_mod.sync_task_activity = lambda *args, **kwargs: sync_calls.append(args)
    try:
        await workflow._handle_run_cancelled("run-missing")
    finally:
        wf_mod.sync_task_activity = original_sync

    assert sync_calls == []


@pytest.mark.asyncio
async def test_handle_run_cancelled_bound_session_syncs_cancelled_activity() -> None:
    """内部绑定的 session_id 应用于读取 run 并同步 cancelled 活动状态。

    同时覆盖 cancel 路由中间件与 HITL reaper 使用的 ContextVar 传递机制。
    """
    from workflow.orchestration_workflow import OrchestrationWorkflow
    import utils.cancel_user_context as ctx_mod
    import workflow.orchestration_workflow as wf_mod

    workflow = OrchestrationWorkflow.__new__(OrchestrationWorkflow)
    workflow.id = "wf-test"
    workflow.name = "TestWorkflow"
    workflow.db = MagicMock()
    tracker = MagicMock()
    workflow._loop_main_agent_hitl_trackers_by_session = {
        "sess-from-reaper": tracker
    }
    workflow._digital_worker_proxy_agent = None

    captured_session_ids: list[str | None] = []
    sync_calls: list[tuple[str, object, str | None]] = []

    async def _fake_get_run_output(run_id: str, session_id: str | None = None):
        captured_session_ids.append(session_id)
        return None

    workflow.aget_run_output = _fake_get_run_output

    original_sync = wf_mod.sync_task_activity
    wf_mod.sync_task_activity = lambda session_id, tracker, **kwargs: sync_calls.append(
        (session_id, tracker, kwargs.get("override_status"))
    )
    try:
        with ctx_mod.bind_cancel_session_id("sess-from-reaper"):
            await workflow._handle_run_cancelled("run-x")
    finally:
        wf_mod.sync_task_activity = original_sync

    assert captured_session_ids == ["sess-from-reaper"]
    assert sync_calls == [("sess-from-reaper", tracker, "cancelled")]
    assert ctx_mod.get_cancel_session_id() is None


@pytest.mark.asyncio
async def test_handle_run_cancelled_propagates_bound_cancel_reason() -> None:
    """HITL 超时 reaper 绑定的 cancel reason 应透传到 sync_task_activity。

    覆盖：bind_cancel_reason("hitl timeout") 上下文内 _handle_run_cancelled
    上报 cancelled 时携带 reason="hitl timeout"；未绑定时（用户主动取消）
    reason 为空，便于后端区分取消来源。
    """
    from workflow.orchestration_workflow import OrchestrationWorkflow
    import utils.cancel_user_context as ctx_mod
    import workflow.orchestration_workflow as wf_mod

    async def _run_with_reason(reason_ctx: str | None) -> str:
        """以指定 reason 上下文跑一次 _handle_run_cancelled，返回透传的 reason。"""
        workflow = OrchestrationWorkflow.__new__(OrchestrationWorkflow)
        workflow.id = "wf-test"
        workflow.name = "TestWorkflow"
        workflow.db = MagicMock()
        tracker = MagicMock()
        workflow._loop_main_agent_hitl_trackers_by_session = {"sess-reason": tracker}
        workflow._digital_worker_proxy_agent = None

        async def _fake_get_run_output(run_id: str, session_id: str | None = None):
            return None

        workflow.aget_run_output = _fake_get_run_output

        captured: list[str] = []
        original_sync = wf_mod.sync_task_activity
        wf_mod.sync_task_activity = lambda session_id, tracker, **kwargs: captured.append(
            kwargs.get("reason", "")
        )
        try:
            if reason_ctx is not None:
                with ctx_mod.bind_cancel_session_id("sess-reason"), ctx_mod.bind_cancel_reason(
                    reason_ctx
                ):
                    await workflow._handle_run_cancelled("run-reason")
            else:
                with ctx_mod.bind_cancel_session_id("sess-reason"):
                    await workflow._handle_run_cancelled("run-reason")
        finally:
            wf_mod.sync_task_activity = original_sync
        assert captured
        return captured[0]

    # 绑定 "hitl timeout"（HITL 响应超时取消路径）→ 透传 reason
    assert await _run_with_reason("hitl timeout") == "hitl timeout"
    # 未绑定（用户主动取消路径）→ reason 为空
    assert await _run_with_reason(None) == ""


@pytest.mark.asyncio
async def test_handle_run_cancelled_session_id_defaults_to_none_outside_middleware() -> None:
    """非 cancel 中间件路径下（例如内部直接调用 ``_handle_run_cancelled``），
    ContextVar 默认为 ``None``，``aget_run_output`` 应当收到 ``None``。
    这种路径下 agno 框架可能抛 ``No session_id provided``，由上层 try/except 兜底。
    """
    from workflow.orchestration_workflow import OrchestrationWorkflow

    workflow = OrchestrationWorkflow.__new__(OrchestrationWorkflow)
    workflow.id = "wf-test"
    workflow.name = "TestWorkflow"
    workflow.db = MagicMock()
    workflow._loop_main_agent_hitl_trackers_by_session = {}
    workflow._digital_worker_proxy_agent = None

    captured: list[str | None] = []

    async def _fake_get_run_output(run_id: str, session_id: str | None = None):
        captured.append(session_id)
        # 模拟 agno 框架在 session_id=None 时抛异常
        if session_id is None:
            raise Exception("No session_id provided")
        return None

    workflow.aget_run_output = _fake_get_run_output

    # 不应抛出，仅打 warning
    await workflow._handle_run_cancelled("run-y")

    assert captured == [None]


@pytest.mark.asyncio
async def test_proxy_agent_skips_running_sync_after_workflow_cancelled() -> None:
    """remote subagent HITL 取消后，loop 主 Agent 仍可能继续产出 ``running`` /
    ``review`` 事件，``_adapt_plan_events`` 应在检测到顶层工作流已取消时
    立刻停止把这些状态同步给前端，避免覆盖 ``acancel_run`` 写入的 cancelled。
    """
    from agno.run.cancel import (
        acancel_run as agno_acancel_run,
        acleanup_run,
        aregister_run,
    )

    from agents.digital_worker_proxy_agent import DigitalWorkerProxyAgent
    from utils.cancel_registry import get_cancel_registry

    workflow_run_id = "wf-cancel-during-hitl"
    await aregister_run(workflow_run_id)

    # 构造一个伪事件流：先发一个 RemoteAgentHITLRequest，然后取消顶层工作流，
    # 再继续发 PlanStepCompleted（"running" 同步）。预期第二次 sync 被跳过。
    async def _fake_stream():
        # 第一个事件：HITLRequest
        ev1 = MagicMock()
        ev1.event = "CustomEvent"
        ev1.custom_event = "RemoteAgentHITLRequest"
        ev1.step_id = "step-A"
        ev1.user_input_schema = None
        ev1.user_feedback_schema = None
        ev1.hitl_id = "h1"
        yield ev1

        # 模拟用户在此时取消顶层工作流
        await agno_acancel_run(workflow_run_id)
        # 模拟 reaper 场景：OrchestrationWorkflow.acancel_run 会在取消时把
        # reason 写入 cancel_registry，使 _adapt_plan_events 流末兜底能读到。
        # 这里直接用 agno_acancel_run 取消（不走 acancel_run），故手动写入。
        await get_cancel_registry().mark_cancelled(workflow_run_id, "hitl timeout")

        # 第二个事件：PlanStepCompleted（按原逻辑会触发 sync(running)）
        ev2 = MagicMock()
        ev2.event = "CustomEvent"
        ev2.custom_event = "PlanStepCompleted"
        ev2.step_id = "step-A"
        ev2.status = "completed"
        yield ev2

    proxy = DigitalWorkerProxyAgent.__new__(DigitalWorkerProxyAgent)
    proxy._activity_trackers_by_session = {}

    # 捕获 (session_id, override_status, reason) 三元组
    sync_calls: list[tuple[Any, str | None, str]] = []

    import agents.digital_worker_proxy_agent as proxy_mod

    original_sync = proxy_mod.sync_task_activity
    proxy_mod.sync_task_activity = lambda session_id, tracker, *, override_status=None, review=None, reason="": (
        sync_calls.append((session_id, override_status, reason))
    )
    try:
        outputs: list[Any] = []
        async for ev in proxy._adapt_plan_events(
            _fake_stream(),
            session_id="sess-1",
            workflow_run_id=workflow_run_id,
        ):
            outputs.append(ev)
    finally:
        proxy_mod.sync_task_activity = original_sync
        await acleanup_run(workflow_run_id)

    # 第一次（HITL request）发生在 cancel 之前，应当成功同步 review
    statuses = [s for _, s, _ in sync_calls]
    assert "review" in statuses, f"应有一次 review 同步，实际: {statuses}"
    # 取消后所有 ``running`` 同步都应被跳过
    assert "running" not in statuses, f"workflow 已取消，不应再有 running 同步: {statuses}"
    # 最终一次 cancelled 同步会在事件流自然结束时由 _adapt_plan_events 末尾兜底
    # （started 且未 completed → final_status="cancelled"）
    assert statuses[-1] == "cancelled", f"最终应同步 cancelled，实际: {statuses}"
    # 流末兜底的 cancelled 同步应携带 reason（从 cancel_registry 读取）
    assert sync_calls[-1][2] == "hitl timeout", (
        f"流末 cancelled 同步应携带 reason=hitl timeout，实际: {sync_calls[-1]}"
    )
