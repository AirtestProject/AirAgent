# coding=utf-8
"""空闲会话唤醒单测（``agent_mailbox.wakeup``）。

覆盖：探测判定（信封类型 / ``trigger_new_run`` / 可认领 / 最老优先）/ 触发矩阵（无邮件、
会话忙、会话不存在、存储不可用）/ **唤醒门禁**（直连数字员工会话中的 ``source=qa_agent``
平台消息不唤醒、就地忽略、不挡住其后的可唤醒邮件、路由结果读不出时按编排处理）/ **先落库再
消费**（预置成功才标记、预置失败既不标记也不启动）/ 原子占位（入站触发要求空闲、run 收尾触发
直接占位）/ 唤醒 run 的输入与标记 / 脱离请求驱动（事件镜像、异常与提前中断收口、占用释放、
HITL 暂停保留占用、子工作流终态不越权）/ 入站端点接入（202 不受触发影响）。
"""

from __future__ import annotations

import asyncio
import os
import sys
import threading
from datetime import datetime, timezone
from functools import partial
from types import SimpleNamespace
from typing import Any

# 沙箱配置在 import 期即校验（见 sandbox.sandbox_config 的 preload_sandbox_configs），
# 而本测试会经 post_run/utils.run_row 触达该链路：与既有 post-run 测试同一做法。
os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")

import pytest
from agno.db.in_memory import InMemoryDb
from agno.run.base import RunStatus
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import select

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)
_TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
if _TESTS_DIR not in sys.path:
    sys.path.insert(0, _TESTS_DIR)

from mailbox_testkit import new_store_engine  # noqa: E402
from run_row_testkit import finalize_for_session

from agent_mailbox import store, wakeup as wakeup_module  # noqa: E402
from agent_mailbox.api import INGEST_PATH, get_agent_mailbox_router  # noqa: E402
from agent_mailbox.schema import (  # noqa: E402
    DEFAULT_MAILBOX_SOURCE,
    QA_AGENT_MAILBOX_SOURCE,
    EnvelopeType,
    MailboxEnvelope,
    MailboxState,
)
from agent_mailbox.wakeup import (  # noqa: E402
    MAILBOX_WAKEUP_MARKER_KEY,
    WakeupHost,
    probe_triggerable,
    probe_wakeup,
    trigger_after_session_release,
    trigger_before_session_release,
    trigger_from_ingest,
)
from utils import run_notification, session_activity  # noqa: E402
from utils.run_row import precreate_run_row  # noqa: E402
from workflow.run_persistence import asave_workflow_run  # noqa: E402

SESSION = "sess-wakeup"
OTHER_RUN = "run-other"


@pytest.fixture(autouse=True)
def clean_state(monkeypatch):
    engine = new_store_engine()
    assert store.configure_engine(engine) is True
    session_activity._run_sessions.clear()
    session_activity._local_sessions.clear()
    session_activity._last_touch_at.clear()
    wakeup_module._wakeup_tasks.clear()
    run_notification._notify_tasks.clear()
    # 平台通知一律打桩：本文件只验证"是否按正确参数通知"，绝不让用例真的出网（传输层的默认
    # 基址是生产平台地址）。需要断言通知参数的用例用 monkeypatch 换成记录器。
    monkeypatch.setattr(wakeup_module, "notify_new_run", lambda *args: None)
    # 进程内（无 Redis）路径：本文件只验证判定与占位语义，Redis 路径在
    # tests/test_session_activity.py 覆盖。
    original = session_activity._get_redis
    session_activity._get_redis = lambda: None
    yield
    session_activity._get_redis = original
    wakeup_module._wakeup_tasks.clear()
    run_notification._notify_tasks.clear()
    store.configure_engine(None)


class _Session:
    """最小会话替身：只实现 run 行预置/收口需要的契约。"""

    def __init__(self, session_id: str = SESSION, user_id: str = "u-1") -> None:
        self.session_id = session_id
        self.user_id = user_id
        self.workflow_id = "wf-wakeup"
        self.workflow_name = "OrchestrationWorkflow"
        self.runs: list[Any] = []
        self.save_count = 0

    def upsert_run(self, run: Any) -> None:
        for index, existing in enumerate(self.runs):
            if getattr(existing, "run_id", None) == getattr(run, "run_id", None):
                self.runs[index] = run
                return
        self.runs.append(run)


class _RouteModel:
    """``DigitalWorkerRoute`` 的运行期形态替身（模型实例，按属性读取）。"""

    def __init__(self, direct: bool, *, post_run: bool = False) -> None:
        self.is_direct_routing = direct
        self.from_post_run_hook = post_run


def _route_run(direct: bool, *, post_run: bool = False) -> Any:
    """构造一条"已解析出数字员工路由"的历史 run（落库形态：路由结果是 dict）。"""
    return SimpleNamespace(
        run_id=f"run-route-{direct}-{post_run}",
        step_results=[
            SimpleNamespace(
                step_name="resolve_digital_workers",
                content={"is_direct_routing": direct, "from_post_run_hook": post_run},
            )
        ],
    )


def _session_with_route(direct: bool) -> _Session:
    """带"最近一轮路由结果"的会话替身（唤醒门禁的唯一判据来源）。"""
    session = _Session()
    session.runs = [_route_run(direct)]
    return session


def _message(**overrides: Any) -> MailboxEnvelope:
    payload: dict[str, Any] = {
        "message_id": "m-1",
        "envelope_type": EnvelopeType.message,
        "session_id": SESSION,
        "source": DEFAULT_MAILBOX_SOURCE,
        "content": "任务结果正文",
    }
    payload.update(overrides)
    return MailboxEnvelope(**payload)


def _platform_message(**overrides: Any) -> MailboxEnvelope:
    """平台自身消息（``source=qa_agent``）：直连数字员工会话中不参与唤醒。"""
    return _message(source=QA_AGENT_MAILBOX_SOURCE, **overrides)


async def _enqueue(envelope: MailboxEnvelope) -> None:
    await store.enqueue(envelope)


async def _pending() -> list[MailboxEnvelope]:
    return await store.peek(session_id=SESSION, limit=50)


def _stored_row(message_id: str) -> dict[str, Any]:
    """直接读库取一行邮件（含 ``processed`` 状态）。

    ``store`` 的只读门面只返回待处理邮件（``peek``）与聚合计数（``session_stats``），
    而本文件需要断言"被忽略"的归属标记，故按 id 直读（测试内允许用内部表门面）。
    """
    engine, messages, _ = store._require_tables()
    with engine.begin() as conn:
        row = conn.execute(
            select(messages).where(messages.c.message_id == message_id)
        ).fetchone()
    return dict(row._mapping) if row is not None else {}


def _host(
    session: _Session | None,
    *,
    events: list[Any] | None = None,
    error: Exception | None = None,
    recorder: list[dict[str, Any]] | None = None,
    save_error: Exception | None = None,
    mirror: list[tuple[str, Any]] | None = None,
) -> WakeupHost:
    """构造测试宿主：会话替身 + 脚本化的 run 执行入口。"""
    calls = recorder if recorder is not None else []
    mirrored = mirror if mirror is not None else []

    async def _aget_session(*, session_id: str) -> Any:
        return session

    async def _asave_run(
        run: Any, *, session_id: str, user_id: str | None = None
    ) -> None:
        """模拟 ``Workflow.asave_run``：只写单个 run 行，并把写入次数记在会话替身上。"""
        if save_error is not None:
            raise save_error
        assert session is not None
        session.upsert_run(run)
        session.save_count += 1

    def _runner() -> Any:
        def _arun(**kwargs: Any) -> Any:
            calls.append(kwargs)

            async def _stream():
                if error is not None:
                    raise error
                for event in events or []:
                    # 真实框架事件都带所属 run_id；`_adrive` 按它过滤子工作流事件。
                    # 未显式指定 run_id 的用例事件默认归属本轮唤醒 run。
                    if getattr(event, "run_id", None) is None:
                        event.run_id = kwargs["run_id"]
                    yield event

            return _stream()

        return _arun

    async def _mirror_event(run_id: str, event: Any) -> None:
        mirrored.append((run_id, event))

    return WakeupHost(
        aget_session=_aget_session,
        asave_run=_asave_run,
        afinalize_run=partial(finalize_for_session, session, _asave_run),
        runner=_runner,
        mirror_event=_mirror_event,
        workflow_id="wf-wakeup",
        workflow_name="OrchestrationWorkflow",
    )


async def _drain_tasks() -> None:
    """等待已提交的脱离请求任务结束（测试里必须收干净，避免跨用例串扰）。"""
    tasks = list(wakeup_module._wakeup_tasks)
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)


async def _precreate(session: _Session, run_id: str, input_text: str = "输入") -> None:
    """按唤醒路径的方式预置一条 RUNNING run 行（驱动收口用例的前置）。"""

    async def _aget(*, session_id: str) -> Any:
        return session

    async def _asave_run(
        run: Any, *, session_id: str, user_id: str | None = None
    ) -> None:
        session.upsert_run(run)
        session.save_count += 1

    created = await precreate_run_row(
        aget_session=_aget,
        asave_run=_asave_run,
        session_id=SESSION,
        run_id=run_id,
        instruction=input_text,
        markers={MAILBOX_WAKEUP_MARKER_KEY: True},
    )
    assert created is True


# ---------------------------------------------------------------------------
# 探测判定
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_probe_skips_steer_and_disabled_trigger():
    """``steer`` 与 ``trigger_new_run=false`` 都不是可唤醒邮件。"""
    await _enqueue(_message(message_id="m-off", trigger_new_run=False))
    await _enqueue(
        MailboxEnvelope(
            message_id="s-1",
            envelope_type=EnvelopeType.steer,
            session_id=SESSION,
            source="steer",
        )
    )

    assert await probe_triggerable(SESSION) is None


@pytest.mark.asyncio
async def test_probe_returns_oldest_triggerable():
    """多封可唤醒邮件取最早创建的一封。"""
    await _enqueue(_message(message_id="m-2", content="第二封", trigger_new_run=False))
    await _enqueue(_message(message_id="m-1", content="第一封"))

    envelope = await probe_triggerable(SESSION)

    assert envelope is not None
    assert envelope.message_id == "m-1"


@pytest.mark.asyncio
async def test_probe_skips_claimed_with_live_lease_and_accepts_expired():
    """租约未过期的认领邮件不算唤醒输入；租约过期后可被唤醒。"""
    await _enqueue(_message(message_id="m-live"))
    await store.claim(session_id=SESSION, run_id=OTHER_RUN, limit=5, lease_seconds_value=600)

    assert await probe_triggerable(SESSION) is None

    # 模拟另一个 pod 认领后崩溃：租约立刻过期（下一次探测即可回收）。
    await _enqueue(_message(message_id="m-expired"))
    await store.claim(session_id=SESSION, run_id=OTHER_RUN, limit=5, lease_seconds_value=-1)

    envelope = await probe_triggerable(SESSION)
    assert envelope is not None
    assert envelope.message_id == "m-expired"


@pytest.mark.asyncio
async def test_probe_wakeup_reports_reasons():
    """检查步骤用的探测门面给出可读原因码。"""
    assert (await probe_wakeup(None)).reason == "missing_session_id"

    empty = await probe_wakeup(SESSION)
    assert (empty.triggered, empty.reason) == (False, "no_triggerable_mail")

    await _enqueue(_message())
    hit = await probe_wakeup(SESSION)
    assert (hit.triggered, hit.reason, hit.message_id) == (True, "triggerable_mail", "m-1")


# ---------------------------------------------------------------------------
# 触发矩阵
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_trigger_skips_when_no_triggerable_mail():
    """没有可唤醒邮件时不占位、不启动。"""
    decision = await wakeup_module._atrigger_inner(
        _host(_Session()), SESSION, only_if_idle=True, source="ingest"
    )

    assert (decision.triggered, decision.reason) == (False, "no_triggerable_mail")
    assert session_activity.is_active(SESSION) is False


@pytest.mark.asyncio
async def test_trigger_skips_when_session_missing():
    """会话不存在时不触发（不为其凭空建会话），邮件保持待处理。"""
    await _enqueue(_message())

    decision = await wakeup_module._atrigger_inner(
        _host(None), SESSION, only_if_idle=True, source="ingest"
    )

    assert (decision.triggered, decision.reason) == (False, "session_missing")
    assert [item.state for item in await _pending()] == [MailboxState.pending]


@pytest.mark.asyncio
async def test_trigger_skips_when_session_active():
    """会话仍有活跃 run 时不触发，且不消费邮件（留给该 run 的安全点）。"""
    await _enqueue(_message())
    session_activity.mark_active(SESSION, OTHER_RUN)

    decision = await wakeup_module._atrigger_inner(
        _host(_Session()), SESSION, only_if_idle=True, source="ingest"
    )

    assert (decision.triggered, decision.reason) == (False, "session_active")
    assert [item.state for item in await _pending()] == [MailboxState.pending]
    assert session_activity.active_run_ids(SESSION) == (OTHER_RUN,)


@pytest.mark.asyncio
async def test_trigger_skips_when_store_unavailable():
    """mailbox 存储不可用时放弃唤醒（不误标记）。"""
    store.configure_engine(None)

    decision = await wakeup_module._atrigger_inner(
        _host(_Session()), SESSION, only_if_idle=True, source="ingest"
    )

    assert (decision.triggered, decision.reason) == (False, "store_unavailable")


@pytest.mark.asyncio
async def test_trigger_skips_during_draining():
    """优雅关闭（draining）期间不起新一轮 run（闸门会把它拒成 FAILED）。"""
    await _enqueue(_message())
    host = _host(_Session())
    host = WakeupHost(
        aget_session=host.aget_session,
        asave_run=host.asave_run,
        afinalize_run=host.afinalize_run,
        runner=host.runner,
        accepts_new_run=lambda: False,
    )

    decision = await wakeup_module._atrigger_inner(
        host, SESSION, only_if_idle=True, source="ingest"
    )

    assert (decision.triggered, decision.reason) == (False, "not_accepting_requests")
    assert [item.state for item in await _pending()] == [MailboxState.pending]


# ---------------------------------------------------------------------------
# 唤醒门禁：数字员工直连会话中的平台消息（source=qa_agent）
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_direct_worker_session_ignores_platform_message():
    """最近一轮路由为直连时，平台消息不唤醒：就地标记 processed（视为已忽略、不占额度）。"""
    await _enqueue(_platform_message(message_id="m-qa", content="平台通知正文"))
    session = _session_with_route(True)
    recorder: list[dict[str, Any]] = []

    decision = await wakeup_module._atrigger_inner(
        _host(session, recorder=recorder),
        SESSION,
        only_if_idle=True,
        source="ingest",
    )

    assert (decision.triggered, decision.reason) == (
        False,
        "direct_worker_platform_message_ignored",
    )
    assert decision.metadata["ignored_message_ids"] == ["m-qa"]
    # 未预置 run 行、未提交驱动、未占位（会话里只有那条历史路由行）。
    assert recorder == []
    assert len(session.runs) == 1
    assert session_activity.is_active(SESSION) is False
    # 邮件已离开待处理集合（不占用会话额度），库中归属标记可识别为"被忽略"。
    assert await _pending() == []
    assert _stored_row("m-qa")["state"] == MailboxState.processed.value
    assert _stored_row("m-qa")["processed_run_id"] == "ignored:qa_agent"


@pytest.mark.asyncio
async def test_orchestrated_session_still_wakes_platform_message():
    """最近一轮路由为编排时不受门禁影响：同一来源照旧唤醒，输入为其渲染文本。"""
    await _enqueue(_platform_message(message_id="m-qa", content="平台通知正文"))
    session = _session_with_route(False)
    recorder: list[dict[str, Any]] = []

    decision = await wakeup_module._atrigger_inner(
        _host(session, recorder=recorder),
        SESSION,
        only_if_idle=True,
        source="ingest",
    )

    assert decision.triggered is True
    assert decision.input_text == "收到消息：平台通知正文"
    assert session.runs[-1].metadata["mailbox_source"] == QA_AGENT_MAILBOX_SOURCE
    await _drain_tasks()
    assert len(recorder) == 1


@pytest.mark.asyncio
async def test_session_without_route_result_still_wakes_platform_message():
    """读不出历史路由时按编排会话处理（fail-open）：照旧唤醒，绝不因判不出而丢邮件。"""
    await _enqueue(_platform_message(message_id="m-qa"))

    decision = await wakeup_module._atrigger_inner(
        _host(_Session()), SESSION, only_if_idle=True, source="ingest"
    )

    assert decision.triggered is True
    assert decision.input_text == "收到消息：任务结果正文"
    await _drain_tasks()


@pytest.mark.asyncio
async def test_direct_worker_session_ignores_platform_message_then_wakes_next():
    """忽略一封平台消息不得挡住其后真正需要唤醒的邮件（如异步任务结果）。"""
    await _enqueue(
        _platform_message(
            message_id="m-qa",
            content="平台通知正文",
            created_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
        )
    )
    await _enqueue(
        _message(
            message_id="m-async",
            content="任务结果正文",
            created_at=datetime(2026, 1, 2, tzinfo=timezone.utc),
        )
    )
    session = _session_with_route(True)
    recorder: list[dict[str, Any]] = []

    decision = await wakeup_module._atrigger_inner(
        _host(session, recorder=recorder),
        SESSION,
        only_if_idle=True,
        source="ingest",
    )

    assert decision.triggered is True
    assert decision.message_id == "m-async"
    assert decision.input_text == "收到异步任务的执行结果：任务结果正文"
    assert _stored_row("m-qa")["processed_run_id"] == "ignored:qa_agent"
    assert await _pending() == []
    await _drain_tasks()
    assert len(recorder) == 1


@pytest.mark.asyncio
async def test_direct_worker_session_ignore_failure_neither_wakes_nor_confirms(monkeypatch):
    """忽略写库失败：本次放弃唤醒（不空转、也不降级为唤醒），邮件仍待处理。"""
    await _enqueue(_platform_message(message_id="m-qa"))
    session = _session_with_route(True)
    recorder: list[dict[str, Any]] = []

    async def _boom(*, message_ids, run_id):
        raise RuntimeError("db down")

    monkeypatch.setattr(store, "mark_processed", _boom)

    decision = await wakeup_module._atrigger_inner(
        _host(session, recorder=recorder),
        SESSION,
        only_if_idle=True,
        source="ingest",
    )

    assert (decision.triggered, decision.reason) == (False, "ignore_failed")
    assert recorder == []
    assert [item.state for item in await _pending()] == [MailboxState.pending]


def test_run_direct_route_reads_both_persisted_shapes():
    """路由结果两种形态都读：运行期模型实例与落库后的 dict；post-run 覆盖视为"无结果"。"""
    model_form = SimpleNamespace(
        step_results=[
            SimpleNamespace(
                step_name="resolve_digital_workers", content=_RouteModel(True)
            )
        ]
    )
    dict_form = SimpleNamespace(
        step_results=[
            SimpleNamespace(
                step_name="resolve_digital_workers",
                content={"is_direct_routing": False},
            )
        ]
    )
    post_run = SimpleNamespace(
        step_results=[
            SimpleNamespace(
                step_name="resolve_digital_workers",
                content={"is_direct_routing": True, "from_post_run_hook": True},
            )
        ]
    )

    assert wakeup_module._run_direct_route(model_form) is True
    assert wakeup_module._run_direct_route(dict_form) is False
    # 后置处理轮的路由是 run 级覆盖，不代表会话路由。
    assert wakeup_module._run_direct_route(post_run) is None
    # 无该步骤 / 形状脏：按"无路由结果"处理（fail-open，不误判成直连）。
    assert wakeup_module._run_direct_route(SimpleNamespace(step_results=None)) is None
    assert (
        wakeup_module._run_direct_route(
            SimpleNamespace(
                step_results=[SimpleNamespace(step_name="loop_execute", content={})]
            )
        )
        is None
    )
    assert (
        wakeup_module._run_direct_route(
            SimpleNamespace(
                step_results=[
                    SimpleNamespace(
                        step_name="resolve_digital_workers", content="dirty"
                    )
                ]
            )
        )
        is None
    )


def test_session_direct_route_takes_latest_and_skips_post_run():
    """取最近一轮带路由结果的常规 run；post-run 轮与尚无路由结果的轮次被跳过。"""
    unparsed = SimpleNamespace(run_id="run-unparsed", step_results=None)

    # 最近一轮优先。
    assert (
        wakeup_module._session_direct_route(
            SimpleNamespace(runs=[_route_run(False), _route_run(True)])
        )
        is True
    )
    # post-run 轮的覆盖路由被跳过，回落到更早一轮。
    assert (
        wakeup_module._session_direct_route(
            SimpleNamespace(runs=[_route_run(True), _route_run(False, post_run=True)])
        )
        is True
    )
    # 读不出路由的轮次被跳过，继续往前找。
    assert (
        wakeup_module._session_direct_route(
            SimpleNamespace(runs=[_route_run(True), unparsed])
        )
        is True
    )
    # 完全读不出路由：按非直连处理（fail-open）。
    assert wakeup_module._session_direct_route(SimpleNamespace(runs=[unparsed])) is False
    assert wakeup_module._session_direct_route(SimpleNamespace(runs=[])) is False
    assert wakeup_module._session_direct_route(SimpleNamespace(runs=None)) is False


# ---------------------------------------------------------------------------
# 先落库再消费
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_trigger_persists_input_before_confirming_mail():
    """预置 run 行（含渲染文本）落库成功后才标记 processed，并提交脱离请求的驱动。"""
    await _enqueue(_message(content="任务结果正文"))
    session = _Session()
    recorder: list[dict[str, Any]] = []
    events = [SimpleNamespace(event="WorkflowCompleted", content="done")]
    mirrored: list[tuple[str, Any]] = []

    decision = await wakeup_module._atrigger_inner(
        _host(session, events=events, recorder=recorder, mirror=mirrored),
        SESSION,
        only_if_idle=True,
        source="ingest",
    )

    assert decision.triggered is True
    assert decision.reason == "triggered"
    assert decision.input_text == f"收到异步任务的执行结果：任务结果正文"

    # 预置行：input 为渲染文本、带唤醒标记、运行期为 running。
    assert len(session.runs) == 1
    row = session.runs[0]
    assert row.run_id == decision.run_id
    assert row.input == decision.input_text
    assert row.metadata[MAILBOX_WAKEUP_MARKER_KEY] is True
    assert row.metadata["mailbox_message_id"] == "m-1"
    assert row.metadata["mailbox_trigger_source"] == "ingest"

    # 邮件已确认：不再出现在待处理集合里。
    assert await _pending() == []

    # 驱动任务：以该 run_id 驱动，输入为渲染文本；事件被镜像。
    await _drain_tasks()
    assert recorder[0]["run_id"] == decision.run_id
    assert recorder[0]["input"] == decision.input_text
    assert recorder[0]["session_id"] == SESSION
    assert recorder[0]["user_id"] == "u-1"
    assert [run_id for run_id, _ in mirrored] == [decision.run_id]

    # 收尾：run 行收口为终态，会话占用释放。
    assert session.runs[0].status.value == RunStatus.completed.value
    assert session_activity.is_active(SESSION) is False


@pytest.mark.asyncio
async def test_wakeup_input_marks_job_id_from_payload():
    """唤醒输入与运行中注入同一渲染口径：``payload.job_id`` 作为标注段进入该 run 的 input。"""
    await _enqueue(_message(content="任务结果正文", payload={"job_id": "job_7"}))

    decision = await wakeup_module._atrigger_inner(
        _host(_Session()), SESSION, only_if_idle=True, source="ingest"
    )

    assert decision.triggered is True
    assert decision.input_text == "收到异步任务的执行结果（job_id：job_7）：任务结果正文"
    await _drain_tasks()


@pytest.mark.asyncio
async def test_wakeup_confirm_carries_project_for_async_job_report(monkeypatch):
    """唤醒路径的确认带上会话状态里的项目组：异步任务通知的处理回报靠它发起。

    本路径没有 ``run_response``，项目组只能从会话对象推导
    （``session_data["session_state"]["_project"]``）。
    """
    await _enqueue(_message(payload={"job_id": "job_7"}))
    session = _Session()
    session.session_data = {"session_state": {"_project": "prj1"}}
    captured: list[tuple[list[str], str, str]] = []

    async def _confirm(message_ids, run_id, *, group_name=""):  # noqa: ANN001 - 与包内签名一致
        captured.append((list(message_ids), run_id, group_name))

    monkeypatch.setattr(wakeup_module, "confirm_delivery", _confirm)

    decision = await wakeup_module._atrigger_inner(
        _host(session), SESSION, only_if_idle=True, source="ingest"
    )

    assert decision.triggered is True
    assert captured == [(["m-1"], decision.run_id, "prj1")]
    await _drain_tasks()


@pytest.mark.asyncio
async def test_precreate_failure_neither_confirms_nor_starts():
    """预置失败：不标记 processed、不启动 run，并释放已占用的会话标记。"""
    await _enqueue(_message())
    session = _Session()
    recorder: list[dict[str, Any]] = []

    decision = await wakeup_module._atrigger_inner(
        _host(session, save_error=RuntimeError("db down"), recorder=recorder),
        SESSION,
        only_if_idle=True,
        source="ingest",
    )

    assert (decision.triggered, decision.reason) == (False, "precreate_failed")
    assert recorder == []
    assert session_activity.is_active(SESSION) is False
    # 邮件仍在待处理集合中（可由后续路径消费），且未被标记 processed。
    assert [item.state for item in await _pending()] == [MailboxState.pending]


@pytest.mark.asyncio
async def test_precreate_verification_failure_finalizes_orphan_row():
    """写成功但写后校验读失败：行已落库却没有驱动任务，best-effort 收口为 error。"""
    await _enqueue(_message())
    session = _Session()
    reads = {"count": 0}

    async def _aget_session(*, session_id: str) -> Any:
        reads["count"] += 1
        # 1 会话存在性判定 / 2 预置前读取 / 3 写后校验（注入一次读失败）/ 4 收口读取
        if reads["count"] == 3:
            raise RuntimeError("read blip")
        return session

    async def _asave_run(
        run: Any, *, session_id: str, user_id: str | None = None
    ) -> None:
        session.upsert_run(run)
        session.save_count += 1

    host = WakeupHost(
        aget_session=_aget_session,
        asave_run=_asave_run,
        afinalize_run=partial(finalize_for_session, session, _asave_run),
        runner=lambda: None,
        workflow_id="wf-wakeup",
        workflow_name="OrchestrationWorkflow",
    )

    decision = await wakeup_module._atrigger_inner(
        host, SESSION, only_if_idle=True, source="ingest"
    )

    assert (decision.triggered, decision.reason) == (False, "precreate_failed")
    assert [item.state for item in await _pending()] == [MailboxState.pending]
    assert len(session.runs) == 1
    assert session.runs[0].status.value == RunStatus.error.value
    assert session_activity.is_active(SESSION) is False


@pytest.mark.asyncio
async def test_confirm_failure_still_starts_run(monkeypatch):
    """标记 processed 失败只告警：已持久化的唤醒照常启动（宁重不丢）。"""
    await _enqueue(_message())
    session = _Session()
    recorder: list[dict[str, Any]] = []

    async def _boom(message_ids, run_id, *, group_name=""):
        raise RuntimeError("confirm failed")

    monkeypatch.setattr(wakeup_module, "confirm_delivery", _boom)

    decision = await wakeup_module._atrigger_inner(
        _host(session, recorder=recorder), SESSION, only_if_idle=True, source="ingest"
    )

    assert decision.triggered is True
    await _drain_tasks()
    assert len(recorder) == 1
    # 未确认 ⇒ 邮件回到可消费状态（会被该 run 的 T0 drain 再注入一次：宁重不丢，
    # 但内容已随预置 run 行的 input 持久化，不会丢）。
    assert [item.state for item in await _pending()] == [MailboxState.pending]


# ---------------------------------------------------------------------------
# 平台通知：非请求方发起的新一轮 run 对请求方可见
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_trigger_notifies_platform_new_run(monkeypatch):
    """触发成功后按 (session_id, run_id, 触发来源) 通知平台，供其重连该 run 的事件流。"""
    await _enqueue(_message(content="任务结果正文"))
    notified: list[tuple[str, str, str]] = []
    monkeypatch.setattr(
        wakeup_module, "notify_new_run", lambda *args: notified.append(args)
    )

    decision = await wakeup_module._atrigger_inner(
        _host(_Session()), SESSION, only_if_idle=True, source="ingest"
    )

    assert decision.triggered is True
    # 异步任务结果的邮箱来源（async_task_callback）在平台侧统一称为 async_task。
    assert notified == [(SESSION, decision.run_id, "async_task")]
    await _drain_tasks()


@pytest.mark.asyncio
async def test_notifies_platform_maps_platform_message_source(monkeypatch):
    """平台自身消息（``qa_agent``）触发的唤醒同样报 ``async_task``（平台侧统一口径）。"""
    await _enqueue(_platform_message(content="平台通知正文"))
    notified: list[tuple[str, str, str]] = []
    monkeypatch.setattr(
        wakeup_module, "notify_new_run", lambda *args: notified.append(args)
    )

    decision = await wakeup_module._atrigger_inner(
        _host(_Session()), SESSION, only_if_idle=True, source="ingest"
    )

    assert decision.triggered is True
    assert notified == [(SESSION, decision.run_id, "async_task")]
    await _drain_tasks()


@pytest.mark.asyncio
async def test_notifies_platform_passes_through_other_sources(monkeypatch):
    """映射之外的来源原样透传（不猜测未知来源的语义）。"""
    await _enqueue(_message(source="custom_source"))
    notified: list[tuple[str, str, str]] = []
    monkeypatch.setattr(
        wakeup_module, "notify_new_run", lambda *args: notified.append(args)
    )

    decision = await wakeup_module._atrigger_inner(
        _host(_Session()), SESSION, only_if_idle=True, source="ingest"
    )

    assert decision.triggered is True
    assert notified == [(SESSION, decision.run_id, "custom_source")]
    await _drain_tasks()


@pytest.mark.asyncio
async def test_no_platform_notification_when_run_not_committed(monkeypatch):
    """没有真正起 run 的判定不通知平台（避免"通知了却没有 run"的假通知）。"""
    notified: list[tuple[str, str, str]] = []
    monkeypatch.setattr(
        wakeup_module, "notify_new_run", lambda *args: notified.append(args)
    )

    empty = await wakeup_module._atrigger_inner(
        _host(_Session()), SESSION, only_if_idle=True, source="ingest"
    )
    assert empty.reason == "no_triggerable_mail"

    # 预置 run 行失败 ⇒ 该 run 从未被驱动，也不得通知。
    await _enqueue(_message())
    failed = await wakeup_module._atrigger_inner(
        _host(_Session(), save_error=RuntimeError("db down")),
        SESSION,
        only_if_idle=True,
        source="ingest",
    )
    assert failed.reason == "precreate_failed"

    assert notified == []


@pytest.mark.asyncio
async def test_no_platform_notification_when_drive_task_not_submitted(monkeypatch):
    """驱动任务未能提交时不通知平台：run 从未被驱动，通知会是假通知。

    这是"通知必须晚于驱动任务提交"这条不变量的边界用例——把通知上移到提交之前即红。
    """
    await _enqueue(_message())
    notified: list[tuple[str, str, str]] = []
    monkeypatch.setattr(
        wakeup_module, "notify_new_run", lambda *args: notified.append(args)
    )

    def _no_loop(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("no running event loop")

    monkeypatch.setattr(wakeup_module.asyncio, "create_task", _no_loop)

    decision = await wakeup_module._atrigger_inner(
        _host(_Session()), SESSION, only_if_idle=True, source="ingest"
    )

    assert decision.reason == "no_running_loop"
    assert notified == []
    # 占位已就地释放：会话不会被这条失败的唤醒占满 TTL。
    assert session_activity.is_active(SESSION) is False


@pytest.mark.asyncio
async def test_wakeup_registers_session_run_trigger(monkeypatch):
    """唤醒驱动把触发来源登记到进程内注册表，供 workflow 在流首消费。"""
    await _enqueue(_message(content="任务结果正文"))
    registered: list[tuple[str, dict[str, Any]]] = []

    def _register(run_id: str, trigger: dict[str, Any]) -> bool:
        registered.append((run_id, dict(trigger)))
        return True

    monkeypatch.setattr(wakeup_module, "register_session_run_trigger", _register)

    decision = await wakeup_module._atrigger_inner(
        _host(_Session()),
        SESSION,
        only_if_idle=True,
        source="run_tail",
    )

    assert decision.triggered is True
    await _drain_tasks()
    assert len(registered) == 1
    run_id, trigger = registered[0]
    assert run_id == decision.run_id
    assert trigger["trigger_source"] == "mailbox"
    assert trigger["origin"]["wakeup_source"] == "run_tail"
    assert trigger["origin"]["message_id"] == decision.message_id
    assert trigger["origin"]["source"] == DEFAULT_MAILBOX_SOURCE


@pytest.mark.asyncio
async def test_wakeup_survives_trigger_origin_build_failure(monkeypatch):
    """触发来源构建失败只降级为"没有事件"，run 仍照常驱动。"""
    await _enqueue(_message())
    recorder: list[dict[str, Any]] = []
    registered: list[tuple[Any, ...]] = []

    def _boom(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("origin boom")

    monkeypatch.setattr(wakeup_module, "_build_trigger_origin", _boom)
    monkeypatch.setattr(
        wakeup_module,
        "register_session_run_trigger",
        lambda *args, **kwargs: registered.append(args) or True,
    )

    decision = await wakeup_module._atrigger_inner(
        _host(_Session(), recorder=recorder),
        SESSION,
        only_if_idle=True,
        source="ingest",
    )

    assert decision.triggered is True
    await _drain_tasks()
    assert len(recorder) == 1
    assert registered == []


# ---------------------------------------------------------------------------
# 收尾两段式：释放之前（强制占位）/ 释放之后（空闲原子占位）
# ---------------------------------------------------------------------------


def _entry_orchestrator(
    session: _Session, calls: list[dict[str, Any]] | None = None
) -> Any:
    """两个收尾入口的宿主替身：``arun`` 即"本实例"的执行入口（与 workflow 的用法一致）。"""
    recorded = calls if calls is not None else []

    async def _aget_session(*, session_id: str) -> Any:
        return session

    async def _asave_run(
        run: Any, *, session_id: str, user_id: str | None = None
    ) -> None:
        session.upsert_run(run)
        session.save_count += 1

    def _arun(**kwargs: Any) -> Any:
        recorded.append(kwargs)

        async def _stream():
            # 与真实框架一致：事件必须带所属 run_id（`_adrive` 据此过滤子工作流事件）。
            yield SimpleNamespace(
                event="WorkflowCompleted", content="ok", run_id=kwargs["run_id"]
            )

        return _stream()

    return SimpleNamespace(
        id="wf-wakeup",
        name="OrchestrationWorkflow",
        aget_session=_aget_session,
        asave_run=_asave_run,
        arun=_arun,
    )


@pytest.mark.asyncio
async def test_run_tail_trigger_occupies_session_already_held_by_caller(monkeypatch):
    """第一段（释放之前）不做空闲判定：本 run 尚占着会话时也能直接占位启动。"""
    await _enqueue(_message())
    session = _Session()
    current_run = "run-current"
    session_activity.mark_active(SESSION, current_run)

    # 确认排在与驱动任务提交之后的同一个协程段里（见 wakeup 模块 docstring 第 4 条），而
    # "确认"是一次 await：真实实现会在此让出事件循环，唤醒 run 可能已经跑完并释放了它自己的
    # 占位。本用例断言的是**占位写入顺序**（新 run 的成员在调用方注销之前就已写入），故把确认
    # 换成不产生让出点的桩，避免断言依赖"驱动任务还没跑"这种时序假设。
    async def _confirm(message_ids, run_id, *, group_name=""):  # noqa: ANN001 - 与包内签名一致
        return None

    monkeypatch.setattr(wakeup_module, "confirm_delivery", _confirm)

    decision = await trigger_before_session_release(
        _entry_orchestrator(session), SESSION
    )

    assert decision.triggered is True
    assert session.runs[0].metadata["mailbox_trigger_source"] == "run_tail"
    # 新 run 的占用已在"本 run 注销之前"写入（无空档）。
    assert decision.run_id in session_activity.active_run_ids(SESSION)

    await _drain_tasks()
    # 本 run 的占用仍在（注销由它自己的 finally 完成），新 run 的占用已释放。
    assert session_activity.active_run_ids(SESSION) == (current_run,)


@pytest.mark.asyncio
async def test_after_release_trigger_yields_when_session_still_occupied():
    """第二段（释放之后）用空闲原子占位：会话仍被占着时抢输，且不消费任何邮件。"""
    await _enqueue(_message())
    session = _Session()
    session_activity.mark_active(SESSION, "run-current")
    calls: list[dict[str, Any]] = []

    decision = await trigger_after_session_release(
        _entry_orchestrator(session, calls), SESSION
    )

    assert (decision.triggered, decision.reason) == (False, "session_active")
    assert calls == []
    # 抢输不消费邮件：留给赢家那轮 run 的安全点。
    assert [item.state for item in await _pending()] == [MailboxState.pending]


@pytest.mark.asyncio
async def test_after_release_trigger_starts_when_session_idle():
    """第二段在会话空闲（占用已释放）时正常起新一轮。"""
    await _enqueue(_message())
    session = _Session()
    calls: list[dict[str, Any]] = []

    decision = await trigger_after_session_release(
        _entry_orchestrator(session, calls), SESSION
    )

    assert decision.triggered is True
    assert session.runs[0].metadata["mailbox_trigger_source"] == "after_release"

    await _drain_tasks()
    assert len(calls) == 1
    assert session_activity.is_active(SESSION) is False


@pytest.mark.asyncio
async def test_reservation_released_when_cancelled_before_drive_submitted():
    """占位之后、驱动任务提交之前被取消：就地释放占位（否则会话被占满整个 TTL）。"""
    await _enqueue(_message())
    session = _Session()
    reads = {"count": 0}

    async def _aget_session(*, session_id: str) -> Any:
        reads["count"] += 1
        if reads["count"] > 1:
            # 第一次读是"会话是否存在"的判定，第二次是预置 run 行：在此注入取消。
            raise asyncio.CancelledError
        return session

    async def _asave_run(
        run: Any, *, session_id: str, user_id: str | None = None
    ) -> None:  # pragma: no cover - 不会走到
        raise AssertionError("取消路径不应保存 run 行")

    host = WakeupHost(
        aget_session=_aget_session,
        asave_run=_asave_run,
        afinalize_run=partial(finalize_for_session, session, _asave_run),
        runner=lambda: None,
        workflow_id="wf-wakeup",
        workflow_name="OrchestrationWorkflow",
    )

    with pytest.raises(asyncio.CancelledError):
        await wakeup_module._atrigger(host, SESSION, only_if_idle=True, source="ingest")

    # 占位未泄漏：会话未被这条标记占住；邮件也未被确认，仍可由后续路径消费。
    assert session_activity.is_active(SESSION) is False
    assert [item.state for item in await _pending()] == [MailboxState.pending]
    # 预置根本没写进去：收口是空操作，不留任何 run 行。
    assert session.runs == []


@pytest.mark.asyncio
async def test_orphan_precreated_row_finalized_when_cancel_hits_save():
    """取消恰好落在预置行的保存上：行已写进会话但没人驱动，best-effort 收口为 error。

    不收口的话它会永久停在 ``running``（``finalize_run_row`` 只由 ``_adrive`` 调用，而驱动
    任务从未提交）。
    """
    await _enqueue(_message())
    session = _Session()

    async def _aget_session(*, session_id: str) -> Any:
        return session

    saved = {"count": 0}

    async def _asave_run(
        run: Any, *, session_id: str, user_id: str | None = None
    ) -> None:
        # 预置写入时就先 upsert（行已进会话），随后让保存被取消：行停在 running 且没有
        # 驱动任务会收口它。收口那一次保存（第二次）正常完成，以观察 best-effort 收口。
        session.upsert_run(run)
        saved["count"] += 1
        if saved["count"] == 1:
            raise asyncio.CancelledError

    host = WakeupHost(
        aget_session=_aget_session,
        asave_run=_asave_run,
        afinalize_run=partial(finalize_for_session, session, _asave_run),
        runner=lambda: None,
        workflow_id="wf-wakeup",
        workflow_name="OrchestrationWorkflow",
    )

    with pytest.raises(asyncio.CancelledError):
        await wakeup_module._atrigger(host, SESSION, only_if_idle=True, source="ingest")

    assert session_activity.is_active(SESSION) is False
    assert [item.state for item in await _pending()] == [MailboxState.pending]
    # 孤儿行不留 running：best-effort 收口写入 error 与可识别的原因文本。
    assert [run.status for run in session.runs] == [RunStatus.error]
    assert "未提交驱动任务" in (session.runs[0].content or "")


@pytest.mark.asyncio
async def test_cancel_during_offloaded_precreate_finalizes_committed_orphan():
    """取消落在同步 DB 的**线程写入**上：收口必须晚于写入提交，不留永久 RUNNING 行。

    回归场景（review 复现）：``asave_workflow_run`` 把 ``Workflow.save_run`` 放进工作
    线程后，取消只停止等待、不停止线程。旧实现里唤醒的取消清理会立即读库、按"行不
    存在"无操作返回，随后线程才提交 RUNNING 行——占用已释放、没有驱动任务，该行永久
    停在 running。门面保证取消先等写入落地，故这里的收口能读到并改写该行。
    """
    await _enqueue(_message())
    session = _Session()
    started = threading.Event()
    release = threading.Event()

    class _BlockingSaveWorkflow:
        """走 ``asave_workflow_run`` 的真实同步 DB 分支；首个 save_run 阻塞到放行。"""

        def __init__(self) -> None:
            self.db = InMemoryDb()
            self.store_media = False
            self.media_storage = None
            self.saves = 0

        def save_run(self, run, *, session_id, user_id=None, run_index=None) -> None:
            self.saves += 1
            if self.saves == 1:
                started.set()
                assert release.wait(timeout=5), "测试未放行工作线程"
            session.upsert_run(run)
            session.save_count += 1

    workflow = _BlockingSaveWorkflow()

    async def _aget_session(*, session_id: str) -> Any:
        return session

    host = WakeupHost(
        aget_session=_aget_session,
        asave_run=partial(asave_workflow_run, workflow),
        afinalize_run=partial(
            finalize_for_session, session, partial(asave_workflow_run, workflow)
        ),
        runner=lambda: None,
        workflow_id="wf-wakeup",
        workflow_name="OrchestrationWorkflow",
    )
    task = asyncio.create_task(
        wakeup_module._atrigger(host, SESSION, only_if_idle=True, source="ingest")
    )
    assert await asyncio.to_thread(started.wait, 5)
    task.cancel()
    await asyncio.sleep(0.05)
    # 取消已送达但写入仍在线程里：此时读库确实看不到行（旧实现的收口就停在这里）。
    assert session.runs == []
    assert not task.done()
    release.set()

    with pytest.raises(asyncio.CancelledError):
        await task

    # 写入提交后收口生效：不留 running 孤儿行，占用已释放，邮件未被确认。
    assert session_activity.is_active(SESSION) is False
    assert [run.status for run in session.runs] == [RunStatus.error]
    assert "未提交驱动任务" in (session.runs[0].content or "")
    assert [item.state for item in await _pending()] == [MailboxState.pending]


@pytest.mark.asyncio
async def test_drive_task_submitted_before_confirming_mail(monkeypatch):
    """顺序约束：确认（mark_processed）必须排在提交驱动任务**之后**。

    反过来的话，外部给收尾段设的超时/调用方取消只要落在确认那个 await 上，就会出现"邮件已
    processed、却没有任何 run 会消费它"的丢信（内容只留在没人驱动的预置行里），同时那行永久
    停在 running。提交在前则最坏落在确认上时驱动任务已在跑。
    """
    await _enqueue(_message())
    session = _Session()
    observed: list[int] = []

    async def _confirm(message_ids, run_id, *, group_name=""):  # noqa: ANN001 - 与包内签名一致
        observed.append(len(wakeup_module._wakeup_tasks))

    monkeypatch.setattr(wakeup_module, "confirm_delivery", _confirm)

    decision = await wakeup_module._atrigger_inner(
        _host(session), SESSION, only_if_idle=True, source="ingest"
    )

    assert decision.triggered is True
    # 确认发生时驱动任务已在强引用集合中 ⇒ 提交确实先于确认。
    assert observed == [1]
    await _drain_tasks()


@pytest.mark.asyncio
async def test_cancel_on_confirm_still_drives_run(monkeypatch):
    """取消落在确认那一步：驱动任务已被提交，内容随它的 input 交付、行由它收口。

    这是本顺序修复要否掉的两条后果：既不会"邮件已确认却没人消费"（丢信），也不会留下永久
    running 的孤儿行。
    """
    await _enqueue(_message(content="任务结果正文"))
    session = _Session()
    recorder: list[dict[str, Any]] = []
    events = [SimpleNamespace(event="WorkflowCompleted", content="done")]

    async def _confirm(message_ids, run_id, *, group_name=""):  # noqa: ANN001 - 与包内签名一致
        raise asyncio.CancelledError

    monkeypatch.setattr(wakeup_module, "confirm_delivery", _confirm)

    with pytest.raises(asyncio.CancelledError):
        await wakeup_module._atrigger_inner(
            _host(session, events=events, recorder=recorder),
            SESSION,
            only_if_idle=True,
            source="ingest",
        )

    # 驱动任务没有随取消消失：它按预置的 run_id 与渲染文本跑完，并收口 run 行。
    await _drain_tasks()
    assert len(recorder) == 1
    assert recorder[0]["input"] == "收到异步任务的执行结果：任务结果正文"
    assert session.runs[0].status.value == RunStatus.completed.value
    # 占位归驱动任务所有并由它释放（"未提交"分支不得抢着释放）。
    assert session_activity.is_active(SESSION) is False


# ---------------------------------------------------------------------------
# 驱动收口
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_driver_finalizes_interrupted_run_as_error():
    """驱动未收到终态事件（被提前中断）时把 run 行收口为 error。"""
    await _enqueue(_message())
    session = _Session()
    await _precreate(session, "run-interrupted")
    host = _host(session, events=[])

    await wakeup_module._adrive(
        host,
        session_id=SESSION,
        run_id="run-interrupted",
        input_text="输入",
        user_id="u-1",
        source="ingest",
    )

    assert session.runs[0].status.value == RunStatus.error.value
    assert "提前中断" in (session.runs[0].content or "")


@pytest.mark.asyncio
async def test_driver_finalizes_failed_run_as_error():
    """驱动抛异常时收口为 error 并保留原因。"""
    await _enqueue(_message())
    session = _Session()
    await _precreate(session, "run-failed")
    host = _host(session, error=RuntimeError("run boom"))

    await wakeup_module._adrive(
        host,
        session_id=SESSION,
        run_id="run-failed",
        input_text="输入",
        user_id="u-1",
        source="ingest",
    )

    assert session.runs[0].status.value == RunStatus.error.value
    assert "run boom" in (session.runs[0].content or "")


@pytest.mark.asyncio
async def test_driver_never_raises_from_finalize(monkeypatch):
    """收口本身失败也不外抛（占用释放不能因此被跳过）。"""
    session = _Session()
    # 必须有可收口的 run 行：否则 finalize 是空操作，根本走不到"保存失败"那一步。
    await _precreate(session, "run-x")
    session_activity.mark_active(SESSION, "run-x")
    host = _host(session, save_error=RuntimeError("save down"), events=[])

    await wakeup_module._adrive(
        host,
        session_id=SESSION,
        run_id="run-x",
        input_text="输入",
        user_id=None,
        source="ingest",
    )

    assert session_activity.active_run_ids(SESSION) == ()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "paused_event",
    [
        "StepPaused",
        "StepExecutorPaused",
        "StepOutputReview",
        "RouterPaused",
        "ConditionPaused",
    ],
)
async def test_driver_keeps_paused_occupancy_after_hitl_pause(
    monkeypatch, paused_event
):
    """HITL 暂停收尾必须保留会话占用：工作流退出钩子写入的 paused 标记不能被驱动收尾删掉。"""
    session = _Session()
    await _precreate(session, "run-paused")
    session_activity.mark_active(SESSION, "run-paused")
    # 模拟工作流退出钩子已按 paused 归还执行权（``release_active(paused=True)``）。
    session_activity.release_active("run-paused", paused=True)

    completed: list[tuple[str, RunStatus, int | None]] = []

    async def _record_complete(
        run_id: str, status: RunStatus, *, retention: int | None = None
    ) -> None:
        completed.append((run_id, status, retention))

    monkeypatch.setattr(wakeup_module, "acomplete_run", _record_complete)
    host = _host(
        session,
        events=[SimpleNamespace(event=paused_event, run_id="run-paused")],
    )

    await wakeup_module._adrive(
        host,
        session_id=SESSION,
        run_id="run-paused",
        input_text="输入",
        user_id="u-1",
        source="ingest",
    )

    # 前台执行循环以 step 级暂停事件收尾（没有 WorkflowPaused），仍须按 paused 收口。
    assert session.runs[0].status.value == RunStatus.paused.value
    assert completed == [("run-paused", RunStatus.paused, None)]
    # 暂停会话仍在等待人工介入：占用标记保留，不能被后续入站触发判成空闲。
    assert session_activity.is_active(SESSION) is True
    assert session_activity.active_run_ids(SESSION) == ("run-paused",)


@pytest.mark.asyncio
async def test_driver_ignores_child_workflow_terminal_events(monkeypatch):
    """内联 post-run 子工作流的暂停终态不得覆盖父级唤醒 run 的事件流状态。"""
    session = _Session()
    await _precreate(session, "run-parent")
    session_activity.mark_active(SESSION, "run-parent")

    completed: list[tuple[str, RunStatus, int | None]] = []

    async def _record_complete(
        run_id: str, status: RunStatus, *, retention: int | None = None
    ) -> None:
        completed.append((run_id, status, retention))

    monkeypatch.setattr(wakeup_module, "acomplete_run", _record_complete)
    host = _host(
        session,
        events=[
            # 未指定 run_id 的事件由测试宿主补成本轮 run（模拟父 run 已完成）。
            SimpleNamespace(event="WorkflowCompleted", content="父 run 终稿"),
            # post-run 子工作流随后暂停：它有自己的 run_id，不能改变父 run 的收口状态。
            SimpleNamespace(event="WorkflowPaused", run_id="post-run-child"),
        ],
    )

    await wakeup_module._adrive(
        host,
        session_id=SESSION,
        run_id="run-parent",
        input_text="输入",
        user_id="u-1",
        source="ingest",
    )

    assert session.runs[0].status.value == RunStatus.completed.value
    assert completed == [("run-parent", RunStatus.completed, None)]
    assert session_activity.is_active(SESSION) is False


# ---------------------------------------------------------------------------
# 入站端点接入
# ---------------------------------------------------------------------------


def test_ingest_schedules_wakeup_without_blocking_response(monkeypatch):
    """入站 message + trigger_new_run 时以脱离请求的方式触发唤醒（以 orchestrator 为宿主），
    202 语义不受影响。"""
    triggered: list[str] = []
    orchestrator = SimpleNamespace(session_id=SESSION)

    async def _wakeup(host: Any, session_id: str) -> Any:
        triggered.append(session_id)
        assert host is orchestrator
        return SimpleNamespace(triggered=True, reason="triggered")

    # 直接替掉包内唤醒入口（api 以 ``wakeup.trigger_from_ingest`` 调用同一模块属性）。
    monkeypatch.setattr(wakeup_module, "trigger_from_ingest", _wakeup)

    async def _scanner(content: str) -> dict[str, Any]:
        return {"safe": True, "issues": []}

    app = FastAPI()
    app.include_router(
        get_agent_mailbox_router(scanner=_scanner, orchestrator=orchestrator)
    )

    with TestClient(app) as client:
        response = client.post(
            INGEST_PATH,
            json={
                "message_id": "m-1",
                "session_id": SESSION,
                "envelope_type": "message",
                "content": "内容",
            },
        )

    assert response.status_code == 202
    assert triggered == [SESSION]


def test_ingest_scheduling_failure_does_not_affect_response(monkeypatch):
    """唤醒抛异常时投递仍返回 202（触发失败不影响投递结论）。"""

    async def _wakeup(host: Any, session_id: str) -> Any:
        raise RuntimeError("wakeup boom")

    monkeypatch.setattr(wakeup_module, "trigger_from_ingest", _wakeup)

    async def _scanner(content: str) -> dict[str, Any]:
        return {"safe": True, "issues": []}

    app = FastAPI()
    app.include_router(
        get_agent_mailbox_router(
            scanner=_scanner, orchestrator=SimpleNamespace(session_id=SESSION)
        )
    )

    with TestClient(app) as client:
        response = client.post(
            INGEST_PATH,
            json={
                "message_id": "m-1",
                "session_id": SESSION,
                "envelope_type": "message",
                "content": "内容",
            },
        )

    assert response.status_code == 202
    assert response.json()["action"] == "accepted"


def test_ingest_without_orchestrator_does_not_wake_up(monkeypatch):
    """未注入 orchestrator 时不做唤醒（行为与引入本能力前一致）。"""
    triggered: list[str] = []

    async def _wakeup(host: Any, session_id: str) -> Any:
        triggered.append(session_id)
        return SimpleNamespace(triggered=True, reason="triggered")

    monkeypatch.setattr(wakeup_module, "trigger_from_ingest", _wakeup)

    async def _scanner(content: str) -> dict[str, Any]:
        return {"safe": True, "issues": []}

    app = FastAPI()
    app.include_router(get_agent_mailbox_router(scanner=_scanner))

    with TestClient(app) as client:
        response = client.post(
            INGEST_PATH,
            json={
                "message_id": "m-1",
                "session_id": SESSION,
                "envelope_type": "message",
                "content": "内容",
            },
        )

    assert response.status_code == 202
    assert triggered == []


def test_ingest_steer_or_disabled_trigger_does_not_wake_up(monkeypatch):
    """``steer`` 与 ``trigger_new_run=false`` 的投递都不触发唤醒。"""
    triggered: list[str] = []

    async def _wakeup(host: Any, session_id: str) -> Any:
        triggered.append(session_id)
        return SimpleNamespace(triggered=True, reason="triggered")

    monkeypatch.setattr(wakeup_module, "trigger_from_ingest", _wakeup)

    async def _scanner(content: str) -> dict[str, Any]:
        return {"safe": True, "issues": []}

    app = FastAPI()
    app.include_router(
        get_agent_mailbox_router(
            scanner=_scanner, orchestrator=SimpleNamespace(session_id=SESSION)
        )
    )

    with TestClient(app) as client:
        steer = client.post(
            INGEST_PATH,
            json={
                "message_id": "s-1",
                "session_id": SESSION,
                "envelope_type": "steer",
            },
        )
        disabled = client.post(
            INGEST_PATH,
            json={
                "message_id": "m-off",
                "session_id": SESSION,
                "envelope_type": "message",
                "content": "内容",
                "trigger_new_run": False,
            },
        )

    assert steer.status_code == 202
    assert disabled.status_code == 202
    assert triggered == []


@pytest.mark.asyncio
async def test_trigger_from_ingest_applies_direct_worker_gate():
    """入站入口同样走唤醒门禁：宿主的会话最近一轮路由为直连时，平台消息不唤醒。"""
    await _enqueue(_platform_message(message_id="m-qa"))

    class _Orchestrator:
        id = "wf-wakeup"
        name = "OrchestrationWorkflow"

        def __init__(self) -> None:
            self.session = _session_with_route(True)

        async def aget_session(self, *, session_id: str) -> Any:
            return self.session

        async def asave_run(
            self, run: Any, *, session_id: str, user_id: str | None = None
        ) -> None:
            self.session.upsert_run(run)
            self.session.save_count += 1

        def deep_copy(self):  # pragma: no cover - 门禁命中时不应取执行入口
            raise AssertionError("直连会话中的平台消息不得触发新一轮 run")

    orchestrator = _Orchestrator()
    decision = await trigger_from_ingest(orchestrator, SESSION)

    assert (decision.triggered, decision.reason) == (
        False,
        "direct_worker_platform_message_ignored",
    )
    # 会话里只多了那条预置的路由历史行，没有为本邮件预置 run 行。
    assert len(orchestrator.session.runs) == 1
    assert await _pending() == []


@pytest.mark.asyncio
async def test_trigger_from_ingest_uses_deep_copy_runner():
    """入站入口用 ``deep_copy()`` 的执行入口（副本隔离），且判定异常被遏制。"""
    await _enqueue(_message())

    class _Orchestrator:
        id = "wf-wakeup"
        name = "OrchestrationWorkflow"

        def __init__(self) -> None:
            self.session = _Session()
            self.copied = 0
            self.ran: list[dict[str, Any]] = []

        async def aget_session(self, *, session_id: str) -> Any:
            return self.session

        async def asave_run(
            self, run: Any, *, session_id: str, user_id: str | None = None
        ) -> None:
            self.session.upsert_run(run)
            self.session.save_count += 1

        def deep_copy(self):
            self.copied += 1
            outer = self

            class _Copy:
                id = outer.id
                name = outer.name

                def arun(self, **kwargs: Any) -> Any:
                    outer.ran.append(kwargs)

                    async def _stream():
                        yield SimpleNamespace(
                            event="WorkflowCompleted",
                            content="ok",
                            run_id=kwargs["run_id"],
                        )

                    return _stream()

            return _Copy()

    orchestrator = _Orchestrator()
    decision = await trigger_from_ingest(orchestrator, SESSION)

    assert decision.triggered is True
    await _drain_tasks()
    assert orchestrator.copied == 1
    assert orchestrator.ran[0]["run_id"] == decision.run_id
