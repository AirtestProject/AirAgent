# coding=utf-8
"""异步任务通知邮件的"已处理"回报单测（``agent_mailbox.async_job_confirm``）。

覆盖三件事：

1. **筛选口径**：只有 ``source=async_task_callback`` 且 ``payload.job_id`` 非空的邮件被回报；
2. **fire-and-forget**：回报在后台任务里发出、失败只告警，确认（``processed``）本身不受影响；
3. **三条确认路径都带上项目组**：模型层 checkpoint 屏障（B1）、T0 对账（B2）与空闲唤醒
   （见 ``test_mailbox_wakeup.py``）；项目组本身怎么读由
   ``test_session_state_project.py`` 钉住。
"""

from __future__ import annotations

import asyncio
import os
import sys
from typing import Any

import pytest
from agno.models.message import Message
from sqlalchemy import select

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)
_TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
if _TESTS_DIR not in sys.path:
    sys.path.insert(0, _TESTS_DIR)

from mailbox_testkit import (  # noqa: E402
    MailboxTestModel,
    build_run_output,
    drive,
    new_store_engine,
)

from agent_mailbox import async_job_confirm as ack  # noqa: E402
from agent_mailbox import store  # noqa: E402
from agent_mailbox.schema import (  # noqa: E402
    DEFAULT_MAILBOX_SOURCE,
    EnvelopeType,
    MailboxEnvelope,
)
from agent_mailbox.sources import confirm_delivery  # noqa: E402

SESSION = "wf-session"
RUN_ID = "wf-run-1"
PROJECT = "prj1"


@pytest.fixture(autouse=True)
def setup_store():
    """每个用例一套全新的 SQLite 内存库，并清空回报任务集合。"""
    engine = new_store_engine()
    assert store.configure_engine(engine) is True
    ack._confirm_tasks.clear()
    yield engine
    ack._confirm_tasks.clear()
    store.configure_engine(None)


class _FakeAsyncJobs:
    """确认端点替身：记录调用，可选地模拟失败。"""

    def __init__(self, calls: list[tuple[str, str]], error: Exception | None) -> None:
        self._calls = calls
        self._error = error

    async def confirm_async_job(self, job_id: str, group_name: str) -> None:
        self._calls.append((job_id, group_name))
        if self._error is not None:
            raise self._error


class _FakeClient:
    """``WebApiClient`` 替身（只实现本用例用到的资源属性）。"""

    def __init__(self, calls: list[tuple[str, str]], error: Exception | None) -> None:
        self.async_jobs = _FakeAsyncJobs(calls, error)


@pytest.fixture
def ack_calls(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, str]]:
    """把回报用的平台客户端换成替身，返回调用记录。"""
    calls: list[tuple[str, str]] = []
    monkeypatch.setattr(
        "webapi.provider.get_default_webapi_client",
        lambda: _FakeClient(calls, None),
    )
    return calls


@pytest.fixture
def failing_ack(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, str]]:
    """让回报调用抛异常（验证"回报失败不影响确认"）。"""
    calls: list[tuple[str, str]] = []
    monkeypatch.setattr(
        "webapi.provider.get_default_webapi_client",
        lambda: _FakeClient(calls, RuntimeError("平台不可达")),
    )
    return calls


def _message(
    message_id: str = "m1",
    *,
    source: str = DEFAULT_MAILBOX_SOURCE,
    payload: dict[str, Any] | None = None,
) -> MailboxEnvelope:
    return MailboxEnvelope(
        message_id=message_id,
        envelope_type=EnvelopeType.message,
        session_id=SESSION,
        source=source,
        content="任务结果正文",
        payload=payload,
    )


async def _drain_confirm_tasks() -> None:
    """等待全部已提交的回报任务结束（fire-and-forget 的任务在测试里必须显式 drain）。"""
    while ack._confirm_tasks:
        await asyncio.gather(*list(ack._confirm_tasks), return_exceptions=True)


def _stored_state(message_id: str = "m1") -> str:
    """直读库中邮件的状态（``peek`` 只返回待处理邮件，看不到 ``processed``）。"""
    engine, messages, _ = store._require_tables()  # noqa: SLF001 - 测试内允许直读表
    with engine.begin() as conn:
        row = conn.execute(
            select(messages.c.state).where(messages.c.message_id == message_id)
        ).first()
    return str(row[0]) if row is not None else ""


# ---------------------------------------------------------------------------
# 确认后的回报（store + sources 层）
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_confirm_reports_async_task_notification(ack_calls):
    """异步任务通知首次确认后回报平台：job_id 与 group_name 都按口径取值。"""
    await store.enqueue(_message(payload={"job_id": "job-1"}))
    await store.claim(session_id=SESSION, run_id=RUN_ID, limit=10)

    await confirm_delivery(["m1"], RUN_ID, group_name=PROJECT)

    assert _stored_state() == "processed"
    await _drain_confirm_tasks()
    assert ack_calls == [("job-1", PROJECT)]


@pytest.mark.asyncio
async def test_repeated_confirm_does_not_report_twice(ack_calls):
    """重复确认（幂等重试）不产生第二次回报：回报只挂在"本次真正推进到 processed"上。"""
    await store.enqueue(_message(payload={"job_id": "job-1"}))
    await store.claim(session_id=SESSION, run_id=RUN_ID, limit=10)

    await confirm_delivery(["m1"], RUN_ID, group_name=PROJECT)
    await confirm_delivery(["m1"], RUN_ID, group_name=PROJECT)

    await _drain_confirm_tasks()
    assert ack_calls == [("job-1", PROJECT)]


@pytest.mark.asyncio
async def test_other_sources_are_not_reported(ack_calls):
    """只回报 ``source=async_task_callback``：其它来源（含 steer 信封）确认后不回报。"""
    await store.enqueue(
        _message("m1", source="qa_backend", payload={"job_id": "job-2"})
    )
    await store.enqueue(
        MailboxEnvelope(
            message_id="s1",
            envelope_type=EnvelopeType.steer,
            session_id=SESSION,
            source="qa_backend",
            payload={"job_id": "job-3"},
        )
    )
    await store.claim(session_id=SESSION, run_id=RUN_ID, limit=10)

    await confirm_delivery(["m1", "s1"], RUN_ID, group_name=PROJECT)

    assert _stored_state("m1") == "processed"
    assert _stored_state("s1") == "processed"
    await _drain_confirm_tasks()
    assert ack_calls == []


@pytest.mark.asyncio
async def test_missing_job_id_is_not_reported(ack_calls):
    """``payload`` 缺 ``job_id``（或取值为空 / 纯空白）时无从回报，确认照常生效。"""
    for index, payload in enumerate((None, {}, {"job_id": None}, {"job_id": "  "})):
        await store.enqueue(_message(f"m{index}", payload=payload))
    await store.claim(session_id=SESSION, run_id=RUN_ID, limit=10)

    await confirm_delivery([f"m{index}" for index in range(4)], RUN_ID, group_name=PROJECT)

    assert _stored_state("m0") == "processed"
    await _drain_confirm_tasks()
    assert ack_calls == []


@pytest.mark.asyncio
async def test_missing_group_name_skips_report(ack_calls):
    """项目组取不到时跳过回报（不编造），但**确认本身照常生效**。"""
    await store.enqueue(_message(payload={"job_id": "job-1"}))
    await store.claim(session_id=SESSION, run_id=RUN_ID, limit=10)

    await confirm_delivery(["m1"], RUN_ID, group_name="")

    assert _stored_state() == "processed"
    await _drain_confirm_tasks()
    assert ack_calls == []


@pytest.mark.asyncio
async def test_report_failure_does_not_affect_confirmation(failing_ack):
    """回报失败只记告警：确认已落库，调用方不因此收到异常。"""
    await store.enqueue(_message(payload={"job_id": "job-1"}))
    await store.claim(session_id=SESSION, run_id=RUN_ID, limit=10)

    await confirm_delivery(["m1"], RUN_ID, group_name=PROJECT)

    assert _stored_state() == "processed"
    await _drain_confirm_tasks()
    assert failing_ack == [("job-1", PROJECT)]


@pytest.mark.asyncio
async def test_same_job_reported_once_per_batch(ack_calls):
    """同一批确认中同一 ``job_id`` 的多封通知只回报一次（进度 + 完成通知的常见形态）。"""
    await store.enqueue(_message("m1", payload={"job_id": "job-1"}))
    await store.enqueue(_message("m2", payload={"job_id": "job-1"}))
    await store.claim(session_id=SESSION, run_id=RUN_ID, limit=10)

    await confirm_delivery(["m1", "m2"], RUN_ID, group_name=PROJECT)

    await _drain_confirm_tasks()
    assert ack_calls == [("job-1", PROJECT)]


# ---------------------------------------------------------------------------
# 模型层 checkpoint 屏障（B1）路径
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_checkpoint_confirm_reports_with_project_from_session_state(ack_calls):
    """真实模型循环：T0 注入 → 工具批次 checkpoint → 确认 → 回报带上 ``_project``。"""
    await store.enqueue(_message(payload={"job_id": "job-9"}))
    model = MailboxTestModel()
    model.script = [{"tool_calls": True}, {}]
    checkpoints: list[Any] = []

    async def _checkpoint(model_response: Any) -> None:
        checkpoints.append(model_response)

    await drive(
        model,
        build_run_output(extra_session_state={"_project": PROJECT}),
        after_tool_results=_checkpoint,
    )

    assert checkpoints, "屏障 B1 未触发（用例前提失效）"
    assert _stored_state() == "processed"
    await _drain_confirm_tasks()
    assert ack_calls == [("job-9", PROJECT)]


@pytest.mark.asyncio
async def test_checkpoint_confirm_without_project_reports_nothing(ack_calls):
    """会话状态缺 ``_project`` 时不回报（唤起路径与模型层的容错口径一致）。"""
    await store.enqueue(_message(payload={"job_id": "job-9"}))
    model = MailboxTestModel()
    model.script = [{"tool_calls": True}, {}]

    async def _checkpoint(model_response: Any) -> None:  # noqa: ARG001 - 只做屏障
        return None

    await drive(model, build_run_output(), after_tool_results=_checkpoint)

    assert _stored_state() == "processed"
    await _drain_confirm_tasks()
    assert ack_calls == []


@pytest.mark.asyncio
async def test_checkpoint_confirm_reports_nothing_for_plain_message(ack_calls):
    """``payload`` 无 ``job_id`` 的普通通知邮件确认后不回报（与来源无关地按标识判定）。"""
    await store.enqueue(_message(source="qa_backend"))
    model = MailboxTestModel()
    model.script = [{"tool_calls": True}, {}]

    async def _checkpoint(model_response: Any) -> None:  # noqa: ARG001 - 只做屏障
        return None

    await drive(
        model,
        build_run_output(extra_session_state={"_project": PROJECT}),
        after_tool_results=_checkpoint,
    )

    assert _stored_state() == "processed"
    await _drain_confirm_tasks()
    assert ack_calls == []


# ---------------------------------------------------------------------------
# 注入点不回报（回报只挂在"确认"上）
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_injection_without_confirm_does_not_report(ack_calls):
    """只注入、未经过任何持久化屏障时邮件仍是 ``claimed``，此时不回报。"""
    await store.enqueue(_message(payload={"job_id": "job-5"}))
    model = MailboxTestModel()
    model.script = [{}]

    await drive(model, build_run_output(extra_session_state={"_project": PROJECT}))

    # 已注入（模型看到了邮件），但没有 checkpoint 屏障 ⇒ 停在 claimed，未确认也未回报。
    assert "收到异步任务的执行结果（job_id：job-5）：任务结果正文" in model.messages_seen[0][-1]
    assert _stored_state() == "claimed"
    await _drain_confirm_tasks()
    assert ack_calls == []


@pytest.mark.asyncio
async def test_reconcile_path_reports_with_project(ack_calls):
    """T0 对账（B2）确认历史认领的邮件时同样回报，并带上项目组。"""
    await store.enqueue(_message(payload={"job_id": "job-8"}))
    await store.claim(session_id=SESSION, run_id="run-old", limit=10)

    model = MailboxTestModel()
    model.script = [{}]
    # 历史里已有该邮件的渲染文本 ⇒ 对账成立（认定上一轮的注入已持久化）。
    messages = [
        Message(role="user", content="hi"),
        Message(role="user", content="收到异步任务的执行结果（job_id：job-8）：任务结果正文"),
    ]

    await drive(
        model,
        build_run_output(extra_session_state={"_project": PROJECT}),
        messages=messages,
    )

    assert _stored_state() == "processed"
    await _drain_confirm_tasks()
    assert ack_calls == [("job-8", PROJECT)]
