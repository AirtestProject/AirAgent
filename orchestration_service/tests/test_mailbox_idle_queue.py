# coding=utf-8
"""空闲会话邮件消费（模型层 T0：首次模型调用前排空）与投递事件落库单测。

覆盖：会话空闲期投递的邮件在下一次 run 的首次模型调用前被消费且只注入一次 /
运行中未消费的邮件留待下一次 run 的 T0 不丢失 / 预算外邮件归还租约不丢弃 /
认领后崩溃的邮件由租约过期回收重投 / 投递事件经落库-读出后字段完整。
"""

from __future__ import annotations

import json
import os
import sys

import pytest
from agno.run.agent import CustomEvent

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)
_TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
if _TESTS_DIR not in sys.path:
    sys.path.insert(0, _TESTS_DIR)

from mailbox_testkit import (  # noqa: E402
    SESSION_ID,
    MailboxTestModel,
    build_run_output,
    drive,
    install_qa_backend,
    new_store_engine,
)

from agent_mailbox import store  # noqa: E402
from agent_mailbox.response_stream import MailboxStreamHook  # noqa: E402
from agent_mailbox.schema import (  # noqa: E402
    DEFAULT_MAILBOX_SOURCE,
    AgentMailboxDeliveredEvent,
    EnvelopeType,
    MailboxEnvelope,
    MailboxState,
)
from workflow.event_storage_filter import EventStorageFilterMixin  # noqa: E402


@pytest.fixture(autouse=True)
def setup_store():
    engine = new_store_engine()
    assert store.configure_engine(engine) is True
    yield engine
    store.configure_engine(None)


def _message(message_id: str, content: str) -> MailboxEnvelope:
    return MailboxEnvelope(
        message_id=message_id,
        envelope_type=EnvelopeType.message,
        session_id=SESSION_ID,
        source=DEFAULT_MAILBOX_SOURCE,
        content=content,
    )


def _model(script: list[dict] | None = None) -> MailboxTestModel:
    model = MailboxTestModel()
    model.script = script or [{}]
    return model


async def _pending_states() -> dict[str, MailboxState]:
    return {
        item.message_id: item.state
        for item in await store.peek(session_id=SESSION_ID, limit=20)
    }


# ---------------------------------------------------------------------------
# T0：空闲邮件在下一次 run 的首次模型调用前消费
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_idle_session_message_is_consumed_before_first_model_call_once():
    """会话空闲期投递的邮件在下一次 run 的首次模型调用前被消费，且只消费一次。

    本 run 无工具批次（无 checkpoint 屏障），延迟确认下注入后停在 ``claimed``；
    第二段 run 的 messages 模拟历史重建（含上一轮注入的渲染文本），T0 对账
    确认后 mailbox 清空，且不会重复注入。
    """
    await store.enqueue(_message("m1", "空闲期投递的进度信息"))
    model = _model()

    events = await drive(model, build_run_output())

    assert "空闲期投递的进度信息" in model.messages_seen[0][-1]
    assert any(isinstance(event, AgentMailboxDeliveredEvent) for event in events)
    assert await _pending_states() == {"m1": MailboxState.claimed}

    # 该会话的下一次 run：T0 对账（渲染文本已在历史中）确认邮件，不再注入。
    from agno.models.message import Message

    again = _model()
    history_messages = [
        Message(role="user", content="hi"),
        Message(
            role="user", content="收到异步任务的执行结果：空闲期投递的进度信息"
        ),
    ]
    second_events = await drive(again, build_run_output(), messages=history_messages)
    assert again.calls == 1, "对账已确认，模型不应被额外唤醒"
    assert second_events == []
    assert await _pending_states() == {}


@pytest.mark.asyncio
async def test_mid_run_unconsumed_mail_survives_to_next_run():
    """run 运行期间到达、且该 run 未消费的邮件，留待下一次 run 的 T0 消费。"""
    await store.enqueue(_message("m1", "第一条"))
    first = _model()
    await drive(first, build_run_output())
    assert "第一条" in first.messages_seen[0][-1]

    # 模拟"运行中到达但该 run 未消费"：投递后没有任何 drain 触发（新模型、新 run）。
    await store.enqueue(_message("m2", "运行中到达的第二条"))

    second = _model()
    events = await drive(second, build_run_output())

    assert "运行中到达的第二条" in second.messages_seen[0][-1]
    assert "第一条" not in second.messages_seen[0][-1]
    # 延迟确认：两封都已注入、等待屏障（本 run 无 checkpoint），停在 claimed。
    assert await _pending_states() == {
        "m1": MailboxState.claimed,
        "m2": MailboxState.claimed,
    }
    assert any(isinstance(event, AgentMailboxDeliveredEvent) for event in events)


@pytest.mark.asyncio
async def test_idle_steer_arriving_before_run_keeps_semantics(monkeypatch):
    """空闲期到达的 steer 同样在 T0 消费：带语义包装注入且产出 steer 事件。"""
    from agent_mailbox.inject import STEER_LLM_PREFIX
    from agent_mailbox.schema import UserSteerMessageEvent

    calls = install_qa_backend(
        monkeypatch, responses=[[{"content": "空闲期的干预"}]]
    )
    await store.enqueue(
        MailboxEnvelope(
            message_id="st-1",
            envelope_type=EnvelopeType.steer,
            session_id=SESSION_ID,
            source="qa_backend",
        )
    )
    model = _model()

    events = await drive(model, build_run_output())

    assert calls, "T0 应发起 steer 正文拉取"
    assert model.messages_seen[0][-1] == f"{STEER_LLM_PREFIX}空闲期的干预"
    assert any(isinstance(event, UserSteerMessageEvent) for event in events)


@pytest.mark.asyncio
async def test_t0_skips_when_store_unavailable():
    """mailbox 不可用时 T0 跳过，不影响 run。"""
    store.configure_engine(None)
    model = _model()

    events = await drive(model, build_run_output())

    assert model.calls == 1
    assert events == []


@pytest.mark.asyncio
async def test_t0_skips_when_scope_unresolvable():
    """标识缺失（如缺 workflow run 标识）时不发起任何查询。"""
    await store.enqueue(_message("m1", "邮件"))
    model = _model()
    run_response = build_run_output()
    run_response.session_state = {"_session_extra_data": {"run_mode": "orchestrated"}}

    events = await drive(model, run_response)

    assert model.calls == 1
    assert events == []
    assert await _pending_states() == {"m1": MailboxState.pending}


@pytest.mark.asyncio
async def test_oversize_message_beyond_budget_is_released_not_lost(monkeypatch):
    """超出单次注入预算的邮件归还租约，不丢弃、不确认。

    迭代上限设 0：T0 注入预算内邮件后 run 直接收敛（INSERT-2 不再消费），
    才能观测到"超预算邮件停在 pending"。真实 run 中它会在下一个安全点
    作为新批次首条被注入（批次首条豁免规则），不会永久滞留。
    """
    monkeypatch.setenv("AGENT_MAILBOX_DRAIN_MAX_CHARS", "10")
    await store.enqueue(_message("m0", "第一篇会被注入，作为预算基准"))
    await store.enqueue(_message("m1", "第二篇超出预算" * 50))
    model = _model()
    monkeypatch.setattr(MailboxStreamHook, "max_extra_iterations", 0)

    events = await drive(model, build_run_output())

    assert "第一篇会被注入" in model.messages_seen[0][-1]
    assert "第二篇超出预算" not in model.messages_seen[0][-1]
    assert await _pending_states() == {
        "m0": MailboxState.claimed,
        "m1": MailboxState.pending,
    }


# ---------------------------------------------------------------------------
# 事件落库-读出
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_delivered_event_survives_storage_round_trip():
    """投递事件经落库-读出（dict → 通用 CustomEvent → restore）后字段完整。"""
    await store.enqueue(_message("m1", "外部通知"))
    model = _model()

    events = await drive(model, build_run_output())
    delivered = next(
        event for event in events if isinstance(event, AgentMailboxDeliveredEvent)
    )
    stored = json.loads(json.dumps(delivered.to_dict()))

    # agno 从 DB 反序列化自定义事件时会降级为通用 CustomEvent（只保留 event/custom_event
    # 与少量字段），payload 落在动态属性上——restore 分支负责按类字段还原。
    degraded = CustomEvent(
        custom_event=stored["custom_event"],
        run_id=stored.get("run_id"),
        session_id=stored.get("session_id"),
        payload=stored.get("payload"),
    )
    restored = EventStorageFilterMixin._restore_custom_event_for_storage(degraded)

    assert isinstance(restored, AgentMailboxDeliveredEvent)
    assert restored.custom_event == delivered.custom_event
    assert restored.payload == delivered.payload
    assert restored.content is None
    assert restored.to_dict()["payload"] == delivered.payload


# ---------------------------------------------------------------------------
# 回收与观测
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_crashed_claim_is_recovered_by_lease_expiry_at_next_run():
    """认领后崩溃（租约到期未确认）的邮件由后续 run 的 T0 回收重投，不丢失。

    注意 T0 对账先行：崩溃 run 从未持久化注入内容（当前 messages 里没有渲染
    文本），对账必须**不**确认，认领路径才能重投。
    """
    await store.enqueue(_message("m1", "认领后崩溃的邮件"))
    # 模拟另一个 pod 认领后崩溃：租约立刻过期。
    crashed = await store.claim(
        session_id=SESSION_ID, run_id="crashed-run", limit=5, lease_seconds_value=-1
    )
    assert [item.message_id for item in crashed] == ["m1"]

    model = _model()
    events = await drive(model, build_run_output())

    assert "认领后崩溃的邮件" in model.messages_seen[0][-1]
    # 延迟确认：本 run 无 checkpoint 屏障，重投后停在 claimed（待下一轮对账）。
    assert await _pending_states() == {"m1": MailboxState.claimed}
    assert any(isinstance(event, AgentMailboxDeliveredEvent) for event in events)


@pytest.mark.asyncio
async def test_stale_claim_observation_warns_and_is_throttled(monkeypatch):
    """长期未确认的认领被观测到并告警；重复调用按节流跳过。"""
    import agent_mailbox.sources as sources

    warnings: list[str] = []
    monkeypatch.setattr(sources, "log_warning", lambda message, *a, **k: warnings.append(str(message)))

    await store.enqueue(_message("m1", "长期未确认"))
    await store.claim(
        session_id=SESSION_ID, run_id="stuck-run", limit=5, lease_seconds_value=3600
    )

    first = await sources.warn_stale_claims(stale_after_seconds=0, min_interval_seconds=0)

    assert first == 1
    assert any("claimed but never confirmed" in message for message in warnings)
    assert any(SESSION_ID in message for message in warnings)

    # 节流：短时间内重复扫描直接跳过（避免每次 drain 都打一次全表扫描）。
    warnings.clear()
    second = await sources.warn_stale_claims(
        stale_after_seconds=0, min_interval_seconds=3600
    )
    assert second == 0
    assert warnings == []
