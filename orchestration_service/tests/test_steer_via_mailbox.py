# coding=utf-8
"""steer 经 mailbox 承载后的行为回归单测。

覆盖：T1/T2 注入与语义包装 / 模型已给最终回答时不被丢弃 / 拉取正文使用消费方 run 标识 /
**只凭会话标识即可投递** / **无 steer 信封时不回源拉取（信号驱动）** / ``run_mode`` 门禁矩阵 /
拉取失败归还租约 / HITL 暂停→恢复后的注入顺序 / ``UserSteerMessageEvent`` 字段形状与落库恢复 /
``AgentMailboxDeliveredEvent`` 字段形状、体积与落库恢复。
"""

from __future__ import annotations

import os
import sys

import httpx
import pytest
from agno.models.message import Message
from agno.run.agent import CustomEvent

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)
_TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
if _TESTS_DIR not in sys.path:
    sys.path.insert(0, _TESTS_DIR)

from mailbox_testkit import (  # noqa: E402
    AGENT_RUN_ID,
    LOOP_SESSION_ID,
    MAIN_AGENT_ID,
    SESSION_ID,
    WORKER_AGENT_ID,
    WORKFLOW_RUN_ID,
    MailboxTestModel,
    build_run_output,
    drive,
    install_empty_qa_backend,
    install_qa_backend,
    new_store_engine,
)

from agent_mailbox import store  # noqa: E402
from agent_mailbox.inject import STEER_LLM_PREFIX  # noqa: E402
from agent_mailbox.schema import (  # noqa: E402
    AGENT_MAILBOX_DELIVERED_CUSTOM_EVENT,
    DEFAULT_MAILBOX_SOURCE,
    AgentMailboxDeliveredEvent,
    EnvelopeType,
    MailboxEnvelope,
    MailboxState,
    UserSteerMessageEvent,
)
from workflow.event_storage_filter import EventStorageFilterMixin  # noqa: E402


@pytest.fixture(autouse=True)
def setup_store():
    engine = new_store_engine()
    assert store.configure_engine(engine) is True
    yield engine
    store.configure_engine(None)


@pytest.fixture(autouse=True)
def stub_qa_backend(monkeypatch):
    """默认安装"无待处理干预"的 QA 后端替身。

    steer 拉取由认领到的 steer 信封触发，因此只有确实投递了 steer 信封的用例才会回源；
    该替身挡住"用例投递了 steer 却忘了安装后端"时对真实 QA 地址的请求，用例内部再调用
    ``install_qa_backend`` 会覆盖它。
    """
    return install_empty_qa_backend(monkeypatch)


def _steer(message_id: str, session_id: str = SESSION_ID) -> MailboxEnvelope:
    """steer 信封：只承载"存在待处理用户干预"，不携带正文。"""
    return MailboxEnvelope(
        message_id=message_id,
        envelope_type=EnvelopeType.steer,
        session_id=session_id,
        source="qa_backend",
    )


def _message(message_id: str, content: str, session_id: str = SESSION_ID) -> MailboxEnvelope:
    return MailboxEnvelope(
        message_id=message_id,
        envelope_type=EnvelopeType.message,
        session_id=session_id,
        source=DEFAULT_MAILBOX_SOURCE,
        content=content,
    )


def _model(script: list[dict]) -> MailboxTestModel:
    model = MailboxTestModel()
    model.script = script
    return model


def _arrive_mid_run(model: MailboxTestModel, *envelopes: MailboxEnvelope) -> None:
    """让邮件在首轮模型调用期间到达（T0 已排空之后，模拟运行中投递）。

    Args:
        model: 测试模型。
        envelopes: 待投递的邮件信封。
    """

    async def _on_call(index: int) -> None:
        if index == 0:
            for envelope in envelopes:
                await store.enqueue(envelope)

    model.on_call = _on_call


async def _state_of(message_id: str) -> MailboxState:
    pending = await store.peek(session_id=SESSION_ID, limit=20)
    for item in pending:
        if item.message_id == message_id:
            return item.state
    return MailboxState.processed  # 已确认处理的邮件不再出现在待处理集合里


def _steer_event(events: list) -> UserSteerMessageEvent | None:
    for event in events:
        if isinstance(event, UserSteerMessageEvent):
            return event
    return None


def _delivered_event(events: list) -> AgentMailboxDeliveredEvent | None:
    for event in events:
        if isinstance(event, AgentMailboxDeliveredEvent):
            return event
    return None


# ---------------------------------------------------------------------------
# 拉取、注入与语义包装
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_steer_pull_uses_consumer_run_and_injects_with_prefix(monkeypatch):
    """T1 注入 scan：拉取参数用消费方 run 标识，注入文本带语义包装，事件保留原文。"""
    monkeypatch.setenv("WEB_PLATFORM_TOKEN", "test-token")
    calls = install_qa_backend(
        monkeypatch,
        responses=[[{"content": "优先跑回归"}, {"content": "再看日志"}]],
    )
    model = _model([{"tool_calls": True}, {}])
    _arrive_mid_run(model, _steer("st-1"))

    events = await drive(model, build_run_output())

    # 拉取参数：会话标识去掉 :loop 后缀，run_id 为 workflow run 标识，agent_id 为消费方。
    # 拉取由认领到的 steer 信封触发：该信封在 T1 前的 drain 被认领，故只此一次调用。
    # 请求经传输层发出：地址由 ``WEB_PLATFORM_BASE_URL`` 拼出、鉴权头由传输层解析、
    # 超时预算是端点自己收紧的 2s。
    assert len(calls) == 1
    assert calls[0]["method"] == "GET"
    assert calls[0]["url"] == (
        f"{os.environ['WEB_PLATFORM_BASE_URL']}/agent/context-messages/consume"
    )
    assert calls[0]["params"] == {
        "session_id": SESSION_ID,
        "run_id": WORKFLOW_RUN_ID,
        "agent_id": MAIN_AGENT_ID,
    }
    assert calls[0]["headers"]["Authorization"] == "Token test-token"
    assert calls[0]["timeout"] == httpx.Timeout(2.0)

    # 注入 messages 的文本带语义包装前缀，且位于 tool(result) 之后、逐条独立成条。
    second_turn = model.messages_seen[1]
    tool_index = second_turn.index("tool-result")
    assert second_turn[tool_index + 1] == f"{STEER_LLM_PREFIX}优先跑回归"
    assert second_turn[tool_index + 2] == f"{STEER_LLM_PREFIX}再看日志"

    # 事件记录用户原始输入（不含包装）。
    steer_event = _steer_event(events)
    assert steer_event is not None
    assert steer_event.payload == {"steer_messages": ["优先跑回归", "再看日志"]}


@pytest.mark.asyncio
async def test_steer_envelope_is_confirmed_after_injection(monkeypatch):
    """steer 记录在注入后经 checkpoint 屏障确认处理（恰好一次）。"""
    install_qa_backend(monkeypatch, responses=[[{"content": "干预"}], []])
    await store.enqueue(_steer("st-1"))
    model = _model([{"tool_calls": True}, {}])

    async def _noop_checkpoint(model_response) -> None:
        return None

    await drive(model, build_run_output(), after_tool_results=_noop_checkpoint)

    assert await _state_of("st-1") is MailboxState.processed


@pytest.mark.asyncio
async def test_steer_not_dropped_when_model_already_answered(monkeypatch):
    """T2：模型本轮已给出最终回答时，steer 仍被注入并重新生成。"""
    install_qa_backend(monkeypatch, responses=[[{"content": "改一下方向"}]])
    model = _model([{}])
    _arrive_mid_run(model, _steer("st-1"))

    events = await drive(model, build_run_output())

    assert model.calls == 2
    assert model.messages_seen[1][-1] == f"{STEER_LLM_PREFIX}改一下方向"
    assert _steer_event(events) is not None


@pytest.mark.asyncio
async def test_no_pull_when_no_steer_envelope(monkeypatch):
    """mailbox 没有 steer 记录时不访问 QA 后端（steer 拉取由通知记录触发）。

    信号驱动：投递方在用户提交干预时投递的 `steer` 通知信封是干预生效的**硬前提**；
    没有信封就不回源，因此投递方漏投通知 = 干预端到端静默失效且无报错
    （契约见 ``docs/agent-mailbox-api-guide.md`` 第 4 节）。
    """
    calls = install_qa_backend(monkeypatch, responses=[[{"content": "不该被拉取"}]])
    await store.enqueue(_message("m1", "外部通知"))
    model = _model([{"tool_calls": True}, {}])

    events = await drive(model, build_run_output())

    assert calls == []
    assert _steer_event(events) is None
    assert _delivered_event(events) is not None
    # m1 已注入但未经过 checkpoint 屏障：延迟确认下停在 claimed，等下一轮 T0 对账。
    assert await _state_of("m1") is MailboxState.claimed


@pytest.mark.asyncio
async def test_pull_failure_releases_steer_envelope(monkeypatch):
    """拉取正文失败时归还租约：信号不被消费，后续安全点可重试。"""
    calls = install_qa_backend(monkeypatch, fail=True)
    await store.enqueue(_steer("st-1"))
    model = _model([{"tool_calls": True}])

    events = await drive(model, build_run_output())

    assert calls, "应确实发起了拉取"
    assert events == []
    assert await _state_of("st-1") is MailboxState.pending


@pytest.mark.asyncio
async def test_resumed_run_injects_steer_after_tool_result(monkeypatch):
    """HITL 暂停→恢复：恢复后的安全点消费 steer，注入顺序位于 tool(result) 之后。"""
    install_qa_backend(monkeypatch, responses=[[{"content": "恢复后的干预"}]])

    # 第一段：运行中投递的 steer 在本轮模型调用期间到达；工具批次将因 HITL 暂停，不消费。
    paused_model = _model([{"tool_calls": True}])
    paused_model.emit_tool_result = False
    paused_model.hitl_flags = {"requires_confirmation": True}
    _arrive_mid_run(paused_model, _steer("st-1"))
    await drive(paused_model, build_run_output())
    assert await _state_of("st-1") is MailboxState.pending

    # 第二段：恢复后 tool(result) 已追加，此时消费 steer。
    resumed_messages = [
        Message(role="user", content="hi"),
        Message(role="assistant", content=None, tool_calls=[{"id": "call-1"}]),
        Message(role="tool", content="tool-result", tool_call_id="call-1"),
    ]
    resumed_model = _model([{"tool_calls": True}, {}])

    async def _noop_checkpoint(model_response) -> None:
        return None

    await drive(
        resumed_model,
        build_run_output(),
        messages=resumed_messages,
        after_tool_results=_noop_checkpoint,
    )

    contents = [str(message.content) for message in resumed_messages]
    # T0 在恢复流起点注入：位置紧随恢复时 messages 里已有的 tool(result)
    #（即暂停前落库的那条），配对完整。
    first_tool_index = contents.index("tool-result")
    assert contents[first_tool_index + 1] == f"{STEER_LLM_PREFIX}恢复后的干预"
    assert await _state_of("st-1") is MailboxState.processed


# ---------------------------------------------------------------------------
# run_mode 门禁
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("run_mode", "agent_id", "consume_steer", "consume_message"),
    [
        ("orchestrated", MAIN_AGENT_ID, True, True),
        ("orchestrated", WORKER_AGENT_ID, False, False),
        ("direct", WORKER_AGENT_ID, True, False),
        (None, WORKER_AGENT_ID, True, False),
        (None, MAIN_AGENT_ID, False, True),
    ],
)
@pytest.mark.asyncio
async def test_run_mode_gate_matrix(monkeypatch, run_mode, agent_id, consume_steer, consume_message):
    """按 run_mode / agent_id 判定允许消费的信封类型。"""
    install_qa_backend(monkeypatch, responses=[[{"content": "干预"}]])
    session_id = SESSION_ID if agent_id == MAIN_AGENT_ID else "worker-session"
    await store.enqueue(_steer("st-1", session_id=session_id))
    await store.enqueue(_message("m1", "外部通知", session_id=session_id))

    model = _model([{"tool_calls": True}, {}])
    run_response = build_run_output(
        run_mode=run_mode,
        agent_id=agent_id,
        session_id=f"{session_id}:loop",
    )
    await drive(model, run_response)

    # 延迟确认下"被消费"的形态是 claimed（已注入待屏障）而非 pending；
    # 无权消费的信封保持 pending（从未被认领）。
    states = {
        item.message_id: item.state
        for item in await store.peek(session_id=session_id, limit=20)
    }
    assert (states.get("st-1") is MailboxState.pending) is (not consume_steer)
    assert (states.get("m1") is MailboxState.pending) is (not consume_message)


# ---------------------------------------------------------------------------
# 事件契约与落库恢复
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_delivered_event_shape_and_size_bounds(monkeypatch):
    """投递事件：content 为 None、摘要放 payload、不含邮件正文、字符串化为空串。"""
    await store.enqueue(_message("m1", "很长的正文" * 50))
    model = _model([{}])

    events = await drive(model, build_run_output())

    delivered = _delivered_event(events)
    assert delivered is not None
    assert delivered.custom_event == AGENT_MAILBOX_DELIVERED_CUSTOM_EVENT
    assert delivered.content is None
    assert str(delivered) == ""
    payload = delivered.payload or {}
    assert payload["count"] == 1
    assert payload["items"][0]["message_id"] == "m1"
    assert payload["items"][0]["envelope_type"] == "message"
    # 体积受限：载荷不随正文增长。
    assert "很长的正文" not in str(payload)
    assert len(payload["items"]) == 1


def test_steer_event_restore_keeps_payload():
    """落库二次反序列化后，steer 事件字段不丢。"""
    raw = CustomEvent(
        custom_event="UserSteerMessage",
        run_id=AGENT_RUN_ID,
        session_id=LOOP_SESSION_ID,
        payload={"steer_messages": ["a", "b"]},
    )

    restored = EventStorageFilterMixin._restore_custom_event_for_storage(raw)

    assert isinstance(restored, UserSteerMessageEvent)
    assert restored.custom_event == "UserSteerMessage"
    assert restored.payload == {"steer_messages": ["a", "b"]}
    assert restored.content is None
    assert restored.to_dict()["payload"] == {"steer_messages": ["a", "b"]}


def test_delivered_event_restore_keeps_payload():
    """落库二次反序列化后，投递事件字段不丢。"""
    summary = {"count": 1, "chars": 12, "steer_count": 0, "items": [{"message_id": "m1"}]}
    raw = CustomEvent(
        custom_event=AGENT_MAILBOX_DELIVERED_CUSTOM_EVENT,
        run_id=AGENT_RUN_ID,
        session_id=LOOP_SESSION_ID,
        payload=summary,
    )

    restored = EventStorageFilterMixin._restore_custom_event_for_storage(raw)

    assert isinstance(restored, AgentMailboxDeliveredEvent)
    assert restored.payload == summary
    assert restored.content is None
    assert restored.to_dict()["payload"] == summary


def test_unrelated_custom_event_is_left_untouched():
    """restore 分支不影响其他自定义事件。"""
    raw = CustomEvent(custom_event="SomethingElse", payload={"a": 1})

    assert EventStorageFilterMixin._restore_custom_event_for_storage(raw) is raw
