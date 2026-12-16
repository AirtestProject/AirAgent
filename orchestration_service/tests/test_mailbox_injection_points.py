# coding=utf-8
"""模型层 mailbox 插入点（T0/T1/T2）单测。

走真实的 ``ResponseStreamMixin.aresponse_stream``，只脚本化模型与工具行为，覆盖：
T0 首次模型调用前注入（空闲期邮件首轮规划前可见、不付重生成成本）/ T1 工具批次后注入 /
T2 模型已给最终回答时的注入与重新生成 / 无邮件时正常收敛 / HITL 暂停分支不消费 /
``stop_after_tool_call`` 不触发守卫 / 额外迭代上限收敛且不消费 / drain 超时与异常
不阻塞 run / ``after_tool_results`` 仍被调用且异常不中断 run / 真实 checkpoint 回调
吞掉 run 行写入异常时不确认邮件 / 存储不可用时跳过 drain / 投递事件只在 drain 内产出。

测试 T1/T2 时用 ``on_call`` 在首轮模型调用期间投递邮件（模拟"run 已启动、T0 已排空
之后"才到达的运行中投递）；测试 T0 时在 ``drive`` 之前投递（模拟空闲期投递）。
"""

from __future__ import annotations

import os
import sys

import pytest
from agno.agent import Agent
from agno.agent._run import abuild_after_tool_results_callback
from agno.db.in_memory import InMemoryDb
from agno.models.message import Message
from agno.run.messages import RunMessages
from agno.session.agent import AgentSession

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)
_TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
if _TESTS_DIR not in sys.path:
    sys.path.insert(0, _TESTS_DIR)

from mailbox_testkit import (  # noqa: E402
    SESSION_ID,
    WORKFLOW_RUN_ID,
    MailboxTestModel,
    build_run_output,
    drive,
    new_store_engine,
)

from agent_mailbox import store  # noqa: E402
from agent_mailbox.response_stream import MailboxStreamHook  # noqa: E402
from mixin.response_stream_mixin import ResponseStreamContext  # noqa: E402
from agent_mailbox.schema import (  # noqa: E402
    DEFAULT_MAILBOX_SOURCE,
    AgentMailboxDeliveredEvent,
    EnvelopeType,
    MailboxEnvelope,
    MailboxState,
)


@pytest.fixture(autouse=True)
def setup_store():
    engine = new_store_engine()
    assert store.configure_engine(engine) is True
    yield engine
    store.configure_engine(None)


def _envelope(message_id: str, content: str, session_id: str = SESSION_ID) -> MailboxEnvelope:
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


async def _pending(limit: int = 20):
    return await store.peek(session_id=SESSION_ID, limit=limit)


async def _noop_checkpoint(model_response) -> None:
    """可用的 checkpoint 屏障替身：真实回调会同步 messages 并落库，这里代表成功。"""
    return None


@pytest.mark.asyncio
async def test_checkpoint_without_pending_mail_skips_readback(monkeypatch):
    """没有待确认邮件时仍执行 checkpoint，但不重读 run 行。"""
    from unittest.mock import AsyncMock

    from agent_mailbox.response_stream import _MailboxConfirmTracker

    model = _model([])
    checkpoint = AsyncMock()
    readback = AsyncMock(return_value=True)
    confirm = AsyncMock()
    monkeypatch.setattr(MailboxStreamHook, "_ais_checkpoint_persisted", readback)
    monkeypatch.setattr(
        MailboxStreamHook, "_aconfirm_pending_after_checkpoint", confirm
    )
    tracker = _MailboxConfirmTracker()
    hook = MailboxStreamHook(ResponseStreamContext(model, [], None, checkpoint))
    wrapped = hook._awrap_after_tool_results(
        checkpoint, tracker, WORKFLOW_RUN_ID, "", run_response=build_run_output()
    )

    await wrapped(None)
    checkpoint.assert_awaited_once_with(None)
    readback.assert_not_awaited()
    confirm.assert_not_awaited()

    # 同一个包装器后续有邮件时，仍必须经过写后校验再确认。
    tracker.note_injected(["pending-mail"])
    await wrapped(None)
    assert checkpoint.await_count == 2
    readback.assert_awaited_once()
    confirm.assert_awaited_once_with(tracker, WORKFLOW_RUN_ID, "")


async def _real_checkpoint_callback(
    run_response, messages: list[Message]
) -> tuple[InMemoryDb, object]:
    """构造 agno 真实 tool-batch checkpoint 回调及其内存 DB。

    回调闭包由 agno ``abuild_after_tool_results_callback`` 生成，Mixin 的屏障会从闭包
    中取 Agent/DB 做 run 行写后校验，因此本 helper 用真实 Agent + InMemoryDb 复现生产
    结构，而不是用无上下文的 no-op 替身。
    """
    db = InMemoryDb()
    agent = Agent(
        model=_model([]),
        db=db,
        checkpoint="tool-batch",
        telemetry=False,
        store_events=False,
    )
    session = AgentSession(
        session_id=SESSION_ID,
        agent_id=agent.id,
        user_id="u@x.com",
        session_data={},
        runs=[],
    )
    await agent.asave_session(session)
    callback = abuild_after_tool_results_callback(
        agent,
        run_response=run_response,
        session=session,
        run_messages=RunMessages(messages=messages),
    )
    assert callback is not None
    return db, callback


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


# ---------------------------------------------------------------------------
# T0：首次模型调用前注入
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_t0_injects_idle_mail_before_first_model_call():
    """邮件钩子可独立装配，空闲期邮件在本轮首次模型调用前注入。

    本 run 无工具批次（无 checkpoint 屏障），延迟确认下邮件停在 ``claimed``，
    由下一轮 run 的 T0 对账确认（见跨 run 用例）。
    """
    await store.enqueue(_envelope("m1", "空闲期投递的外部通知"))
    model = _model([{}])

    events = await drive(model, build_run_output())

    # 邮件出现在首轮模型调用可见的 messages 末尾（user 消息，逐条独立成条）。
    assert "空闲期投递的外部通知" in model.messages_seen[0][-1]
    assert any(isinstance(event, AgentMailboxDeliveredEvent) for event in events)
    assert [item.state for item in await _pending()] == [MailboxState.claimed]


@pytest.mark.asyncio
async def test_t0_avoids_regeneration_cost():
    """空闲期邮件在首轮注入后，模型直接给出回答即收敛，无需 T2 重生成。"""
    await store.enqueue(_envelope("m1", "空闲期投递的外部通知"))
    model = _model([{}])

    await drive(model, build_run_output())

    assert model.calls == 1, "邮件已随首轮注入，不应触发额外重生成"


@pytest.mark.asyncio
async def test_t0_consumption_is_exactly_once_across_runs():
    """T0 注入的邮件跨 run 恰好注入一次：下一轮 T0 对账确认（屏障 B2），不重复注入。

    第二段 run 的 messages 模拟"由会话历史重建"（含上一轮注入的渲染文本）：T0 对账
    以"渲染文本在场"为持久化证据把邮件确认掉，认领查询不会再看到它。
    """
    await store.enqueue(_envelope("m1", "空闲期投递的外部通知"))
    first = _model([{}])
    await drive(first, build_run_output())
    assert [item.state for item in await _pending()] == [MailboxState.claimed]

    second = _model([{}])
    second_messages = [
        Message(role="user", content="hi"),
        Message(role="user", content=f"收到异步任务的执行结果：空闲期投递的外部通知"),
    ]
    events = await drive(second, build_run_output(), messages=second_messages)

    assert second.calls == 1, "对账已确认，不应重复注入或额外唤醒模型"
    assert events == []
    assert [item.message_id for item in await _pending()] == []


@pytest.mark.asyncio
async def test_t0_crash_window_recovers_via_reconcile_miss_then_lease_expiry():
    """P1-1 崩溃窗口回归：上下文未持久化时对账不确认，租约到期后重投。

    第一段 run 注入但"未持久化"（第二段 messages 不含注入文本，模拟进程崩溃后
    历史重建拿不到该内容）：对账必须**不**确认（否则邮件永久丢失）；租约存续期内
    也不重复注入；租约过期（续租为负租约模拟到期）后由后续 run 重新认领重投。
    """
    await store.enqueue(_envelope("m1", "崩溃窗口内的邮件"))
    first = _model([{}])
    await drive(first, build_run_output())
    assert [item.state for item in await _pending()] == [MailboxState.claimed]

    # 第二段：历史不含注入文本 → 对账不确认；租约未到期 → 也不重投。
    second = _model([{}])
    events = await drive(second, build_run_output())
    assert second.calls == 1
    assert events == []
    assert [item.state for item in await _pending()] == [MailboxState.claimed]

    # 租约到期（续租模式写入过去的租约时间），第三段 run 重新认领并注入。
    await store.claim(
        message_ids=["m1"], run_id=WORKFLOW_RUN_ID, lease_seconds_value=-1
    )
    third = _model([{}])
    events = await drive(third, build_run_output())
    assert "崩溃窗口内的邮件" in third.messages_seen[0][-1]
    assert any(isinstance(event, AgentMailboxDeliveredEvent) for event in events)


@pytest.mark.asyncio
async def test_mid_run_unconsumed_mail_survives_to_next_run_t0():
    """运行中到达且该 run 未消费的邮件，留待下一次 run 的 T0 消费。"""
    # 第一段 run：首轮模型调用期间邮件到达（T0 已排空），工具批次将因 HITL
    # 暂停，INSERT-1 的守卫不消费（同下方 HITL 守卫用例的建模方式）。
    first = _model([{"tool_calls": True}])
    first.emit_tool_result = False
    first.hitl_flags = {"requires_confirmation": True}
    _arrive_mid_run(first, _envelope("m1", "运行中到达的邮件"))
    await drive(first, build_run_output())
    assert [item.state for item in await _pending()] == [MailboxState.pending]

    second = _model([{}])
    events = await drive(second, build_run_output())

    assert "运行中到达的邮件" in second.messages_seen[0][-1]
    assert any(isinstance(event, AgentMailboxDeliveredEvent) for event in events)


# ---------------------------------------------------------------------------
# T1 / T2 注入
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_t1_injects_message_right_after_tool_result():
    """工具批次处理完成后注入：注入位置在 ``tool(result)`` 之后，下一轮模型可见。

    注入的邮件由**同一迭代的 checkpoint 屏障**（after_tool_results 包装，屏障 B1）
    确认——checkpoint 成功即"内容已随 run 上下文持久化"。
    """
    model = _model([{"tool_calls": True}, {}])
    _arrive_mid_run(model, _envelope("m1", "外部进度：已生成 3 个用例"))

    events = await drive(model, build_run_output(), after_tool_results=_noop_checkpoint)

    assert model.calls == 2, "T1 注入后应继续下一轮模型调用"
    second_turn_messages = model.messages_seen[1]
    assert second_turn_messages[-2] == "tool-result"
    assert "外部进度：已生成 3 个用例" in second_turn_messages[-1]
    assert any(isinstance(event, AgentMailboxDeliveredEvent) for event in events)
    # 屏障达成：邮件被确认处理，后续安全点不会重复注入。
    assert [item.message_id for item in await _pending()] == []


@pytest.mark.asyncio
async def test_failed_checkpoint_never_confirms_injected_mail():
    """P1-1 核心回归：checkpoint（持久化屏障）失败时绝不确认邮件。

    回调抛异常代表"messages 未落库"——此时若邮件被确认 processed，崩溃后内容
    无处可寻（永久丢失）。邮件必须停留在 ``claimed`` 由租约回收兜底。
    """
    model = _model([{"tool_calls": True}, {}])
    _arrive_mid_run(model, _envelope("m1", "邮件"))

    async def _raising_checkpoint(model_response) -> None:
        raise RuntimeError("checkpoint failed")

    await drive(model, build_run_output(), after_tool_results=_raising_checkpoint)

    assert model.calls == 2, "回调异常不得中断 run"
    assert [item.message_id for item in await _pending()] == ["m1"]
    assert [item.state for item in await _pending()] == [MailboxState.claimed]


@pytest.mark.asyncio
async def test_real_checkpoint_run_write_failure_never_confirms_injected_mail():
    """真实 agno checkpoint 回调吞掉 run 行写入异常时，屏障必须保持未达成。

    这是 ``test_failed_checkpoint_never_confirms_injected_mail`` 的补充：后者只模拟
    "回调抛异常"，而 agno 3.1.2 的 ``asave_run`` 会吞掉 ``db.upsert_run`` 异常，回调
    仍正常返回。session 行保存成功、run 行未落库时若确认邮件，崩溃后正文无处可寻。
    """
    await store.enqueue(_envelope("m1", "邮件"))
    model = _model([{"tool_calls": True}, {}])
    run_response = build_run_output()
    messages = [Message(role="user", content="hi")]
    db, callback = await _real_checkpoint_callback(run_response, messages)

    original_upsert_run = db.upsert_run
    db.upsert_run = lambda *args, **kwargs: (_ for _ in ()).throw(
        RuntimeError("runs table down")
    )
    try:
        await drive(
            model,
            run_response,
            messages=messages,
            after_tool_results=callback,
        )
    finally:
        db.upsert_run = original_upsert_run

    assert db.get_run(run_response.run_id) is None
    assert [item.message_id for item in await _pending()] == ["m1"]
    assert [item.state for item in await _pending()] == [MailboxState.claimed]


@pytest.mark.asyncio
async def test_real_checkpoint_success_confirms_injected_mail():
    """真实 checkpoint 成功落库后屏障达成，邮件被确认。"""
    await store.enqueue(_envelope("m1", "邮件"))
    model = _model([{"tool_calls": True}, {}])
    run_response = build_run_output()
    messages = [Message(role="user", content="hi")]
    db, callback = await _real_checkpoint_callback(run_response, messages)

    await drive(
        model,
        run_response,
        messages=messages,
        after_tool_results=callback,
    )

    persisted = db.get_run(run_response.run_id)
    assert persisted is not None
    assert await _pending() == []


@pytest.mark.asyncio
async def test_t0_mail_is_confirmed_at_first_tool_batch_checkpoint():
    """T0 注入的邮件在其后的第一个工具批次 checkpoint 屏障上收口确认。"""
    await store.enqueue(_envelope("m1", "空闲期投递的外部通知"))
    model = _model([{"tool_calls": True}, {}])

    await drive(model, build_run_output(), after_tool_results=_noop_checkpoint)

    assert model.calls == 2
    assert [item.message_id for item in await _pending()] == []


@pytest.mark.asyncio
async def test_expired_lease_reclaim_is_not_reinjected_within_same_stream(monkeypatch):
    """租约意外过期被本流重新认领的邮件不再重复注入（同流去重）。

    租约设为 0（每次认领即过期）：T0 注入后，T2 的认领查询会再次拿到同一封邮件，
    去重逻辑把它从注入批次剔除——邮件内容在本 run 内只注入一次。
    """
    monkeypatch.setenv("AGENT_MAILBOX_LEASE_SECONDS", "0")
    await store.enqueue(_envelope("m1", "只应注入一次的邮件"))
    model = _model([{}, {}])

    await drive(model, build_run_output())

    injected_turns = [
        turn for turn in model.messages_seen if "只应注入一次的邮件" in "".join(turn)
    ]
    assert len(injected_turns) == 1, "同一封邮件在同一个 run 内不得重复注入"


@pytest.mark.asyncio
async def test_t2_regenerates_instead_of_dropping_message():
    """模型本轮已给出最终回答（无 tool calls）时，有邮件必须重新生成而不是丢弃。"""
    model = _model([{}])
    _arrive_mid_run(model, _envelope("m1", "外部通知：任务已完成"))

    events = await drive(model, build_run_output())

    assert model.calls == 2, "T2 应带着邮件重新请求模型，而不是直接结束"
    assert "外部通知：任务已完成" in model.messages_seen[1][-1]
    assert any(isinstance(event, AgentMailboxDeliveredEvent) for event in events)


@pytest.mark.asyncio
async def test_t2_ends_loop_when_mailbox_empty():
    """mailbox 无待处理邮件时，无 tool calls 的正常回答直接收敛。"""
    model = _model([{}])

    events = await drive(model, build_run_output())

    assert model.calls == 1
    assert events == []


@pytest.mark.asyncio
async def test_multiple_messages_are_merged_into_one_injection():
    """同批多条邮件在一次 drain 中一并注入（逐条独立成条）。"""
    model = _model([{}])
    _arrive_mid_run(
        model,
        _envelope("m1", "第一条"),
        _envelope("m2", "第二条"),
    )

    await drive(model, build_run_output())

    tail = model.messages_seen[1][-2:]
    assert "第一条" in tail[0] and "第二条" in tail[1]


# ---------------------------------------------------------------------------
# HITL 配对守卫与 stop_after_tool_call
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_hitl_pause_branch_does_not_consume():
    """本轮将因 HITL 暂停时不消费：messages 末尾保持 assistant(tool_call)，邮件留在 mailbox。"""
    model = _model([{"tool_calls": True}])
    model.emit_tool_result = False
    model.hitl_flags = {"requires_confirmation": True}
    _arrive_mid_run(model, _envelope("m1", "不该被注入"))

    events = await drive(model, build_run_output())

    assert model.calls == 1
    assert events == []
    assert model.messages_seen[0][-1] == "hi"
    assert [item.state for item in await _pending()] == [MailboxState.pending]


@pytest.mark.parametrize(
    "flags",
    [
        {"external_execution": True},
        {"requires_user_input": True},
    ],
)
@pytest.mark.asyncio
async def test_hitl_guard_covers_all_pause_reasons(flags):
    """守卫覆盖全部 HITL 暂停原因（external_execution / requires_user_input）。"""
    model = _model([{"tool_calls": True}])
    model.emit_tool_result = False
    model.hitl_flags = flags
    _arrive_mid_run(model, _envelope("m1", "不该被注入"))

    await drive(model, build_run_output())

    assert [item.state for item in await _pending()] == [MailboxState.pending]


@pytest.mark.asyncio
async def test_unresolved_requirements_also_guard_consumption():
    """run_response 上存在未解决 requirements 时同样不消费。"""
    from agno.run.requirement import RunRequirement

    class _StubToolExecution:
        """只承载"需要用户确认且尚未确认"这一状态。"""

        requires_confirmation = True
        confirmed = None
        user_input_schema = None
        user_feedback_schema = None
        external_execution = False
        external_execution_required = False

    model = _model([{"tool_calls": True}])
    _arrive_mid_run(model, _envelope("m1", "不该被注入"))
    run_response = build_run_output()
    run_response.requirements = [
        RunRequirement(tool_execution=_StubToolExecution())
    ]  # type: ignore[arg-type,list-item]
    assert not run_response.requirements[0].is_resolved()

    await drive(model, run_response)

    # requirements 未解决 → 不消费，邮件保持可消费状态。
    assert [item.state for item in await _pending()] == [MailboxState.pending]


@pytest.mark.asyncio
async def test_stop_after_tool_call_still_consumes():
    """``stop_after_tool_call`` 不属于 HITL：维持原有消费行为后再结束循环。

    该分支在 checkpoint 回调**之前** break，没有屏障，邮件停在 ``claimed``
    由下一轮 run 的 T0 对账确认。
    """
    model = _model([{"tool_calls": True}])
    model.stop_after_tool_call = True
    _arrive_mid_run(model, _envelope("m1", "该被注入"))
    messages = [Message(role="user", content="hi")]

    events = await drive(model, build_run_output(), messages=messages)

    # 该场景不暂停等用户，messages 末尾已是 tool result，注入顺序正确。
    assert model.calls == 1
    assert any(isinstance(event, AgentMailboxDeliveredEvent) for event in events)
    assert [item.message_id for item in await _pending()] == ["m1"]
    assert [item.state for item in await _pending()] == [MailboxState.claimed]
    assert "该被注入" in str(messages[-1].content)
    assert str(messages[-2].content) == "tool-result"


@pytest.mark.asyncio
async def test_after_tool_results_is_still_called_and_never_kills_run():
    """checkpoint 的 after_tool_results 回调仍被调用；回调抛异常不中断 run。"""
    model = _model([{"tool_calls": True}, {}])
    model.after_tool_results_raises = True
    _arrive_mid_run(model, _envelope("m1", "邮件"))
    seen: list[int] = []

    async def _after_tool_results(model_response) -> None:
        seen.append(1)
        if model.after_tool_results_raises:
            raise RuntimeError("checkpoint failed")

    await drive(model, build_run_output(), after_tool_results=_after_tool_results)

    assert len(seen) == 1, "after_tool_results 必须仍被调用一次"
    assert model.calls == 2, "回调异常不得中断 run"


# ---------------------------------------------------------------------------
# 迭代上限与故障隔离
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_iteration_limit_stops_consuming_without_dropping(monkeypatch):
    """达到额外迭代上限后不再消费：剩余邮件留在 mailbox，不被确认也不被丢弃。

    T0 先注入一条（不计入额外迭代），两个 INSERT-2 迭代各消费一条达到上限，
    最后一条留在 mailbox。已注入的三条在延迟确认下停在 ``claimed``（本 run 无
    checkpoint 屏障），等待下一轮 run 的 T0 对账。
    """
    monkeypatch.setenv("AGENT_MAILBOX_DRAIN_MAX_MESSAGES", "1")
    for index in range(4):
        await store.enqueue(_envelope(f"m{index}", f"邮件-{index}"))
    model = _model([{}, {}, {}])
    monkeypatch.setattr(MailboxStreamHook, "max_extra_iterations", 2)

    await drive(model, build_run_output())

    assert model.calls == 3, "两次额外迭代后应收敛"
    remaining = await _pending()
    assert [item.message_id for item in remaining] == ["m0", "m1", "m2", "m3"]
    assert [item.state for item in remaining] == [
        MailboxState.claimed,
        MailboxState.claimed,
        MailboxState.claimed,
        MailboxState.pending,
    ]


@pytest.mark.asyncio
async def test_drain_exception_does_not_block_run(monkeypatch):
    """drain 内部异常只记告警并跳过本轮，run 正常完成、邮件不丢。"""
    await store.enqueue(_envelope("m1", "邮件"))
    model = _model([{}])

    async def _broken_claim(**kwargs):
        raise RuntimeError("db down")

    monkeypatch.setattr(store, "claim", _broken_claim)

    await drive(model, build_run_output())

    assert model.calls == 1


@pytest.mark.asyncio
async def test_drain_timeout_does_not_block_run(monkeypatch):
    """drain 整体兜底超时视作本轮无邮件，run 正常完成且邮件不被消费。"""
    import asyncio

    await store.enqueue(_envelope("m1", "邮件"))
    monkeypatch.setenv("AGENT_MAILBOX_DRAIN_TIMEOUT_SECONDS", "0.05")
    model = _model([{}])

    async def _slow_claim(**kwargs):
        await asyncio.sleep(5)
        return []

    monkeypatch.setattr(store, "claim", _slow_claim)

    events = await drive(model, build_run_output())

    assert model.calls == 1
    assert events == []
    assert [item.message_id for item in await _pending()] == ["m1"]


@pytest.mark.asyncio
async def test_claim_stage_timeout_does_not_block_run(monkeypatch):
    """认领阶段独立预算超时：视作本轮无邮件；取消发生在 consume 之前，邮件不丢。"""
    import asyncio

    await store.enqueue(_envelope("m1", "邮件"))
    monkeypatch.setenv("AGENT_MAILBOX_CLAIM_STAGE_TIMEOUT_SECONDS", "0.05")
    model = _model([{}])

    async def _slow_claim(**kwargs):
        await asyncio.sleep(5)
        return []

    monkeypatch.setattr(store, "claim", _slow_claim)

    events = await drive(model, build_run_output())

    assert model.calls == 1
    assert events == []
    assert [item.message_id for item in await _pending()] == ["m1"]
    assert [item.state for item in await _pending()] == [MailboxState.pending]


@pytest.mark.asyncio
async def test_finalize_stage_timeout_keeps_injection_and_events(monkeypatch):
    """收尾阶段独立预算超时：注入与事件不受影响，邮件停在 claimed 由租约回收。

    收尾只做"归还超预算邮件"（确认已延迟到持久化屏障），故用"超预算被跳过的邮件
    + 归还挂死"触发本阶段超时；注入邮件的待确认记账不受收尾失败影响。
    """
    import asyncio

    import agent_mailbox.response_stream as mailbox_module

    monkeypatch.setenv("AGENT_MAILBOX_DRAIN_MAX_CHARS", "10")
    monkeypatch.setenv("AGENT_MAILBOX_FINALIZE_STAGE_TIMEOUT_SECONDS", "0.05")
    await store.enqueue(_envelope("m0", "该被注入"))
    await store.enqueue(_envelope("m1", "超出预算" * 50))
    model = _model([{}])

    async def _hang_release(message_ids, run_id=None):
        await asyncio.sleep(5)

    monkeypatch.setattr(mailbox_module, "release_envelopes", _hang_release)

    events = await drive(model, build_run_output())

    assert "该被注入" in model.messages_seen[0][-1]
    assert any(isinstance(event, AgentMailboxDeliveredEvent) for event in events)
    remaining = await _pending()
    # m0 已注入（待屏障确认）、m1 超预算归还失败：都停在 claimed，由租约回收。
    assert [item.message_id for item in remaining] == ["m0", "m1"]
    assert [item.state for item in remaining] == [
        MailboxState.claimed,
        MailboxState.claimed,
    ]


@pytest.mark.asyncio
async def test_drain_skipped_when_store_unavailable():
    """存储不可用（未配置 DB）时 drain 跳过，run 正常完成。"""
    store.configure_engine(None)
    model = _model([{}])

    events = await drive(model, build_run_output())

    assert model.calls == 1
    assert events == []


@pytest.mark.asyncio
async def test_no_mailbox_access_when_scope_unresolvable():
    """标识解析失败（如缺 session_state 中的 workflow run 标识）时不发起任何查询。"""
    await store.enqueue(_envelope("m1", "邮件"))
    model = _model([{}])
    run_response = build_run_output()
    run_response.session_state = {"_session_extra_data": {"run_mode": "orchestrated"}}

    events = await drive(model, run_response)

    assert model.calls == 1
    assert events == []
    assert [item.message_id for item in await _pending()] == ["m1"]


@pytest.mark.asyncio
async def test_delivered_event_is_not_wrapped_into_tool_output():
    """投递事件只在 drain 内产出，不进入 tool result 内容。"""
    await store.enqueue(_envelope("m1", "邮件"))
    model = _model([{"tool_calls": True}, {}])

    await drive(model, build_run_output())

    assert "AgentMailboxDelivered" not in "".join(
        content for turn in model.messages_seen for content in turn
    )
