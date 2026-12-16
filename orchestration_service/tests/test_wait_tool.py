# coding=utf-8
"""``wait`` 工具（等待外部异步消息）与 mailbox 等待门面的单测。

覆盖四类行为：

1. 等待的触发与结束：mailbox 已非空时立即返回 / 等待期间邮件到达即唤醒 / 时长用尽才返回 /
   探测只是只读的（返回后邮件仍未被消费，消费权归模型层 drain）；
2. 可中断性：本次 run 被取消时提前返回，不让 run 挂到等待自然结束；
3. 降级与参数：mailbox 不可用时退化为纯睡眠并如实告知 / ``seconds`` 脏值与越界处理 /
   session 标识归一（``{workflow_session_id}:loop`` → ``{workflow_session_id}``）；
4. 与 HITL 工具的使用边界：工具说明与主 Agent 稳定指令都必须显式区分二者。
"""

from __future__ import annotations

import os
import sys
from time import monotonic

import pytest

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)
_TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
if _TESTS_DIR not in sys.path:
    sys.path.insert(0, _TESTS_DIR)

os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")

from mailbox_testkit import (  # noqa: E402
    AGENT_RUN_ID,
    LOOP_SESSION_ID,
    SESSION_ID,
    WORKFLOW_RUN_ID,
    new_store_engine,
)

from agno.run import RunContext  # noqa: E402

from agent_mailbox import store  # noqa: E402
from agent_mailbox.schema import (  # noqa: E402
    DEFAULT_MAILBOX_SOURCE,
    EnvelopeType,
    MailboxEnvelope,
    MailboxState,
    mailbox_session_id,
)
from agent_mailbox.wait import (  # noqa: E402
    MAX_WAIT_SECONDS,
    WaitOutcome,
    WaitReason,
    wait_for_mailbox,
)
from tools import wait_tools  # noqa: E402
from tools.wait_tools import WaitToolkit  # noqa: E402

# 测试用探测间隔：取门面允许的最小值（0.2s，见 `wait._MIN_POLL_INTERVAL_SECONDS`），
# 使"邮件到达/取消"能被快速观测到；比它更小的值会被门面夹到该下限。
_POLL = 0.2
# 返回文案由提示词作者维护，单测只锁**结构契约**：结果必须是单行原因、三种原因可区分，
# 且各自带上关键事实（耗时/窗口/上限截断/mailbox 不可用）。下面的关键词只锁"概念"，
# 不锁整句措辞。
_MAIL_HINT = "邮件"
_TIMEOUT_HINT = "超时"
_CANCEL_HINT = "取消"
# 工具参数名：与 DEFAULT_INSTRUCTIONS 里写的参数名必须一致，否则模型会传错参数名。
_TOOL_PARAM = "timeout_seconds"
# ``reason``：展示给用户的等待原因，必填。
_REASON_PARAM = "reason"
_REASON = "等待日志分析任务的异步结果"


@pytest.fixture(autouse=True)
def setup_store():
    """每个用例一套独立的内存 SQLite mailbox 存储。"""
    engine = new_store_engine()
    assert store.configure_engine(engine) is True
    yield engine
    store.configure_engine(None)


def _message(message_id: str, content: str = "异步任务结果") -> MailboxEnvelope:
    return MailboxEnvelope(
        message_id=message_id,
        envelope_type=EnvelopeType.message,
        session_id=SESSION_ID,
        source=DEFAULT_MAILBOX_SOURCE,
        content=content,
    )


def _run_context(
    *,
    session_id: str = LOOP_SESSION_ID,
    run_id: str = AGENT_RUN_ID,
    session_state: dict | None = None,
) -> RunContext:
    """构造主 Agent 工具调用期的 RunContext。"""
    state = (
        session_state
        if session_state is not None
        else {
            "_workflow_run_id": WORKFLOW_RUN_ID,
            "_session_extra_data": {"run_mode": "orchestrated"},
        }
    )
    return RunContext(run_id=run_id, session_id=session_id, session_state=state)


# ---------------------------------------------------------------------------
# 等待的触发与结束
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_returns_immediately_when_mailbox_already_has_mail():
    """mailbox 已非空时立即返回，且不消费邮件（消费权归模型层 drain）。"""
    await store.enqueue(_message("m1"))
    started = monotonic()

    outcome = await wait_for_mailbox(
        session_id=SESSION_ID, seconds=30, poll_interval_seconds=_POLL
    )

    assert outcome.reason is WaitReason.mailbox_has_mail
    assert outcome.waited_seconds < 5, "应在首次探测即返回，不应等到 30 秒"
    assert monotonic() - started < 5
    # 只读探测：邮件仍在收件箱中，等待路径不认领、不确认。
    pending = await store.peek(session_id=SESSION_ID, limit=5)
    assert [item.message_id for item in pending] == ["m1"]
    assert pending[0].state is MailboxState.pending


@pytest.mark.asyncio
async def test_wakes_up_when_mail_arrives_during_wait(monkeypatch):
    """等待期间到达的邮件能把等待提前唤醒。

    探测返回值被替身脚本化（首次为空、之后命中）：真实 DB 往返路径已由"已非空立即返回"
    与"无邮件超时"两个用例覆盖，这里专测等待循环的轮询唤醒，避免与后台投递任务争用
    测试用单连接 SQLite。
    """
    from agent_mailbox import wait as wait_module

    envelope = _message("m1")
    probes: list[list[MailboxEnvelope]] = []

    async def _scripted_peek(**kwargs):
        probes.append([])
        # 首次探测为空（模拟邮件尚未到达），此后命中。
        return [] if len(probes) == 1 else [envelope]

    monkeypatch.setattr(wait_module.store, "peek", _scripted_peek)

    outcome = await wait_for_mailbox(
        session_id=SESSION_ID, seconds=30, poll_interval_seconds=_POLL
    )

    assert outcome.reason is WaitReason.mailbox_has_mail
    assert len(probes) == 2, "应在第二次探测命中后立即结束等待"
    assert outcome.waited_seconds < 5


@pytest.mark.asyncio
async def test_returns_after_timeout_when_no_mail_arrives():
    """没有新消息时按请求时长等待后返回（超时）。"""
    outcome = await wait_for_mailbox(
        session_id=SESSION_ID, seconds=1, poll_interval_seconds=_POLL
    )

    assert outcome.reason is WaitReason.timeout
    assert outcome.waited_seconds >= 1.0
    assert outcome.waited_seconds < 5
    assert outcome.mailbox_available is True


@pytest.mark.asyncio
async def test_steer_envelope_also_wakes_wait():
    """steer 信封（用户中途干预信号）同属 mailbox 待处理邮件，同样唤醒等待。"""
    await store.enqueue(
        MailboxEnvelope(
            message_id="st-1",
            envelope_type=EnvelopeType.steer,
            session_id=SESSION_ID,
            source="qa_backend",
        )
    )

    outcome = await wait_for_mailbox(
        session_id=SESSION_ID,
        seconds=30,
        envelope_types=[EnvelopeType.steer, EnvelopeType.message],
        poll_interval_seconds=_POLL,
    )

    assert outcome.reason is WaitReason.mailbox_has_mail


@pytest.mark.asyncio
async def test_unconsumable_envelope_type_is_not_treated_as_new_mail():
    """消费门禁不允许的信封类型不算"有新消息"，避免等待反复立即返回。"""
    await store.enqueue(
        MailboxEnvelope(
            message_id="st-1",
            envelope_type=EnvelopeType.steer,
            session_id=SESSION_ID,
            source="qa_backend",
        )
    )

    outcome = await wait_for_mailbox(
        session_id=SESSION_ID,
        seconds=1,
        envelope_types=[EnvelopeType.message],
        poll_interval_seconds=_POLL,
    )

    assert outcome.reason is WaitReason.timeout


@pytest.mark.asyncio
async def test_other_session_mail_does_not_wake_wait():
    """别的会话的邮件不影响本会话的等待。"""
    await store.enqueue(
        MailboxEnvelope(
            message_id="m-other",
            envelope_type=EnvelopeType.message,
            session_id="other-session",
            source=DEFAULT_MAILBOX_SOURCE,
            content="别的会话的邮件",
        )
    )

    outcome = await wait_for_mailbox(
        session_id=SESSION_ID, seconds=1, poll_interval_seconds=_POLL
    )

    assert outcome.reason is WaitReason.timeout


@pytest.mark.asyncio
async def test_already_signaled_mail_does_not_wake_wait_again():
    """已提前返回过、且未被 drain 消费的邮件不重复唤醒（避免模型空转）。"""
    await store.enqueue(_message("m1"))

    outcome = await wait_for_mailbox(
        session_id=SESSION_ID,
        seconds=1,
        ignore_message_ids=("m1",),
        poll_interval_seconds=_POLL,
    )

    assert outcome.reason is WaitReason.timeout
    assert outcome.matched_message_id is None


@pytest.mark.asyncio
async def test_new_mail_after_ignored_one_still_wakes_wait():
    """被忽略的邮件占用批次首位时，同批次里的新邮件仍能唤醒等待。"""
    await store.enqueue(_message("m-old", "已提前返回过的邮件"))
    await store.enqueue(_message("m-new", "新到达的邮件"))

    outcome = await wait_for_mailbox(
        session_id=SESSION_ID,
        seconds=5,
        ignore_message_ids=("m-old",),
        poll_interval_seconds=_POLL,
    )

    assert outcome.reason is WaitReason.mailbox_has_mail
    assert outcome.matched_message_id == "m-new"


@pytest.mark.asyncio
async def test_live_lease_claimed_mail_does_not_wake_wait():
    """处于 ``claimed`` 且租约未过期的邮件不算"新消息"。

    ``peek`` 会返回这类邮件，但 ``claim`` 在租约存续期内无法认领它们（典型成因：drain
    注入后 ``confirm_delivery`` 失败的"宁重不丢"路径、或同会话其它 run 持有租约）——
    等待若因它提前返回，模型会陷入"工具说有新消息、上下文里却没有"的空转，直到最长
    600 秒的租约过期。
    """
    await store.enqueue(_message("m1"))
    # 模拟"drain 已认领但确认失败"：租约远未过期。
    claimed = await store.claim(
        session_id=SESSION_ID, run_id="run-x", lease_seconds_value=600
    )
    assert [item.message_id for item in claimed] == ["m1"]

    outcome = await wait_for_mailbox(
        session_id=SESSION_ID, seconds=1, poll_interval_seconds=_POLL
    )

    assert outcome.reason is WaitReason.timeout
    assert outcome.matched_message_id is None


@pytest.mark.asyncio
async def test_expired_lease_claimed_mail_wakes_wait():
    """租约已过期的 ``claimed`` 邮件可被 drain 重新认领，仍算"新消息"。"""
    await store.enqueue(_message("m1"))
    # 租约时长 0：认领瞬间即过期，后续探测应把它视作可认领的新消息。
    claimed = await store.claim(
        session_id=SESSION_ID, run_id="run-x", lease_seconds_value=0
    )
    assert [item.message_id for item in claimed] == ["m1"]

    outcome = await wait_for_mailbox(
        session_id=SESSION_ID, seconds=5, poll_interval_seconds=_POLL
    )

    assert outcome.reason is WaitReason.mailbox_has_mail
    assert outcome.matched_message_id == "m1"


# ---------------------------------------------------------------------------
# 可中断性：run 取消
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_wait_is_interrupted_by_run_cancellation():
    """关注的 run 被取消时立即结束等待，不让 run 挂到等待自然结束。"""
    from agno.run.cancel import acancel_run, acleanup_run, aregister_run

    await aregister_run(WORKFLOW_RUN_ID)
    try:
        await acancel_run(WORKFLOW_RUN_ID)
        outcome = await wait_for_mailbox(
            session_id=SESSION_ID,
            seconds=300,
            cancel_run_ids=(AGENT_RUN_ID, WORKFLOW_RUN_ID),
            poll_interval_seconds=_POLL,
        )
    finally:
        await acleanup_run(WORKFLOW_RUN_ID)

    assert outcome.reason is WaitReason.cancelled
    assert outcome.waited_seconds < 5


@pytest.mark.asyncio
async def test_cancellation_probe_failure_keeps_waiting(monkeypatch):
    """取消检查失败按"未取消"处理（fail-open），不会误报成已取消。"""
    from agent_mailbox import wait as wait_module

    class _BrokenRegistry:
        async def is_parent_cancelled(self, run_id):
            raise RuntimeError("cancel backend unavailable")

    monkeypatch.setattr(wait_module, "get_cancel_registry", lambda: _BrokenRegistry())

    outcome = await wait_for_mailbox(
        session_id=SESSION_ID,
        seconds=1,
        cancel_run_ids=(WORKFLOW_RUN_ID,),
        poll_interval_seconds=_POLL,
    )

    assert outcome.reason is WaitReason.timeout


# ---------------------------------------------------------------------------
# 降级与参数
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_store_unavailable_degrades_to_plain_sleep():
    """mailbox 不可用时退化为纯睡眠（等待本身不失败），并如实标记探测不可用。"""
    store.configure_engine(None)

    outcome = await wait_for_mailbox(
        session_id=SESSION_ID, seconds=1, poll_interval_seconds=_POLL
    )

    assert outcome.reason is WaitReason.timeout
    assert outcome.mailbox_available is False
    assert outcome.waited_seconds >= 1.0


@pytest.mark.asyncio
async def test_probe_failure_is_swallowed(monkeypatch):
    """探测抛异常（DB 抖动）时按"本轮无邮件"处理，等待继续到超时。"""
    from agent_mailbox import wait as wait_module

    async def _broken_peek(**kwargs):
        raise RuntimeError("db jitter")

    monkeypatch.setattr(wait_module.store, "peek", _broken_peek)
    warnings: list[str] = []
    monkeypatch.setattr(
        wait_module, "log_warning", lambda message, *a, **k: warnings.append(str(message))
    )

    outcome = await wait_for_mailbox(
        session_id=SESSION_ID, seconds=1, poll_interval_seconds=_POLL
    )

    assert outcome.reason is WaitReason.timeout
    assert outcome.mailbox_available is False, "探测失败必须如实反映到 mailbox_available"
    assert len(warnings) == 1, "探测失败只告警一次，避免长等待期刷屏"
    assert "wait probe failed" in warnings[0]


@pytest.mark.asyncio
async def test_probe_failure_marks_unavailable_until_recovery(monkeypatch):
    """探测中途故障把 ``mailbox_available`` 置 False；探测恢复后置回 True。

    字段语义是"最近一次探测是否成功"：恢复后的成功探测覆盖了故障窗口（pending 邮件
    不会凭空消失，仍会被后续探测看到），超时结论恢复可信，不应继续误报不可用。
    """
    from agent_mailbox import wait as wait_module

    probes: list[int] = []

    async def _flaky_peek(**kwargs):
        probes.append(1)
        if len(probes) == 1:
            raise RuntimeError("db jitter")
        return []

    monkeypatch.setattr(wait_module.store, "peek", _flaky_peek)
    monkeypatch.setattr(wait_module, "log_warning", lambda *a, **k: None)

    outcome = await wait_for_mailbox(
        session_id=SESSION_ID, seconds=1, poll_interval_seconds=_POLL
    )

    assert outcome.reason is WaitReason.timeout
    assert len(probes) >= 2, "应至少探测两次才能观测到恢复"
    assert outcome.mailbox_available is True


@pytest.mark.asyncio
async def test_tool_reports_mid_wait_probe_outage(monkeypatch):
    """等待期间探测持续失败时，超时文案如实带上"mailbox 不可用"。

    没有该事实时模型会把超时误读成"窗口内确实没有结果"（业务事实），而实际是存储
    故障导致根本探测不到——两者的下一步动作完全不同。
    """
    from agent_mailbox import wait as wait_module

    async def _broken_peek(**kwargs):
        raise RuntimeError("db down")

    monkeypatch.setattr(wait_module.store, "peek", _broken_peek)

    text = await WaitToolkit().wait(
        timeout_seconds=1, reason=_REASON, run_context=_run_context()
    )

    assert _TIMEOUT_HINT in text
    assert "mailbox 不可用" in text
    assert len(text.splitlines()) == 1


@pytest.mark.asyncio
async def test_timeout_is_clamped_to_bounds():
    """等待时长被夹在 [1s, 24h] 内，请求原值仍保留在结果中。"""
    outcome = await wait_for_mailbox(
        session_id=SESSION_ID, seconds=0.2, poll_interval_seconds=_POLL
    )
    assert outcome.requested_seconds == pytest.approx(0.2)
    assert outcome.timeout_seconds == pytest.approx(1.0)


def test_mailbox_session_id_normalization():
    """mailbox 会话标识归一：取第一个冒号之前的部分。"""
    assert mailbox_session_id(f"{SESSION_ID}:loop") == SESSION_ID
    assert mailbox_session_id(f"{SESSION_ID}:worker-1") == SESSION_ID
    assert mailbox_session_id(SESSION_ID) == SESSION_ID
    assert mailbox_session_id(None) is None
    assert mailbox_session_id("") is None
    assert mailbox_session_id(":loop") is None


# ---------------------------------------------------------------------------
# 工具层：参数校验、scope 解析与输出文本
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_tool_returns_immediately_for_loop_session_mail():
    """工具把 ``session_id`` 的 ``:loop`` 后缀归一后探测到邮件，只回一行简短原因。"""
    await store.enqueue(_message("m1"))

    text = await WaitToolkit().wait(
        timeout_seconds=30, reason=_REASON, run_context=_run_context()
    )

    assert _MAIL_HINT in text
    # 返回值只回原因，不回"下一步怎么做"（next-step 指引在 DEFAULT_INSTRUCTIONS 里讲一次，
    # 邮件正文自带语义模板）。
    assert len(text.splitlines()) == 1
    # 工具层同样不消费邮件：邮件仍是待处理状态，消费权归模型层 drain。
    pending = await store.peek(session_id=SESSION_ID, limit=5)
    assert [item.message_id for item in pending] == ["m1"]
    assert pending[0].state is MailboxState.pending


def test_tool_schema_exposes_timeout_seconds_and_reason():
    """工具 schema 只暴露 ``timeout_seconds`` 与 ``reason``（均必填）：参数名须与 instructions 一致。"""
    wait_function = WaitToolkit().get_async_functions()["wait"]
    wait_function.process_entrypoint()
    parameters = wait_function.parameters

    assert list(parameters["properties"]) == [_TOOL_PARAM, _REASON_PARAM]
    assert parameters["required"] == [_TOOL_PARAM, _REASON_PARAM]
    assert _TOOL_PARAM in WaitToolkit.DEFAULT_INSTRUCTIONS
    assert _REASON_PARAM in WaitToolkit.DEFAULT_INSTRUCTIONS


def test_render_outcome_reasons_are_distinct_and_single_line():
    """三种原因渲染为互不相同的单行文本，且各自带上关键事实。"""
    mail = wait_tools._render_outcome(
        WaitOutcome(SESSION_ID, WaitReason.mailbox_has_mail, 600, 600, 12.34, True, "m1")
    )
    timeout = wait_tools._render_outcome(
        WaitOutcome(SESSION_ID, WaitReason.timeout, 600, 600, 600.0, True)
    )
    cancelled = wait_tools._render_outcome(
        WaitOutcome(SESSION_ID, WaitReason.cancelled, 86400, 86400, 30.5, True)
    )

    assert _MAIL_HINT in mail and _TIMEOUT_HINT not in mail
    assert _TIMEOUT_HINT in timeout and _MAIL_HINT not in timeout
    assert _CANCEL_HINT in cancelled and _MAIL_HINT not in cancelled
    assert len({mail, timeout, cancelled}) == 3
    for text in (mail, timeout, cancelled):
        assert len(text.splitlines()) == 1
    # 超时分支必须带上耗时与窗口（模型据此判断再等多久）；任何分支都不能漏渲染 f-string。
    assert "600 秒" in timeout and "窗口 600 秒" in timeout
    for text in (mail, timeout, cancelled):
        assert "{waited}" not in text and "{window}" not in text


@pytest.mark.asyncio
async def test_tool_rejects_invalid_seconds():
    """脏值/低于下限的 ``seconds`` 返回可自纠的错误说明，而不是抛异常。"""
    toolkit = WaitToolkit()
    context = _run_context()

    for value in ("abc", None, "", 0, -3):
        text = await toolkit.wait(
            timeout_seconds=value, reason=_REASON, run_context=context
        )
        assert text.startswith("[参数校验失败]"), value
        # 错误提示必须点名模型看到的参数名，否则它会照着提示改一个不存在的参数。
        assert _TOOL_PARAM in text, value


@pytest.mark.asyncio
async def test_tool_rejects_non_finite_and_bool_seconds():
    """NaN/inf 会让"有界等待"失效（NaN 比较恒 False → 循环不收敛），必须拒绝。

    NaN 可从模型 JSON 的 ``NaN`` 字面量或 ``"nan"`` 字符串到达，故不是理论问题；
    bool 是 int 的子类，同样不是合法的等待秒数。
    """
    toolkit = WaitToolkit()
    context = _run_context()

    for value in (float("nan"), "nan", float("inf"), float("-inf"), True, False):
        text = await toolkit.wait(
            timeout_seconds=value, reason=_REASON, run_context=context
        )
        assert text.startswith("[参数校验失败]"), value


@pytest.mark.asyncio
async def test_tool_rejects_blank_reason(monkeypatch):
    """``reason`` 会展示给用户，空白说明等于没说明：返回可自纠的错误，且不进入等待。"""
    toolkit = WaitToolkit()
    captured: list[dict] = []

    async def _fake_wait(**kwargs) -> WaitOutcome:
        captured.append(kwargs)
        return WaitOutcome(
            session_id=kwargs["session_id"], reason=WaitReason.timeout,
            requested_seconds=30, timeout_seconds=30, waited_seconds=30,
            mailbox_available=True,
        )

    monkeypatch.setattr(wait_tools, "wait_for_mailbox", _fake_wait)

    for value in ("", "   ", None, 123):
        text = await toolkit.wait(
            timeout_seconds=30, reason=value, run_context=_run_context()
        )
        assert text.startswith("[参数校验失败]"), value
        # 错误提示必须点名模型看到的参数名。
        assert _REASON_PARAM in text, value
    assert captured == []


@pytest.mark.asyncio
async def test_facade_rejects_non_finite_seconds():
    """门面自身也要拒绝 NaN（不依赖工具层校验，避免其它调用方绕过导致无界循环）。"""
    with pytest.raises(ValueError):
        await wait_for_mailbox(
            session_id=SESSION_ID, seconds=float("nan"), poll_interval_seconds=_POLL
        )


@pytest.mark.asyncio
async def test_clamped_interval_prevents_busy_spin(monkeypatch):
    """显式传入过小的探测间隔会被夹到下限：探测次数有界，不会退化成忙等。"""
    from agent_mailbox import wait as wait_module

    probes: list[int] = []

    async def _counting_peek(**kwargs):
        probes.append(1)
        return []

    monkeypatch.setattr(wait_module.store, "peek", _counting_peek)

    await wait_for_mailbox(
        session_id=SESSION_ID, seconds=1, poll_interval_seconds=0.0
    )

    # 1 秒 / 0.2 秒下限 + 首轮 + 收尾轮：远小于"sleep(0) 立即返回"的忙等次数。
    assert 2 <= len(probes) <= 8, len(probes)


@pytest.mark.asyncio
async def test_tool_passes_requested_seconds_unclamped_and_reports_clamp(monkeypatch):
    """上限截断由门面负责：工具传原值，返回文本才能说明"超过上限已按 N 秒执行"。"""
    captured: dict = {}

    async def _fake_wait(**kwargs) -> WaitOutcome:
        captured.update(kwargs)
        return WaitOutcome(
            session_id=kwargs["session_id"],
            reason=WaitReason.timeout,
            requested_seconds=float(kwargs["seconds"]),
            timeout_seconds=MAX_WAIT_SECONDS,
            waited_seconds=86400.0,
            mailbox_available=True,
        )

    monkeypatch.setattr(wait_tools, "wait_for_mailbox", _fake_wait)

    text = await WaitToolkit().wait(
        timeout_seconds=200000, reason=_REASON, run_context=_run_context()
    )

    assert captured["seconds"] == 200000  # 不预截断
    assert captured["session_id"] == SESSION_ID
    assert captured["cancel_run_ids"] == (AGENT_RUN_ID, WORKFLOW_RUN_ID)
    assert captured["envelope_types"] == [
        EnvelopeType.steer,
        EnvelopeType.message,
    ]
    assert _TIMEOUT_HINT in text
    assert "超过上限已按 86400 秒执行" in text


@pytest.mark.asyncio
async def test_tool_fails_fast_without_workflow_run_id():
    """缺少 workflow run 标识时快速失败：此时 drain 也不会消费，等待没有意义。"""
    await store.enqueue(_message("m1"))
    context = _run_context(session_state={"_session_extra_data": {"run_mode": "orchestrated"}})

    text = await WaitToolkit().wait(
        timeout_seconds=30, reason=_REASON, run_context=context
    )

    assert text.startswith("[等待失败]")


@pytest.mark.asyncio
async def test_tool_tolerates_missing_session_state_and_session_id():
    """``session_state`` 缺失（None）或 ``session_id`` 缺失时返回失败说明，不抛异常。"""
    toolkit = WaitToolkit()

    no_state = RunContext(run_id=AGENT_RUN_ID, session_id=LOOP_SESSION_ID, session_state=None)
    no_session = RunContext(run_id=AGENT_RUN_ID, session_id="", session_state={})

    assert (
        await toolkit.wait(timeout_seconds=30, reason=_REASON, run_context=no_state)
    ).startswith("[等待失败]")
    assert (
        await toolkit.wait(timeout_seconds=30, reason=_REASON, run_context=no_session)
    ).startswith("[等待失败]")


@pytest.mark.asyncio
async def test_tool_reports_unavailable_mailbox_in_short_reason():
    """mailbox 不可用时在简短原因里如实带上该事实。"""
    store.configure_engine(None)

    text = await WaitToolkit().wait(
        timeout_seconds=1, reason=_REASON, run_context=_run_context()
    )

    assert _TIMEOUT_HINT in text
    assert "mailbox 不可用" in text
    assert len(text.splitlines()) == 1


@pytest.mark.asyncio
async def test_tool_reports_cancelled_run():
    """run 被取消时工具输出取消语义（含真实等待秒数），供模型停止工作。"""
    from agno.run.cancel import acancel_run, acleanup_run, aregister_run

    await aregister_run(WORKFLOW_RUN_ID)
    try:
        await acancel_run(WORKFLOW_RUN_ID)
        # 工具走真实探测间隔（默认 2s）：首轮探测无邮件后即命中取消，无需等待。
        text = await WaitToolkit().wait(
            timeout_seconds=300, reason=_REASON, run_context=_run_context()
        )
    finally:
        await acleanup_run(WORKFLOW_RUN_ID)

    assert _CANCEL_HINT in text
    assert "{waited}" not in text, "f-string 渲染缺陷回归：必须输出真实等待秒数"
    assert len(text.splitlines()) == 1


@pytest.mark.asyncio
async def test_wait_propagates_task_cancellation():
    """调用方任务被取消时如实上抛 CancelledError（供上层走取消路径），不吞掉。"""
    import asyncio

    task = asyncio.create_task(
        wait_for_mailbox(session_id=SESSION_ID, seconds=300, poll_interval_seconds=_POLL)
    )
    await asyncio.sleep(0.05)
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task


@pytest.mark.asyncio
async def test_tool_remembers_signaled_mail_and_keeps_waiting(monkeypatch):
    """工具把已提前返回过的邮件记进 session_state：同一封邮件第二次不再立即返回。"""
    await store.enqueue(_message("m1"))
    captured: list[dict] = []

    async def _capturing_wait(**kwargs) -> WaitOutcome:
        captured.append(kwargs)
        return await wait_for_mailbox(**kwargs)

    monkeypatch.setattr(wait_tools, "wait_for_mailbox", _capturing_wait)
    toolkit = WaitToolkit()
    context = _run_context()

    first = await toolkit.wait(
        timeout_seconds=30, reason=_REASON, run_context=context
    )
    assert _MAIL_HINT in first

    # 邮件仍停在收件箱（drain 尚未消费，例如超出注入预算）：第二次等待不应立即返回。
    second = await toolkit.wait(
        timeout_seconds=1, reason=_REASON, run_context=context
    )

    assert captured[1]["ignore_message_ids"] == ("m1",)
    assert _TIMEOUT_HINT in second


@pytest.mark.asyncio
async def test_signaled_ids_bookkeeping_is_bounded():
    """记账只保留最近若干条，避免 session_state 无界增长。"""
    session_state: dict = {}
    for index in range(30):
        wait_tools._remember_signaled(session_state, f"m{index}")

    kept = session_state[wait_tools._SIGNALED_IDS_KEY]

    assert len(kept) == wait_tools._MAX_SIGNALED_IDS
    assert kept[-1] == "m29"
    assert "m0" not in kept


# ---------------------------------------------------------------------------
# 与 HITL 工具的使用边界
# ---------------------------------------------------------------------------


def test_injected_text_layers_do_not_duplicate_each_other():
    """注入上下文的两段文本各司其职：工具说明讲"是什么/边界"，instructions 讲"怎么用"。"""
    instructions = WaitToolkit.DEFAULT_INSTRUCTIONS
    wait_function = WaitToolkit().get_async_functions()["wait"]
    wait_function.process_entrypoint()
    description = wait_function.description or ""

    # 怎么用：窗口语义 + 按返回原因继续，只在 instructions 里讲一次。
    assert "预期的完成窗口" in instructions
    assert _TOOL_PARAM in instructions
    # instructions 的分支指称必须与返回文本的概念对得上（否则模型无法把返回值映射到下一步）。
    assert _MAIL_HINT in instructions
    assert _TIMEOUT_HINT in instructions
    assert _CANCEL_HINT in instructions
    # 是什么/边界：工具说明只保留一段（用途 + 不要用它等用户回答）。
    assert "不要用它等待用户回答" in description
    assert "严禁用 `wait` 等用户回答" in instructions
    assert "get_user_input" not in description + instructions
    assert "ask_user" not in description + instructions
    assert len(description.splitlines()) <= 8
    # 超时不能作为等待依据；工具说明与使用规则都保留有明确异步回传依据时的等待能力，
    # 且依据必须可核对（平台注册通知 / 数字员工返回内容中的明确声明），不写抽象的"已确认"。
    for prompt in (description, instructions):
        assert "远端执行状态不确定" in prompt
        assert "平台异步任务注册通知" in prompt
        assert "明确写明" in prompt
    assert "不要调用 `wait`" in instructions


def test_main_agent_instructions_defer_wait_rules_to_toolkit():
    """等待规则由 WaitToolkit 提供。"""
    from agents.loop_orchestration_agent import _build_instructions

    text = _build_instructions()

    assert "`wait`" not in text
