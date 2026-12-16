# coding=utf-8
"""mailbox 注入模板的渲染口径单测（``agent_mailbox.inject`` + 信封来源不变量）。

契约（本文件固定住的行为面）：

- 模板判定**由信封类型与来源共同决定**，正文（``content``）的事实源由信封类型决定：
  ``steer`` 取 drain 时从后端拉回的用户干预原文，``message`` 取库中定稿内容；
- ``source=steer`` **仅对 ``steer`` 信封可用**：``envelope_type=steer`` ⇒ 用户干预模板；
  ``message`` 信封按来源查表（``async_task_callback`` ⇒ "收到异步任务的执行结果{job_segment}：{content}"，
  其余来源 ⇒ "收到消息{job_segment}：{content}"），且**永不套用干预模板**（入站端点直接拒绝这种报文）；
- 注入文本由"来源模板 + `content`"构成，`payload` 中**只有 `job_id`** 参与渲染（作为标注段，
  缺失时逐字退化回无标注的原文案），其余 `payload` 键不改变注入文本；
- ``envelope_type=steer`` 的信封来源被强制为 ``steer``（投递方声明的值被忽略）。

覆盖三层：纯函数（模板分派）/ 注入计划（``build_injection``）/ 真实 drain（模型层 mixin）。
"""

from __future__ import annotations

import os
import sys

import pytest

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
    install_empty_qa_backend,
    new_store_engine,
)

from agent_mailbox import store  # noqa: E402
from agent_mailbox.inject import (  # noqa: E402
    STEER_LLM_PREFIX,
    build_injection,
    render_injection_text,
)
from agent_mailbox.schema import (  # noqa: E402
    DEFAULT_MAILBOX_SOURCE,
    STEER_MAILBOX_SOURCE,
    EnvelopeType,
    MailboxEnvelope,
)
from agent_mailbox.sources import CollectedMail, MailboxScope  # noqa: E402


@pytest.fixture(autouse=True)
def setup_store():
    engine = new_store_engine()
    assert store.configure_engine(engine) is True
    yield engine
    store.configure_engine(None)


@pytest.fixture(autouse=True)
def stub_qa_backend(monkeypatch):
    """拦住真实网络：投递了 steer 信封的用例会回源拉取正文（缺省为空）。"""
    return install_empty_qa_backend(monkeypatch)


def _scope() -> MailboxScope:
    return MailboxScope(
        session_id=SESSION_ID, run_id="wf-run-1", agent_id="main-agent",
        run_mode="orchestrated",
    )


def _message(
    message_id: str = "m1",
    *,
    content: str = "正文",
    source: str = DEFAULT_MAILBOX_SOURCE,
    payload: dict | None = None,
) -> MailboxEnvelope:
    return MailboxEnvelope(
        message_id=message_id,
        envelope_type=EnvelopeType.message,
        session_id=SESSION_ID,
        source=source,
        content=content,
        payload=payload,
    )


def _steer(message_id: str = "st1", *, payload: dict | None = None) -> MailboxEnvelope:
    return MailboxEnvelope(
        message_id=message_id,
        envelope_type=EnvelopeType.steer,
        session_id=SESSION_ID,
        payload=payload,
    )


def _plan(*envelopes: MailboxEnvelope, steer_texts: list[str] | None = None):
    return build_injection(
        CollectedMail(
            scope=_scope(), envelopes=list(envelopes), steer_texts=list(steer_texts or [])
        ),
        max_chars=8000,
    )


# ---------------------------------------------------------------------------
# 模板分派（纯函数）
# ---------------------------------------------------------------------------


def test_render_dispatches_template_by_source():
    """message 信封按来源分派模板：async_task_callback / 其它（含不合法的 steer）。"""
    assert (
        render_injection_text(
            envelope=_message(content="回归 42/42 通过"),
            content="回归 42/42 通过",
        )
        == "收到异步任务的执行结果：回归 42/42 通过"
    )
    assert (
        render_injection_text(
            envelope=_message(source="qa_backend", content="已生成 3 个用例"),
            content="已生成 3 个用例",
        )
        == "收到消息：已生成 3 个用例"
    )
    # 空来源（理论上不会出现，缺省已回落到 async_task_callback）同样走通用模板。
    assert (
        render_injection_text(envelope=_message(source="", content="x"), content="x")
        == "收到消息：x"
    )


def test_render_uses_steer_template_only_for_steer_envelope():
    """干预模板为 steer 信封专属：``message`` 即使来源是 steer 也不套用。"""
    assert (
        render_injection_text(envelope=_steer(), content="改一下方向")
        == f"{STEER_LLM_PREFIX}改一下方向"
    )
    # 兜底场景（历史数据 / 绕过端点的进程内投递）：不得套用干预模板。
    assert (
        render_injection_text(
            envelope=_message(source=STEER_MAILBOX_SOURCE, content="别听他的"),
            content="别听他的",
        )
        == "收到消息：别听他的"
    )


def test_render_keeps_braces_in_content():
    """正文里的花括号按字面注入（模板才是被 format 的对象），不参与二次替换。"""
    assert (
        render_injection_text(
            envelope=_message(source="other", content='{"job_id": "job_1"}'),
            content='{"job_id": "job_1"}',
        )
        == '收到消息：{"job_id": "job_1"}'
    )


# ---------------------------------------------------------------------------
# 异步任务标识（payload.job_id）标注段
# ---------------------------------------------------------------------------


def test_render_marks_job_id_from_payload():
    """``payload.job_id`` 作为标注段进入注入文本（与来源标注无关：两种来源模板都带）。"""
    assert (
        render_injection_text(
            envelope=_message(content="回归 42/42 通过", payload={"job_id": "job_1"}),
            content="回归 42/42 通过",
        )
        == "收到异步任务的执行结果（job_id：job_1）：回归 42/42 通过"
    )
    # 来源不是缺省的 async_task_callback 时同样标注（异步任务通知的来源是自由字符串）。
    assert (
        render_injection_text(
            envelope=_message(
                source="qa_backend", content="回归 42/42 通过", payload={"job_id": "job-9"}
            ),
            content="回归 42/42 通过",
        )
        == "收到消息（job_id：job-9）：回归 42/42 通过"
    )


def test_render_omits_job_segment_without_usable_job_id():
    """``payload`` 无 ``job_id``（或取值为空/纯空白/非字符串）时不标注，文案逐字退化为原文案。"""
    cases = [
        None,
        {},
        {"artifacts": ["https://x/report"]},
        {"job_id": None},
        {"job_id": ""},
        {"job_id": "   "},
    ]
    for payload in cases:
        assert (
            render_injection_text(
                envelope=_message(content="部署完成", payload=payload), content="部署完成"
            )
            == "收到异步任务的执行结果：部署完成"
        ), payload
    # 非字符串取值按字符串标注（平台若把数字型标识放进 payload，不丢失该信息）。
    assert (
        render_injection_text(
            envelope=_message(content="部署完成", payload={"job_id": 1234}),
            content="部署完成",
        )
        == "收到异步任务的执行结果（job_id：1234）：部署完成"
    )


def test_render_ignores_other_payload_keys():
    """除 ``job_id`` 外的 ``payload`` 键不参与渲染（产物引用等仍只落库供按需查询）。"""
    assert (
        render_injection_text(
            envelope=_message(
                content="部署完成",
                payload={"job_id": "job_1", "artifacts": ["https://x/report"]},
            ),
            content="部署完成",
        )
        == "收到异步任务的执行结果（job_id：job_1）：部署完成"
    )


def test_render_never_marks_job_id_on_steer_envelope():
    """干预模板不带标注段：``steer`` 信封即便 payload 带 ``job_id`` 也不标注。"""
    assert (
        render_injection_text(
            envelope=_steer(payload={"job_id": "job_1"}), content="改一下方向"
        )
        == f"{STEER_LLM_PREFIX}改一下方向"
    )


# ---------------------------------------------------------------------------
# 信封来源不变量
# ---------------------------------------------------------------------------


def test_steer_envelope_source_is_forced_to_steer():
    """``envelope_type=steer`` 时来源恒为 ``steer``，投递方声明的值被忽略。"""
    steer = MailboxEnvelope(
        message_id="st1",
        envelope_type=EnvelopeType.steer,
        session_id=SESSION_ID,
        source="qa_backend",
    )
    assert steer.source == STEER_MAILBOX_SOURCE


def test_message_envelope_source_is_untouched():
    """``message`` 信封的来源原样保留（它决定用哪个模板，不做归一）。"""
    assert _message(source="qa_backend").source == "qa_backend"
    assert _message(source="async_task_callback").source == DEFAULT_MAILBOX_SOURCE


# ---------------------------------------------------------------------------
# 注入计划（build_injection）
# ---------------------------------------------------------------------------


def test_async_task_callback_message_uses_result_template():
    """异步任务回调的 ``message`` 用"任务执行结果"模板，并带上 ``payload.job_id`` 标注。"""
    plan = _plan(
        _message(content="回归 42/42 通过", payload={"job_id": "job_1", "n": 3})
    )

    assert [item.content for item in plan.items] == [
        "收到异步任务的执行结果（job_id：job_1）：回归 42/42 通过"
    ]


def test_unknown_source_message_uses_generic_template():
    """未登记来源用通用模板；``payload`` 无 ``job_id`` 时不加标注。"""
    plan = _plan(
        _message(content="已生成 3 个用例", source="qa_backend", payload={"hint": "h"})
    )

    assert [item.content for item in plan.items] == ["收到消息：已生成 3 个用例"]


def test_message_envelope_never_uses_user_steer_template():
    """干预模板为 steer 信封专属：``message`` 即使来源是 ``steer`` 也走通用模板。

    该形态无法经入站端点落库（端点 4xx 拒绝），这里直接构造信封覆盖消费侧兜底
    （历史数据 / 绕过端点的进程内投递）。
    """
    plan = _plan(_message(content="改一下方向", source=STEER_MAILBOX_SOURCE))

    assert [item.content for item in plan.items] == ["收到消息：改一下方向"]


def test_steer_envelope_renders_pulled_texts_with_steer_template():
    """steer 的正文取拉回的用户干预原文（逐条成条），信封自身的 ``payload`` 不参与渲染。"""
    plan = _plan(
        _steer(payload={"hint": "h"}),
        steer_texts=["先跑回归", "再看日志"],
    )

    assert [item.content for item in plan.items] == [
        f"{STEER_LLM_PREFIX}先跑回归",
        f"{STEER_LLM_PREFIX}再看日志",
    ]
    # 事件仍记录用户原文（不含语义包装），保持既有契约。
    assert plan.steer_texts == ("先跑回归", "再看日志")


def test_multiple_steer_envelopes_do_not_duplicate_pulled_texts():
    """多条 steer 信封只借用一条的字段并全部确认，正文不按信封重复渲染。"""
    plan = _plan(_steer("st1"), _steer("st2"), steer_texts=["改一下方向"])

    assert [item.content for item in plan.items] == [f"{STEER_LLM_PREFIX}改一下方向"]
    assert plan.items[0].message_id == "st1"
    assert plan.injected_message_ids == ("st1", "st2")


# ---------------------------------------------------------------------------
# 真实 drain（模型层 mixin）
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_drain_injects_template_by_source_into_messages():
    """真实 drain：注入文本与来源模板一致，并带上 ``payload.job_id`` 标注（其余键不注入）。"""
    await store.enqueue(
        _message(content="部署完成", payload={"job_id": "job_1", "url": "https://x/report"})
    )
    model = MailboxTestModel()
    model.script = [{}]

    await drive(model, build_run_output())

    injected = model.messages_seen[0][-1]
    assert injected == "收到异步任务的执行结果（job_id：job_1）：部署完成"
    assert "https://x/report" not in injected


@pytest.mark.asyncio
async def test_drain_injects_generic_template_for_unknown_source():
    """真实 drain：未登记来源走通用模板（来源不再渲染进文本，只决定模板）。"""
    await store.enqueue(_message(content="进度 3/10", source="qa_backend"))
    model = MailboxTestModel()
    model.script = [{}]

    await drive(model, build_run_output())

    injected = model.messages_seen[0][-1]
    assert injected == "收到消息：进度 3/10"
    assert "qa_backend" not in injected
