# coding=utf-8
"""验证会话落库前的超长工具调用结果截断。"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest
from agno.models.response import ToolExecution
from agno.run.agent import RunContentEvent, ToolCallCompletedEvent
from agno.run.team import ToolCallCompletedEvent as TeamToolCallCompletedEvent

from workflow import session_event_truncation
from workflow.event_storage_filter import EventStorageFilterMixin
from workflow.session_event_truncation import (
    KEPT_TOOL_RESULT_CHARS,
    MAX_TOOL_RESULT_CHARS,
    truncate_tool_call_results_for_storage,
)

# 超过阈值的常用测试文本长度（150 万字符）。
_OVERSIZED_CHARS = MAX_TOOL_RESULT_CHARS + 500_000


def _tool_event(
    *,
    result: Any = None,
    content: Any = None,
    team: bool = False,
) -> Any:
    """构造工具调用完成事件，默认携带完整控制字段。"""
    tool = ToolExecution(
        tool_call_id="call-1",
        tool_name="big_tool",
        tool_args={"query": "x"},
        tool_call_error=False,
        result=result,
    )
    event_factory = TeamToolCallCompletedEvent if team else ToolCallCompletedEvent
    extra: dict[str, Any] = {"team_id": "team-1"} if team else {"agent_id": "agent-1"}
    return event_factory(
        run_id="run-1",
        session_id="session-1",
        tool=tool,
        content=content,
        **extra,
    )


def _truncate_one(event: Any, *, session_id: str | None = "session-1") -> Any:
    """调用门面函数并返回唯一事件。"""
    truncated = truncate_tool_call_results_for_storage([event], session_id=session_id)
    assert len(truncated) == 1
    return truncated[0]


def _expected_truncation(original: str, size_mb: str) -> str:
    """按设计拼出期望的截断结果。"""
    return f"{original[:KEPT_TOOL_RESULT_CHARS]}[长文本被截断 (原文{size_mb}MB) ]"


def test_truncates_oversized_result_and_content() -> None:
    """result 与 content 同时超阈值时，两者都被截断为同一形态。"""
    original = "x" * _OVERSIZED_CHARS
    event = _tool_event(result=original, content=original)

    truncated = _truncate_one(event)

    expected = _expected_truncation(original, "1.43")
    assert truncated is not event
    assert truncated.tool.result == expected
    assert truncated.content == expected
    assert len(truncated.tool.result) == KEPT_TOOL_RESULT_CHARS + len(
        "[长文本被截断 (原文1.43MB) ]"
    )


@pytest.mark.parametrize("team", [False, True])
@pytest.mark.parametrize("field", ["result", "content"])
@pytest.mark.parametrize("event_index", [0, 132])
def test_truncation_preserves_replay_cursor(team, field, event_index) -> None:
    """截断落库副本保留真实序号，数据库回放不按空洞重新编号。"""
    from workflow.event_replay import stored_event_replay_dicts

    original = "x" * (MAX_TOOL_RESULT_CHARS + 1)
    event = _tool_event(team=team, **{field: original})
    event.event_index = event_index
    workflow = _new_storage_workflow()
    run = _Run([event])

    workflow.save_run(run, "session-1")

    saved = workflow.saved_run_events[0][0]
    assert saved.event_index == event_index
    # 经序列化与 agno 反序列化，模拟数据库往返后的事件。
    restored = type(saved).from_dict(saved.to_dict())
    replay_run = SimpleNamespace(events=[restored])
    frames = stored_event_replay_dicts(replay_run, "run-1", event_index - 1)
    assert [item["event_index"] for item in frames] == [event_index]
    assert stored_event_replay_dicts(replay_run, "run-1", event_index) == []
    assert event.event_index == event_index
    if field == "result":
        assert event.tool.result == original
    else:
        assert event.content == original


def test_exact_threshold_is_not_truncated() -> None:
    """恰好等于阈值时保持原样。"""
    original = "y" * MAX_TOOL_RESULT_CHARS
    event = _tool_event(result=original, content=original)

    truncated = _truncate_one(event)

    assert truncated is event
    assert truncated.tool.result == original
    assert truncated.content == original


def test_one_char_over_threshold_is_truncated() -> None:
    """阈值加一个字符即触发截断。"""
    original = "z" * (MAX_TOOL_RESULT_CHARS + 1)
    event = _tool_event(result=original)

    truncated = _truncate_one(event)

    assert truncated.tool.result == _expected_truncation(original, "0.95")
    assert truncated.content is None


def test_marker_uses_utf8_bytes_and_two_decimals() -> None:
    """标记按 UTF-8 字节数换算 MB，保留 2 位小数。"""
    original = "a" * 3_741_824  # 3,741,824 / 1024 / 1024 = 3.57 MB
    event = _tool_event(result=original)

    truncated = _truncate_one(event)

    assert truncated.tool.result.endswith("[长文本被截断 (原文3.57MB) ]")
    assert truncated.tool.result.startswith("a" * KEPT_TOOL_RESULT_CHARS)


def test_team_tool_call_event_uses_same_rule() -> None:
    """TeamToolCallCompleted 与 ToolCallCompleted 使用同一截断规则。"""
    original = "m" * _OVERSIZED_CHARS
    event = _tool_event(result=original, team=True)
    assert getattr(event, "event", None) == "TeamToolCallCompleted"

    truncated = _truncate_one(event)

    assert truncated.tool.result == _expected_truncation(original, "1.43")


def test_non_string_content_is_preserved() -> None:
    """content 非字符串时原样保留，tool.result 仍按规则截断。"""
    original = "q" * _OVERSIZED_CHARS
    content = {"summary": "large", "rows": list(range(10))}
    event = _tool_event(result=original, content=content)

    truncated = _truncate_one(event)

    assert truncated.content is content
    assert truncated.tool.result == _expected_truncation(original, "1.43")


def test_control_fields_are_preserved() -> None:
    """工具控制字段与事件身份字段不被改动。"""
    original = "c" * _OVERSIZED_CHARS
    event = _tool_event(result=original, content=original)

    truncated = _truncate_one(event)

    assert truncated.tool.tool_call_id == "call-1"
    assert truncated.tool.tool_name == "big_tool"
    assert truncated.tool.tool_args == {"query": "x"}
    assert truncated.tool.tool_call_error is False
    assert truncated.event == "ToolCallCompleted"
    assert truncated.run_id == "run-1"
    assert truncated.session_id == "session-1"
    assert truncated.agent_id == "agent-1"


def test_original_event_is_not_mutated() -> None:
    """截断只产出副本，原始事件对象保持完整原文。"""
    original = "o" * _OVERSIZED_CHARS
    event = _tool_event(result=original, content=original)

    _truncate_one(event)

    assert event.tool.result == original
    assert event.content == original


def test_repeated_processing_is_idempotent() -> None:
    """对同一事件重复处理不会追加第二个标记。"""
    original = "i" * _OVERSIZED_CHARS
    event = _tool_event(result=original, content=original)

    first = _truncate_one(event)
    second = _truncate_one(first)

    assert second.tool.result == first.tool.result
    assert second.content == first.content
    assert second.tool.result.count("[长文本被截断") == 1


def test_non_target_event_is_not_truncated() -> None:
    """非工具调用事件即使内容超长也不截断。"""
    original = "n" * _OVERSIZED_CHARS
    event = RunContentEvent(
        run_id="run-1",
        session_id="session-1",
        agent_id="agent-1",
        content=original,
    )

    truncated = _truncate_one(event)

    assert truncated is event
    assert truncated.content == original


def test_log_warning_on_truncation(monkeypatch: pytest.MonkeyPatch) -> None:
    """每个被截断的字段记录一条 warning，含定位信息。"""
    messages: list[str] = []
    monkeypatch.setattr(
        session_event_truncation, "log_warning", lambda message: messages.append(message)
    )
    original = "w" * _OVERSIZED_CHARS

    _truncate_one(_tool_event(result=original, content=original))

    assert len(messages) == 2
    assert "field=tool.result" in messages[0]
    assert "field=content" in messages[1]
    assert "session_id=session-1" in messages[0]
    assert "run_id=run-1" in messages[0]
    assert "tool=big_tool" in messages[0]
    assert "original_chars=1500000" in messages[0]
    assert "original_mb=1.43" in messages[0]


def test_no_log_without_truncation(monkeypatch: pytest.MonkeyPatch) -> None:
    """未截断时不记录 warning。"""
    messages: list[str] = []
    monkeypatch.setattr(
        session_event_truncation, "log_warning", lambda message: messages.append(message)
    )

    _truncate_one(_tool_event(result="small", content="small"))

    assert messages == []


class _Run:
    """最小 run 容器，提供 run 写入口需要的 run_id 与 events 字段。"""

    def __init__(self, events: list[Any]) -> None:
        self.run_id = "run-1"
        self.events = events


class _Session:
    """最小 session 容器，提供 _strip_events 需要的字段。"""

    def __init__(self, events: list[Any]) -> None:
        self.session_id = "session-1"
        self.runs = [_Run(events)]


class _RecordingParent:
    """记录父类写入口实际收到的 events 引用。

    run 写入口与 session 写入口分别记录，避免两类用例互相干扰。记录的是
    被替换到 ``run.events`` 上的列表对象本身，因此可用于断言"落库副本不是
    原始列表"；保存结束后宿主会恢复原始引用，但该副本对象仍留在列表里。
    """

    def __init__(self) -> None:
        self.saved_run_events: list[list[Any]] = []
        self.saved_session_events: list[list[Any]] = []

    def save_run(
        self,
        run: Any,
        session_id: str,
        user_id: Any = None,
        run_index: Any = None,
    ) -> None:
        self.saved_run_events.append(run.events)

    async def asave_run(
        self,
        run: Any,
        session_id: str,
        user_id: Any = None,
        run_index: Any = None,
    ) -> None:
        self.saved_run_events.append(run.events)

    def save_session(self, session: _Session) -> None:
        self.saved_session_events.append(session.runs[0].events)

    async def asave_session(self, session: _Session) -> None:
        self.saved_session_events.append(session.runs[0].events)


class _StorageWorkflow(EventStorageFilterMixin, _RecordingParent):
    """组合落库过滤能力与记录型父类。"""


def _new_storage_workflow() -> _StorageWorkflow:
    """构造用于落库测试的 workflow 实例。"""
    return _StorageWorkflow()


def test_save_run_truncates_result_and_content() -> None:
    """save_run 写入截断副本：tool.result 与 content 各自截断。"""
    workflow = _new_storage_workflow()
    original = "s" * _OVERSIZED_CHARS
    event = _tool_event(result=original, content=original)
    original_events = [event]
    run = _Run(original_events)

    workflow.save_run(run, "session-1")

    assert len(workflow.saved_run_events) == 1
    saved = workflow.saved_run_events[0]
    expected = _expected_truncation(original, "1.43")
    assert saved is not original_events
    assert saved[0].tool.result == expected
    assert saved[0].content == expected
    # 写完后恢复原始引用与原始事件内容，不污染后续读取 / 二次写入
    assert run.events is original_events
    assert event.tool.result == original
    assert event.content == original


@pytest.mark.asyncio
async def test_asave_run_truncates_and_restores_events() -> None:
    """asave_run 与 save_run 行为一致。"""
    workflow = _new_storage_workflow()
    original = "t" * _OVERSIZED_CHARS
    event = _tool_event(result=original, content=original)
    original_events = [event]
    run = _Run(original_events)

    await workflow.asave_run(run, "session-1")

    assert len(workflow.saved_run_events) == 1
    saved = workflow.saved_run_events[0]
    assert saved[0].tool.result == _expected_truncation(original, "1.43")
    assert saved[0].content == _expected_truncation(original, "1.43")
    assert run.events is original_events
    assert event.tool.result == original
    assert event.content == original


def test_two_save_run_calls_are_stable() -> None:
    """同一 run 连续两次保存，写入结果一致且只有一个标记。"""
    workflow = _new_storage_workflow()
    original = "u" * _OVERSIZED_CHARS
    event = _tool_event(result=original, content=original)
    original_events = [event]
    run = _Run(original_events)

    workflow.save_run(run, "session-1")
    workflow.save_run(run, "session-1")

    first, second = workflow.saved_run_events
    assert first[0].tool.result == second[0].tool.result
    assert second[0].tool.result.count("[长文本被截断") == 1
    assert run.events is original_events
    assert event.tool.result == original


def test_non_target_event_is_left_unchanged_on_save_run() -> None:
    """非 ToolCallCompleted/TeamToolCallCompleted 事件即使内容超长也原样落库。"""
    workflow = _new_storage_workflow()
    original = "n" * _OVERSIZED_CHARS
    event = RunContentEvent(
        run_id="run-1",
        session_id="session-1",
        agent_id="agent-1",
        content=original,
    )
    run = _Run([event])

    workflow.save_run(run, "session-1")

    saved = workflow.saved_run_events[0]
    assert len(saved) == 1
    assert saved[0].content == original
    assert "[长文本被截断" not in saved[0].content


def test_tool_missing_still_truncates_content_on_save_run() -> None:
    """tool 为 None 时仍按规则截断 content。"""
    workflow = _new_storage_workflow()
    original = "v" * _OVERSIZED_CHARS
    event = ToolCallCompletedEvent(
        run_id="run-1",
        session_id="session-1",
        tool=None,
        content=original,
    )
    run = _Run([event])

    workflow.save_run(run, "session-1")

    saved = workflow.saved_run_events[0]
    assert saved[0].tool is None
    assert saved[0].content == _expected_truncation(original, "1.43")


def test_save_run_passes_session_id_to_log(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """save_run 的 session_id 形参传到截断日志，用于会话定位。"""
    messages: list[str] = []
    monkeypatch.setattr(
        session_event_truncation, "log_warning", lambda message: messages.append(message)
    )
    workflow = _new_storage_workflow()
    original = "w" * _OVERSIZED_CHARS
    run = _Run([_tool_event(result=original)])

    workflow.save_run(run, "session-logged")

    assert messages
    assert "session_id=session-logged" in messages[0]


def test_save_session_does_not_truncate() -> None:
    """session 行不序列化 runs，session 写入口不再做截断。"""
    workflow = _new_storage_workflow()
    original = "k" * _OVERSIZED_CHARS
    event = _tool_event(result=original, content=original)
    original_events = [event]
    session = _Session(original_events)

    workflow.save_session(session)

    saved = workflow.saved_session_events[0]
    assert saved[0].tool.result == original
    assert saved[0].content == original
    assert session.runs[0].events is original_events


def test_dict_entries_are_skipped() -> None:
    """events 中出现字典条目时原样跳过，不抛异常。"""
    payload = {"event": "ToolCallCompleted", "content": "d" * _OVERSIZED_CHARS}

    truncated = truncate_tool_call_results_for_storage([payload])

    assert truncated[0] is payload


def test_non_dataclass_event_is_returned_unchanged() -> None:
    """非 dataclass 事件无法复制时原样返回，不阻断落库。"""
    event = SimpleNamespace(
        event="ToolCallCompleted",
        run_id="run-1",
        tool=SimpleNamespace(result="n" * _OVERSIZED_CHARS, tool_name="big_tool"),
        content="n" * _OVERSIZED_CHARS,
    )

    assert _truncate_one(event) is event
