"""验证统一截断的字段规则、UTF-8 边界和副本行为。"""

import logging

import pytest
from agno.models.response import ToolExecution
from agno.run.agent import RunContentEvent, RunErrorEvent, ToolCallCompletedEvent
from agno.run.workflow import (
    LoopExecutionCompletedEvent,
    StepCompletedEvent,
    WorkflowCompletedEvent,
    workflow_run_output_event_from_dict,
)
from agno.workflow.types import StepOutput

from redis_event_buffer import NEVER_TRUNCATE_EVENT_TYPES, PROTECTED_EVENT_FIELDS
from schema.remote_events import is_remote_forwarded, mark_remote_forwarded
from settings import get_settings
from workflow import event_content_truncation as truncation
from workflow.event_content_truncation import truncate_event_content


def test_rules_respect_protected_fields():
    """剥离和截断表的顶层字段不与保护集重叠，截断字段按优先级排列。"""
    rules = [truncation._REMOTE_SHARED_STRIP, *truncation._REMOTE_STRIP.values()]
    for fields in truncation._CONTENT_FIELDS.values():
        priorities = [priority for _, priority, _ in fields]
        assert priorities == sorted(priorities)
        rules.append(fields)
    assert not {rule[0].split(".")[0] for fields in rules for rule in fields} & PROTECTED_EVENT_FIELDS


@pytest.mark.parametrize("event_type", sorted(NEVER_TRUNCATE_EVENT_TYPES))
def test_protected_events_are_not_modified(monkeypatch, event_type):
    """保护类型完全原样返回，连全局剥离规则也跳过。"""
    monkeypatch.setenv("EVENT_CONTENT_MAX_BYTES", "4")
    event = RunContentEvent(event=event_type, content="完整正文", model_provider_data={"key": 1})
    mark_remote_forwarded(event)
    assert truncate_event_content(event) is event
    assert event.model_provider_data == {"key": 1}


def test_normal_and_structured_content_keeps_identity(monkeypatch):
    """刚好达到上限或使用结构化正文时，不创建副本。"""
    monkeypatch.setenv("EVENT_CONTENT_MAX_BYTES", "4")
    for content in ("abcd", {"text": "很长的正文"}):
        event = RunContentEvent(content=content)
        mark_remote_forwarded(event)
        assert truncate_event_content(event) is event


def test_remote_step_strips_children_and_truncates_copy(monkeypatch):
    """剥离子步骤并截展示正文，保留步骤状态和动态属性。"""
    monkeypatch.setenv("EVENT_CONTENT_MAX_BYTES", "5")
    step = StepOutput(content="中文测试", steps=[StepOutput(content="子步骤")])
    event = StepCompletedEvent(step_response=step)
    event.event_index = 17
    mark_remote_forwarded(event)

    result = truncate_event_content(event)

    assert result is not event
    assert result.step_response is not step
    assert result.step_response.steps is None
    assert result.step_response.content == "中[已截断，原文12字节]"
    assert result.event_index == 17
    assert is_remote_forwarded(result)
    assert step.content == "中文测试"
    assert len(step.steps) == 1
    assert truncate_event_content(result) is result


def test_remote_step_handles_deserialized_step_response(monkeypatch):
    """远程工作流反序列化后的字典同样只修改副本。"""
    monkeypatch.setenv("EVENT_CONTENT_MAX_BYTES", "5")
    step = {"content": "原始正文", "steps": [{"content": "子步骤"}]}
    event = workflow_run_output_event_from_dict({"event": "StepCompleted", "step_response": step})
    mark_remote_forwarded(event)

    result = truncate_event_content(event)

    assert result.step_response is not step
    assert result.to_dict()["step_response"] == {"content": "原[已截断，原文12字节]", "steps": None}
    assert step == {"content": "原始正文", "steps": [{"content": "子步骤"}]}


def test_remote_strips_display_containers_below_limit():
    """小事件仍剥离远程快照和提供商附加数据。"""
    event = WorkflowCompletedEvent(
        content="正文", step_results=[StepOutput()],
        step_executor_runs=[object()], run_output=object(),
    )
    event.model_provider_data = {"key": "value"}
    loop = LoopExecutionCompletedEvent(all_results=[[StepOutput()]])
    mark_remote_forwarded(event)
    mark_remote_forwarded(loop)

    result = truncate_event_content(event)

    assert result.content == event.content
    assert result.step_results == result.step_executor_runs == []
    assert result.run_output is result.model_provider_data is None
    assert event.step_results and event.step_executor_runs and event.run_output
    assert truncate_event_content(loop).all_results == []
    assert loop.all_results


def test_main_agent_limits_reasoning_and_tool_event_only(monkeypatch):
    """本地推理和工具展示可截，终稿与原工具记录保留。"""
    monkeypatch.setenv("EVENT_CONTENT_MAX_BYTES", "4")
    original = "tool result"
    tool = ToolExecution(result=original, tool_args={"user_input": original})
    tool_event = ToolCallCompletedEvent(tool=tool, content=original)
    tool_display = truncate_event_content(tool_event)
    assert tool_display.tool is not tool
    assert tool_display.tool.result == tool_display.content == "tool[已截断，原文11字节]"
    assert tool.result == tool_event.content == original
    assert tool_display.tool.tool_args is tool.tool_args

    event = RunContentEvent(content=original, reasoning_content=original, model_provider_data={"key": 1})
    result = truncate_event_content(event)
    assert result.reasoning_content == tool_display.content
    assert result.content == original
    assert result.model_provider_data is event.model_provider_data
    for final_event in (
        StepCompletedEvent(step_response=StepOutput(content=original)),
        WorkflowCompletedEvent(content=original, step_results=[StepOutput(content=original)]),
    ):
        assert truncate_event_content(final_event) is final_event


def test_zero_disables_stripping_and_truncation(monkeypatch):
    """环境变量设置为 0 时保留远程事件原件。"""
    monkeypatch.setenv("EVENT_CONTENT_MAX_BYTES", "0")
    event = RunContentEvent(content="未截断", model_provider_data={"key": 1})
    mark_remote_forwarded(event)
    assert get_settings().event_storage.content_max_bytes == 0
    assert truncate_event_content(event) is event


def test_copy_failure_preserves_event(monkeypatch, caplog):
    """副本创建失败时告警并放行原件。"""
    monkeypatch.setenv("EVENT_CONTENT_MAX_BYTES", "4")
    monkeypatch.setattr(truncation, "log_warning", logging.getLogger(__name__).warning)

    def fail_copy(_event):
        """模拟自定义事件禁止拷贝。"""
        raise TypeError("copy failed")

    monkeypatch.setattr(truncation, "copy", fail_copy)
    event = RunContentEvent(reasoning_content="需要截断的推理")
    assert truncate_event_content(event) is event
    assert "copy failed" in caplog.text
    error = RunErrorEvent(content="保留错误")
    assert truncate_event_content(error) is error
