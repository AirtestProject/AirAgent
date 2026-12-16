# coding=utf-8
"""成功正文回退只适用于真正缺失的完成快照。"""

from types import SimpleNamespace

import pytest
from pydantic import BaseModel

from digital_worker.types import DigitalWorkerTerminalState
from tools.task_result_content import select_terminal_payload


class _Answer(BaseModel):
    answer: str


@pytest.mark.parametrize("content", ["", {}, [], 0, False, _Answer(answer="结果")])
def test_real_snapshot_keeps_payload_identity(content):
    """所有实际快照保持既有转换值，不重新归一化或修改事件。"""
    event = SimpleNamespace(content=content)
    terminal = DigitalWorkerTerminalState(
        status="completed", last_event=event, last_event_name="RunCompleted",
        accumulated_content="旧正文",
    )
    payload = {"existing": "转换结果"}
    assert select_terminal_payload(terminal, payload, result_status="SUCCESS") is payload
    assert event.content is content


@pytest.mark.parametrize("status", ["error", "timeout", "cancelled"])
def test_non_success_terminal_does_not_fall_back(status):
    """非成功终态即使已有部分正文也不改写失败结果。"""
    terminal = DigitalWorkerTerminalState(
        status=status, last_event=SimpleNamespace(content=None),
        last_event_name="RunCompleted", accumulated_content="部分正文",
    )
    payload = {}
    assert select_terminal_payload(terminal, payload, result_status="SUCCESS") is payload


@pytest.mark.parametrize("event_name", ["RunCompleted", "TeamRunCompleted", "WorkflowCompleted"])
@pytest.mark.parametrize("missing", [False, True])
def test_absent_snapshot_uses_accumulated_content(event_name, missing):
    """仅 Agent 完成可复用累计正文；团队和工作流不猜测成员来源。"""
    event = SimpleNamespace() if missing else SimpleNamespace(content=None)
    terminal = DigitalWorkerTerminalState(
        status="completed", last_event=event, last_event_name=event_name,
        accumulated_content="正文  \n",
    )
    expected = {"content": "正文  \n"} if event_name == "RunCompleted" else {}
    assert select_terminal_payload(terminal, {}, result_status="SUCCESS") == expected
    assert getattr(event, "content", None) is None
    assert hasattr(event, "content") is (not missing)


@pytest.mark.parametrize("event_name,result_status", [
    ("RunError", "SUCCESS"), ("RunCompleted", "FAILED"), ("", "SUCCESS"),
])
def test_unknown_event_or_failed_mapping_keeps_payload(event_name, result_status):
    """已知完成事件与成功映射缺一不可，不掩盖已有错误判定。"""
    terminal = DigitalWorkerTerminalState(
        status="completed", last_event=SimpleNamespace(content=None),
        last_event_name=event_name, accumulated_content="部分正文",
    )
    payload = {}
    assert select_terminal_payload(terminal, payload, result_status=result_status) is payload
