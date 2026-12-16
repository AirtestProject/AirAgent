"""能力开关判定日志和守卫拒绝文案测试。"""

import logging

import pytest
from agno.utils.log import set_log_level_to_debug, set_log_level_to_info

from agents.capabilities import REJECTION_PREFIX, rejection_reason
from agents.loop_orchestration_agent import LoopOrchestrationAgent


class _ListHandler(logging.Handler):
    """收集不传播到根 logger 的 Agno 日志。"""

    def __init__(self):
        super().__init__(level=logging.DEBUG)
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


@pytest.mark.parametrize(
    ("enabled", "level", "action"),
    [
        (False, logging.WARNING, "移除工具"),
        (True, logging.DEBUG, "挂载工具"),
    ],
)
def test_capability_decision_logging(enabled, level, action):
    """状态变化记录警告，常态记录调试日志，两者均保留判定字段。"""
    agent = LoopOrchestrationAgent(db=None, id="main-agent")
    agno_logger = logging.getLogger("agno")
    handler = _ListHandler()
    old_level = agno_logger.level
    agno_logger.addHandler(handler)
    set_log_level_to_debug()
    try:
        agent._log_capability_decisions(
            current={"hitl": enabled},
            previous={"hitl": True},
            source="请求参数",
            session_id="sess-1:loop",
            session_state={"_workflow_run_id": "wf-run-9"},
        )
    finally:
        set_log_level_to_info()
        agno_logger.removeHandler(handler)
        agno_logger.setLevel(old_level)

    record, = [
        record for record in handler.records if "capability=hitl" in record.getMessage()
    ]
    assert record.levelno == level
    for field in (
        "tool=ask_user",
        "session_id=sess-1:loop",
        "run_id=wf-run-9",
        "previous=True",
        f"current={enabled}",
        "source=请求参数",
        f"action={action}",
    ):
        assert field in record.getMessage()


def test_rejection_reason_prefix_stable():
    """守卫拒绝用固定前缀和工具名区分工具执行失败。"""
    reason = rejection_reason("call_multimodal_subagent")
    assert reason.startswith(REJECTION_PREFIX)
    assert "call_multimodal_subagent" in reason
