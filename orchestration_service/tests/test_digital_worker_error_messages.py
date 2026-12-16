# coding=utf-8
"""数字员工错误文案模块（digital_worker.error_messages）单测。

覆盖：
- ``describe_error`` 对每个 ``ErrorKind``（含 OTHER 兜底）都返回非空可读文案；
- 典型分支（不可达 / HTTP 状态码 / WORKER_ERROR / 读超时 / 限流 / 空流）的
  关键语义断言；
- ``describe_error`` 支持以字符串值传入 ErrorKind；
- 文案中含 endpoint / detail 定位信息；
- ``recovery.classify_exception`` 对 DrainingError 归类为 UNAVAILABLE。
"""
from __future__ import annotations

import os

# 沙箱环境变量：import digital_worker 执行层模块期 pydantic 校验需要。
os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")

import httpx
import pytest
from unittest.mock import MagicMock

from digital_worker.error_messages import describe_error, suggest_action
from digital_worker.recovery import ErrorKind, classify_exception
from digital_worker.types import DigitalWorkerTerminalState
from schema.agent_info import AgentInfo


def _agent() -> AgentInfo:
    return AgentInfo(
        agent_id="dw-1",
        name="报表助手",
        version="1",
        endpoint="http://dw.example.com",
        visible_scope=["public"],
    )


class TestDescribeError:
    @pytest.mark.parametrize("kind", list(ErrorKind))
    def test_every_kind_returns_non_empty(self, kind: ErrorKind) -> None:
        # 即使不传 agent_info / detail，每个 ErrorKind 都必须返回非空文案。
        assert describe_error(kind).strip()

    def test_suggest_action_non_empty(self) -> None:
        for kind in list(ErrorKind):
            assert suggest_action(kind).strip()

    def test_accepts_string_value(self) -> None:
        msg = describe_error(ErrorKind.HTTP_429.value)
        assert "429" in msg or "限流" in msg

    def test_connect_error_mentions_agent_and_endpoint(self) -> None:
        msg = describe_error(
            ErrorKind.CONNECT_ERROR,
            agent_info=_agent(),
            detail=httpx.ConnectError("connection refused"),
        )
        assert "报表助手" in msg
        assert "endpoint=http://dw.example.com" in msg
        assert "建议" in msg

    def test_http_status_error_includes_code(self) -> None:
        req = httpx.Request("POST", "http://x")
        exc = httpx.HTTPStatusError("boom", request=req, response=httpx.Response(503, request=req))
        msg = describe_error(ErrorKind.HTTP_5XX, agent_info=_agent(), detail=exc)
        assert "HTTP 503" in msg
        assert "重复执行" in msg
        assert "确认执行状态" in msg

    def test_worker_error_reason_mentions_execution(self) -> None:
        msg = describe_error(ErrorKind.WORKER_ERROR)
        assert "执行" in msg

    def test_read_timeout_reason_mentions_stalled(self) -> None:
        msg = describe_error(ErrorKind.READ_TIMEOUT)
        assert "卡死" in msg or "未返回" in msg

    def test_empty_stream_reason(self) -> None:
        msg = describe_error(ErrorKind.EMPTY_STREAM)
        assert "未返回" in msg

    def test_unknown_detail_still_readable(self) -> None:
        # 底层异常无论多长都不应让文案为空。
        msg = describe_error(ErrorKind.OTHER, detail=RuntimeError("内部透明堆栈"))
        assert "执行失败" in msg or "失败" in msg


class TestClassifyDraining:
    def test_draining_error_maps_to_unavailable(self) -> None:
        from utils.graceful_shutdown import DrainingError

        assert classify_exception(DrainingError("down")) == ErrorKind.UNAVAILABLE


class TestOrchestrationErrorPath:
    """编排路径 `_build_terminal_state_result` 在不可恢复错误时产出友好文案。"""

    def _toolkit(self):
        from tools.task_tools import TaskToolkit

        return TaskToolkit(agent_store=None, graceful_shutdown_manager=MagicMock())

    def test_timeout_error_message_is_friendly(self) -> None:
        from digital_worker import describe_error as de
        from schema.result import NodeResult

        toolkit = self._toolkit()
        agent = _agent()
        terminal = DigitalWorkerTerminalState(
            status="timeout", error_kind="read_timeout", error_message="boom"
        )
        result = toolkit._build_terminal_state_result(
            node_id="n1", agent=agent, terminal_state=terminal
        )
        assert isinstance(result, NodeResult)
        assert result.status == "TIMEOUT"
        # 不是原始异常文本，而是 describe_error 的"建议"文案 + 底层 detail
        assert "建议" in (result.error_message or "")
        assert "boom" in (result.error_message or "")

    def test_error_without_last_event_is_friendly(self) -> None:
        from schema.result import NodeResult

        toolkit = self._toolkit()
        agent = _agent()
        terminal = DigitalWorkerTerminalState(
            status="error", error_kind="empty_stream", error_message="no output"
        )
        result = toolkit._build_terminal_state_result(
            node_id="n1", agent=agent, terminal_state=terminal
        )
        assert isinstance(result, NodeResult)
        assert result.status == "FAILED"
        assert "建议" in (result.error_message or "")
        assert "no output" in (result.error_message or "")

    def test_cancelled_branch_unchanged(self) -> None:
        from schema.result import NodeResult

        toolkit = self._toolkit()
        agent = _agent()
        terminal = DigitalWorkerTerminalState(
            status="cancelled", error_kind="cancelled", error_message="cancelled by user"
        )
        result = toolkit._build_terminal_state_result(
            node_id="n1", agent=agent, terminal_state=terminal
        )
        assert isinstance(result, NodeResult)
        assert result.status == "CANCELLED"
