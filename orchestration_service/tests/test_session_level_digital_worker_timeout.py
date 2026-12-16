# coding=utf-8
"""会话级数字员工读超时（session_state.session_timeout，分钟）的单测。

覆盖：
- ``resolver.build_remote_timeout_with_read_override`` 对 None/合法正数的输出
  （read 覆盖、connect/write/pool 保持默认）；
- ``OrchestrationWorkflow._parse_session_read_timeout_seconds`` 对
  合法/缺失/非数值/非正数的解析与回退；
- 编排路径（``TaskToolkit._run_native_agent_stream``）经 ``DigitalWorker.arun``
  把会话级 read timeout 应用到远程运行体；
- 直连路径（``DigitalWorkerProxyAgent._stream_remote_direct``）同样透传；
- 缺失/非法时两条路径均回退默认分阶段超时。
"""
from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import patch

import httpx

from digital_worker.resolver import (
    _DEFAULT_CONNECT_TIMEOUT,
    _DEFAULT_POOL_TIMEOUT,
    _DEFAULT_WRITE_TIMEOUT,
    build_remote_timeout_with_read_override,
)
from schema.agent_info import AgentInfo, AgentProto
from schema.task import InputPart, TaskContext
from tools.task_tools import TaskToolkit


# ---------------------------------------------------------------------------
# resolver.build_remote_timeout_with_read_override
# ---------------------------------------------------------------------------


class TestBuildRemoteTimeoutWithReadOverride:
    """验证仅覆盖 read 阶段的超时构造。"""

    def test_none_returns_none(self) -> None:
        """read_seconds 为 None 时返回 None，表示回退默认。"""
        assert build_remote_timeout_with_read_override(None) is None

    def test_valid_positive_returns_timeout_with_read_overridden(self) -> None:
        """合法正数应返回 httpx.Timeout，read 被覆盖、其余阶段保持默认。"""
        timeout = build_remote_timeout_with_read_override(3600.0)
        assert isinstance(timeout, httpx.Timeout)
        assert timeout.read == 3600.0
        assert timeout.connect == _DEFAULT_CONNECT_TIMEOUT
        assert timeout.write == _DEFAULT_WRITE_TIMEOUT
        assert timeout.pool == _DEFAULT_POOL_TIMEOUT

    def test_zero_minutes_still_produces_timeout(self) -> None:
        """0 秒本身不被该函数拦截（拦截在上游解析层）；函数仅负责构造。

        上游 ``_parse_session_read_timeout_seconds`` 负责把 ≤0 判为非法回退 None，
        因此该函数只会收到 None 或正数。这里确认 0 不在函数职责内。
        """
        # 函数对 0 不做特殊处理，仅构造 Timeout（read=0），交由上游保证不传入。
        timeout = build_remote_timeout_with_read_override(0.0)
        assert isinstance(timeout, httpx.Timeout)
        assert timeout.read == 0.0


# ---------------------------------------------------------------------------
# OrchestrationWorkflow._parse_session_read_timeout_seconds
# ---------------------------------------------------------------------------


class TestParseSessionReadTimeoutSeconds:
    """验证请求方 session_timeout（分钟）的解析与回退。"""

    def test_valid_minutes_converted_to_seconds(self) -> None:
        from workflow.orchestration_workflow import OrchestrationWorkflow

        assert OrchestrationWorkflow._parse_session_read_timeout_seconds(
            {"session_timeout": 60}
        ) == 3600.0

    def test_string_numeric_minutes_converted(self) -> None:
        from workflow.orchestration_workflow import OrchestrationWorkflow

        assert OrchestrationWorkflow._parse_session_read_timeout_seconds(
            {"session_timeout": "30"}
        ) == 1800.0

    def test_missing_returns_none(self) -> None:
        from workflow.orchestration_workflow import OrchestrationWorkflow

        assert OrchestrationWorkflow._parse_session_read_timeout_seconds({}) is None
        assert (
            OrchestrationWorkflow._parse_session_read_timeout_seconds(None) is None
        )

    def test_non_numeric_returns_none(self) -> None:
        from workflow.orchestration_workflow import OrchestrationWorkflow

        assert (
            OrchestrationWorkflow._parse_session_read_timeout_seconds(
                {"session_timeout": "abc"}
            )
            is None
        )

    def test_non_positive_returns_none(self) -> None:
        from workflow.orchestration_workflow import OrchestrationWorkflow

        assert (
            OrchestrationWorkflow._parse_session_read_timeout_seconds(
                {"session_timeout": 0}
            )
            is None
        )
        assert (
            OrchestrationWorkflow._parse_session_read_timeout_seconds(
                {"session_timeout": -5}
            )
            is None
        )


# ---------------------------------------------------------------------------
# 编排路径：_run_native_agent_stream 透传 timeout
# ---------------------------------------------------------------------------


def _agent_info() -> AgentInfo:
    """构造最小可用远程 AgentInfo。"""
    return AgentInfo(
        agent_id="remote-agent",
        name="remote-agent",
        description="远程数字员工",
        version="1.0.0",
        proto=AgentProto.AGNO,
        endpoint="https://example.com/api/agents/remote-agent",
        visible_scope=["public"],
    )


def _task_context() -> TaskContext:
    """构造最小可用 TaskContext。"""
    return TaskContext(
        trace_id="trace_1",
        request_id="req_1",
        session_id="sess_1",
        user_id="proj_user@example.com",
        inputs=[InputPart(type="text", text="执行任务")],
    )


def _run_native_stream(toolkit, run_context):
    """驱动 ``_run_native_agent_stream`` 并收集输出。"""
    async def _collect():
        items = []
        async for item in toolkit._run_native_agent_stream(
            agent=_agent_info(),
            node_id="node_1",
            instruction="执行任务",
            task_context=_task_context(),
            run_context=run_context,
        ):
            items.append(item)
        return items

    return asyncio.run(_collect())


def _capture_run_stream(captured: dict):
    """替换实际消费位置的流式入口，捕获本次执行已准备的运行体。

    两调用方不再自行读取员工读超时或构造 ``httpx.Timeout``：超时由
    ``DigitalWorker.arun`` 统一解析后交给运行体，这里断言最终运行体上的值。
    """
    from digital_worker.types import DigitalWorkerTerminalState

    async def stream(**kwargs):
        captured.update(kwargs)
        captured["timeout"] = kwargs["runnable"].timeout
        yield DigitalWorkerTerminalState(status="completed")

    return stream


class TestOrchestrationPathTimeoutPassthrough:
    """验证编排路径把会话级 read timeout 透传给远程执行入口。"""

    def _drive(self, captured: dict, session_state: dict) -> None:
        toolkit = TaskToolkit(agent_store=None)
        run_context = SimpleNamespace(run_id="run_1", session_state=session_state)
        with patch(
            "digital_worker.worker.stream_remote_run", _capture_run_stream(captured)
        ):
            _run_native_stream(toolkit, run_context)

    def test_valid_session_timeout_passed_as_read_override(self) -> None:
        """session_timeout=60 分钟 → 传入 read=3600 的 httpx.Timeout。"""
        captured: dict = {}
        self._drive(
            captured,
            {
                "_digital_worker_read_timeout_seconds": 3600.0,
                "_session_extra_data": {},
            },
        )

        timeout = captured["timeout"]
        assert isinstance(timeout, httpx.Timeout)
        assert timeout.read == 3600.0
        assert timeout.connect == _DEFAULT_CONNECT_TIMEOUT

    def test_missing_session_timeout_passes_none(self) -> None:
        """未设置 _digital_worker_read_timeout_seconds → 回退全局默认。"""
        captured: dict = {}
        self._drive(captured, {"_session_extra_data": {}})

        assert isinstance(captured["timeout"], httpx.Timeout)
        assert captured["timeout"].read > 0


# ---------------------------------------------------------------------------
# 直连路径：_stream_remote_direct 透传 timeout
# ---------------------------------------------------------------------------


class TestDirectPathTimeoutPassthrough:
    """验证直连路径把会话级 read timeout 透传给远程执行入口。"""

    def _drive_direct(self, session_state, captured, **kwargs):
        """构造 ProxyAgent 并驱动 _stream_remote_direct。

        ``_stream_remote_direct`` 仅依赖 ``self._graceful_shutdown_manager``（None 安全），
        因此用 ``object.__new__`` 绕过 agno Agent 较重的 ``__init__``，只设置必要属性，
        避免构造完整 loop_agent。
        """
        from agents.digital_worker_proxy_agent import DigitalWorkerProxyAgent
        from schema.task import InputPart, TaskContext

        agent = object.__new__(DigitalWorkerProxyAgent)
        agent._graceful_shutdown_manager = None
        task_context = TaskContext(
            trace_id="trace_1",
            request_id="req_1",
            session_id="sess_1",
            user_id="proj_user@example.com",
            inputs=[InputPart(type="text", text="执行任务")],
        )

        async def _collect():
            items = []
            async for item in agent._stream_remote_direct(
                agent_info=_agent_info(),
                instruction="执行任务",
                task_context=task_context,
                session_state=session_state,
                **kwargs,
            ):
                items.append(item)
            return items

        with patch(
            "digital_worker.worker.stream_remote_run", _capture_run_stream(captured)
        ):
            asyncio.run(_collect())

    def test_valid_session_timeout_passed_as_read_override(self) -> None:
        """session_timeout=60 分钟 → 传入 read=3600 的 httpx.Timeout。"""
        captured: dict = {}
        self._drive_direct(
            {"_digital_worker_read_timeout_seconds": 3600.0, "_session_extra_data": {}},
            captured,
        )
        timeout = captured["timeout"]
        assert isinstance(timeout, httpx.Timeout)
        assert timeout.read == 3600.0
        assert timeout.connect == _DEFAULT_CONNECT_TIMEOUT

    def test_missing_session_timeout_passes_none(self) -> None:
        """未设置 → 传 None（回退默认）。"""
        captured: dict = {}
        self._drive_direct({"_session_extra_data": {}}, captured)
        assert isinstance(captured["timeout"], httpx.Timeout)
        assert captured["timeout"].read > 0

    def test_explicit_timeout_and_remote_options_are_preserved(self) -> None:
        """直连分离执行参数与远端扩展参数时，保留显式超时及多模态输入。"""
        captured: dict = {}
        timeout = httpx.Timeout(15)
        images = ["image"]
        metadata = {"source": "test"}
        self._drive_direct(
            {"_digital_worker_read_timeout_seconds": 3600.0, "_session_extra_data": {}},
            captured,
            timeout=timeout,
            images=images,
            metadata=metadata,
        )
        assert captured["timeout"] is timeout
        assert captured["images"] is images
        assert captured["metadata"] is metadata
