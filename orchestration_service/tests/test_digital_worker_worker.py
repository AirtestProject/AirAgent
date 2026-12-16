# coding=utf-8
"""``DigitalWorker`` 执行与取消契约。

覆盖：
- 只读属性，构造不产生执行副作用；
- ``arun`` 的共同输入准备、自动 HITL 内部消费、受控重试与终态语义；
- 同一实例并发执行时输入、会话与终态隔离；
- 远端目标解析交给 resolver（跨实例复用由其探测缓存保证）；
- ``cancel_run`` 异步准备鉴权、服务令牌口径与失败返回 False。
"""

from __future__ import annotations

import asyncio
import inspect
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import httpx
import pytest
from agno.models.response import ToolExecution
from agno.run.agent import RunPausedEvent

import digital_worker.worker as worker_module
from digital_worker.types import (
    DigitalWorkerPauseSignal,
    DigitalWorkerTerminalState,
)
from digital_worker.worker import DigitalWorker
from schema.agent_info import AgentInfo


def _agent_info(**overrides) -> AgentInfo:
    """构造最小可用员工配置。"""
    base = {
        "agent_id": "worker",
        "name": "数字员工",
        "version": "1.0",
        "endpoint": "http://remote/agents/worker",
        "visible_scope": ["public"],
    }
    base.update(overrides)
    return AgentInfo(**base)


def _pause_event() -> RunPausedEvent:
    """带单个待确认工具的暂停事件，可被 ``extract_hitl_target`` 提取。"""
    return RunPausedEvent(
        run_id="remote-1",
        tools=[ToolExecution(tool_call_id="tool", requires_confirmation=True)],
    )


def _pause_signal(
    *,
    remote_run_id: str = "remote-1",
    pause_event=None,
    accumulated_content: str = "暂停前内容",
    runnable=None,
) -> DigitalWorkerPauseSignal:
    return DigitalWorkerPauseSignal(
        remote_run_id=remote_run_id,
        pause_event=_pause_event() if pause_event is None else pause_event,
        accumulated_content=accumulated_content,
        runnable=runnable if runnable is not None else SimpleNamespace(timeout=None),
    )


def _patch_stream(monkeypatch, stream, *, runnable=None):
    """替换运行体构造与流式入口，避免真实 HTTP；返回运行体。"""
    built = runnable if runnable is not None else SimpleNamespace(timeout=None)
    monkeypatch.setattr(
        worker_module, "build_remote_runnable", lambda candidate, timeout=None: built
    )
    monkeypatch.setattr(worker_module, "stream_remote_run", stream)
    return built


class TestPublicSurface:
    """实例只暴露执行、取消与员工配置读取。"""

    def test_exposes_run_and_cancel_only(self) -> None:
        for name in ("arun", "cancel_run"):
            assert callable(getattr(DigitalWorker, name)), name
        assert not hasattr(DigitalWorker, "acontinue_run")

    def test_run_parameters_do_not_expose_internal_callbacks_or_arbitrary_kwargs(self):
        """类门面只接收明确执行参数和独立的远端扩展字典。"""
        parameters = inspect.signature(DigitalWorker.arun).parameters
        assert "auto_hitl" not in parameters
        assert "status_callback" not in parameters
        assert "remote_options" in parameters
        assert all(
            parameter.kind != inspect.Parameter.VAR_KEYWORD
            for parameter in parameters.values()
        )

    def test_id_name_are_read_only(self) -> None:
        worker = DigitalWorker(_agent_info())
        assert worker.id == "worker"
        assert worker.name == "数字员工"
        with pytest.raises(AttributeError):
            worker.id = "other"

    def test_construction_only_holds_config(self) -> None:
        """构造不发起网络请求、不注册运行，也不保存任何解析结果。"""
        worker = DigitalWorker(_agent_info())
        assert set(vars(worker)) == {"_agent_info"}


class TestArun:
    """完整执行链：准备一次、自动消费暂停、受控重试与终态。"""

    @pytest.mark.asyncio
    async def test_prepares_live_session_state_and_yields_single_terminal(
        self, monkeypatch,
    ) -> None:
        captured = []

        async def stream(**kwargs):
            captured.append(kwargs)
            yield DigitalWorkerTerminalState(status="completed", accumulated_content="ok")

        _patch_stream(monkeypatch, stream)
        state = {"real_user_id": "user"}
        items = [
            item
            async for item in DigitalWorker(_agent_info()).arun(
                "任务",
                step_id="step-1",
                run_session_id="session-1",
                user_id="user",
                session_state=state,
            )
        ]

        assert [type(item) for item in items] == [DigitalWorkerTerminalState]
        # 身份写回调用方活字典，出站落在同一对象上
        assert state["_session_extra_data"] == {"real_user_id": "user"}
        assert captured[0]["session_state"] is state
        assert captured[0]["step_id"] == "step-1"
        assert captured[0]["instruction"] == "任务"

    @pytest.mark.asyncio
    async def test_pause_signal_is_consumed_internally(
        self, monkeypatch,
    ) -> None:
        """暂停只进入内部 HITL 流程，沿用执行上下文并继续到唯一终态。"""
        signal = _pause_signal(runnable=SimpleNamespace(timeout=httpx.Timeout(30)))
        hitl_calls = []

        async def stream(**kwargs):
            yield signal

        async def hitl(**kwargs):
            hitl_calls.append(kwargs)
            yield SimpleNamespace(event="RemoteAgentHITLRequest")
            yield DigitalWorkerTerminalState(status="completed")

        _patch_stream(monkeypatch, stream, runnable=signal.runnable)
        monkeypatch.setattr(worker_module, "handle_remote_hitl", hitl)
        state = {"real_user_id": "u", "_workflow_run_id": "wf-1"}
        items = [
            item
            async for item in DigitalWorker(_agent_info()).arun(
                "任务",
                step_id="step-1",
                run_session_id="session-1",
                user_id="user",
                parent_run_id="parent-1",
                session_state=state,
            )
        ]

        assert not any(
            isinstance(item, DigitalWorkerPauseSignal)
            for item in items
        )
        assert items[0].event == "RemoteAgentHITLRequest"
        assert items[-1].status == "completed"
        assert sum(isinstance(item, DigitalWorkerTerminalState) for item in items) == 1
        assert len(hitl_calls) == 1
        assert hitl_calls[0]["paused_signal"] is signal
        assert hitl_calls[0]["step_id"] == "step-1"
        assert hitl_calls[0]["user_id"] == "user"
        assert hitl_calls[0]["parent_run_id"] == "parent-1"
        assert hitl_calls[0]["session_state"] is state
        assert hitl_calls[0]["continue_session_id"] == "session-1"
        # 未显式传 workflow_run_id 时回退会话态中的顶层归属
        assert hitl_calls[0]["workflow_run_id"] == "wf-1"

    @pytest.mark.asyncio
    async def test_recoverable_failure_retries_the_attempt(self, monkeypatch) -> None:
        attempts = []

        async def stream(**kwargs):
            attempts.append(kwargs["step_id"])
            if len(attempts) == 1:
                raise httpx.ConnectError("connect failed")
            yield DigitalWorkerTerminalState(status="completed")

        _patch_stream(monkeypatch, stream)
        items = [
            item
            async for item in DigitalWorker(_agent_info()).arun(
                "任务", step_id="step-1", run_session_id=None, user_id=None
            )
        ]

        assert len(attempts) == 2
        assert items[-1].status == "completed"

    @pytest.mark.asyncio
    async def test_retry_prepares_input_and_timeout_once(self, monkeypatch) -> None:
        """重试只重建执行尝试，共同输入、有效超时和透传参数保持本次调用语义。"""
        attempts = []
        prepare_input = Mock(wraps=worker_module.prepare_execution_input)
        resolve_timeout = Mock(wraps=worker_module.resolve_execution_timeout)
        build_runnable = Mock(return_value=SimpleNamespace(timeout=None))

        async def stream(**kwargs):
            attempts.append(kwargs)
            if len(attempts) == 1:
                raise httpx.ConnectError("connect failed")
            yield DigitalWorkerTerminalState(status="completed")

        monkeypatch.setattr(worker_module, "prepare_execution_input", prepare_input)
        monkeypatch.setattr(worker_module, "resolve_execution_timeout", resolve_timeout)
        monkeypatch.setattr(worker_module, "build_remote_runnable", build_runnable)
        monkeypatch.setattr(worker_module, "stream_remote_run", stream)
        monkeypatch.setattr("digital_worker.recovery.DEFAULT_BACKOFF_BASE_SECONDS", 0)
        state = {"real_user_id": "user", "_parent_run_id": "wf-1"}
        metadata = {"source": "test"}
        items = [
            item async for item in DigitalWorker(_agent_info()).arun(
                "任务", step_id="step-1", run_session_id="session-1", user_id="user",
                session_state=state, timeout=15, remote_options={"metadata": metadata},
            )
        ]

        assert items[-1].status == "completed"
        prepare_input.assert_called_once_with(state)
        resolve_timeout.assert_called_once_with(15, state)
        assert build_runnable.call_count == len(attempts) == 2
        assert all(call.kwargs["timeout"] == 15 for call in build_runnable.call_args_list)
        for attempt in attempts:
            assert attempt["session_state"] is state
            assert attempt["metadata"] is metadata
            assert attempt["workflow_run_id"] == "wf-1"

    @pytest.mark.asyncio
    async def test_remote_options_cannot_override_internal_parameters(
        self, monkeypatch,
    ) -> None:
        """远端扩展参数保留白名单能力，但不能注入鉴权、回调或执行上下文。"""
        attempts = []

        async def stream(**kwargs):
            attempts.append(kwargs)
            yield DigitalWorkerTerminalState(status="completed")

        _patch_stream(monkeypatch, stream)
        images = ["image"]
        remote_options = {
            "images": images,
            "step_id": "other-step",
            "session_state": {"other": True},
            "auth_token": "untrusted-token",
            "status_callback": Mock(),
            "stream": False,
        }
        items = [
            item async for item in DigitalWorker(_agent_info()).arun(
                "任务", step_id="step-1", run_session_id=None, user_id=None,
                remote_options=remote_options,
            )
        ]

        assert items[-1].status == "completed"
        assert attempts[0]["images"] is images
        assert attempts[0]["step_id"] == "step-1"
        assert attempts[0]["session_state"] is None
        assert not {"auth_token", "status_callback", "stream"} & attempts[0].keys()
        assert remote_options["step_id"] == "other-step"

    @pytest.mark.asyncio
    async def test_delivered_event_prevents_retry(self, monkeypatch) -> None:
        """已交付事件后不再重试，原异常继续上抛。"""
        attempts = []

        async def stream(**kwargs):
            attempts.append(1)
            yield SimpleNamespace(event="RunContent", content="部分内容")
            raise httpx.ConnectError("connect failed")

        _patch_stream(monkeypatch, stream)
        with pytest.raises(httpx.ConnectError):
            _ = [
                item
                async for item in DigitalWorker(_agent_info()).arun(
                    "任务", step_id="step-1", run_session_id=None, user_id=None
                )
            ]
        assert len(attempts) == 1

    @pytest.mark.asyncio
    async def test_cancellation_propagates(self, monkeypatch) -> None:
        async def stream(**kwargs):
            raise asyncio.CancelledError()
            yield  # pragma: no cover - 仅为保持异步生成器形态

        _patch_stream(monkeypatch, stream)
        with pytest.raises(asyncio.CancelledError):
            _ = [
                item
                async for item in DigitalWorker(_agent_info()).arun(
                    "任务", step_id="step-1", run_session_id=None, user_id=None
                )
            ]

    @pytest.mark.asyncio
    async def test_concurrent_runs_share_no_active_state(self, monkeypatch) -> None:
        captured = []

        async def stream(**kwargs):
            captured.append((kwargs["instruction"], kwargs["session_state"], kwargs["user_id"]))
            await asyncio.sleep(0)
            yield DigitalWorkerTerminalState(
                status="completed", accumulated_content=kwargs["instruction"]
            )

        _patch_stream(monkeypatch, stream)
        worker = DigitalWorker(_agent_info())
        state_a = {"real_user_id": "user-a"}
        state_b = {"real_user_id": "user-b"}

        async def run(instruction: str, state: dict) -> list:
            return [
                item
                async for item in worker.arun(
                    instruction,
                    step_id=instruction,
                    run_session_id=instruction,
                    user_id=instruction,
                    session_state=state,
                )
            ]

        results = await asyncio.gather(run("A", state_a), run("B", state_b))

        assert results[0][-1].accumulated_content == "A"
        assert results[1][-1].accumulated_content == "B"
        assert state_a["_session_extra_data"] == {"real_user_id": "user-a"}
        assert state_b["_session_extra_data"] == {"real_user_id": "user-b"}
        assert {user for _, _, user in captured} == {"A", "B"}
        # 实例上不出现当前运行、内容、暂停目标或解析结果等隐含状态
        assert set(vars(worker)) == {"_agent_info"}


class TestCancelRun:
    """cancel_run 从实例配置解析取消地址并按需鉴权。"""

    @pytest.mark.asyncio
    async def test_missing_remote_run_id_returns_false(self, monkeypatch) -> None:
        notify = AsyncMock(return_value=True)
        monkeypatch.setattr(worker_module, "notify_remote_cancel_from_fields", notify)
        worker = DigitalWorker(_agent_info())

        assert await worker.cancel_run(remote_run_id="") is False
        notify.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_unresolvable_target_returns_false(self, monkeypatch) -> None:
        """员工配置解析不出远端目标时不猜测地址、不发通知。"""
        monkeypatch.setattr(
            worker_module, "resolve_remote_target", AsyncMock(return_value=None)
        )
        notify = AsyncMock(return_value=True)
        monkeypatch.setattr(worker_module, "notify_remote_cancel_from_fields", notify)
        worker = DigitalWorker(_agent_info())

        assert await worker.cancel_run(remote_run_id="run-1") is False
        notify.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_resolves_target_from_config_and_prepares_auth(self, monkeypatch) -> None:
        """取消地址取自实例配置；需要鉴权时异步准备服务令牌。"""
        auth = AsyncMock(return_value="jwt:service")
        monkeypatch.setattr(worker_module, "resolve_remote_auth_token", auth)
        notify = AsyncMock(return_value=True)
        monkeypatch.setattr(worker_module, "notify_remote_cancel_from_fields", notify)

        accepted = await DigitalWorker(_agent_info(need_auth=True)).cancel_run(
            remote_run_id="run-1", session_id="session-1"
        )

        assert accepted is True
        assert auth.await_args.args[0].need_auth is True
        notify.assert_awaited_once_with(
            endpoint="http://remote",
            kind="agent",
            remote_id="worker",
            remote_run_id="run-1",
            auth_token="jwt:service",
            session_id="session-1",
        )

    @pytest.mark.asyncio
    async def test_worker_without_auth_skips_signing_key(self, monkeypatch) -> None:
        """无鉴权员工不解密密钥、不签发令牌，直接发不带认证头的通知。"""

        def unexpected_auth(agent_info):
            raise AssertionError("无鉴权员工不应获取签名密钥")

        monkeypatch.setattr(worker_module, "resolve_remote_auth_token", unexpected_auth)
        notify = AsyncMock(return_value=True)
        monkeypatch.setattr(worker_module, "notify_remote_cancel_from_fields", notify)

        accepted = await DigitalWorker(_agent_info()).cancel_run(remote_run_id="run-1")

        assert accepted is True
        assert notify.await_args.kwargs["auth_token"] is None

    @pytest.mark.asyncio
    async def test_rejected_notification_returns_false(self, monkeypatch) -> None:
        monkeypatch.setattr(
            worker_module, "resolve_remote_auth_token", AsyncMock(return_value="jwt:service")
        )
        monkeypatch.setattr(
            worker_module,
            "notify_remote_cancel_from_fields",
            AsyncMock(return_value=False),
        )

        accepted = await DigitalWorker(_agent_info(need_auth=True)).cancel_run(
            remote_run_id="run-1"
        )

        assert accepted is False

    @pytest.mark.asyncio
    async def test_auth_failure_returns_false(self, monkeypatch) -> None:
        """需要鉴权却签发失败时返回 False，且不发出无鉴权通知。"""
        monkeypatch.setattr(
            worker_module,
            "resolve_remote_auth_token",
            AsyncMock(side_effect=ValueError("数字员工 worker 鉴权失败：无法生成访问令牌")),
        )
        notify = AsyncMock(return_value=True)
        monkeypatch.setattr(worker_module, "notify_remote_cancel_from_fields", notify)

        accepted = await DigitalWorker(_agent_info(need_auth=True)).cancel_run(
            remote_run_id="run-1"
        )

        assert accepted is False
        notify.assert_not_awaited()
