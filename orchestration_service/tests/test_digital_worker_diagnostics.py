"""远端故障日志保留原始错误、续接结果和请求关联。"""

import json
from contextlib import AsyncExitStack
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import httpx
import pytest
from agno.exceptions import RemoteServerUnavailableError

from digital_worker import diagnostics, http_client, streaming
from digital_worker.diagnostics import RemoteStreamDiagnostics
from digital_worker.transport import RemoteStreamResumeState, with_resume_reconnect


@pytest.fixture
def records(monkeypatch):
    """收集真实日志载荷，不依赖终端渲染格式。"""
    captured = []

    def record(message, **kwargs):
        captured.append((json.loads(message.split(" ", 1)[1]), kwargs))

    monkeypatch.setattr(diagnostics, "log_info", record)
    monkeypatch.setattr(diagnostics, "log_warning", record)
    return captured


@pytest.mark.parametrize("timeout_type", ["connect", "read", "write", "pool"])
def test_wrapped_timeout_keeps_concrete_type(records, timeout_type):
    """框架统一包装后，仍可区分四类超时，并保留请求和运行关联。"""
    request = httpx.Request("POST", "https://worker/agents/a/runs")
    exception_class = getattr(httpx, f"{timeout_type.title()}Timeout")
    original = exception_class("", request=request)
    wrapped = RemoteServerUnavailableError(
        "timed out", base_url="https://worker", original_error=original,
    )
    diagnostic = RemoteStreamDiagnostics(lambda: {"agent_id": "a", "remote_run_id": "r"})
    diagnostic.emit("stream_failed", exc=wrapped)
    payload, options = records[-1]
    assert payload["timeout_type"] == timeout_type
    assert payload["exception_chain"][1]["type"] == f"httpx.{exception_class.__name__}"
    assert payload["remote_run_id"] == "r"
    assert payload["url"] == str(request.url)
    assert payload["headers_received"] is False
    assert options["exc_info"][1] is wrapped


@pytest.mark.parametrize("exception_class", [
    httpx.ConnectError, httpx.ReadError, httpx.WriteError, httpx.RemoteProtocolError,
])
def test_connection_failure_keeps_system_cause(records, exception_class):
    """空错误文本仍保留底层系统错误码。"""
    original = exception_class("")
    original.__cause__ = ConnectionRefusedError(10061, "connection refused")
    RemoteStreamDiagnostics(lambda: {}).emit("stream_failed", exc=original)
    payload, _ = records[-1]
    assert payload["exception_type"] == exception_class.__name__
    assert payload["exception_chain"][-1]["errno"] == 10061


@pytest.mark.asyncio
async def test_response_progress_and_observer_scope(records):
    """响应头可见性与事件时间被记录，退出作用域后不会污染其他流。"""
    diagnostic = RemoteStreamDiagnostics(lambda: {"session_id": "s"})
    request = httpx.Request("POST", "https://user:password@worker/runs?token=secret")
    response = httpx.Response(200, request=request)
    async with AsyncExitStack() as cleanup:
        with http_client.capture_stream_responses(cleanup, diagnostic.observe_response):
            await http_client._read_error_body(response)
        await http_client._read_error_body(
            httpx.Response(503, request=httpx.Request("GET", "https://other")),
        )
    diagnostic.observe_event(SimpleNamespace(event="RunContent"))
    diagnostic.emit("stream_failed", exc=httpx.ReadTimeout(""))
    payload, _ = records[-1]
    assert payload["headers_received"] is True
    assert payload["http_status"] == 200
    assert payload["url"] == "https://worker/runs"
    assert payload["last_event_name"] == "RunContent"
    assert payload["last_event_age_seconds"] is not None
    assert payload["timestamp"]


@pytest.mark.asyncio
async def test_failed_confirmation_logs_actual_error_before_original_is_rethrown(records):
    """续接返回 502 时保留该错误，而对外仍抛最初的读超时。"""
    original = httpx.ReadTimeout("silent")

    async def initial():
        yield SimpleNamespace(event="RunStarted")
        raise original

    async def resume():
        response = httpx.Response(
            502, request=httpx.Request("POST", "https://worker/runs/r/resume"),
        )
        response.raise_for_status()
        yield

    state = RemoteStreamResumeState()
    state.background_active = True
    diagnostic = RemoteStreamDiagnostics(lambda: {"remote_run_id": "r"})
    with pytest.raises(httpx.ReadTimeout) as caught:
        async for _ in with_resume_reconnect(
            initial(), resume_state=state, reconnect_factory=resume,
            can_reconnect=lambda: True, diagnostics=diagnostic,
        ):
            pass
    assert caught.value is original
    payload = next(item for item, _ in records if item.get("reason") == "confirmation_failed")
    assert payload["phase"] == "resume"
    assert payload["attempt"] == 1
    assert payload["http_status"] == 502
    assert payload["timeout_type"] is None
    assert payload["resume_action"] == "stop"


@pytest.mark.asyncio
async def test_successful_confirmation_records_recovery(records):
    """续接取回事件时有成功记录，不把尝试续接误当成已恢复。"""
    async def initial():
        raise httpx.ReadTimeout("")
        yield

    async def resume():
        yield (1, SimpleNamespace(event="RunCompleted"))

    state = RemoteStreamResumeState()
    state.background_active = True
    events = [
        item async for item in with_resume_reconnect(
            initial(), resume_state=state, reconnect_factory=resume,
            can_reconnect=lambda: True, diagnostics=RemoteStreamDiagnostics(lambda: {}),
        )
    ]
    assert len(events) == 1
    recovered = next(item for item, _ in records if item["event"] == "resume_recovered")
    assert recovered["phase"] == "resume"
    assert recovered["attempt"] == 1


@pytest.mark.asyncio
async def test_missing_run_id_is_logged_without_restarting(records):
    """后台已开启但尚无运行编号时，明确记录停止原因。"""
    async def initial():
        raise httpx.ReadTimeout("")
        yield

    state = RemoteStreamResumeState()
    state.background_active = True
    reconnect = Mock()
    with pytest.raises(httpx.ReadTimeout):
        async for _ in with_resume_reconnect(
            initial(), resume_state=state, reconnect_factory=reconnect,
            can_reconnect=lambda: False, diagnostics=RemoteStreamDiagnostics(lambda: {}),
        ):
            pass
    assert records[-1][0]["reason"] == "remote_run_id_missing"
    reconnect.assert_not_called()


@pytest.mark.asyncio
async def test_background_probe_failure_records_reason_without_extra_requests(monkeypatch):
    """能力探测未通过时记录原因，并保持原有短路行为与鉴权参数。"""
    monkeypatch.setattr(
        "configuration.get_active_config",
        lambda: SimpleNamespace(digital_worker_enable_background=True),
    )
    version = AsyncMock(return_value=False)
    database = AsyncMock()
    monkeypatch.setattr(streaming, "_remote_agno_version_supports_background", version)
    monkeypatch.setattr(streaming, "_remote_entity_has_db", database)
    state = RemoteStreamResumeState()
    runnable = SimpleNamespace()
    enabled = await streaming._background_enabled(
        SimpleNamespace(worker_type="agent"), runnable, "auth-token", resume_state=state,
    )
    assert enabled is False
    assert state.background_reason == "version_unsupported_or_unknown"
    version.assert_awaited_once_with(runnable, auth_token="auth-token")
    database.assert_not_called()
