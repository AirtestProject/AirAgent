"""数字员工连接池隔离、请求兼容性与清理的回归测试。"""

from __future__ import annotations

import asyncio
import inspect
import json
import os
from types import SimpleNamespace

import httpx
import pytest
import pytest_asyncio
import agno.client.os as agentos_client
import agno.utils.http as agno_http

os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")

import digital_worker.http_client as worker_http
from digital_worker.resolver import AgnoRemoteTarget, build_remote_runnable
from digital_worker.worker import DigitalWorker
from schema.agent_info import AgentInfo


class _ResponseStream(httpx.AsyncByteStream):
    """保持响应未预读，覆盖流关闭后的错误响应读取。"""

    def __init__(self, content: bytes) -> None:
        self.content = content

    async def __aiter__(self):
        yield self.content


@pytest_asyncio.fixture
async def clients(monkeypatch):
    """隔离全局连接池，并用真实客户端配合内存传输记录数字员工请求。"""
    requests = []

    def respond(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.url.path.endswith("/agents/remote"):
            return httpx.Response(200, json={"id": "remote", "name": "Remote"})
        if request.url.path == "/agents/error/runs":
            return httpx.Response(
                400,
                stream=_ResponseStream(b'{"detail":"background not supported"}'),
            )
        kind = request.url.path.split("/")[1]
        event = {
            "agents": "RunCompleted",
            "teams": "TeamRunCompleted",
            "workflows": "WorkflowCompleted",
        }[kind]
        payload = {
            "event": event,
            "run_id": "remote-run",
            "session_id": "session",
            "created_at": 1,
            "content": "done",
        }
        return httpx.Response(
            200,
            stream=_ResponseStream(f"data: {json.dumps(payload)}\n\n".encode()),
        )

    transport = httpx.MockTransport(respond)
    framework_async = httpx.AsyncClient(transport=transport)
    framework_sync = httpx.Client(transport=transport)
    monkeypatch.setattr(agno_http, "_global_async_client", framework_async)
    monkeypatch.setattr(agno_http, "_global_sync_client", framework_sync)
    for name in ("get_default_async_client", "get_default_sync_client"):
        monkeypatch.setattr(agentos_client, name, getattr(agentos_client, name))
    monkeypatch.setattr(
        worker_http,
        "httpx",
        SimpleNamespace(
            AsyncClient=lambda **kwargs: httpx.AsyncClient(
                transport=transport, **kwargs
            ),
            Client=lambda **kwargs: httpx.Client(transport=transport, **kwargs),
            Limits=httpx.Limits,
            Timeout=httpx.Timeout,
        ),
    )
    worker_http.install_digital_worker_http_clients()
    try:
        yield SimpleNamespace(
            requests=requests,
            async_client=framework_async,
            sync_client=framework_sync,
            transport=transport,
        )
    finally:
        await worker_http.close_digital_worker_http_clients()
        await agno_http.aclose_default_clients()


@pytest.mark.asyncio
async def test_worker_close_releases_only_its_response(clients, monkeypatch):
    """同一任务交错消费同一员工的两个流，关闭一个不会占用或关闭另一个的连接。"""
    import configuration

    monkeypatch.setattr(configuration, "get_active_config", lambda: SimpleNamespace(
        digital_worker_enable_background=False,
    ))
    responses = []

    class ResponseStream(httpx.AsyncByteStream):
        def __init__(self):
            self.closed = False

        async def __aiter__(self):
            yield b'data: {"event":"RunContent","run_id":"remote","content":"hi"}\n\n'

        async def aclose(self):
            self.closed = True

    def respond(request):
        response = ResponseStream()
        responses.append(response)
        return httpx.Response(200, stream=response)

    clients.transport.handler = respond
    worker = DigitalWorker(AgentInfo(
        agent_id="worker", name="worker", endpoint="https://worker.test/agents/worker",
        version="1", visible_scope=["public"],
    ))
    first = worker.arun("first", step_id="first", run_session_id=None, user_id=None)
    second = worker.arun("second", step_id="second", run_session_id=None, user_id=None)
    try:
        await anext(first)
        await anext(second)
        assert not any(response.closed for response in responses)
        await first.aclose()
        assert [response.closed for response in responses] == [True, False]
        await second.aclose()
        assert all(response.closed for response in responses)
    finally:
        await first.aclose()
        await second.aclose()


@pytest.mark.asyncio
async def test_default_cleanup_does_not_close_worker_clients(clients):
    """框架清理默认池后，数字员工同步配置查询与异步调用仍可工作。"""
    async_client = agentos_client.get_default_async_client()
    sync_client = agentos_client.get_default_sync_client()
    worker_http.install_digital_worker_http_clients()
    assert agentos_client.get_default_async_client() is async_client
    assert agentos_client.get_default_sync_client() is sync_client
    assert agno_http.get_default_async_client() is clients.async_client
    assert agno_http.get_default_sync_client() is clients.sync_client

    await agno_http.aclose_default_clients()
    assert clients.async_client.is_closed
    assert clients.sync_client.is_closed
    assert not async_client.is_closed
    assert not sync_client.is_closed
    client = agentos_client.AgentOSClient("https://worker.test")
    assert (await client.aget_agent("remote")).id == "remote"
    assert client.get_agent("remote").id == "remote"

    await worker_http.close_digital_worker_http_clients()
    await worker_http.close_digital_worker_http_clients()
    assert async_client.is_closed
    assert sync_client.is_closed
    assert agentos_client.get_default_async_client() is not async_client


@pytest.mark.asyncio
async def test_inflight_stream_survives_default_cleanup(clients):
    """已建立的数字员工流在默认连接池被清理后仍能收到终态。"""
    finish = asyncio.Event()

    class InflightStream(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield (
                b'data: {"event":"RunContent","run_id":"remote-run",'
                b'"content":"hi"}\n\n'
            )
            await finish.wait()
            yield b'data: {"event":"RunCompleted","run_id":"remote-run"}\n\n'

    clients.transport.handler = lambda request: httpx.Response(
        200, stream=InflightStream()
    )
    client = agentos_client.AgentOSClient("https://worker.test")
    stream = client.run_agent_stream("remote", "hello")
    try:
        assert (await anext(stream)).event == "RunContent"
        await agno_http.aclose_default_clients()
        assert not agentos_client.get_default_async_client().is_closed
        finish.set()
        assert [event.event async for event in stream] == ["RunCompleted"]
    finally:
        await stream.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["agent", "team", "workflow"])
@pytest.mark.parametrize("operation", ["run", "continue"])
async def test_remote_calls_keep_auth_and_timeout(clients, kind, operation):
    """三类远程对象的首跑与续跑均使用专用池，保留鉴权和分阶段超时。"""
    timeout = httpx.Timeout(connect=10, read=1800, write=60, pool=60)
    runnable = build_remote_runnable(
        AgnoRemoteTarget(kind=kind, base_url="https://worker.test", remote_id="remote"),
        timeout=timeout,
    )
    kwargs = {
        "session_id": "session",
        "stream": True,
        "background": True,
        "auth_token": "secret",
    }
    await agno_http.aclose_default_clients()
    if operation == "run":
        stream = runnable.arun("hello", **kwargs)
    else:
        if kind == "team":
            kwargs["requirements"] = []
        stream = runnable.acontinue_run(run_id="remote-run", **kwargs)
    if inspect.isawaitable(stream):
        stream = await stream
    events = [event async for event in stream]

    assert len(events) == 1
    request = clients.requests[-1]
    suffix = "/runs" if operation == "run" else "/runs/remote-run/continue"
    assert request.url.path == f"/{kind}s/remote{suffix}"
    assert request.headers["Authorization"] == "Bearer secret"
    assert request.extensions["timeout"] == timeout.as_dict()


@pytest.mark.asyncio
async def test_stream_error_body_available_after_close(clients):
    """独立池仍预读错误响应，避免破坏不支持后台运行时的降级判断。"""
    client = agentos_client.AgentOSClient("https://worker.test")
    with pytest.raises(httpx.HTTPStatusError) as error:
        async for _event in client.run_agent_stream("error", "hello"):
            pass
    assert error.value.response.is_closed
    assert error.value.response.json()["detail"] == "background not supported"
