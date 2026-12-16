"""验证沙箱 SSE 保活、事件完整性与任务清理。"""

import asyncio
import importlib.util
from pathlib import Path

import pytest


_SOURCE = Path(__file__).resolve().parents[1] / "cloudagent_sandbox/agno-agent-main/sse_heartbeat.py"
_SPEC = importlib.util.spec_from_file_location("sandbox_sse_heartbeat", _SOURCE)
_MODULE = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(_MODULE)
SSEHeartbeatMiddleware = _MODULE.SSEHeartbeatMiddleware


async def receive():
    """模拟保持连接的客户端，不提前触发断开。"""
    await asyncio.Future()


@pytest.mark.asyncio
async def test_heartbeat_preserves_events_and_completion():
    """长工具等待期间发心跳，随后完整转发完成事件并停止输出。"""
    messages = []
    got_heartbeat = asyncio.Event()

    async def send(message):
        messages.append(message)
        if message.get("body") == b": heartbeat\n\n":
            got_heartbeat.set()

    async def app(scope, receive, send):
        await send({"type": "http.response.start", "status": 200,
                    "headers": [(b"content-type", b"text/event-stream; charset=utf-8")]})
        await send({"type": "http.response.body", "body": b"data: started\n\n", "more_body": True})
        await got_heartbeat.wait()
        await send({"type": "http.response.body", "body": b"data: completed\n\n", "more_body": False})

    await asyncio.wait_for(SSEHeartbeatMiddleware(app, 0.01)({"type": "http"}, receive, send), 2)
    assert [m["body"] for m in messages[1:]] == [
        b"data: started\n\n", b": heartbeat\n\n", b"data: completed\n\n",
    ]
    assert (b"x-accel-buffering", b"no") in messages[0]["headers"]
    size = len(messages)
    await asyncio.sleep(0.03)
    assert len(messages) == size


@pytest.mark.asyncio
@pytest.mark.parametrize("sse", [False, True])
async def test_non_sse_and_partial_frames(sse):
    """非 SSE 完全透传，半帧等待期间不会被心跳破坏。"""
    messages = []
    original = [
        {"type": "http.response.start", "status": 200, "headers": [
            (b"content-type", b"text/event-stream" if sse else b"application/json")
        ]},
        {"type": "http.response.body", "body": b"data: partial", "more_body": True},
        {"type": "http.response.body", "body": b" end\n\n", "more_body": False},
    ]

    async def send(message):
        messages.append(message)

    async def app(scope, receive, send):
        await send(original[0])
        await send(original[1])
        await asyncio.sleep(0.04)
        await send(original[2])

    await SSEHeartbeatMiddleware(app, 0.01)({"type": "http"}, receive, send)
    assert messages[1:] == original[1:]
    if not sse:
        assert messages == original


@pytest.mark.asyncio
@pytest.mark.parametrize("disconnect", [False, True])
async def test_cleanup_on_cancel_or_heartbeat_send_failure(disconnect):
    """调用取消或心跳发送失败时，下游等待任务必须被回收。"""
    started = asyncio.Event()
    cleaned = asyncio.Event()

    async def send(message):
        if disconnect and message.get("body") == b": heartbeat\n\n":
            raise OSError("connection closed")

    async def app(scope, receive, send):
        try:
            await send({"type": "http.response.start", "status": 200,
                        "headers": [(b"content-type", b"text/event-stream")]})
            started.set()
            await asyncio.Future()
        finally:
            cleaned.set()

    task = asyncio.create_task(SSEHeartbeatMiddleware(app, 0.01)({"type": "http"}, receive, send))
    await started.wait()
    if not disconnect:
        task.cancel()
    with pytest.raises(OSError if disconnect else asyncio.CancelledError):
        await asyncio.wait_for(task, 2)
    assert cleaned.is_set()
