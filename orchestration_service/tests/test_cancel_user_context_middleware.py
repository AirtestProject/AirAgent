# coding=utf-8
"""验证 cancel 用户上下文中间件对 reason 的绑定。

覆盖需求：主动调用 ``/cancel`` 接口时也上报 reason——
- query 携带 ``user_id`` → 绑定 ``"user {user_id} cancelled"``；
- query 未携带 ``user_id`` → 绑定 ``"hitl timeout"``。

中间件把 reason 写入协程级 ContextVar，``OrchestrationWorkflow.acancel_run``
经 ``get_cancel_reason()`` 读取并透传到 ``sync_task_activity`` 上报。本测试用
最小 FastAPI app + dummy cancel 路由在请求处理协程内反查 ContextVar，确认绑定值。
"""

from __future__ import annotations

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from utils.cancel_user_context import (
    get_cancel_reason,
    get_cancel_source,
    get_cancel_session_id,
    get_cancel_user_id,
    register_cancel_user_context_middleware,
)


def _build_app(captured: dict) -> FastAPI:
    """构造挂载了 cancel 中间件的最小 app，dummy cancel 路由捕获 ContextVar。"""

    app = FastAPI()
    register_cancel_user_context_middleware(app)

    @app.post("/workflows/{workflow_id}/runs/{run_id}/cancel")
    async def _cancel(workflow_id: str, run_id: str) -> dict:
        # 在 agno 原生 cancel handler 的协程内反查中间件绑定的上下文。
        captured["reason"] = get_cancel_reason()
        captured["source"] = get_cancel_source()
        captured["session_id"] = get_cancel_session_id()
        captured["user_id"] = get_cancel_user_id()
        return {"ok": True}

    return app


@pytest.mark.asyncio
async def test_cancel_with_user_id_binds_user_cancel_reason() -> None:
    """带 user_id 的主动 cancel → reason 为 ``user {user_id} cancelled``。"""
    captured: dict = {}
    app = _build_app(captured)
    transport = ASGITransport(app=app)

    async with AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.post(
            "/workflows/wf-1/runs/run-1/cancel",
            params={"user_id": "u-123", "session_id": "sess-1"},
        )
    assert resp.status_code == 200
    assert captured["reason"] == "user u-123 cancelled"
    assert captured["source"] == "user_cancelled"
    assert captured["user_id"] == "u-123"
    assert captured["session_id"] == "sess-1"


@pytest.mark.asyncio
async def test_cancel_without_user_id_binds_hitl_timeout_reason() -> None:
    """无 user_id 的主动 cancel → reason 归为 ``hitl timeout``。"""
    captured: dict = {}
    app = _build_app(captured)
    transport = ASGITransport(app=app)

    async with AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.post(
            "/workflows/wf-1/runs/run-1/cancel",
            params={"session_id": "sess-1"},
        )
    assert resp.status_code == 200
    assert captured["reason"] == "hitl timeout"
    assert captured["source"] == "cancelled"
    assert captured["user_id"] is None


@pytest.mark.asyncio
async def test_non_cancel_request_not_bound() -> None:
    """非 cancel 路径不触发绑定，ContextVar 保持默认 None。"""
    captured: dict = {}
    app = _build_app(captured)

    @app.get("/workflows/wf-1/runs/run-1")
    async def _get() -> dict:
        captured["reason"] = get_cancel_reason()
        return {"ok": True}

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.get("/workflows/wf-1/runs/run-1")
    assert resp.status_code == 200
    assert captured["reason"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize("scope,component", [
    ("workflows", "orchestrator"), ("workflows", "dispatch"),
    ("agents", "orchestrator"), ("teams", "orchestrator"),
])
async def test_only_orchestration_notification_is_deferred(monkeypatch, scope, component):
    """只延后主编排通知，其他工作流和组件仍在处理取消前收到通知，且不重复发送。"""
    from unittest.mock import AsyncMock
    import utils.cancel_user_context as context

    app = FastAPI()
    emitted = AsyncMock()
    monkeypatch.setattr(context, "_emit_run_cancelled_event", emitted)
    register_cancel_user_context_middleware(app, deferred_workflow_id="orchestrator")
    deferred = scope == "workflows" and component == "orchestrator"

    @app.post("/{scope}/{component}/runs/{run_id}/cancel")
    async def cancel(scope: str, component: str, run_id: str):
        assert emitted.await_count == (0 if deferred else 1)
        await context.publish_workflow_cancel_notification(run_id)
        assert emitted.await_count == 1
        return {}

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post(
            f"/{scope}/{component}/runs/run/cancel", params={"user_id": "alice"},
        )
    assert response.status_code == 200
    assert not context._CANCEL_NOTIFY_DEFERRED_VAR.get()
