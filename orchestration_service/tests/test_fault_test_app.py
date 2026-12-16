# coding=utf-8
"""故障注入验证模式（``RUN_MODE=fault-test``）的中间件与装配测试。

覆盖：请求参数传入阻塞时长（``seconds``/``ms``/默认值/上限收敛）、同步阻塞
是否真的占住事件循环、异步等待是否不阻塞、未知故障类型返回 400、关闭开关
透传、WebSocket 不处理，以及 ``build_fault_test_app`` 复用完整装配并安装中间件。
"""

from __future__ import annotations

import asyncio
import time
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import fault_test_app
from configuration import RUN_MODE_ENV, RunMode, resolve_run_mode
from fault_test_app import (
    FaultMiddleware,
    build_fault_test_app,
    parse_fault_seconds,
)


def _scope(query: bytes = b"", *, scope_type: str = "http") -> dict:
    """构造最小 ASGI scope。"""
    return {
        "type": scope_type,
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": "/health/live",
        "raw_path": b"/health/live",
        "query_string": query,
        "headers": [],
        "client": ("127.0.0.1", 12345),
        "server": ("127.0.0.1", 8000),
    }


class _InnerApp:
    """记录被调用次数的下游 ASGI 应用。"""

    def __init__(self) -> None:
        self.calls = 0

    async def __call__(self, scope, receive, send) -> None:
        self.calls += 1
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"ok"})


async def _call(middleware, scope: dict) -> tuple[list[dict], float]:
    """驱动一次 ASGI 调用并返回响应消息与耗时。"""
    messages: list[dict] = []

    async def receive():
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(message):
        messages.append(message)

    started = time.perf_counter()
    await middleware(scope, receive, send)
    return messages, time.perf_counter() - started


def _headers(messages: list[dict]) -> dict[bytes, bytes]:
    """取响应头。"""
    for message in messages:
        if message["type"] == "http.response.start":
            return dict(message.get("headers") or [])
    return {}


async def _start_ticker():
    """启动一个每 5ms 递增的计数协程，用于判断事件循环是否被阻塞。"""
    state = {"ticks": 0}

    async def _loop() -> None:
        while True:
            state["ticks"] += 1
            await asyncio.sleep(0.005)

    task = asyncio.create_task(_loop())
    await asyncio.sleep(0.02)
    return state, task


async def _stop_ticker(task) -> None:
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


# ── 请求参数控制注入时长 ──


@pytest.mark.asyncio
async def test_block_fault_blocks_event_loop_for_query_seconds():
    """``fault=block&seconds=...`` 在事件循环线程内同步阻塞指定时长。"""
    inner = _InnerApp()
    middleware = FaultMiddleware(inner, default_seconds=1.0, max_seconds=2.0)
    state, ticker = await _start_ticker()
    try:
        before = state["ticks"]
        messages, elapsed = await _call(
            middleware, _scope(b"fault=block&seconds=0.12")
        )
        after = state["ticks"]
    finally:
        await _stop_ticker(ticker)

    assert inner.calls == 1
    assert elapsed >= 0.1
    assert after - before <= 1, "同步阻塞期间事件循环不应继续推进"
    assert _headers(messages)[b"x-fault-applied"] == b"block:0.120s"


@pytest.mark.asyncio
async def test_async_fault_does_not_block_event_loop():
    """``fault=async`` 只做异步等待，事件循环应继续推进（对照用例）。"""
    inner = _InnerApp()
    middleware = FaultMiddleware(inner, default_seconds=1.0)
    state, ticker = await _start_ticker()
    try:
        before = state["ticks"]
        messages, elapsed = await _call(
            middleware, _scope(b"fault=async&seconds=0.08")
        )
        after = state["ticks"]
    finally:
        await _stop_ticker(ticker)

    assert inner.calls == 1
    assert elapsed >= 0.07
    assert after > before, "异步等待期间事件循环应继续调度"
    assert _headers(messages)[b"x-fault-applied"] == b"async:0.080s"


@pytest.mark.asyncio
async def test_ms_default_and_upper_bound_are_applied():
    """支持 ``ms`` 与默认值，超过上限时收敛到 ``max_seconds``。"""
    middleware = FaultMiddleware(
        _InnerApp(), default_seconds=0.03, max_seconds=0.05
    )

    messages, _ = await _call(middleware, _scope(b"fault=async&ms=40"))
    assert _headers(messages)[b"x-fault-applied"] == b"async:0.040s"

    messages, _ = await _call(middleware, _scope(b"fault=async"))
    assert _headers(messages)[b"x-fault-applied"] == b"async:0.030s"

    messages, _ = await _call(middleware, _scope(b"fault=async&seconds=9999"))
    assert _headers(messages)[b"x-fault-applied"] == b"async:0.050s"


def test_parse_fault_seconds_rejects_invalid_and_non_finite():
    """非法、NaN、Inf 回退默认值；负数收敛为 0。"""
    assert parse_fault_seconds(b"fault=block&seconds=abc", default=1.5) == 1.5
    assert parse_fault_seconds(b"fault=block&seconds=nan", default=1.5) == 1.5
    assert parse_fault_seconds(b"fault=block&seconds=inf", default=1.5) == 1.5
    assert parse_fault_seconds(b"fault=block&seconds=-3", default=1.5) == 0.0
    assert parse_fault_seconds(b"fault=block&ms=", default=1.5) == 1.5
    assert parse_fault_seconds(b"fault=block", default=1.5) == 1.5


@pytest.mark.asyncio
async def test_unknown_fault_kind_returns_400():
    """未知故障类型直接 400，不调用下游应用。"""
    inner = _InnerApp()
    middleware = FaultMiddleware(inner)
    messages, _ = await _call(middleware, _scope(b"fault=explode"))

    assert inner.calls == 0
    assert messages[0]["type"] == "http.response.start"
    assert messages[0]["status"] == 400
    assert _headers(messages)[b"x-fault-applied"] == b"explode:2.500s"


@pytest.mark.asyncio
async def test_disabled_middleware_and_other_scope_types_pass_through():
    """关闭开关时不注入；非 http scope 原样透传。"""
    inner_disabled = _InnerApp()
    disabled = FaultMiddleware(inner_disabled, enabled=False)
    messages, elapsed = await _call(
        disabled, _scope(b"fault=block&seconds=5")
    )
    assert inner_disabled.calls == 1
    assert elapsed < 0.1
    assert b"x-fault-applied" not in _headers(messages)

    inner_ws = _InnerApp()
    passthrough = FaultMiddleware(inner_ws)
    await _call(passthrough, _scope(b"fault=block&seconds=5", scope_type="websocket"))
    assert inner_ws.calls == 1


def test_middleware_works_inside_fastapi_app():
    """在真实 Starlette/FastAPI 应用中通过 TestClient 验证注入与响应头。"""
    app = FastAPI()

    @app.get("/health/live")
    async def live() -> dict:
        return {"ok": True}

    app.add_middleware(FaultMiddleware, default_seconds=0.5, max_seconds=1.0)
    with TestClient(app) as client:
        response = client.get("/health/live?fault=async&seconds=0.01")
        assert response.status_code == 200
        assert response.headers["x-fault-applied"] == "async:0.010s"
        assert response.json() == {"ok": True}

        plain = client.get("/health/live")
        assert plain.status_code == 200
        assert "x-fault-applied" not in plain.headers


def test_build_fault_test_app_reuses_full_assembly(monkeypatch):
    """装配复用 build_full_app（关闭 tracing），并按环境变量安装中间件。"""
    created: dict = {}

    def _fake_build_full_app(config, *, enable_tracing=None, name=""):
        created["config"] = config
        created["enable_tracing"] = enable_tracing
        created["name"] = name
        return SimpleNamespace(), FastAPI()

    monkeypatch.setattr(fault_test_app, "build_full_app", _fake_build_full_app)
    monkeypatch.setenv("FAULT_TEST_ENABLED", "false")
    monkeypatch.setenv("FAULT_TEST_DEFAULT_SECONDS", "1.5")
    monkeypatch.setenv("FAULT_TEST_MAX_SECONDS", "3")

    config = SimpleNamespace(run_mode=RunMode.FAULT_TEST)
    agent_os, app = build_fault_test_app(config)

    assert created["config"] is config
    assert created["enable_tracing"] is False
    assert created["name"] == "MultiAgentOrchestrator-FaultTest"

    entries = [entry for entry in app.user_middleware if entry.cls is FaultMiddleware]
    assert len(entries) == 1
    kwargs = entries[0].kwargs
    assert kwargs["enabled"] is False
    assert kwargs["default_seconds"] == 1.5
    assert kwargs["max_seconds"] == 3.0


@pytest.mark.parametrize(
    "raw",
    ["fault-test", "FAULT-TEST", "  fault-test  "],
)
def test_run_mode_accepts_fault_test_spellings(monkeypatch, raw):
    """运行模式取值允许大小写与首尾空白差异。"""
    monkeypatch.setenv(RUN_MODE_ENV, raw)
    assert resolve_run_mode() is RunMode.FAULT_TEST


def test_run_mode_value_is_kebab_case():
    """``RUN_MODE`` 的取值固定为 ``fault-test``。"""
    assert RunMode.FAULT_TEST.value == "fault-test"


def test_agentos_main_dispatches_fault_test_mode():
    """入口按 ``RunMode.FAULT_TEST`` 导入故障注入装配（防止接线被误删）。"""
    from pathlib import Path

    source = (
        Path(__file__).resolve().parents[1] / "src" / "agentos_main.py"
    ).read_text(encoding="utf-8")
    assert "RunMode.FAULT_TEST" in source
    assert "from fault_test_app import build_fault_test_app" in source
