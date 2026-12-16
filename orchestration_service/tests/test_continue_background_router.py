# coding=utf-8
"""``api/continue_background_router`` 的单元测试。

通过 httpx ASGITransport 直接驱动 FastAPI 路由（不监听端口），用表单数据
调用 ``POST /continue``，验证 background × stream 分流（``background=false``
仅支持 ``stream=true``，非流式返回 400）、锁竞争、ownership/paused 校验。
orchestrator 用 fake 替代，隔离 DB / agno 执行链路。
"""

from __future__ import annotations

import asyncio
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
from fastapi import FastAPI

from agno.run.base import RunStatus
from api.continue_background_router import get_continue_background_router


def _last_index_stub(value: int):
    """构造 ``_get_last_event_index`` 的异步桩（路由侧已改为异步读事件流）。"""

    async def _stub(run_id: str) -> int:
        return value

    return _stub


class _FakeSubscription:
    """最小 SSE 订阅 fake：iter_sse 立即结束，供 StreamingResponse 消费。"""

    def iter_sse(self):
        async def _gen():
            return
            yield  # pragma: no cover - 使其成为 async generator

        return _gen()


class _FakeContinueHandle:
    """最小 ContinueBackgroundHandle fake。"""

    def __init__(self, *, stream_to_client: bool) -> None:
        self.subscription = _FakeSubscription() if stream_to_client else None


class _FakeOrchestrator:
    """最小 orchestrator fake，支持路由用到的 aget_run_output / acontinue_run / id /
    deep_copy / start_background_continue。

    deep_copy 模拟框架契约：每个 POST /continue 请求取一个独立副本，续跑调用
    记录在副本上（``copies[-1].acontinue_run_calls``），单例自身不被触碰。
    """

    def __init__(self, *, run_status: RunStatus = RunStatus.paused, wf_id="wf-orch") -> None:
        self.id = wf_id
        self._run_status = run_status
        self.acontinue_run_calls: list[dict[str, Any]] = []
        # 经框架发布入口写事件流的 (event, run_id)：执行循环不做传输，消费方须逐个发布。
        self.published: list[tuple[Any, str]] = []
        self.deep_copy_count = 0
        self.copies: list["_FakeOrchestrator"] = []
        self.background_tasks: list[asyncio.Task] = []

    def deep_copy(self, *, update=None) -> "_FakeOrchestrator":
        """返回独立副本并登记，供测试断言请求级副本契约。"""
        self.deep_copy_count += 1
        clone = _FakeOrchestrator(run_status=self._run_status, wf_id=self.id)
        self.copies.append(clone)
        return clone

    def start_background_continue(self, *, run_id, session_id, step_requirements,
                                  continue_lock_owner, stream_to_client,
                                  user_id=None, background_tasks=None) -> _FakeContinueHandle:
        """模拟 ContinueBackgroundMixin：detached task 驱动 acontinue_run(background=True)。"""

        async def _drive():
            await self.acontinue_run(
                run_id=run_id,
                session_id=session_id,
                step_requirements=step_requirements,
                stream=stream_to_client or False,
                stream_events=stream_to_client or False,
                background=True,
                continue_lock_owner=continue_lock_owner,
                user_id=user_id,
            )

        self.background_tasks.append(asyncio.create_task(_drive()))
        return _FakeContinueHandle(stream_to_client=stream_to_client)

    async def _apublish_stream_event(self, event, run_id, websocket_handler=None):
        self.published.append((event, run_id))
        return len(self.published) - 1

    async def aget_run_output(self, *, run_id, session_id, user_id=None, **kw):
        if self._run_status is None:
            return None  # 模拟 run 不存在
        run = MagicMock()
        run.is_paused = self._run_status == RunStatus.paused
        run.status = self._run_status
        return run

    async def acontinue_run(self, **kwargs):
        self.acontinue_run_calls.append(kwargs)
        stream = kwargs.get("stream")
        background = kwargs.get("background", False)
        if stream:
            if background:
                # background+stream：mixin 返回 background generator（detached task 跑续跑）。
                # 路由的 detached driver 消费该 generator（drain），SSE 输出丢弃。
                # 模拟返回一个简单 generator（事件已落 buffer，driver 不需 SSE）。
                async def _bg_stream():
                    yield "event:test\ndata:bg\n\n"

                return _bg_stream()
            else:

                async def _ev():
                    yield MagicMock(name="event")

                return _ev()
        out = MagicMock()
        out.to_dict = lambda: {"run_id": kwargs.get("run_id")}
        return out


def _build_app(orch: _FakeOrchestrator) -> FastAPI:
    """构造最小 FastAPI app，挂载自定义 /continue 路由。"""
    app = FastAPI()
    app.include_router(get_continue_background_router(orch))
    return app


@pytest.fixture
def patch_scoped_none(monkeypatch):
    """无 JWT 场景：scoped_user_id 返回 None（跳过 ownership 校验）。"""
    import api.continue_background_router as mod

    monkeypatch.setattr(mod, "get_scoped_user_id", lambda request: None)


@pytest.fixture
def patch_lock(monkeypatch):
    """锁始终抢到（单请求场景）。release_continue_lock 在 _drive_background_continue
    内 lazy import 自 utils.continue_lock，故 patch 源模块。"""
    import api.continue_background_router as mod
    import utils.continue_lock as lock_mod

    monkeypatch.setattr(mod, "try_acquire_continue_lock", AsyncMock(return_value=True))
    monkeypatch.setattr(mod, "make_continue_lock_owner", lambda: "pod:test:owner")
    released: list[tuple] = []
    monkeypatch.setattr(
        lock_mod, "release_continue_lock",
        AsyncMock(side_effect=lambda run_id, owner: released.append((run_id, owner))),
    )
    return released


async def _post(client: httpx.AsyncClient, *, run_id="run-1", **form_fields) -> httpx.Response:
    """POST /continue 带表单数据。"""
    return await client.post(
        f"/workflows/wf-orch/runs/{run_id}/continue",
        data=form_fields,
    )


@pytest.mark.asyncio
async def test_background_stream_true_returns_sse_and_drives_detached(patch_scoped_none, patch_lock, monkeypatch):
    """background=true, stream=true 抢到锁 → 原始请求订阅 SSE 流，detached task 驱动续跑。

    background 续跑统一用 detached root task 驱动（不放进 SSE generator，避免断开
    CancelledError 终止续跑）。原始请求拿到 StreamingResponse（SSE），客户端断开
    不影响续跑；detached task 消费 acontinue_run(background=True, stream=True) 触发续跑。
    """
    orch = _FakeOrchestrator()
    app = _build_app(orch)
    import api.continue_background_router as mod

    monkeypatch.setattr(mod, "_get_last_event_index", _last_index_stub(5))

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await _post(
            client,
            background="true",
            stream="true",
            step_requirements="",
            session_id="sess-1",
        )

    # 原始请求拿到 SSE 流（StreamingResponse）
    assert resp.status_code == 200
    # 让 detached task 跑完（消费 generator 驱动 acontinue_run）
    await asyncio.sleep(0.05)
    # 续跑打在请求级 deep_copy 副本上，单例不被触碰
    assert orch.deep_copy_count == 1
    assert orch.acontinue_run_calls == []
    call = orch.copies[-1].acontinue_run_calls[-1]
    assert call["background"] is True
    assert call["stream"] is True
    assert call["continue_lock_owner"] == "pod:test:owner"


@pytest.mark.asyncio
async def test_background_lock_lost_returns_in_progress(patch_scoped_none, monkeypatch):
    """抢输锁 → 返回 202 in_progress，不启动 acontinue_run。"""
    orch = _FakeOrchestrator()
    app = _build_app(orch)
    import api.continue_background_router as mod

    monkeypatch.setattr(mod, "try_acquire_continue_lock", AsyncMock(return_value=False))
    monkeypatch.setattr(mod, "make_continue_lock_owner", lambda: "pod:test:loser")
    monkeypatch.setattr(mod, "_get_last_event_index", _last_index_stub(9))

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await _post(
            client,
            background="true",
            stream="true",
            step_requirements="",
            session_id="sess-1",
        )

    assert resp.status_code == 202
    body = resp.json()
    assert body["status"] == "in_progress"
    assert body["last_event_index"] == 9
    # 抢输方不启动续跑：单例与副本均无 acontinue_run 调用
    assert orch.acontinue_run_calls == []
    assert orch.copies[-1].acontinue_run_calls == []


@pytest.mark.asyncio
async def test_background_false_passthrough(patch_scoped_none, patch_lock):
    """background=false → 透传 acontinue_run(background=False)，事件对象流 + format_sse_event。"""
    orch = _FakeOrchestrator()
    app = _build_app(orch)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await _post(
            client,
            background="false",
            stream="true",
            step_requirements="",
            session_id="sess-1",
        )

    assert resp.status_code == 200
    call = orch.copies[-1].acontinue_run_calls[-1]
    assert call.get("background") is False
    assert call["stream"] is True
    assert orch.acontinue_run_calls == []
    # 透传的每个事件都必须先写事件流（按续跑 run_id），重连 / /resume 才能看到
    published = orch.copies[-1].published
    assert len(published) == 1
    assert published[0][1] == call["run_id"]


@pytest.mark.asyncio
async def test_background_false_requires_stream(patch_scoped_none, patch_lock):
    """background=false, stream=false → 400：非流式续跑已下线，不启动任何续跑。"""
    orch = _FakeOrchestrator()
    app = _build_app(orch)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await _post(
            client,
            background="false",
            stream="false",
            step_requirements="",
            session_id="sess-1",
        )

    assert resp.status_code == 400
    assert "stream=true" in resp.json()["detail"]
    # 校验先于副本解析与锁获取：不构造副本、不触发续跑
    assert orch.deep_copy_count == 0
    assert orch.acontinue_run_calls == []


@pytest.mark.asyncio
async def test_background_stream_false_returns_202(patch_scoped_none, patch_lock, monkeypatch):
    """background=true, stream=false → 立即 202，detached task 启动。"""
    orch = _FakeOrchestrator()
    app = _build_app(orch)
    import api.continue_background_router as mod

    monkeypatch.setattr(mod, "_get_last_event_index", _last_index_stub(3))

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await _post(
            client,
            background="true",
            stream="false",
            step_requirements="",
            session_id="sess-1",
        )

    assert resp.status_code == 202
    assert resp.json()["status"] == "continued"
    # 让 detached task 有机会跑完（_drive_background_continue 内部 await acontinue_run）
    await asyncio.sleep(0.05)
    assert any(c.get("stream") is False for c in orch.copies[-1].acontinue_run_calls)


@pytest.mark.asyncio
async def test_not_paused_returns_409(patch_scoped_none, patch_lock):
    """run 非 paused → 409。"""
    orch = _FakeOrchestrator(run_status=RunStatus.running)
    app = _build_app(orch)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await _post(
            client,
            background="true",
            stream="true",
            step_requirements="",
            session_id="sess-1",
        )

    assert resp.status_code == 409


@pytest.mark.asyncio
async def test_run_not_found_returns_404(patch_scoped_none, patch_lock):
    """run 不存在 → 404。"""
    orch = _FakeOrchestrator(run_status=None)
    app = _build_app(orch)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await _post(
            client,
            background="true",
            stream="true",
            step_requirements="",
            session_id="sess-1",
        )

    assert resp.status_code == 404


@pytest.mark.asyncio
async def test_workflow_id_mismatch_returns_404(patch_scoped_none, patch_lock):
    """workflow_id 不匹配 orchestrator → 404（交回原生路由）。"""
    orch = _FakeOrchestrator(wf_id="wf-orch")
    app = _build_app(orch)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.post(
            "/workflows/wf-other/runs/run-1/continue",
            data={"background": "true", "stream": "true", "step_requirements": "", "session_id": "sess-1"},
        )

    assert resp.status_code == 404
    # id 校验先于副本解析，不匹配请求不构造副本
    assert orch.deep_copy_count == 0


@pytest.mark.asyncio
async def test_each_request_uses_isolated_deep_copy(patch_scoped_none, patch_lock, monkeypatch):
    """框架契约：每次 POST /continue 使用独立的 deep_copy 副本，单例不被触碰。

    两个连续请求应产生两个不同副本，续跑调用分别落在各自副本上，
    单例上不残留任何 acontinue_run 调用（防跨请求状态串扰）。
    """
    orch = _FakeOrchestrator()
    app = _build_app(orch)
    import api.continue_background_router as mod

    monkeypatch.setattr(mod, "_get_last_event_index", _last_index_stub(1))

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        for _ in range(2):
            resp = await _post(
                client,
                background="true",
                stream="false",
                step_requirements="",
                session_id="sess-1",
            )
            assert resp.status_code == 202
            await asyncio.sleep(0.05)

    assert orch.deep_copy_count == 2
    assert len({id(c) for c in orch.copies}) == 2
    # 每个副本各承载一次续跑，单例始终未被调用
    assert orch.acontinue_run_calls == []
    for copy in orch.copies:
        assert len(copy.acontinue_run_calls) == 1
