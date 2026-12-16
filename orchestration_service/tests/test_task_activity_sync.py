"""验证任务活动状态的异步上报行为。"""

from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

from schema.task import TaskActivityTracker
from workflow import task_activity


@pytest.mark.asyncio
async def test_sync_task_activity_retries_three_times_before_success(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """首次请求和三次重试共用时间戳，并按 10 秒间隔重试。"""
    calls: list[int | None] = []
    sleeps: list[float] = []

    class _FakeClient:
        def __init__(self) -> None:
            # 生产代码经 activity 资源上报：client.activity.save_task_activity(...)
            self.activity = SimpleNamespace(
                save_task_activity=self._save_task_activity
            )

        async def _save_task_activity(
            self, session_id, status, detail, reason="", *, timestamp=None
        ) -> None:
            calls.append(timestamp)
            if len(calls) <= 3:
                raise RuntimeError("temporary HTTP failure")

    async def _fake_sleep(seconds: float) -> None:
        sleeps.append(seconds)

    created_tasks: list[asyncio.Task] = []
    original_create_task = asyncio.create_task

    def _capture_task(coro):
        task = original_create_task(coro)
        created_tasks.append(task)
        return task

    monkeypatch.setattr(
        "webapi.provider.get_default_webapi_client", _FakeClient
    )
    monkeypatch.setattr(asyncio, "sleep", _fake_sleep)
    monkeypatch.setattr(asyncio, "create_task", _capture_task)

    task_activity.sync_task_activity(
        "session-retry",
        TaskActivityTracker(),
        override_status="cancelled",
    )
    await created_tasks[0]

    assert len(calls) == 4
    assert len(set(calls)) == 1
    assert sleeps == [10.0, 10.0, 10.0]


@pytest.mark.asyncio
async def test_sync_task_activity_stops_after_three_retries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """HTTP 持续失败时，首次请求后最多再重试三次。"""
    calls = 0

    class _FakeClient:
        def __init__(self) -> None:
            self.activity = SimpleNamespace(
                save_task_activity=self._save_task_activity
            )

        async def _save_task_activity(self, *args, **kwargs) -> None:
            nonlocal calls
            calls += 1
            raise RuntimeError("persistent HTTP failure")

    async def _fake_sleep(seconds: float) -> None:
        assert seconds == 10.0

    created_tasks: list[asyncio.Task] = []
    original_create_task = asyncio.create_task

    def _capture_task(coro):
        task = original_create_task(coro)
        created_tasks.append(task)
        return task

    monkeypatch.setattr(
        "webapi.provider.get_default_webapi_client", _FakeClient
    )
    monkeypatch.setattr(asyncio, "sleep", _fake_sleep)
    monkeypatch.setattr(asyncio, "create_task", _capture_task)

    task_activity.sync_task_activity("session-fail", TaskActivityTracker())
    await created_tasks[0]

    assert calls == 4


@pytest.mark.asyncio
async def test_sync_task_activity_propagates_reason(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """reason 透传到 save_task_activity，默认为空字符串。"""
    captured: list[str] = []

    class _FakeClient:
        def __init__(self) -> None:
            self.activity = SimpleNamespace(
                save_task_activity=self._save_task_activity
            )

        async def _save_task_activity(
            self, session_id, status, detail, reason="", *, timestamp=None
        ) -> None:
            captured.append(reason)

    created_tasks: list[asyncio.Task] = []
    original_create_task = asyncio.create_task

    def _capture_task(coro):
        task = original_create_task(coro)
        created_tasks.append(task)
        return task

    monkeypatch.setattr(
        "webapi.provider.get_default_webapi_client", _FakeClient
    )
    monkeypatch.setattr(asyncio, "sleep", lambda *_: None)
    monkeypatch.setattr(asyncio, "create_task", _capture_task)

    # 显式传 reason（HITL 超时取消路径）
    task_activity.sync_task_activity(
        "session-reason",
        TaskActivityTracker(),
        override_status="cancelled",
        reason="hitl timeout",
    )
    # 不传 reason（其余调用方，默认空）
    task_activity.sync_task_activity(
        "session-no-reason",
        TaskActivityTracker(),
        override_status="running",
    )
    await asyncio.gather(*created_tasks)

    assert captured == ["hitl timeout", ""]
