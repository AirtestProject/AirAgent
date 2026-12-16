# coding=utf-8
"""新一轮 run 平台通知（``utils.run_notification``）单测。

覆盖：门面为同步非阻塞（提交后台任务后立即返回）/ 参数缺失时不通知 / 非异步上下文调用只
告警不抛出 / 后台真的调用平台端点，且端点失败不影响调用方。
"""

from __future__ import annotations

import asyncio

import pytest

from utils import run_notification


@pytest.fixture(autouse=True)
def clean_tasks():
    """每个用例前后清空后台任务强引用集合，避免跨用例串扰。"""
    run_notification._notify_tasks.clear()
    yield
    for task in list(run_notification._notify_tasks):
        task.cancel()
    run_notification._notify_tasks.clear()


async def _drain() -> None:
    """等待已提交的后台通知任务结束（并让结束回调有机会执行）。"""
    tasks = list(run_notification._notify_tasks)
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)
    await asyncio.sleep(0)


def _patch_client(
    monkeypatch: pytest.MonkeyPatch,
    calls: list[tuple[str, str]],
    *,
    error: Exception | None = None,
) -> None:
    """把默认平台客户端换成只暴露 ``session.notify_new_run`` 的替身。"""

    class _FakeSession:
        async def notify_new_run(self, session_id: str, run_id: str) -> None:
            calls.append((session_id, run_id))
            if error is not None:
                raise error

    class _FakeClient:
        def __init__(self) -> None:
            self.session = _FakeSession()

    monkeypatch.setattr(
        "webapi.provider.get_default_webapi_client", _FakeClient
    )


@pytest.mark.asyncio
async def test_notify_new_run_posts_session_and_run_id(monkeypatch: pytest.MonkeyPatch):
    """后台调用平台端点，只传 session_id 与 run_id（trigger_source 不进请求）。"""
    calls: list[tuple[str, str]] = []
    _patch_client(monkeypatch, calls)

    run_notification.notify_new_run("s-1", "r-1", "async_task")
    await _drain()

    assert calls == [("s-1", "r-1")]
    assert run_notification._notify_tasks == set()


@pytest.mark.asyncio
async def test_notify_new_run_swallows_endpoint_failure(monkeypatch: pytest.MonkeyPatch):
    """端点失败只记日志：后台任务不收异常，更不外抛给调用方。"""
    calls: list[tuple[str, str]] = []
    _patch_client(monkeypatch, calls, error=RuntimeError("platform down"))

    run_notification.notify_new_run("s-1", "r-1", "async_task")
    tasks = list(run_notification._notify_tasks)
    assert len(tasks) == 1

    await asyncio.gather(*tasks, return_exceptions=True)
    await asyncio.sleep(0)

    assert calls == [("s-1", "r-1")]
    assert tasks[0].exception() is None


@pytest.mark.asyncio
async def test_notify_new_run_skips_missing_params(monkeypatch: pytest.MonkeyPatch):
    """``session_id`` / ``run_id`` 缺失时不通知：通知无从归属，平台也无法据此重连。"""
    calls: list[tuple[str, str]] = []
    _patch_client(monkeypatch, calls)

    run_notification.notify_new_run(None, "r-1", "src")
    run_notification.notify_new_run("s-1", None, "src")
    run_notification.notify_new_run("", "", "src")
    await asyncio.sleep(0)

    assert calls == []
    assert run_notification._notify_tasks == set()


def test_notify_new_run_without_running_loop_only_warns():
    """非异步上下文调用只告警，绝不抛出（调用方语义不受影响）。"""
    run_notification.notify_new_run("s-1", "r-1", "src")

    assert run_notification._notify_tasks == set()
