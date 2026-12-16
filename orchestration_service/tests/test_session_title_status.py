# coding=utf-8
"""会话标题写入的 403 语义：标题已被第三方指定，是预期结果而非失败。

背景：本服务在首轮对话后台生成会话标题并写回平台（``/agent/chat-session/title``）。
平台允许第三方先指定标题，此时它以 403 拒绝本次写入。若沿用"非 2xx 即失败"的通用口径，
这条预期结果会被记成接口失败、并让调用方按异常降级——既误导排障（真正的标题写入故障
被噪声淹没），也与"无需我们再创建"的业务事实不符。

本用例钉住三条不变量：

- 403 不抛错、不记失败日志、不重试，资源方法用返回值 ``False`` 表达"已被第三方指定"；
- 传输层的 ``expected_statuses`` 只放宽**声明过的**状态码的日志口径，响应仍原样交出；
- 其他失败仍按失败处理（不得为了放过 403 而放宽整类 4xx）。
"""

from __future__ import annotations

import asyncio
from typing import Any

import httpx
import pytest

import webapi.transport as transport_module
from webapi import WebApiClient
from webapi.transport import WebPlatformTransport

# 先抓住真实客户端：``_install`` 会把 ``httpx.AsyncClient`` 换成工厂，不先取会递归
_REAL_ASYNC_CLIENT = httpx.AsyncClient
_SESSION = "sess-1"
_TITLE = "会话标题"


class _Recorder:
    """固定返回某个状态码的 httpx 传输替身，并记录请求次数。"""

    def __init__(self, status: int) -> None:
        self._status = status
        self.calls = 0

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.calls += 1
        return httpx.Response(self._status, json={"detail": "x"})


def _install(monkeypatch: pytest.MonkeyPatch, status: int) -> _Recorder:
    """把传输层的 httpx 客户端换成走 MockTransport 的替身（并关掉真实退避等待）。"""
    recorder = _Recorder(status)

    def _factory(**kwargs: Any) -> httpx.AsyncClient:
        kwargs.pop("timeout", None)
        return _REAL_ASYNC_CLIENT(
            transport=httpx.MockTransport(recorder), timeout=httpx.Timeout(5.0)
        )

    monkeypatch.setattr(transport_module.httpx, "AsyncClient", _factory)
    monkeypatch.setenv("HTTP_RETRY_BACKOFF", "0")
    return recorder


def _logs(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """捕获传输层自己的日志（只替换该模块命名空间里的 log_* 名字）。"""
    captured: list[str] = []

    def _capture(msg: Any, *args: Any, **kwargs: Any) -> None:
        captured.append(msg % args if args else str(msg))

    monkeypatch.setattr(transport_module, "log_warning", _capture)
    monkeypatch.setattr(transport_module, "log_error", _capture)
    return captured


def _save_title() -> bool:
    return asyncio.run(WebApiClient().session.save_session_title(_SESSION, _TITLE))


def test_title_403_means_already_set_and_stays_silent(monkeypatch: pytest.MonkeyPatch) -> None:
    """403：标题已被第三方指定——返回 False、不抛错、不记失败日志、不重放。"""
    recorder = _install(monkeypatch, 403)
    logs = _logs(monkeypatch)

    assert _save_title() is False
    assert recorder.calls == 1, "403 属业务预期结果，重放不会改变结果"
    assert logs == [], f"预期结果不应产生失败日志: {logs}"


def test_title_saved_reports_true(monkeypatch: pytest.MonkeyPatch) -> None:
    """正常写入返回 True，仍保持"成功不产生日志"的既有口径。"""
    recorder = _install(monkeypatch, 200)
    logs = _logs(monkeypatch)

    assert _save_title() is True
    assert recorder.calls == 1
    assert logs == []


@pytest.mark.parametrize("status", [400, 401, 404, 500])
def test_other_failures_still_raise_and_log(
    monkeypatch: pytest.MonkeyPatch, status: int
) -> None:
    """未声明为预期的状态码照旧抛错并记日志：放宽只针对 403 这一个状态码。"""
    _install(monkeypatch, status)
    logs = _logs(monkeypatch)

    with pytest.raises(httpx.HTTPStatusError):
        _save_title()

    assert any(f"status={status}" in line for line in logs), logs


def test_expected_statuses_only_silences_logs(monkeypatch: pytest.MonkeyPatch) -> None:
    """``expected_statuses`` 只影响日志口径：响应仍原样交出，未声明时照旧记失败。"""
    recorder = _install(monkeypatch, 403)
    logs = _logs(monkeypatch)

    async def _fetch(expected: bool) -> int:
        options: dict[str, Any] = {"jsondata": {}, "retry": True}
        if expected:
            options["expected_statuses"] = {403}
        async with WebPlatformTransport().request(
            "/agent/chat-session/title", "POST", **options
        ) as response:
            return response.status_code

    assert asyncio.run(_fetch(expected=True)) == 403
    assert logs == []

    assert asyncio.run(_fetch(expected=False)) == 403
    assert any("status=403" in line for line in logs)
    # 两次都真的出网了：日志口径不影响请求是否发出
    assert recorder.calls == 2
