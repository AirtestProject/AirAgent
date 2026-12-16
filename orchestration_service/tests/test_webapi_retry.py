# coding=utf-8
"""``WebPlatformTransport`` 的重试与失败日志口径。

为什么需要：传输层是全仓唯一出网缝，重试一旦口径错（把非幂等写请求也重放、把 4xx 当瞬时
故障反复打、退避算错），影响面是"平台侧出现重复会话 / 重复定时任务"这类不可回滚的副作用，
而不是本进程内的一次失败。故这里把四条不变量钉住：

- 传输类异常与 429 / 5xx 会重试，4xx 与不可重试状态码不会；
- 默认只重试 GET / HEAD；写请求必须显式 ``retry=True``；
- 退避从 5s 起按 2 倍指数增长，次数上限默认 3（可用环境变量关停）；
- 用尽重试后：异常原样上抛，状态码类把最后一次响应交给调用方（``raise_for_status``
  的既有契约不变），且日志里带状态码 / 异常类型，响应体凭据被脱敏。
"""

from __future__ import annotations

import asyncio
from typing import Any

import httpx
import pytest

import webapi.transport as transport_module
from webapi.transport import WebPlatformTransport

_REAL_ASYNC_CLIENT = httpx.AsyncClient


class _Recorder:
    """按序返回预设结果的 httpx 传输替身，并记录请求次数。"""

    def __init__(self, outcomes: list[Any]) -> None:
        self._outcomes = list(outcomes)
        self.calls = 0

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.calls += 1
        index = min(self.calls - 1, len(self._outcomes) - 1)
        outcome = self._outcomes[index]
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome


def _install(monkeypatch: pytest.MonkeyPatch, outcomes: list[Any]) -> _Recorder:
    """把传输层的 httpx 客户端换成走 MockTransport 的替身（并关掉真实退避等待）。"""
    recorder = _Recorder(outcomes)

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


def _patch_sleep(monkeypatch: pytest.MonkeyPatch, slept: list[float]) -> None:
    """把重试退避的 ``asyncio.sleep`` 换成记录器（测试不真的等 5/10/20 秒）。"""

    async def _fake_sleep(seconds: float) -> None:
        slept.append(seconds)

    monkeypatch.setattr(transport_module.asyncio, "sleep", _fake_sleep)


async def _get(transport: WebPlatformTransport, *, retry: bool | None = None) -> httpx.Response:
    async with transport.request("/agent/session/data", "GET", retry=retry) as response:
        return response


async def _post(transport: WebPlatformTransport, *, retry: bool | None = None) -> httpx.Response:
    async with transport.request("/agent/trigger", "POST", retry=retry) as response:
        return response


# ── 重试判定 ──


@pytest.mark.parametrize(
    "failure",
    [
        httpx.ConnectError("connection refused"),
        httpx.ConnectTimeout("connect timeout"),
        httpx.ReadTimeout("read timeout"),
        httpx.RemoteProtocolError("server disconnected"),
    ],
)
def test_get_retries_transport_failures(monkeypatch: pytest.MonkeyPatch, failure: Exception) -> None:
    """连接失败 / 各类超时 / 流中断都重试，且成功后正常返回响应。"""
    recorder = _install(monkeypatch, [failure, failure, httpx.Response(200, json={"ok": True})])
    _logs(monkeypatch)

    response = asyncio.run(_get(WebPlatformTransport()))

    assert recorder.calls == 3
    assert response.status_code == 200


@pytest.mark.parametrize("status", [429, 500, 502, 503, 504])
def test_get_retries_retryable_status(monkeypatch: pytest.MonkeyPatch, status: int) -> None:
    """429 与 5xx 重试；重试成功时调用方拿到的是成功响应。"""
    recorder = _install(
        monkeypatch, [httpx.Response(status), httpx.Response(200, json={"ok": True})]
    )
    _logs(monkeypatch)

    response = asyncio.run(_get(WebPlatformTransport()))

    assert recorder.calls == 2
    assert response.status_code == 200


@pytest.mark.parametrize("status", [400, 401, 403, 404, 422, 501])
def test_get_does_not_retry_non_retryable_status(
    monkeypatch: pytest.MonkeyPatch, status: int
) -> None:
    """4xx / 非可重试状态码只请求一次，并把响应原样交给调用方。"""
    recorder = _install(monkeypatch, [httpx.Response(status)])
    logs = _logs(monkeypatch)

    response = asyncio.run(_get(WebPlatformTransport()))

    assert recorder.calls == 1
    assert response.status_code == status
    # 非 2xx 必须留下日志：这是"接口失败但业务侧只看到降级"时唯一的线索
    assert any(f"status={status}" in line for line in logs)


def test_post_is_not_retried_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    """写请求默认不重试：避免超时重放造成重复建会话 / 重复起 run。"""
    recorder = _install(monkeypatch, [httpx.Response(503)])
    logs = _logs(monkeypatch)

    response = asyncio.run(_post(WebPlatformTransport()))

    assert recorder.calls == 1
    assert response.status_code == 503
    assert any("status=503" in line for line in logs)


def test_post_retries_when_idempotency_declared(monkeypatch: pytest.MonkeyPatch) -> None:
    """调用方显式 retry=True 时写请求同样重试。"""
    recorder = _install(
        monkeypatch, [httpx.Response(503), httpx.Response(200, json={"ok": True})]
    )
    _logs(monkeypatch)

    response = asyncio.run(_post(WebPlatformTransport(), retry=True))

    assert recorder.calls == 2
    assert response.status_code == 200


def test_retry_can_be_disabled_by_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """``HTTP_RETRY_MAX_ATTEMPTS=0`` 全局关停重试（运维开关）。"""
    recorder = _install(monkeypatch, [httpx.Response(500)])
    monkeypatch.setenv("HTTP_RETRY_MAX_ATTEMPTS", "0")
    _logs(monkeypatch)

    response = asyncio.run(_get(WebPlatformTransport()))

    assert recorder.calls == 1
    assert response.status_code == 500


def test_get_does_not_retry_non_transport_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """非传输类异常（如响应解码失败）不是瞬时故障，必须一次上抛。"""
    recorder = _install(monkeypatch, [httpx.DecodingError("broken body")])
    _logs(monkeypatch)

    with pytest.raises(httpx.DecodingError):
        asyncio.run(_get(WebPlatformTransport()))

    assert recorder.calls == 1


# ── 次数 / 退避 ──


def test_uses_up_max_retries_then_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    """默认最多重试 3 次（合计 4 次请求），用尽后异常原样上抛。"""
    recorder = _install(monkeypatch, [httpx.ConnectError("boom")])
    logs = _logs(monkeypatch)

    with pytest.raises(httpx.ConnectError):
        asyncio.run(_get(WebPlatformTransport()))

    assert recorder.calls == 4
    # httpx 超时类异常 str() 为空串，日志必须带异常类型名，否则 error= 是空信息
    assert any("ConnectError" in line for line in logs)
    assert any("不再重试" in line for line in logs)


def test_explicit_retry_false_never_replays(monkeypatch: pytest.MonkeyPatch) -> None:
    """显式 ``retry=False`` 必须真的不重放（最危险的分支：建会话 / 建任务 / 上报 / 上传）。"""
    recorder = _install(monkeypatch, [httpx.Response(503)])
    logs = _logs(monkeypatch)

    response = asyncio.run(_post(WebPlatformTransport(), retry=False))

    assert recorder.calls == 1
    assert response.status_code == 503
    assert any("status=503" in line for line in logs)


def test_permanent_protocol_error_is_not_retried(monkeypatch: pytest.MonkeyPatch) -> None:
    """永久性协议错误（UnsupportedProtocol）不重试：重放只是白等退避时间。"""
    recorder = _install(monkeypatch, [httpx.UnsupportedProtocol("unknown scheme")])
    logs = _logs(monkeypatch)

    with pytest.raises(httpx.UnsupportedProtocol):
        asyncio.run(_get(WebPlatformTransport()))

    assert recorder.calls == 1
    assert any("UnsupportedProtocol" in line for line in logs)
    assert any("不再重试" in line for line in logs)


def test_uses_up_max_retries_then_returns_last_response(monkeypatch: pytest.MonkeyPatch) -> None:
    """状态码类失败用尽重试后把最后一次响应交出，由调用方的 raise_for_status 抛错。"""
    recorder = _install(monkeypatch, [httpx.Response(503)])
    monkeypatch.setenv("HTTP_RETRY_MAX_ATTEMPTS", "1")
    _logs(monkeypatch)

    response = asyncio.run(_get(WebPlatformTransport()))

    assert recorder.calls == 2
    assert response.status_code == 503


def test_backoff_grows_exponentially_from_five_seconds(monkeypatch: pytest.MonkeyPatch) -> None:
    """退避：5s / 10s / 20s（base 5s，逐次翻倍）。"""
    monkeypatch.delenv("HTTP_RETRY_BACKOFF", raising=False)

    assert [transport_module._retry_backoff_seconds(n) for n in (1, 2, 3)] == [5.0, 10.0, 20.0]


def test_backoff_base_is_configurable(monkeypatch: pytest.MonkeyPatch) -> None:
    """退避基数可经环境变量调整；非法取值回落默认值而不是让请求全部失败。"""
    monkeypatch.setenv("HTTP_RETRY_BACKOFF", "0.5")
    assert transport_module._retry_backoff_seconds(2) == 1.0

    monkeypatch.setenv("HTTP_RETRY_BACKOFF", "not-a-number")
    from settings import reset_settings

    reset_settings()
    assert transport_module._retry_backoff_seconds(1) == 5.0

    monkeypatch.setenv("HTTP_RETRY_MAX_ATTEMPTS", "oops")
    reset_settings()
    assert transport_module._retry_max_attempts() == 3


def test_backoff_is_actually_awaited(monkeypatch: pytest.MonkeyPatch) -> None:
    """重试循环里真正 await 的退避必须是 5s → 10s（不是恒定值）。"""
    _install(
        monkeypatch,
        [httpx.Response(500), httpx.Response(500), httpx.Response(200, json={"ok": True})],
    )
    _logs(monkeypatch)
    slept: list[float] = []
    monkeypatch.setenv("HTTP_RETRY_BACKOFF", "5")
    _patch_sleep(monkeypatch, slept)

    asyncio.run(_get(WebPlatformTransport()))

    assert slept == [5.0, 10.0]


def test_backoff_sequence_is_exponential_when_exhausted(monkeypatch: pytest.MonkeyPatch) -> None:
    """用尽 3 次重试时，实际等待序列是 5s / 10s / 20s。"""
    _install(monkeypatch, [httpx.Response(500)])
    _logs(monkeypatch)
    slept: list[float] = []
    monkeypatch.setenv("HTTP_RETRY_BACKOFF", "5")
    _patch_sleep(monkeypatch, slept)

    response = asyncio.run(_get(WebPlatformTransport()))

    assert response.status_code == 500
    assert slept == [5.0, 10.0, 20.0]


def test_retry_sleep_is_cancellable(monkeypatch: pytest.MonkeyPatch) -> None:
    """退避期间被取消时，CancelledError 直接上抛（不被重试逻辑吞掉）。"""
    _install(monkeypatch, [httpx.Response(500)])
    _logs(monkeypatch)
    monkeypatch.setenv("HTTP_RETRY_BACKOFF", "5")

    async def _cancel_sleep(seconds: float) -> None:
        raise asyncio.CancelledError

    monkeypatch.setattr(transport_module.asyncio, "sleep", _cancel_sleep)

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(_get(WebPlatformTransport()))


# ── 日志内容 ──


def test_error_log_redacts_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    """响应体进日志前脱敏：access_token 之类的取值不得落日志。"""
    _install(
        monkeypatch,
        [httpx.Response(401, json={"detail": "unauthorized", "access_token": "super-secret"})],
    )
    logs = _logs(monkeypatch)

    asyncio.run(_get(WebPlatformTransport()))

    joined = "\n".join(logs)
    assert "super-secret" not in joined
    # 键名留下（看得出上游下发了什么字段），取值被替换（httpx 的 JSON 序列化不带空格）
    assert '"access_token"' in joined
    assert '"***"' in joined


def test_retry_log_records_attempt_and_delay(monkeypatch: pytest.MonkeyPatch) -> None:
    """重试日志要能回答"第几次、等多久、什么错"——反复重试只能靠日志复盘。"""
    _install(monkeypatch, [httpx.Response(503), httpx.Response(200, json={"ok": True})])
    logs = _logs(monkeypatch)
    monkeypatch.setenv("HTTP_RETRY_BACKOFF", "5")

    asyncio.run(_get(WebPlatformTransport()))

    retry_lines = [line for line in logs if "后重试" in line]
    assert len(retry_lines) == 1
    assert "status=503" in retry_lines[0]
    assert "第 1 次" in retry_lines[0]


def test_success_is_not_logged(monkeypatch: pytest.MonkeyPatch) -> None:
    """正常响应不产生任何失败日志（避免把日志刷成噪声）。"""
    _install(monkeypatch, [httpx.Response(200, json={"ok": True})])
    logs = _logs(monkeypatch)

    asyncio.run(_get(WebPlatformTransport()))

    assert logs == []


def test_signed_url_query_is_masked_in_logs(monkeypatch: pytest.MonkeyPatch) -> None:
    """URL 里的签名类查询参数打码，普通参数（session_id）保留：直链下载是带签名 URL。"""
    signed = "https://s3.test/a.zip?X-Amz-Signature=SECRETSIG&X-Amz-Expires=60&session_id=sess-1"
    _install(monkeypatch, [httpx.Response(403)])
    logs = _logs(monkeypatch)

    async def _fetch() -> httpx.Response:
        async with WebPlatformTransport().request(
            signed, "GET", absolute=True, auth=False
        ) as resp:
            return resp

    assert asyncio.run(_fetch()).status_code == 403
    joined = "\n".join(logs)
    assert "SECRETSIG" not in joined
    assert "X-Amz-Signature=***" in joined
    assert "session_id=sess-1" in joined
    assert "a.zip" in joined


@pytest.mark.parametrize(
    "text,secret",
    [
        ('access_token=SECRETVALUE', "SECRETVALUE"),
        ("auth_token: SECRETVALUE", "SECRETVALUE"),
        ('{"refresh_token": "SECRETVALUE"}', "SECRETVALUE"),
        ("Authorization: Bearer SECRETVALUE", "SECRETVALUE"),
        ("X-Amz-Credential: SECRETVALUE", "SECRETVALUE"),
    ],
)
def test_redact_covers_common_credential_shapes(text: str, secret: str) -> None:
    """脱敏不只覆盖规范 JSON 引号值：裸值 / 冒号写法 / Bearer 头同样要打码。"""
    assert secret not in transport_module.redact_secrets(text)


def test_redact_keeps_non_secret_text(monkeypatch: pytest.MonkeyPatch) -> None:
    """脱敏不能把普通文本改坏（否则日志失去定位价值）。"""
    text = 'method=GET url=https://qa.test/x?session_id=s1 status=503 detail=timeout'
    assert transport_module.redact_secrets(text) == text


def test_response_without_status_code_is_flagged(monkeypatch: pytest.MonkeyPatch) -> None:
    """响应缺少 status_code 时按成功处理，但必须留一条线索（不能静默）。"""

    class _OddResponse:
        text = "{}"

        async def aclose(self) -> None:  # pragma: no cover - 仅为接口完整
            return None

    class _OddClient:
        def __init__(self, **kwargs: Any) -> None:
            pass

        async def __aenter__(self) -> "_OddClient":
            return self

        async def __aexit__(self, *args: Any) -> None:
            return None

        async def request(self, *args: Any, **kwargs: Any) -> _OddResponse:
            return _OddResponse()

    monkeypatch.setattr(transport_module.httpx, "AsyncClient", _OddClient)
    logs = _logs(monkeypatch)

    async def _fetch() -> Any:
        async with WebPlatformTransport().request("/agent/session/data") as response:
            return response

    response = asyncio.run(_fetch())
    assert not hasattr(response, "status_code")
    assert any("缺少 status_code" in line for line in logs)
