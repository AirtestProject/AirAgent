# coding=utf-8
"""传输层受控附加头与"不跟随重定向"契约的回归（design D3 / tasks 2.3）。

为什么需要：``extra_headers`` 是给端点传**凭据**用的口子（记忆提供链的服务密钥与读
凭据），一旦口子开得不严，风险不是"多带个头"而是两类事故：

- **鉴权身份被顶掉**：调用方（或其传递的参数）传 ``Authorization`` 就能覆盖本层按
  token 生成的鉴权头，等于绕开"所有出网都必须经过 ``request`` 且身份由本层决定"；
- **凭据外泄到日志**：本层的失败日志会回显 URL 与响应体摘要，只要请求头有可能进入
  日志，服务密钥就会跟着进；以及跟随重定向会把凭据带到调用方没指定的目标。

故本用例逐条钉住：附加头被转发、保留名被丢弃、``Authorization`` 不被覆盖、非字符串
取值被丢弃、``follow_redirects=False`` 写死、且失败日志里不含任何附加头取值。
"""

from __future__ import annotations

import asyncio
from typing import Any

import httpx
import pytest

import webapi.transport as transport_module
from webapi.transport import WebPlatformTransport

_REAL_ASYNC_CLIENT = httpx.AsyncClient
_TEST_KEY = "e2e-memory-service-key-20261015"


class _Recorder:
    """记录请求的 httpx 传输替身：把每次请求原样存下来供断言。"""

    def __init__(self, status: int = 200, body: str = "{}") -> None:
        self.requests: list[httpx.Request] = []
        self._status = status
        self._body = body

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        return httpx.Response(self._status, text=self._body)

    def header(self, name: str, index: int = 0) -> str | None:
        """取第 ``index`` 次请求的某个头取值（缺失为 None）。"""
        return self.requests[index].headers.get(name)


def _install(monkeypatch: pytest.MonkeyPatch, **kwargs: Any) -> tuple[_Recorder, dict]:
    """把传输层的 httpx 客户端换成走 MockTransport 的替身，并捕获构造参数。"""
    recorder = _Recorder(**kwargs)
    captured: dict[str, Any] = {}

    def _factory(**client_kwargs: Any) -> httpx.AsyncClient:
        captured.update(client_kwargs)
        return _REAL_ASYNC_CLIENT(
            transport=httpx.MockTransport(recorder), timeout=httpx.Timeout(5.0)
        )

    monkeypatch.setattr(transport_module.httpx, "AsyncClient", _factory)
    monkeypatch.setenv("HTTP_RETRY_BACKOFF", "0")
    return recorder, captured


def _request(transport: WebPlatformTransport, **kwargs: Any) -> httpx.Response:
    """同步跑一次请求并取回响应（消费完生成器，确保 __aexit__ 已执行）。"""

    async def _run() -> httpx.Response:
        async with transport.request("api/x", "POST", **kwargs) as response:
            return response

    return asyncio.run(_run())


def test_extra_headers_are_forwarded(monkeypatch: pytest.MonkeyPatch) -> None:
    """附加头逐项转发，取值原样（不做归一 / 不丢空格）。"""
    recorder, _ = _install(monkeypatch)
    _request(
        WebPlatformTransport(base_url="https://qa.test", token="tok"),
        extra_headers={"X-Memory-Service-Key": _TEST_KEY, "X-Memory-Capability": "cap-1"},
    )
    assert recorder.header("X-Memory-Service-Key") == _TEST_KEY
    assert recorder.header("X-Memory-Capability") == "cap-1"


def test_auth_requests_declare_json_accept(monkeypatch: pytest.MonkeyPatch) -> None:
    """平台鉴权请求显式声明 JSON Accept（合并 master 的内容协商修复）。"""
    recorder, _ = _install(monkeypatch)
    _request(
        WebPlatformTransport(base_url="https://qa.test", token="tok"),
        extra_headers={"X-Memory-Service-Key": _TEST_KEY},
    )
    assert recorder.header("Accept") == "application/json"
    assert recorder.header("Authorization") == "Token tok"
    # Accept 的引入不影响附加头转发
    assert recorder.header("X-Memory-Service-Key") == _TEST_KEY


def test_auth_false_requests_keep_original_headers(monkeypatch: pytest.MonkeyPatch) -> None:
    """``auth=False``（直链下载）不注入平台鉴权头，也不声明平台 JSON Accept。"""
    recorder, _ = _install(monkeypatch)
    _request(
        WebPlatformTransport(base_url="https://qa.test", token="tok"),
        auth=False,
        extra_headers={"X-Memory-Service-Key": _TEST_KEY},
    )
    assert recorder.header("Authorization") is None
    # 未显式声明时保留 httpx 的默认 Accept ``*/*``
    assert recorder.header("Accept") == "*/*"
    # 附加头合并位于鉴权分支之外：auth=False 同样要带上服务密钥头
    assert recorder.header("X-Memory-Service-Key") == _TEST_KEY


def test_extra_headers_cannot_override_authorization(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """附加头里的 Authorization 被丢弃，本层按 token 生成的鉴权头保持有效。"""
    recorder, _ = _install(monkeypatch)
    _request(
        WebPlatformTransport(base_url="https://qa.test", token="tok"),
        extra_headers={"Authorization": "Token attacker", "X-Memory-Service-Key": _TEST_KEY},
    )
    assert recorder.header("Authorization") == "Token tok"
    # 保留名之外的附加头不受影响
    assert recorder.header("X-Memory-Service-Key") == _TEST_KEY


@pytest.mark.parametrize(
    "name",
    [
        "Authorization",
        "authorization",
        "PROXY-AUTHORIZATION",
        "Host",
        "Content-Length",
        "Content-Type",
    ],
)
def test_reserved_header_names_are_dropped(
    monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    """保留头（大小写不敏感）的**调用方取值**一律丢弃，并记一条不含取值的告警。

    注意断言的是"取不到调用方那个值"而不是"这个头不存在"：``Host`` /
    ``Content-Length`` 等由 httpx 依实际连接与 body 自行生成，``Authorization``
    由本层按 token 生成——它们本来就会出现在请求里，被丢弃的只是调用方想塞进去的取值。
    """
    recorder, _ = _install(monkeypatch)
    logged: list[str] = []
    monkeypatch.setattr(
        transport_module,
        "log_warning",
        lambda msg, *args, **kwargs: logged.append(msg % args if args else str(msg)),
    )
    _request(
        WebPlatformTransport(base_url="https://qa.test", token="tok"),
        extra_headers={name: _TEST_KEY},
    )
    assert recorder.header(name) != _TEST_KEY
    if name.lower() == "authorization":
        # 本层按 token 生成的鉴权头保持有效
        assert recorder.header("Authorization") == "Token tok"
    assert any("保留名" in line for line in logged)
    # 告警只带头名，不带取值
    assert all(_TEST_KEY not in line for line in logged)


def test_non_string_header_values_are_dropped(monkeypatch: pytest.MonkeyPatch) -> None:
    """非字符串取值丢弃（httpx 会报错，且调用方多半是写错了参数类型）。"""
    recorder, _ = _install(monkeypatch)
    monkeypatch.setattr(transport_module, "log_warning", lambda *a, **k: None)
    _request(
        WebPlatformTransport(base_url="https://qa.test", token="tok"),
        extra_headers={"X-Memory-Service-Key": 12345},  # type: ignore[dict-item]
    )
    assert recorder.header("X-Memory-Service-Key") is None


def test_redirects_are_not_followed(monkeypatch: pytest.MonkeyPatch) -> None:
    """显式写死 follow_redirects=False：凭据不会被带到重定向目标。"""
    _, captured = _install(monkeypatch)
    _request(WebPlatformTransport(base_url="https://qa.test", token="tok"))
    assert captured.get("follow_redirects") is False


def test_secret_headers_never_reach_failure_logs(monkeypatch: pytest.MonkeyPatch) -> None:
    """失败日志不含附加头取值——服务密钥只以头部形式在网络上出现一次。"""
    recorder, _ = _install(monkeypatch, status=403, body='{"detail":"forbidden"}')
    logged: list[str] = []
    for name in ("log_warning", "log_error"):
        monkeypatch.setattr(
            transport_module,
            name,
            lambda msg, *args, **kwargs: logged.append(msg % args if args else str(msg)),
        )
    _request(
        WebPlatformTransport(base_url="https://qa.test", token="tok"),
        extra_headers={"X-Memory-Service-Key": _TEST_KEY},
    )
    assert recorder.requests, "请求应已发出"
    assert logged, "非 2xx 应留下日志"
    assert all(_TEST_KEY not in line for line in logged)


def test_existing_token_contract_is_unchanged_without_extra_headers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """不带附加头时行为与引入本能力前一致（既有 Token 调用契约不退化）。"""
    recorder, _ = _install(monkeypatch)
    _request(WebPlatformTransport(base_url="https://qa.test", token="tok"))
    assert recorder.header("Authorization") == "Token tok"
    assert recorder.header("X-Memory-Service-Key") is None
