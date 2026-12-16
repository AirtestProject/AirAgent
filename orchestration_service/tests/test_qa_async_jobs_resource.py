# coding=utf-8
"""``AsyncJobsResource``：异步任务结果查询与处理回报端点的请求形状与响应解析。

覆盖两层契约：
  - **请求形状**：路径、``group_name`` 参数（查询参数 / JSON 请求体）、幂等声明
    （GET 走默认重试、POST 确认不重试）、经唯一出网缝（``WebPlatformTransport.request``）发出；
  - **响应语义**：可选字段缺省为 ``None``（不伪造成空列表 / 版本 0）、非终态
    ``result_content`` 为空串仍能正常解析、非 2xx 由调用方处理、响应结构非法时
    抛出带端点信息的解析异常。

独立成文件而非并入 ``test_webapi_requests.py`` 的 ``CASES``：该用例表按端点逐条
覆盖请求形状，而异步任务端点还涉及"等待完成"的两段式调用，单独成文件更易读。
"""

from __future__ import annotations

import asyncio
import os
import sys
from contextlib import asynccontextmanager
from typing import Any

import httpx
import pytest
from pydantic import ValidationError

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

from webapi import WebApiClient
from webapi.transport import WebPlatformTransport

JOB_ID = "3f2b8c1e-9a4d-4e7f-b3c2-1d5e6f7a8b9c"
GROUP = "top"
ENDPOINT = f"/agent/async-jobs/{JOB_ID}/result"
CONFIRM_ENDPOINT = f"/agent/async-jobs/{JOB_ID}/confirm"

RECORDED: list[dict[str, Any]] = []
# 每次调用按顺序消费一个预设响应（由 fixture 填充）
QUEUE: list[httpx.Response] = []


def _response(payload: Any = None, *, status_code: int = 200, content: bytes | None = None):
    """构造一个可 ``raise_for_status`` / ``json()`` 的响应对象。"""
    request = httpx.Request("GET", "http://platform.test" + ENDPOINT)
    if content is not None:
        return httpx.Response(status_code, content=content, request=request)
    return httpx.Response(status_code, json=payload, request=request)


@asynccontextmanager
async def _recording_request(
    self: WebPlatformTransport,
    url: str,
    method: str = "GET",
    params: Any = None,
    jsondata: Any = None,
    formdata: Any = None,
    files: Any = None,
    auth_token: str | None = None,
    *,
    absolute: bool = False,
    auth: bool = True,
    retry: bool | None = None,
    expected_statuses: set[int] | None = None,
):
    """替身传输缝：记录调用形状并交出预设响应。"""
    RECORDED.append(
        {
            "url": url,
            "method": method,
            "params": params,
            "jsondata": jsondata,
            "auth": auth,
            "auth_token": auth_token,
            "retry": retry,
            "expected_statuses": expected_statuses,
        }
    )
    yield QUEUE.pop(0)


@pytest.fixture(autouse=True)
def _patch_transport(monkeypatch: pytest.MonkeyPatch) -> None:
    RECORDED.clear()
    QUEUE.clear()
    monkeypatch.setattr(WebPlatformTransport, "request", _recording_request)
    monkeypatch.setenv("WEB_PLATFORM_TOKEN", "env-token")


def _get(payload: Any = None, **kwargs: Any):
    QUEUE.append(_response(payload, **kwargs))
    return asyncio.run(WebApiClient().async_jobs.get_async_job_result(JOB_ID, GROUP))


# ---------------------------------------------------------------------------
# 请求形状
# ---------------------------------------------------------------------------


def test_request_shape() -> None:
    """路径按 ``job_id`` 拼装，``group_name`` 走查询参数。"""
    _get(
        {
            "job_id": JOB_ID,
            "session_id": "conv-1",
            "status": "running",
            "result_content": "",
        }
    )
    assert len(RECORDED) == 1
    record = RECORDED[0]
    assert record["method"] == "GET"
    assert record["url"] == ENDPOINT
    assert record["params"] == {"group_name": GROUP}
    assert record["expected_statuses"] == {404}
    # 只读查询：不显式声明 retry，交给传输层按 GET 幂等性自动重试
    assert record["retry"] is None


@pytest.mark.parametrize("job_id", ["job/with/slash", "a b c", "任务-1"])
def test_job_id_is_taken_verbatim(job_id: str) -> None:
    """资源层不对 ``job_id`` 做清洗或转义（路径安全由工具层负责）。"""
    QUEUE.append(
        _response(
            {
                "job_id": job_id,
                "session_id": "conv-1",
                "status": "running",
                "result_content": "",
            }
        )
    )
    asyncio.run(WebApiClient().async_jobs.get_async_job_result(job_id, GROUP))
    assert RECORDED[0]["url"] == f"/agent/async-jobs/{job_id}/result"


def test_auth_uses_transport_token_resolution() -> None:
    """鉴权沿用传输层：调用方不传 token 时走环境变量。"""
    _get(
        {
            "job_id": JOB_ID,
            "session_id": "conv-1",
            "status": "running",
            "result_content": "",
        }
    )
    assert RECORDED[0]["auth"] is True
    assert RECORDED[0]["auth_token"] is None


def test_custom_transport_is_shared_with_other_resources() -> None:
    """资源与其它资源域共享同一个传输层实例（构造期注入）。"""
    transport = WebPlatformTransport(base_url="http://example.invalid", token="t")
    client = WebApiClient(transport=transport)
    assert client.async_jobs._transport is transport  # noqa: SLF001 - 断言构造期注入
    assert client.async_jobs._transport is client.skills._transport  # noqa: SLF001


def test_endpoint_does_not_bypass_transport_seam(monkeypatch: pytest.MonkeyPatch) -> None:
    """绕过传输缝直连 httpx 会在这里爆掉。"""

    class _Boom:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            raise AssertionError("异步任务端点绕过 WebPlatformTransport 直连 httpx")

    monkeypatch.setattr(httpx, "AsyncClient", _Boom)
    _get(
        {
            "job_id": JOB_ID,
            "session_id": "conv-1",
            "status": "running",
            "result_content": "",
        }
    )


# ---------------------------------------------------------------------------
# 响应解析
# ---------------------------------------------------------------------------


def test_optional_fields_absent_are_none() -> None:
    """平台未返回可选字段时为 ``None``，不伪造成空列表 / 版本 0。"""
    result = _get(
        {
            "job_id": JOB_ID,
            "session_id": "conv-1",
            "status": "running",
            "result_content": "",
        }
    )
    assert result.result_artifacts is None
    assert result.result_version is None


def test_full_response_is_kept() -> None:
    """完整响应（含产物与版本号）被原样保留。"""
    result = _get(
        {
            "job_id": JOB_ID,
            "session_id": "conv-1",
            "status": "succeeded",
            "result_content": "任务完成：回归用例 42/42 通过",
            "result_artifacts": ["https://example.com/report.html"],
            "result_version": 1,
        }
    )
    assert result.status == "succeeded"
    assert result.result_content == "任务完成：回归用例 42/42 通过"
    assert result.result_artifacts == ["https://example.com/report.html"]
    assert result.result_version == 1


def test_non_terminal_empty_content_parses() -> None:
    """非终态的空 ``result_content`` 是契约内的正常响应，不是解析失败。"""
    result = _get(
        {
            "job_id": JOB_ID,
            "session_id": "conv-1",
            "status": "registered",
            "result_content": "",
        }
    )
    assert result.status == "registered"
    assert result.result_content == ""


def test_unknown_fields_are_ignored() -> None:
    """平台多加字段不影响解析（不启用 extra=forbid）。"""
    result = _get(
        {
            "job_id": JOB_ID,
            "session_id": "conv-1",
            "status": "succeeded",
            "result_content": "ok",
            "future_field": {"any": "thing"},
        }
    )
    assert result.result_content == "ok"


@pytest.mark.parametrize("status_code", [400, 401, 404, 500])
def test_non_2xx_raises_for_caller(status_code: int) -> None:
    """非 2xx 由 ``raise_for_status`` 抛出，交由调用方处理。"""
    QUEUE.append(_response({"detail": "nope"}, status_code=status_code))
    with pytest.raises(httpx.HTTPStatusError):
        asyncio.run(WebApiClient().async_jobs.get_async_job_result(JOB_ID, GROUP))


def test_missing_required_field_raises_validation_error() -> None:
    """响应缺少必填字段时抛 ``ValidationError``（而非返回部分填充的对象）。"""
    QUEUE.append(_response({"job_id": JOB_ID, "session_id": "conv-1"}))
    with pytest.raises(ValidationError):
        asyncio.run(WebApiClient().async_jobs.get_async_job_result(JOB_ID, GROUP))


def test_non_json_body_raises_value_error() -> None:
    """网关返回 HTML 错误页时抛解码异常，不静默降级为空对象。"""
    QUEUE.append(_response(content=b"<html>gateway error</html>"))
    with pytest.raises(ValueError):
        asyncio.run(WebApiClient().async_jobs.get_async_job_result(JOB_ID, GROUP))


# ---------------------------------------------------------------------------
# 处理回报端点（POST /confirm）
# ---------------------------------------------------------------------------


def _confirm(payload: Any = None, **kwargs: Any) -> None:
    QUEUE.append(_response(payload, **kwargs))
    asyncio.run(WebApiClient().async_jobs.confirm_async_job(JOB_ID, GROUP))


def test_confirm_request_shape() -> None:
    """确认端点：路径按 ``job_id`` 拼装，``group_name`` 走 JSON 请求体而非查询参数。"""
    _confirm({"status": "accepted"})

    assert len(RECORDED) == 1
    record = RECORDED[0]
    assert record["method"] == "POST"
    assert record["url"] == CONFIRM_ENDPOINT
    assert record["jsondata"] == {"group_name": GROUP}
    assert record["params"] is None
    # 平台未承诺该端点幂等：不显式声明 retry，POST 因此不自动重试（best-effort 回报）
    assert record["retry"] is None


@pytest.mark.parametrize("job_id", ["job/with/slash", "任务-1"])
def test_confirm_job_id_is_taken_verbatim(job_id: str) -> None:
    """资源层不对 ``job_id`` 做清洗或转义（路径安全由调用方负责）。"""
    QUEUE.append(_response())
    asyncio.run(WebApiClient().async_jobs.confirm_async_job(job_id, GROUP))
    assert RECORDED[0]["url"] == f"/agent/async-jobs/{job_id}/confirm"


def test_confirm_auth_uses_transport_token_resolution() -> None:
    """鉴权沿用传输层：调用方不传 token 时走环境变量。"""
    _confirm()
    assert RECORDED[0]["auth"] is True
    assert RECORDED[0]["auth_token"] is None


def test_confirm_does_not_require_a_json_body() -> None:
    """回报只关心"是否被受理"：响应体不是 JSON 也不解析、不报错。"""
    _confirm(content=b"<html>ok</html>")


@pytest.mark.parametrize("status_code", [400, 401, 404, 500])
def test_confirm_non_2xx_raises_for_caller(status_code: int) -> None:
    """非 2xx 由 ``raise_for_status`` 抛出，交由调用方按 best-effort 语义处理。"""
    with pytest.raises(httpx.HTTPStatusError):
        _confirm({"detail": "nope"}, status_code=status_code)


def test_confirm_endpoint_does_not_bypass_transport_seam(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """绕过传输缝直连 httpx 会在这里爆掉。"""

    class _Boom:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            raise AssertionError("异步任务确认端点绕过 WebPlatformTransport 直连 httpx")

    monkeypatch.setattr(httpx, "AsyncClient", _Boom)
    _confirm()
