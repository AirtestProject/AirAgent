# coding=utf-8
"""``webapi.response_parsing`` 的校验失败日志口径。

为什么需要：平台响应形状变化（少字段 / 多一层嵌套 / 返回 HTML 错误页）此前只会表现为一个
``ValidationError``，调用方要么静默降级（会话数据拉取失败 → 空串），要么只看到异常类型。
本用例钉住三条不变量：

- 校验失败日志必须能定位到**字段路径**与**响应顶层键名**；
- 日志**只记键名、不记取值**（响应体里的 access_token 等凭据不得落日志）；
- 异常类型与既有行为不变（``ValidationError`` 照旧上抛，数组形状不符抛 ``ValueError``）。
"""

from __future__ import annotations

import httpx
import pytest
from pydantic import ValidationError

import webapi.response_parsing as parsing_module
from webapi.models.knowledge import KnowledgeBaseResponse
from webapi.models.session import SesssionExtraDataResponse
from webapi.response_parsing import (
    parse_model,
    parse_response_model,
    parse_response_models,
)


@pytest.fixture(autouse=True)
def _capture_logs(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """捕获解析层的 error 日志（只替换该模块命名空间里的 log_error）。"""
    captured: list[str] = []

    def _capture(msg, *args, **kwargs) -> None:
        captured.append(msg % args if args else str(msg))

    monkeypatch.setattr(parsing_module, "log_error", _capture)
    return captured


def test_validation_failure_logs_field_paths_and_keys(_capture_logs: list[str]) -> None:
    """缺必填字段时日志给出字段路径与实际的顶层键名。"""
    response = httpx.Response(200, json={"session_id": "sess-1"})

    with pytest.raises(ValidationError):
        parse_response_model(
            response, SesssionExtraDataResponse, endpoint="/agent/session/data"
        )

    assert len(_capture_logs) == 1
    line = _capture_logs[0]
    assert "/agent/session/data" in line
    assert "SesssionExtraDataResponse" in line
    # 三个没有默认值的字段缺失：这是"整份会话数据丢失"的典型根因
    assert "skills:missing" in line
    assert "bm_docsets:missing" in line
    assert "attachments:missing" in line
    assert "payload_keys=session_id" in line


def test_nested_field_failure_is_located(_capture_logs: list[str]) -> None:
    """嵌套元素脏数据同样能定位到具体下标与字段（如缺 file_type 的附件）。"""
    response = httpx.Response(
        200,
        json={
            "skills": [],
            "bm_docsets": [],
            "attachments": [{"url": "https://f/a.bin", "name": "a.bin"}],
        },
    )

    with pytest.raises(ValidationError):
        parse_response_model(
            response, SesssionExtraDataResponse, endpoint="/agent/session/data"
        )

    assert "attachments.0.file_type:missing" in _capture_logs[0]


def test_error_summary_is_truncated(_capture_logs: list[str]) -> None:
    """错误条数很多时压缩输出（只列前 10 条并标注省略数量），避免刷屏。"""
    response = httpx.Response(
        200,
        json={"skills": [{}] * 12, "bm_docsets": [], "attachments": []},
    )

    with pytest.raises(ValidationError):
        parse_response_model(
            response, SesssionExtraDataResponse, endpoint="/agent/session/data"
        )

    line = _capture_logs[0]
    assert "skills.0.skill_id:missing" in line
    assert "...(+" in line
    assert len(line) < 800


def test_log_never_contains_payload_values(_capture_logs: list[str]) -> None:
    """日志只记键名：响应体里的取值（含 access_token）绝不落日志。"""
    response = httpx.Response(
        200,
        json={
            "session_id": "sess-1",
            "access_token": "super-secret-token",
            "skills": "not-a-list",
            "bm_docsets": [],
            "attachments": [],
        },
    )

    with pytest.raises(ValidationError):
        parse_response_model(
            response, SesssionExtraDataResponse, endpoint="/agent/session/data"
        )

    joined = "\n".join(_capture_logs)
    assert "super-secret-token" not in joined
    assert "access_token" in joined  # 键名本身要留下，才看得出上游多下发了什么
    assert "skills:list_type" in joined


def test_non_json_body_is_logged(_capture_logs: list[str]) -> None:
    """网关返回 HTML 错误页（非 JSON）时记日志并原样抛出解码错误。"""
    response = httpx.Response(502, text="<html>502 Bad Gateway</html>")

    with pytest.raises(ValueError):
        parse_response_model(
            response, SesssionExtraDataResponse, endpoint="/agent/session/data"
        )

    line = _capture_logs[0]
    assert "不是合法 JSON" in line
    assert "status=502" in line
    assert "Bad Gateway" in line


def test_non_json_body_excerpt_is_redacted(_capture_logs: list[str]) -> None:
    """非法 JSON 回显也要脱敏：截断的响应体里可能已经出现凭据字段。"""
    response = httpx.Response(502, text='{"access_token": "super-secret"')

    with pytest.raises(ValueError):
        parse_response_model(
            response, SesssionExtraDataResponse, endpoint="/agent/session/data"
        )

    joined = "\n".join(_capture_logs)
    assert "super-secret" not in joined
    assert '"access_token": "***"' in joined


def test_long_secret_spanning_excerpt_boundary_is_redacted(_capture_logs: list[str]) -> None:
    """取值跨过 300 字截断边界时不得漏明文（必须先脱敏后截断）。

    回归用例：曾经的实现先截断再脱敏，切掉值的闭合引号后脱敏正则失配，会把最长约 253 字符的
    凭据明文写进日志。
    """
    secret = "S" * 80
    body = "x" * 255 + '"access_token": "' + secret + '"'
    response = httpx.Response(502, text=body)

    with pytest.raises(ValueError):
        parse_response_model(
            response, SesssionExtraDataResponse, endpoint="/agent/session/data"
        )

    joined = "\n".join(_capture_logs)
    assert "S" * 20 not in joined
    assert '"access_token": "***"' in joined


def test_secret_fully_inside_excerpt_is_redacted(_capture_logs: list[str]) -> None:
    """取值完整落在截断窗口内时同样打码（边界内的对照场景；响应体非法 JSON 才走回显）。"""
    response = httpx.Response(502, text='{"access_token": "' + "T" * 40 + '"')

    with pytest.raises(ValueError):
        parse_response_model(
            response, SesssionExtraDataResponse, endpoint="/agent/session/data"
        )

    joined = "\n".join(_capture_logs)
    assert "T" * 20 not in joined
    assert '"access_token": "***"' in joined


def test_list_shape_mismatch_is_logged(_capture_logs: list[str]) -> None:
    """期望数组但拿到对象时按形状不符处理：记日志并抛 ValueError（不逐个校验键名）。"""
    response = httpx.Response(200, json={"docset_id": "d-1"})

    with pytest.raises(ValueError):
        parse_response_models(
            response, KnowledgeBaseResponse, endpoint="/agent/chat-session/bm_docsets"
        )

    assert "形状不符" in _capture_logs[0]
    assert "期望 list，实际 dict" in _capture_logs[0]


def test_list_success_path_returns_models(_capture_logs: list[str]) -> None:
    """正常路径返回模型列表且不产生日志。"""
    response = httpx.Response(
        200, json=[{"env": "e", "name": "n", "docset_id": "d-1"}]
    )

    models = parse_response_models(
        response, KnowledgeBaseResponse, endpoint="/agent/chat-session/bm_docsets"
    )

    assert [m.docset_id for m in models] == ["d-1"]
    assert _capture_logs == []


def test_parse_model_logs_payload_level_failure(_capture_logs: list[str]) -> None:
    """载荷级入口（先看形状再定模型的调用方）同样记日志并上抛。"""
    with pytest.raises(ValidationError):
        parse_model({"name": "缺少 docset_id"}, KnowledgeBaseResponse, endpoint="/x")

    assert "KnowledgeBaseResponse" in _capture_logs[0]
    assert "docset_id:missing" in _capture_logs[0]
