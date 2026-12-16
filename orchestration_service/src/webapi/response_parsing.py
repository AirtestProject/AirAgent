# coding=utf-8
"""响应体解析、校验失败与调用失败的统一摘要/日志出口。

各资源端点把响应体解析成声明的 DTO（``webapi.models``）时，失败原因通常是两类：
pydantic ``ValidationError``（哪个字段不对）与 JSON 解码错误（平台返回的不是 JSON）。这
两类错误此前要么被上游的 ``except Exception`` 静默吞掉（如会话额外数据拉取失败降级为空串），
要么只留下一个异常类型，排查时无从下手。本模块把"解码 + 校验 + 记日志 + 原样抛出"收敛到
一处，保证：

- 校验失败日志带**端点与模型名**、pydantic 的字段路径与错误类型，可直接定位到字段；
- 日志**只记顶层键名、不记取值**（响应体里的 ``access_token`` 等凭据绝不进日志）；
- 调用方可见的异常类型与行为不变（``ValidationError`` 照旧上抛）。

另外提供 :func:`describe_api_failure`：把调用失败（校验 / HTTP 状态 / 传输异常）压成
``{"type", "detail"}`` 的结构化摘要，供调用方写进**步骤结果**（如工作流首步的失败降级），
使运行数据里能看到失败原因而不只是"空"。该摘要同样只带类型与结构，绝不带取值。

可选方案：把解析收进 ``WebPlatformTransport.request``——但传输层不知道调用方要解析成哪个
模型，下载类端点也根本不需要解析，故按"响应体 → DTO"这一职责单独成模块。
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

import httpx
from agno.utils.log import log_error
from pydantic import BaseModel, ValidationError

from webapi.transport import redact_secrets, response_excerpt

TModel = TypeVar("TModel", bound=BaseModel)

# 日志里最多列出的字段路径数量：够定位问题，又不至于把日志刷成一份响应体
_MAX_LOGGED_ERRORS = 10
# 日志里最多列出的顶层键数量
_MAX_LOGGED_KEYS = 30


def parse_response_model(
    response: httpx.Response, model_cls: type[TModel], *, endpoint: str
) -> TModel:
    """把响应体解析为单个 DTO；解码或校验失败时记日志后原样抛出。

    Args:
        response: 已 ``raise_for_status`` 的响应对象。
        model_cls: 期望的 DTO 类型。
        endpoint: 端点标识（用于日志定位；通常是请求路径，可带查询串）。

    Returns:
        TModel: 校验通过的模型实例。
    """
    return parse_model(_decode_json(response, endpoint), model_cls, endpoint=endpoint)


def parse_response_models(
    response: httpx.Response, model_cls: type[TModel], *, endpoint: str
) -> list[TModel]:
    """把响应体（JSON 数组）逐项解析为 DTO；形状或校验失败时记日志后抛出。

    与 :func:`parse_response_model` 的差别只在"期望数组"：响应不是数组时按"形状不符"记
    日志并抛 ``ValueError``（与 ``workers.get_raw_digital_worker_records`` 的既有口径一致），
    而不是让 pydantic 去逐个校验数组的键名。

    Args:
        response: 已 ``raise_for_status`` 的响应对象。
        model_cls: 数组元素的 DTO 类型。
        endpoint: 端点标识（用于日志定位）。

    Returns:
        list[TModel]: 校验通过的模型列表。
    """
    payload = _decode_json(response, endpoint)
    if not isinstance(payload, list):
        log_error(
            "QA 平台响应形状不符：endpoint=%s 期望 list，实际 %s",
            endpoint,
            type(payload).__name__,
        )
        raise ValueError(f"{endpoint} 响应不是 list: {type(payload).__name__}")
    return [parse_model(item, model_cls, endpoint=endpoint) for item in payload]


def parse_model(payload: Any, model_cls: type[TModel], *, endpoint: str) -> TModel:
    """校验一个已解码的载荷；校验失败时记日志（字段路径 + 顶层键名）后原样抛出。

    给需要先看载荷形状再决定模型的调用方使用（如 ``pricing`` 先按 ``model_name`` 匹配条目）。

    Args:
        payload: 已解码的单个对象。
        model_cls: 期望的 DTO 类型。
        endpoint: 端点标识（用于日志定位）。

    Returns:
        TModel: 校验通过的模型实例。
    """
    try:
        return model_cls.model_validate(payload)
    except ValidationError as exc:
        log_error(
            "QA 平台响应校验失败：endpoint=%s model=%s errors=%s payload_keys=%s",
            endpoint,
            model_cls.__name__,
            _format_errors(exc),
            _top_level_keys(payload),
        )
        raise


def describe_api_failure(exc: BaseException) -> dict[str, str]:
    """把一次平台调用失败压成可入步骤结果 / 日志的结构化摘要（恒为 ``{"type", "detail"}``）。

    只带"类型 + 结构"信息、**绝不带取值**：pydantic 校验错误的 ``str(exc)`` 会把整份输入
    （``/agent/session/data`` 的响应体里有 ``access_token``）拼进消息里，HTTP 错误也可能带
    响应体，因此按类型分别构造：

    - ``ValidationError`` → pydantic 的 ``字段路径:错误类型`` 列表（与校验失败日志同口径）；
    - ``httpx.HTTPStatusError`` → 状态码；
    - 其它 → 异常类型 + 截断、脱敏后的 message（httpx 超时类 ``str()`` 为空串，此时
      ``detail`` 为空，调用方以 ``type`` 为准）。

    Args:
        exc: 平台调用抛出的异常。

    Returns:
        dict[str, str]: ``{"type": 异常类名, "detail": 结构化摘要}``。
    """
    error_type = type(exc).__name__
    if isinstance(exc, ValidationError):
        return {"type": error_type, "detail": _format_errors(exc)}
    if isinstance(exc, httpx.HTTPStatusError):
        return {
            "type": error_type,
            "detail": f"status={getattr(exc.response, 'status_code', None)}",
        }
    return {"type": error_type, "detail": redact_secrets(" ".join(str(exc).split()))[:200]}


def _decode_json(response: Any, endpoint: str) -> Any:
    """解码响应体 JSON；失败时记日志（脱敏后的截断响应体）后原样抛出。"""
    try:
        return response.json()
    except ValueError as exc:
        # json.JSONDecodeError 是 ValueError 的子类；网关返回 HTML 错误页是最常见形态
        log_error(
            "QA 平台响应不是合法 JSON：endpoint=%s status=%s error=%s body=%r",
            endpoint,
            getattr(response, "status_code", None),
            type(exc).__name__,
            response_excerpt(response),
        )
        raise


def _format_errors(exc: ValidationError) -> str:
    """把 pydantic 错误列表压成一行 ``字段路径:错误类型`` 摘要（超出上限记省略）。"""
    errors = exc.errors()
    items = []
    for err in errors[:_MAX_LOGGED_ERRORS]:
        loc = ".".join(str(part) for part in err.get("loc", ())) or "<root>"
        items.append(f"{loc}:{err.get('type', 'unknown')}")
    if len(errors) > _MAX_LOGGED_ERRORS:
        items.append(f"...(+{len(errors) - _MAX_LOGGED_ERRORS})")
    return ",".join(items)


def _top_level_keys(payload: Any) -> str:
    """载荷的顶层键名（只记键、不记值）；非 Mapping 时只记类型名。"""
    if not isinstance(payload, Mapping):
        return f"<{type(payload).__name__}>"
    keys = [str(key) for key in payload]
    if len(keys) > _MAX_LOGGED_KEYS:
        keys = keys[:_MAX_LOGGED_KEYS] + [f"...(+{len(keys) - _MAX_LOGGED_KEYS})"]
    return ",".join(keys)
