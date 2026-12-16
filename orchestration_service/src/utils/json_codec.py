# coding=utf-8
"""JSON 编解码引擎的选择与落地。

本模块统一管理「使用 orjson 还是标准库 json」这一个进程级决策，并把它落到
本项目真实存在的三个热点上：

1. **psycopg 的 jsonb 解码器**：读取 session 时会把整列 ``runs`` JSONB 解成
   Python 对象。实测 6.5MB 会话下 orjson 比标准库快约 2.0 倍。
2. **FastAPI 的默认 JSON 响应类**：同一会话下编码快约 9.1 倍。
3. **事件载荷编码**：Redis Stream 写入与 SSE 帧格式化，见 ``event_json_bytes``。
   每条事件编码一次，是事件路径上唯一的 JSON 编码点。

开关为环境变量 ``JSON_CODEC``：

- ``orjson``（默认）：使用 orjson；
- ``stdlib``：使用标准库 ``json``。

为什么保留开关而不是直接写死 orjson：

- orjson 比标准库严格：拒绝非法 UTF-8；``loads`` 不接受 ``NaN`` / ``Infinity``；
  整数超过 64 位抛错；不把非 ASCII 转义。线上若被历史数据触发这些差异，需要
  能在不发版的情况下回退，故保留环境变量开关。

取值的解析规则：缺省或空值用默认值 ``orjson``；无法识别的取值记录错误日志后
回退到默认值（而不是让进程启动失败）。

为什么响应类替换必须重建路由处理器：

- FastAPI 在 ``APIRoute.__init__`` 里就调用了 ``get_route_handler()``，把
  ``response_class`` 固化进 ``route.app``（``fastapi/routing.py`` 的
  ``self.app = request_response(self.get_route_handler())``）。只改
  ``route.response_class`` 不会生效，必须重建 ``route.app``。重建时用的是
  FastAPI 自己的 ``request_response``（不是 Starlette 的同名函数），它会往
  scope 写入 ``fastapi_inner_astack`` 等键，请求处理器依赖这些键。

为什么只替换「解析结果是 ``JSONResponse``」的路由：

- SSE（``StreamingResponse``）、``PlainTextResponse``、文件响应等不能换成 JSON
  响应类，否则破坏流式推送。另外 FastAPI 对「处理器直接返回 ``Response``
  实例」的路径会跳过 ``response_class``（``fastapi/routing.py`` 的
  ``if isinstance(raw_response, Response)``），所以这类路由即使被替换也不受影响。
"""

from __future__ import annotations

from os import getenv
from typing import Any, Callable

import json as _stdlib_json

from agno.utils.log import log_error, log_exception, log_info, log_warning
from fastapi.datastructures import DefaultPlaceholder
from fastapi.responses import JSONResponse
from fastapi.routing import APIRoute
# 必须用 FastAPI 自己的 request_response：它在 scope 里放置
# ``fastapi_inner_astack`` / ``fastapi_function_astack``，Starlette 的同名函数没有
# 这一步，误用会让每个请求在 ``fastapi/routing.py`` 的断言处失败。
from fastapi.routing import request_response

# 环境变量名与取值
ENV_JSON_CODEC = "JSON_CODEC"
_MODE_ORJSON = "orjson"
_MODE_STDLIB = "stdlib"


def _resolve_mode() -> str:
    """解析 ``JSON_CODEC`` 环境变量，返回最终生效的引擎标识。"""
    raw = getenv(ENV_JSON_CODEC, "").strip().lower()
    if not raw:
        return _MODE_ORJSON
    if raw not in {_MODE_ORJSON, _MODE_STDLIB}:
        log_error(f"{ENV_JSON_CODEC} 取值非法，回退默认引擎 {_MODE_ORJSON}")
        return _MODE_ORJSON
    return raw


_MODE = _resolve_mode()

# orjson 是项目的正式依赖（见 pyproject.toml）。这里仍做一次防御性导入：
# 开关的用途包含「回退」，缺少 orjson 时降级到标准库并告警，优于启动失败。
try:
    import orjson as _orjson

    _ORJSON_AVAILABLE = True
except ImportError:  # pragma: no cover - 仅在依赖缺失的环境触发
    _orjson = None  # type: ignore[assignment]
    _ORJSON_AVAILABLE = False

if _MODE == _MODE_ORJSON and not _ORJSON_AVAILABLE:  # pragma: no cover
    log_error(f"{ENV_JSON_CODEC}={_MODE_ORJSON} 但 orjson 未安装，降级为标准库 json")
    _MODE = _MODE_STDLIB

# 事件载荷编码选项：两项都是「保持与标准库输出形态一致」所必需，不能省。
# - OPT_NON_STR_KEYS：事件 dict 可能带 int 键（metadata / 透传的工具参数），标准库
#   会写成 "1"，不加此项 orjson 直接抛 TypeError。
# - OPT_PASSTHROUGH_DATACLASS：反序列化路径（BaseRunOutputEvent.from_dict）会把
#   tools 原地改成 ToolExecution 对象（见 redis_event_buffer._deserialize_event），
#   不加此项 orjson 会把它展开成结构体、改变回放载荷形状；加上后走 default →
#   str(obj)，与标准库逐字节一致。
# 刻意不加 OPT_SERIALIZE_NUMPY：numpy 标量当前经 default 变成字符串，加上会变成
# 数字，那是另一处载荷语义变化，不在本次范围内。
_EVENT_ORJSON_OPTION = 0
if _ORJSON_AVAILABLE:
    _EVENT_ORJSON_OPTION = (
        _orjson.OPT_NON_STR_KEYS | _orjson.OPT_PASSTHROUGH_DATACLASS
    )


class CodecJSONResponse(JSONResponse):
    """按当前 JSON 引擎渲染的 JSON 响应。

    选项集合与 FastAPI 自带 ``ORJSONResponse`` 保持一致
    （``OPT_NON_STR_KEYS | OPT_SERIALIZE_NUMPY``），以便替换后行为不退化：
    非 str 键与 numpy 标量仍可编码。
    """

    def render(self, content: Any) -> bytes:
        """把内容编码为紧凑 UTF-8 JSON 字节。

        Args:
            content: 已由 FastAPI 做过 ``jsonable_encoder`` 的内容。

        Returns:
            编码后的 JSON 字节。
        """
        return json_dumps_bytes(content)


def is_orjson_enabled() -> bool:
    """返回当前是否启用 orjson。"""
    return _MODE == _MODE_ORJSON


def json_loads(data: str | bytes | bytearray) -> Any:
    """按当前引擎解码 JSON。

    签名只声明两个引擎都支持的入参类型。orjson 分支额外接受 ``memoryview``，
    标准库 ``json.loads`` 不接受，故不写进签名。

    已知边界差异：orjson 对绝对值超出 64 位的整数静默返回 ``float``，
    标准库返回 ``int``。

    Args:
        data: JSON 文本或字节。

    Returns:
        解码后的 Python 对象。
    """
    if _MODE == _MODE_ORJSON:
        return _orjson.loads(data)
    return _stdlib_json.loads(data)


def json_dumps_bytes(obj: Any) -> bytes:
    """按当前引擎把对象编码为紧凑 UTF-8 JSON 字节。

    stdlib 分支刻意与 Starlette ``JSONResponse.render`` 的参数对齐
    （``ensure_ascii=False``、``allow_nan=False``、紧凑分隔符），因此
    ``JSON_CODEC=stdlib`` 时与替换前的输出逐字节等价。

    两个引擎的已知输出差异（都不改变 JSON 语义，但字节敏感场景需注意）：

    - ``NaN`` / ``Infinity``：orjson 输出 ``null``；标准库因
      ``allow_nan=False`` 直接报错。默认模式下这是**有意的宽松化**。
    - 小数量级浮点写法不同：``1e-05``（标准库）与 ``0.00001``（orjson）。
    - 超出 64 位的整数：orjson 抛 ``TypeError``，标准库可以输出。

    Args:
        obj: 待编码对象，需为 JSON 原生类型（dict 的键为 str）。

    Returns:
        编码后的 JSON 字节。
    """
    if _MODE == _MODE_ORJSON:
        return _orjson.dumps(obj, option=_orjson.OPT_NON_STR_KEYS | _orjson.OPT_SERIALIZE_NUMPY)
    return _stdlib_json.dumps(
        obj, ensure_ascii=False, allow_nan=False, indent=None, separators=(",", ":")
    ).encode("utf-8")


def event_json_bytes(
    obj: Any, *, default: Callable[[Any], Any] | None = None
) -> bytes:
    """把事件载荷编码为 UTF-8 JSON 字节，orjson 优先、标准库兜底。

    为什么不复用 ``json_dumps_bytes``：

    - 它按 FastAPI 的输入约定写死「不做 default 兜底」，遇到 datetime / Decimal /
      未知对象直接抛错；事件载荷里这些是合法内容，必须交给 ``json_serializer``。
    - 它启用了 ``OPT_SERIALIZE_NUMPY``，会把 numpy 标量写成数字；事件链路当前走
      default 写成字符串，直接复用会改变回放载荷。

    为什么必须保留回退：orjson 对少数值会抛 ``TypeError``（超过 64 位的整数、
    孤立代理对、带 tzinfo 的 ``time``），这些值标准库能编码。不回退的代价是该事件
    从 Redis Stream 里消失——实时 SSE 仍在，只影响重连回放，故障很隐蔽。

    标准库分支的编码参数与改造前逐字一致，保证 ``JSON_CODEC=stdlib`` 可一键回退到
    历史行为。

    Args:
        obj: 待编码的事件字典。
        default: 非原生类型的降级函数，事件链路传 ``json_serializer``。

    Returns:
        编码后的 UTF-8 JSON 字节，可直接交给 redis-py（bytes 原样透传，不再二次编码）。

    Raises:
        标准库分支自身的编码异常（如孤立代理对的 ``UnicodeEncodeError``）。
        这类值在改造前同样写不进 Redis。
    """
    if _MODE == _MODE_ORJSON:
        try:
            return _orjson.dumps(obj, default=default, option=_EVENT_ORJSON_OPTION)
        except Exception as exc:  # noqa: BLE001 - 编码失败必须回退，不得丢事件
            log_warning(
                f"orjson 事件载荷编码失败，回退标准库: {type(exc).__name__}: {exc}"
            )
    return _stdlib_json.dumps(
        obj, default=default, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")


def apply_psycopg_json_loader() -> None:
    """把当前引擎的解码函数安装为 psycopg 的 jsonb 解码器。

    该设置是 psycopg 的进程级全局设置，对已建立的连接同样立即生效
    （实测：替换后同一连接的下一次查询即使用新解码器）。
    """
    from psycopg.types import json as pg_json

    pg_json.set_json_loads(json_loads)


def apply_fastapi_json_response(app: Any) -> int:
    """把默认 JSON 响应类替换为 ``CodecJSONResponse``。

    只处理「``response_class`` 解析结果为 ``JSONResponse``」的路由；
    显式声明了其它响应类（``StreamingResponse`` / ``PlainTextResponse`` 等）
    的路由保持不变。

    Args:
        app: FastAPI 应用实例。

    Returns:
        被替换的路由条数。标准库模式下不替换，返回 0。
    """
    if not is_orjson_enabled():
        return 0

    replaced = 0
    for route in list(getattr(getattr(app, "router", None), "routes", []) or []):
        if not isinstance(route, APIRoute):
            continue
        current = route.response_class
        resolved = current.value if isinstance(current, DefaultPlaceholder) else current
        if resolved is not JSONResponse:
            continue

        # 先改属性再重建处理器：get_route_handler() 会读取 self.response_class。
        # 重建失败则回滚属性并保留原处理器，避免路由处于半改状态。
        previous = route.response_class
        route.response_class = CodecJSONResponse
        try:
            route.app = request_response(route.get_route_handler())
        except Exception as exc:  # noqa: BLE001 - 单条路由失败不应中断启动
            route.response_class = previous
            log_exception(f"替换路由 {getattr(route, 'path', '?')} 的 JSON 响应类失败: {exc}")
            continue
        replaced += 1
    return replaced


def configure_json_codec(app: Any) -> None:
    """应用当前 JSON 编解码引擎（psycopg 解码器 + FastAPI 响应类）。

    应在所有路由注册完成之后调用。

    Args:
        app: FastAPI 应用实例。
    """
    apply_psycopg_json_loader()
    replaced = apply_fastapi_json_response(app)
    log_info(
        f"JSON 编解码引擎={_MODE}（psycopg jsonb 解码器已应用；"
        f"FastAPI JSON 响应类替换 {replaced} 条路由）"
    )


__all__ = [
    "ENV_JSON_CODEC",
    "CodecJSONResponse",
    "apply_fastapi_json_response",
    "apply_psycopg_json_loader",
    "configure_json_codec",
    "event_json_bytes",
    "is_orjson_enabled",
    "json_dumps_bytes",
    "json_loads",
]
