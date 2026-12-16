# coding=utf-8
"""验证 ``utils.json_codec`` 的环境变量开关与三处落地。

覆盖：
- ``JSON_CODEC`` 的取值解析（缺省 / 合法值 / 大小写 / 非法值回退）；
- 两个引擎的编解码输出格式与往返一致；
- psycopg jsonb 解码器是否按开关安装；
- FastAPI 响应类替换是否只作用于默认 JSON 路由，且替换后真正走 orjson；
- 事件载荷编码（``event_json_bytes``）的语义等价、bytes 输出与异常回退。
"""

from __future__ import annotations

import dataclasses
import decimal
import importlib
import json
from datetime import datetime, timezone

import psycopg.types.json as pg_json
import pytest
from agno.utils.serialize import json_serializer
from fastapi import FastAPI
from fastapi.responses import (
    JSONResponse,
    ORJSONResponse,
    PlainTextResponse,
    StreamingResponse,
)
from fastapi.testclient import TestClient

from utils import json_codec

ENV_NAME = "JSON_CODEC"


@pytest.fixture
def codec(monkeypatch):
    """按给定取值重新加载 ``utils.json_codec``，用例结束后恢复默认状态。"""

    def _load(value: str | None):
        if value is None:
            monkeypatch.delenv(ENV_NAME, raising=False)
        else:
            monkeypatch.setenv(ENV_NAME, value)
        return importlib.reload(json_codec)

    yield _load
    monkeypatch.delenv(ENV_NAME, raising=False)
    importlib.reload(json_codec)


def _build_app() -> FastAPI:
    """构造带「默认 JSON / 显式文本 / 显式流式」三类路由的最小应用。"""
    app = FastAPI()

    @app.get("/json")
    def _json_endpoint():
        return {"text": "中文", "nan": float("nan")}

    @app.get("/text", response_class=PlainTextResponse)
    def _text_endpoint():
        return "plain"

    @app.get("/stream", response_class=StreamingResponse)
    def _stream_endpoint():
        def _gen():
            yield b"a"
            yield b"b"

        return StreamingResponse(_gen(), media_type="text/plain")

    return app


def _build_single_json_app() -> FastAPI:
    """构造只有一个默认 JSON 路由的最小应用。"""
    app = FastAPI()

    @app.get("/only")
    def _only_endpoint():
        return {"ok": True}

    return app


def _route_by_path(app: FastAPI, path: str):
    """按路径取路由对象。"""
    return next(route for route in app.routes if getattr(route, "path", None) == path)


def test_default_mode_is_orjson(codec) -> None:
    """未设置环境变量时默认启用 orjson。"""
    module = codec(None)
    assert module.is_orjson_enabled() is True


def test_stdlib_value_selects_stdlib(codec) -> None:
    """``JSON_CODEC=stdlib`` 时解码走标准库：接受 ``NaN``（orjson 会拒绝）。"""
    module = codec("stdlib")
    assert module.is_orjson_enabled() is False
    decoded = module.json_loads('{"x": NaN}')
    assert decoded["x"] != decoded["x"]  # NaN != NaN


def test_orjson_mode_rejects_nan(codec) -> None:
    """orjson 模式严格遵循 RFC 8259：拒绝 ``NaN``。"""
    module = codec("orjson")
    with pytest.raises(ValueError):
        module.json_loads('{"x": NaN}')


def test_value_is_case_and_space_insensitive(codec) -> None:
    """取值忽略大小写与首尾空白。"""
    module = codec("  StdLib ")
    assert module.is_orjson_enabled() is False


def test_invalid_value_falls_back_to_default(codec) -> None:
    """无法识别的取值回退默认值，而不是让进程启动失败。"""
    module = codec("ujson")
    assert module.is_orjson_enabled() is True


def test_empty_value_uses_default(codec) -> None:
    """空字符串视为未设置。"""
    module = codec("   ")
    assert module.is_orjson_enabled() is True


@pytest.mark.parametrize("value", [None, "orjson", "stdlib"])
def test_dumps_produces_compact_utf8_and_round_trips(codec, value: str | None) -> None:
    """两个引擎都输出紧凑 UTF-8，且可被自身与对方解码回原值。"""
    module = codec(value)
    payload = {"中文键": "值", "list": [1, 2.5, None, True], "nested": {"a": []}}

    raw = module.json_dumps_bytes(payload)

    assert isinstance(raw, bytes)
    assert b", " not in raw and b": " not in raw  # 紧凑分隔符
    assert "中文键".encode("utf-8") in raw  # 不转义非 ASCII
    assert module.json_loads(raw) == payload
    assert module.json_loads(raw.decode("utf-8")) == payload  # 同时支持 str 入参


@pytest.mark.parametrize("value,accepts_nan", [("orjson", False), ("stdlib", True)])
def test_apply_psycopg_json_loader_installs_selected_loader(
    codec, monkeypatch, value: str, accepts_nan: bool
) -> None:
    """按开关把当前引擎的解码函数安装为 psycopg 的 jsonb 解码器。"""
    module = codec(value)
    installed: list = []
    monkeypatch.setattr(pg_json, "set_json_loads", lambda loads, **kw: installed.append(loads))

    module.apply_psycopg_json_loader()

    assert installed == [module.json_loads]
    if accepts_nan:
        assert installed[0]('{"x": NaN}')["x"] != installed[0]('{"x": NaN}')["x"]
    else:
        with pytest.raises(ValueError):
            installed[0]('{"x": NaN}')


def test_replaces_only_default_json_routes(codec) -> None:
    """只替换默认 JSON 路由，显式声明其它响应类的路由保持不变。"""
    module = codec("orjson")
    app = _build_app()

    replaced = module.apply_fastapi_json_response(app)

    assert replaced == 1
    assert _route_by_path(app, "/json").response_class is module.CodecJSONResponse
    assert _route_by_path(app, "/text").response_class is PlainTextResponse
    assert _route_by_path(app, "/stream").response_class is StreamingResponse


def test_replacement_takes_effect_at_request_time(codec) -> None:
    """替换后请求确实走 orjson：``NaN`` 被编码为 ``null``（标准库会直接报错）。"""
    module = codec("orjson")
    app = _build_app()
    module.apply_fastapi_json_response(app)

    client = TestClient(app)

    response = client.get("/json")

    assert response.status_code == 200
    assert response.json() == {"text": "中文", "nan": None}
    assert response.headers["content-type"].startswith("application/json")


def test_route_returning_response_instance_is_unaffected(codec) -> None:
    """处理器直接返回 Response 的路由不受替换影响（SSE 等流式推送依赖此行为）。"""
    module = codec("orjson")
    app = FastAPI()

    @app.get("/sse")
    def _sse_endpoint():
        def _gen():
            yield b"chunk-1"
            yield b"chunk-2"

        return StreamingResponse(_gen(), media_type="text/event-stream")

    module.apply_fastapi_json_response(app)

    response = TestClient(app).get("/sse")

    assert response.status_code == 200
    assert response.text == "chunk-1chunk-2"


def test_stdlib_mode_leaves_routes_untouched(codec) -> None:
    """标准库模式不替换任何路由。"""
    module = codec("stdlib")
    app = _build_app()
    before = _route_by_path(app, "/json").response_class
    handler_before = _route_by_path(app, "/json").app

    replaced = module.apply_fastapi_json_response(app)

    assert replaced == 0
    assert _route_by_path(app, "/json").response_class is before
    assert _route_by_path(app, "/json").app is handler_before


def test_configure_applies_both_sides(codec, monkeypatch) -> None:
    """``configure_json_codec`` 同时落地解码器与响应类。"""
    module = codec("orjson")
    installed: list = []
    monkeypatch.setattr(pg_json, "set_json_loads", lambda loads, **kw: installed.append(loads))
    app = _build_app()

    module.configure_json_codec(app)

    assert installed == [module.json_loads]
    assert _route_by_path(app, "/json").response_class is module.CodecJSONResponse
    assert issubclass(module.CodecJSONResponse, JSONResponse)


def test_explicit_json_response_subclass_is_kept(codec) -> None:
    """显式声明了 JSONResponse 子类的路由被尊重，不做替换。"""
    module = codec("orjson")
    app = FastAPI()

    @app.get("/orjson", response_class=ORJSONResponse)
    def _orjson_endpoint():
        return {"ok": True}

    replaced = module.apply_fastapi_json_response(app)

    assert replaced == 0
    assert _route_by_path(app, "/orjson").response_class is ORJSONResponse


def test_swap_rolls_back_when_handler_rebuild_fails(codec, monkeypatch) -> None:
    """重建处理器失败时回滚响应类与原处理器，不让路由处于半改状态。"""
    module = codec("orjson")
    app = _build_single_json_app()
    route = _route_by_path(app, "/only")
    before_class, before_handler = route.response_class, route.app

    def _boom():
        raise RuntimeError("rebuild failed")

    monkeypatch.setattr(route, "get_route_handler", _boom)

    replaced = module.apply_fastapi_json_response(app)

    assert replaced == 0
    assert route.response_class is before_class
    assert route.app is before_handler
    assert TestClient(app).get("/only").json() == {"ok": True}


def test_swap_is_idempotent(codec) -> None:
    """重复调用不重复替换，也不改变已替换路由的处理器。"""
    module = codec("orjson")
    app = _build_app()

    first = module.apply_fastapi_json_response(app)
    handler_after_first = _route_by_path(app, "/json").app
    second = module.apply_fastapi_json_response(app)

    assert first == 1
    assert second == 0
    assert _route_by_path(app, "/json").app is handler_after_first
    assert TestClient(app).get("/json").json() == {"text": "中文", "nan": None}


# ── 事件载荷编码（event_json_bytes） ──


@dataclasses.dataclass
class _Nested:
    """模拟 from_dict 之后残留在事件字典里的 dataclass 对象。"""

    x: int = 1


def _event_payload() -> dict:
    """构造覆盖事件链路常见值类型的载荷。

    各字段分别对应一个已知差异点：int 键需要 ``OPT_NON_STR_KEYS``；
    ``_Nested`` 需要 ``OPT_PASSTHROUGH_DATACLASS``；Decimal 只能走 default；
    datetime 由 orjson 原生编码，输出必须仍等于 isoformat。
    """
    return {
        "event": "RunContent",
        "created_at": datetime(2026, 10, 20, 8, 46, 7, 123456, tzinfo=timezone.utc),
        "content": "中文🙂",
        "n": 123,
        "flag": True,
        "1": {"nested": "v"},
        "d": decimal.Decimal("1.10"),
        "obj": _Nested(),
    }


def test_event_json_bytes_matches_stdlib_semantics(codec) -> None:
    """orjson 分支解码后与改造前的标准库分支完全等价。"""
    module = codec("orjson")
    payload = _event_payload()

    got = json.loads(module.event_json_bytes(payload, default=json_serializer))
    want = json.loads(
        json.dumps(
            payload, default=json_serializer, separators=(",", ":"), ensure_ascii=False
        )
    )

    assert got == want
    # 关键回归：残留 dataclass 必须保持 str() 形态，不能展开成结构体
    assert got["obj"] == str(_Nested())
    assert got["1"] == {"nested": "v"}
    assert got["created_at"] == "2026-10-20T08:46:07.123456+00:00"


def test_event_json_bytes_returns_bytes(codec) -> None:
    """返回 bytes（redis-py 原样透传，不再二次编码），不是 str。"""
    module = codec("orjson")
    out = module.event_json_bytes({"a": 1}, default=json_serializer)

    assert isinstance(out, bytes)
    assert out == b'{"a":1}'


def test_event_json_bytes_falls_back_on_64bit_overflow(codec, monkeypatch) -> None:
    """超过 64 位的整数 orjson 编不了：回退标准库，事件照常写入而不是丢失。"""
    module = codec("orjson")
    warnings: list[str] = []
    monkeypatch.setattr(module, "log_warning", warnings.append)

    payload = {"big": 2**70}
    out = module.event_json_bytes(payload, default=json_serializer)

    assert json.loads(out) == payload
    assert any("回退标准库" in message for message in warnings)


def test_event_json_bytes_stdlib_mode_matches_legacy(codec) -> None:
    """``JSON_CODEC=stdlib`` 时输出与改造前的标准库编码逐字节一致。"""
    module = codec("stdlib")
    out = module.event_json_bytes({"a": 1, "b": "中文"}, default=json_serializer)

    assert out == '{"a":1,"b":"中文"}'.encode("utf-8")


def test_event_json_bytes_nan_becomes_null(codec) -> None:
    """NaN 写成 null。

    标准库在默认参数下会写出 ``NaN`` 这个非法 JSON 字面量，浏览器 JSON.parse
    会直接失败。这里把 orjson 的取值固定下来，避免以后误判为回归。
    """
    module = codec("orjson")
    out = json.loads(
        module.event_json_bytes({"n": float("nan")}, default=json_serializer)
    )

    assert out == {"n": None}
