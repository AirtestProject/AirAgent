# coding=utf-8
"""``api.session_runs_threaded`` 的构建函数与路由替换测试。

覆盖：
- 同步构建函数：会话类型自动探测、时间戳过滤（含 0 值边界的 3.1.2 语义）、三种
  schema 分派（team 会话丢弃两个组件 ID 都没有的 run）、``exclude_none``、
  ``runs`` 为空 / 过滤后为空返回 ``[]``、无 session 抛 404、user_id 作用域透传；
- ``JSON_CODEC=stdlib`` 时构建函数确实改用标准库编码（回退分支生效）；
- 打补丁：目标路由端点被替换、依赖树指向新端点、读取确实发生在工作线程、
  路由级鉴权依赖与 OpenAPI 声明保留、异步 DB 时放弃替换；
- 相同输入下打补丁后的响应 JSON 与 agno 原端点结果按 dict 相等（含嵌套字段与
  0 值时间戳边界）；
- RemoteDb 分支保持原样（转发 query 参数与 Authorization 头）。
"""

from __future__ import annotations

import asyncio
import importlib
import json
import threading
import time
from importlib.util import find_spec
from types import SimpleNamespace
from typing import Any, Optional

import httpx
import pytest
from fastapi import FastAPI, HTTPException
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient

from agno.db.base import SessionType
from agno.db.postgres import AsyncPostgresDb
from agno.os.routers.session.session import get_session_router
from agno.os.schema import WorkflowRunSchema
from agno.os.settings import AgnoAPISettings
from agno.remote.base import RemoteDb

from api import session_runs_threaded as module
from utils import json_codec

SESSION_ID = "6f6cfbfd-9643-479a-ae47-b8f32eb4d710"
T_BASE = 1_700_000_000

# orjson 是 pyproject 的正式依赖，但缺失时 json_codec 会在导入时降级为标准库
# （见其模块说明）。默认引擎断言只在装了 orjson 的环境有意义。
_HAS_ORJSON = find_spec("orjson") is not None


class _FakeSyncDb:
    """只实现 ``get_session`` 的假同步 DB：注入固定会话 dict 并记录调用现场。"""

    def __init__(self, session: Optional[dict]):
        self.session = session
        self.calls: list[dict] = []
        self.thread_ids: list[int] = []

    def get_session(
        self,
        session_id: str,
        session_type: Optional[SessionType] = None,
        user_id: Optional[str] = None,
        deserialize: bool = True,
    ) -> Optional[dict]:
        """返回注入的会话 dict，同时记录参数与线程号供断言。"""
        self.calls.append(
            {
                "session_id": session_id,
                "session_type": session_type,
                "user_id": user_id,
                "deserialize": deserialize,
            }
        )
        self.thread_ids.append(threading.get_ident())
        return self.session


class _FakeRemoteDb(RemoteDb):
    """记录转发参数的假远端 DB（``RemoteDb`` 是 dataclass，可直接构造）。"""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.calls: list[dict] = []

    async def get_session_runs(self, session_id: str, **kwargs: Any) -> list:
        """记录调用参数并返回固定的 WorkflowRunSchema 列表。"""
        self.calls.append({"session_id": session_id, **kwargs})
        return [WorkflowRunSchema.from_dict({"run_id": "r-remote", "workflow_id": "wf-1"})]


def _session(session_type: Optional[str], runs: Any, **extra: Any) -> dict:
    """构造原始会话 dict（``deserialize=False`` 时 DB 返回的形态）。"""
    session: dict = {"session_id": SESSION_ID, "runs": runs}
    if session_type is not None:
        session["session_type"] = session_type
    session.update(extra)
    return session


def _agent_run(run_id: str, created_at: Any = T_BASE) -> dict:
    """构造带 ``agent_id`` 的 run dict。"""
    return {"run_id": run_id, "agent_id": "agent-1", "created_at": created_at, "content": f"c-{run_id}"}


def _team_run(run_id: str, created_at: Any = T_BASE) -> dict:
    """构造带 ``team_id`` 的 run dict。"""
    return {"run_id": run_id, "team_id": "team-1", "created_at": created_at, "content": f"c-{run_id}"}


def _workflow_run(run_id: str, created_at: Any = T_BASE) -> dict:
    """构造带 ``workflow_id`` 的 run dict。"""
    return {"run_id": run_id, "workflow_id": "wf-1", "created_at": created_at, "content": f"c-{run_id}"}


def _body(
    db: _FakeSyncDb,
    session_type: Optional[SessionType] = None,
    created_after: Optional[int] = None,
    created_before: Optional[int] = None,
) -> Any:
    """调用同步构建函数并解出响应体 JSON。"""
    response = module.build_session_runs_response(
        db, SESSION_ID, session_type, None, created_after, created_before
    )

    assert response.media_type == "application/json"
    return json.loads(response.body)


@pytest.fixture
def reload_with_codec(monkeypatch):
    """按 ``JSON_CODEC`` 取值重新加载 json_codec 与目标模块，用例结束后恢复默认。"""

    def _load(value: Optional[str]):
        if value is None:
            monkeypatch.delenv(json_codec.ENV_JSON_CODEC, raising=False)
        else:
            monkeypatch.setenv(json_codec.ENV_JSON_CODEC, value)
        importlib.reload(json_codec)
        return importlib.reload(module)

    yield _load
    monkeypatch.delenv(json_codec.ENV_JSON_CODEC, raising=False)
    importlib.reload(json_codec)
    importlib.reload(module)


# ── 同步构建函数 ──


def test_agent_session_maps_every_run_to_run_schema() -> None:
    """agent 会话：显式类型走 agent 分支，全部转 RunSchema，且读库用 deserialize=False。"""
    db = _FakeSyncDb(_session("agent", [_agent_run("r1"), _agent_run("r2")], agent_id="agent-1"))

    body = _body(db, session_type=SessionType.AGENT)

    assert [item["run_id"] for item in body] == ["r1", "r2"]
    # deserialize=False：跳过 ORM 反序列化，直接拿原始 dict
    assert db.calls == [
        {
            "session_id": SESSION_ID,
            "session_type": SessionType.AGENT,
            "user_id": None,
            "deserialize": False,
        }
    ]
    # RunSchema 有 agent_id，没有 workflow / team 专属字段
    assert body[0]["agent_id"] == "agent-1"
    assert "workflow_id" not in body[0] and "team_id" not in body[0] and "step_results" not in body[0]


def test_user_id_is_forwarded_as_read_scope() -> None:
    """用户在隔离作用域下解析出的 user_id 原样透传给 ``db.get_session``。"""
    db = _FakeSyncDb(_session("agent", [_agent_run("r1")], agent_id="agent-1"))

    module.build_session_runs_response(db, SESSION_ID, SessionType.AGENT, "user-9", None, None)

    assert db.calls[0]["user_id"] == "user-9"


@pytest.mark.parametrize(
    "session_extra, expected_kind",
    [
        ({"agent_id": "agent-1"}, "agent"),
        ({"team_id": "team-1"}, "team"),
        ({"workflow_id": "wf-1"}, "workflow"),
    ],
)
def test_session_type_auto_detected_when_not_given(session_extra: dict, expected_kind: str) -> None:
    """未传 type 时按会话 dict 里的组件 ID 自动探测类型。"""
    runs = {
        "agent": [_agent_run("r1")],
        "team": [_team_run("r1")],
        "workflow": [_workflow_run("r1")],
    }[expected_kind]
    db = _FakeSyncDb(_session(None, runs, **session_extra))

    body = _body(db, session_type=None)

    assert db.calls[0]["session_type"] is None  # 探测发生在构建函数内部
    assert body[0]["run_id"] == "r1"
    if expected_kind == "workflow":
        assert "step_results" in body[0]  # WorkflowRunSchema 专属字段
    assert ("agent_id" in body[0]) is (expected_kind == "agent")


def test_team_session_dispatches_by_run_component_id() -> None:
    """team 会话：有 agent_id 的 run 转 RunSchema，有 team_id 的转 TeamRunSchema。"""
    db = _FakeSyncDb(
        _session("team", [_agent_run("r-agent"), _team_run("r-team")], team_id="team-1")
    )

    body = _body(db, session_type=SessionType.TEAM)

    assert body[0]["agent_id"] == "agent-1" and "team_id" not in body[0]
    assert body[1]["team_id"] == "team-1" and "agent_id" not in body[1]


def test_team_session_drops_runs_without_component_id() -> None:
    """team 会话里既无 ``agent_id`` 也无 ``team_id`` 的 run 被丢弃（对齐 3.1.2）。"""
    db = _FakeSyncDb(
        _session(
            "team",
            [_agent_run("r-agent"), {"run_id": "r-orphan", "created_at": T_BASE}, _team_run("r-team")],
            team_id="team-1",
        )
    )

    body = _body(db, session_type=SessionType.TEAM)

    assert [item["run_id"] for item in body] == ["r-agent", "r-team"]


def test_workflow_session_dispatches_three_branches() -> None:
    """workflow 会话：workflow_id → WorkflowRunSchema，team_id → TeamRunSchema，其余 → RunSchema。"""
    db = _FakeSyncDb(
        _session(
            "workflow",
            [_workflow_run("r-wf"), _team_run("r-team"), _agent_run("r-fallback")],
            workflow_id="wf-1",
        )
    )

    body = _body(db, session_type=SessionType.WORKFLOW)

    # WorkflowRunSchema 专属字段 step_results 默认空列表，非 None 故保留
    assert "step_results" in body[0]
    assert "team_id" in body[1] and "step_results" not in body[1]
    assert "agent_id" in body[2] and "team_id" not in body[2] and "step_results" not in body[2]


def test_timestamp_filter_bounds_are_inclusive() -> None:
    """时间戳过滤：窗口外的 run 被剔除，边界值（等于上下界）保留。"""
    db = _FakeSyncDb(
        _session(
            "workflow",
            [
                _workflow_run("r-old", T_BASE - 100),
                _workflow_run("r-in", T_BASE),
                _workflow_run("r-new", T_BASE + 100),
            ],
        )
    )

    body = _body(
        db,
        session_type=SessionType.WORKFLOW,
        created_after=T_BASE - 50,
        created_before=T_BASE + 50,
    )

    assert [item["run_id"] for item in body] == ["r-in"]

    # 上下界与 created_at 相等时保留（3.1.2 用 is not None 判空，比较仍为 < / >）
    assert [item["run_id"] for item in _body(
        db, session_type=SessionType.WORKFLOW, created_after=T_BASE, created_before=T_BASE
    )] == ["r-in"]


def test_run_without_created_at_is_kept_when_filtering() -> None:
    """``created_at`` 缺失的 run 在带过滤条件时仍保留（对齐 agno 3.1.2）。"""
    db = _FakeSyncDb(_session("workflow", [_workflow_run("r-no-ts", None), _workflow_run("r-old", 1)]))

    body = _body(db, session_type=SessionType.WORKFLOW, created_after=T_BASE)

    assert [item["run_id"] for item in body] == ["r-no-ts"]
    # created_at 为 None 的字段被 exclude_none 剔除
    assert "created_at" not in body[0]


def test_zero_created_at_participates_in_filtering() -> None:
    """``created_at=0`` 与 0 值边界都按真实时间戳生效（3.1.2 用 ``is not None``）。"""
    db = _FakeSyncDb(
        _session("workflow", [_workflow_run("r-zero", 0), _workflow_run("r-base", T_BASE)])
    )

    # 0 < T_BASE：被下界剔除。2.x 的真值判断会把它当"无时间戳"错误保留。
    assert [
        item["run_id"]
        for item in _body(db, session_type=SessionType.WORKFLOW, created_after=T_BASE)
    ] == ["r-base"]
    # 0 作为边界同样有效：上界 0 只留 created_at=0 的 run（2.x 会当成"未传"全量返回）
    assert [
        item["run_id"]
        for item in _body(db, session_type=SessionType.WORKFLOW, created_before=0)
    ] == ["r-zero"]
    # 下界 0 两个都留
    assert [
        item["run_id"]
        for item in _body(db, session_type=SessionType.WORKFLOW, created_after=0)
    ] == ["r-zero", "r-base"]


@pytest.mark.parametrize("runs", [[], None])
def test_empty_runs_return_empty_list(runs: Any) -> None:
    """``runs`` 为空或缺失时直接返回 ``[]``。"""
    assert _body(_FakeSyncDb(_session("workflow", runs))) == []


def test_all_runs_filtered_out_returns_empty_list() -> None:
    """过滤后没有剩余 run 时返回 ``[]``。"""
    db = _FakeSyncDb(_session("workflow", [_workflow_run("r1", T_BASE)]))

    assert _body(db, created_after=T_BASE + 1000) == []


def test_missing_session_raises_404() -> None:
    """会话不存在时抛 404（同步函数内抛出，会穿透 to_thread）。"""
    db = _FakeSyncDb(None)

    with pytest.raises(HTTPException) as excinfo:
        module.build_session_runs_response(db, SESSION_ID, None, None, None, None)

    assert excinfo.value.status_code == 404
    assert SESSION_ID in str(excinfo.value.detail)


def test_invalid_session_type_raises_400() -> None:
    """未知会话类型抛 400（路由上 type 是枚举，正常不可达，此处守住宿主分支）。"""
    db = _FakeSyncDb(_session(None, [_workflow_run("r1")]))

    with pytest.raises(HTTPException) as excinfo:
        module.build_session_runs_response(db, SESSION_ID, "bogus", None, None, None)  # type: ignore[arg-type]

    assert excinfo.value.status_code == 400


def test_exclude_none_drops_none_valued_fields() -> None:
    """``exclude_none`` 生效：值为 None 的字段不出现在响应里。"""
    db = _FakeSyncDb(_session("workflow", [_workflow_run("r1")]))

    payload = _body(db, session_type=SessionType.WORKFLOW)[0]

    assert all(value is not None for value in payload.values())
    assert "citations" not in payload  # schema 默认 None
    assert "created_at" in payload  # 有值：epoch 秒被转成 ISO 字符串


def test_stdlib_codec_fallback_is_used(reload_with_codec) -> None:
    """``JSON_CODEC=stdlib`` 时构建函数改用标准库编码（回退分支生效）。"""
    reloaded = reload_with_codec("stdlib")

    assert json_codec.is_orjson_enabled() is False
    assert reloaded.json_dumps_bytes is json_codec.json_dumps_bytes  # 绑定到标准库分支
    body = _body(_FakeSyncDb(_session("workflow", [_workflow_run("r1")])))
    assert [item["run_id"] for item in body] == ["r1"]
    # 标准库分支 allow_nan=False → NaN 直接报错；orjson 会编成 null（见下一个用例）
    with pytest.raises(ValueError):
        reloaded.json_dumps_bytes({"n": float("nan")})


@pytest.mark.skipif(
    not _HAS_ORJSON,
    reason="orjson 未安装：json_codec 导入时已降级为标准库，默认引擎无从断言",
)
def test_orjson_codec_is_default(reload_with_codec) -> None:
    """默认（未设置开关）走 orjson：同样输入下 NaN 被编成 null。"""
    reloaded = reload_with_codec(None)

    assert json_codec.is_orjson_enabled() is True
    assert reloaded.json_dumps_bytes({"n": float("nan")}) == b'{"n":null}'


# ── 路由替换 ──


def _build_app(db: Any) -> FastAPI:
    """构造只挂 agno session router 的最小应用（关掉安全密钥鉴权，保证确定性）。"""
    app = FastAPI()
    app.include_router(
        get_session_router(dbs={"default": [db]}, settings=AgnoAPISettings(os_security_key=None))
    )
    return app


def _route_by_operation(app: FastAPI, operation_id: str) -> APIRoute:
    """按 operation_id 取路由对象。"""
    return next(
        route
        for route in app.routes
        if isinstance(route, APIRoute) and route.operation_id == operation_id
    )


def test_apply_patch_swaps_endpoint_and_keeps_route_declarations() -> None:
    """替换后：端点与依赖树指向新函数，response_model / 鉴权依赖 / OpenAPI 全部不变。"""
    db = _FakeSyncDb(_session("workflow", [_workflow_run("r1")]))
    app = _build_app(db)
    route = _route_by_operation(app, module.TARGET_OPERATION_ID)
    original_endpoint = route.endpoint
    original_dependency_calls = [dep.call for dep in route.dependant.dependencies]
    original_response_model = route.response_model
    original_openapi = app.openapi()

    replaced = module.apply_session_runs_threaded(app, {"default": [db]})

    assert replaced == 1
    assert route.endpoint is not original_endpoint
    assert route.endpoint.__name__ == "get_session_runs_threaded"
    # 依赖树必须重建：dependant.call 指向新端点，否则请求仍打到 agno 原实现
    assert route.dependant.call is route.endpoint
    # 路由级鉴权依赖随原 route 保留
    assert [dep.call for dep in route.dependant.dependencies] == original_dependency_calls
    assert route.response_model is original_response_model
    # OpenAPI 声明不变（清缓存后重新生成，确保比的是重建后的依赖树）
    app.openapi_schema = None
    assert app.openapi() == original_openapi


def test_apply_patch_returns_zero_without_target_route() -> None:
    """找不到目标 operation_id 时不做任何替换并返回 0。"""
    app = FastAPI()

    assert module.apply_session_runs_threaded(app, {"default": [object()]}) == 0


def test_apply_patch_skips_when_async_db_registered() -> None:
    """dbs 里存在异步 DB 时放弃替换：同步构建函数无法 await，保留 agno 原端点。"""
    db = _FakeSyncDb(_session("workflow", []))
    app = _build_app(db)
    route = _route_by_operation(app, module.TARGET_OPERATION_ID)
    original_endpoint = route.endpoint
    async_db = AsyncPostgresDb(db_url="postgresql+psycopg_async://u:p@localhost:1/none")
    try:
        assert module.apply_session_runs_threaded(app, {"default": [async_db]}) == 0
    finally:
        asyncio.run(async_db.close())

    assert route.endpoint is original_endpoint


def test_patched_route_reads_off_the_event_loop_thread() -> None:
    """端到端：打补丁后读库确实发生在工作线程，而不是事件循环线程。"""
    db = _FakeSyncDb(_session("workflow", [_workflow_run("r1")]))
    app = _build_app(db)
    module.apply_session_runs_threaded(app, {"default": [db]})
    loop_thread_ids: list[int] = []

    @app.middleware("http")
    async def _record_loop_thread(request, call_next):  # noqa: ANN001
        loop_thread_ids.append(threading.get_ident())
        return await call_next(request)

    response = TestClient(app).get(f"/sessions/{SESSION_ID}/runs", params={"type": "workflow"})

    assert response.status_code == 200
    assert loop_thread_ids  # 中间件跑在事件循环线程上
    assert db.thread_ids and all(tid not in loop_thread_ids for tid in db.thread_ids)


def test_patched_route_applies_query_filters_over_http() -> None:
    """重建依赖树后路径/查询参数照常解析：type 与时间戳过滤经 HTTP 生效。"""
    db = _FakeSyncDb(
        _session(
            "workflow",
            [
                _workflow_run("r-old", T_BASE - 100),
                _workflow_run("r-in", T_BASE),
                _workflow_run("r-new", T_BASE + 100),
            ],
        )
    )
    app = _build_app(db)
    module.apply_session_runs_threaded(app, {"default": [db]})

    response = TestClient(app).get(
        f"/sessions/{SESSION_ID}/runs",
        params={
            "type": "workflow",
            "created_after": T_BASE - 50,
            "created_before": T_BASE + 50,
        },
    )

    assert response.status_code == 200
    assert [item["run_id"] for item in response.json()] == ["r-in"]
    assert db.calls[0]["session_type"] is SessionType.WORKFLOW


def test_patched_route_missing_session_returns_404() -> None:
    """替换后的端点保留 404 语义（异常穿透 to_thread 交给 FastAPI 处理器）。"""
    db = _FakeSyncDb(None)
    app = _build_app(db)
    module.apply_session_runs_threaded(app, {"default": [db]})

    response = TestClient(app).get(f"/sessions/{SESSION_ID}/runs")

    assert response.status_code == 404


def test_patched_response_equals_agno_original() -> None:
    """相同输入下，替换后的响应 JSON 与 agno 原端点结果按 dict 相等。"""
    db = _FakeSyncDb(
        _session(
            "workflow",
            [
                _workflow_run("r-wf", T_BASE),
                _team_run("r-team", T_BASE - 10),
                _agent_run("r-fallback", T_BASE + 10),
                _workflow_run("r-no-ts", None),
            ],
            workflow_id="wf-1",
        )
    )
    app = _build_app(db)
    client = TestClient(app)

    original = client.get(f"/sessions/{SESSION_ID}/runs", params={"type": "workflow"}).json()

    assert module.apply_session_runs_threaded(app, {"default": [db]}) == 1
    patched = client.get(f"/sessions/{SESSION_ID}/runs", params={"type": "workflow"}).json()

    assert patched == original
    assert [item["run_id"] for item in patched] == ["r-wf", "r-team", "r-fallback", "r-no-ts"]


def test_patched_response_equals_agno_original_with_filters() -> None:
    """带时间戳过滤时同样与 agno 原端点结果按 dict 相等。"""
    db = _FakeSyncDb(
        _session(
            "workflow",
            [
                _workflow_run("r-old", T_BASE - 100),
                _workflow_run("r-in", T_BASE),
                _workflow_run("r-new", T_BASE + 100),
            ],
        )
    )
    app = _build_app(db)
    client = TestClient(app)
    params = {"type": "workflow", "created_after": T_BASE - 1, "created_before": T_BASE + 1}

    original = client.get(f"/sessions/{SESSION_ID}/runs", params=params).json()

    module.apply_session_runs_threaded(app, {"default": [db]})

    assert client.get(f"/sessions/{SESSION_ID}/runs", params=params).json() == original


@pytest.mark.parametrize(
    "params",
    [
        {"type": "workflow", "created_after": T_BASE},
        {"type": "workflow", "created_before": 0},
        {"type": "workflow", "created_after": 0},
    ],
)
def test_patched_response_equals_agno_original_at_zero_timestamps(params: dict) -> None:
    """0 值时间戳边界下，替换后的响应仍与 agno 3.1.2 原端点逐 dict 相等。"""
    db = _FakeSyncDb(
        _session(
            "workflow",
            [
                _workflow_run("r-zero", 0),
                _workflow_run("r-base", T_BASE),
                _workflow_run("r-none", None),
            ],
            workflow_id="wf-1",
        )
    )
    app = _build_app(db)
    client = TestClient(app)

    original = client.get(f"/sessions/{SESSION_ID}/runs", params=params).json()

    assert module.apply_session_runs_threaded(app, {"default": [db]}) == 1
    assert client.get(f"/sessions/{SESSION_ID}/runs", params=params).json() == original


def test_patched_response_equals_agno_original_for_nested_payload() -> None:
    """嵌套字段（metrics / events / step_results / citations）序列化后仍与原端点相等。"""
    run = {
        "run_id": "r-rich",
        "workflow_id": "wf-1",
        "created_at": T_BASE,
        "content": {"answer": "ok", "score": 1.5},
        "content_type": "dict",
        "metrics": {"input_tokens": 1, "output_tokens": 2, "total_tokens": 3, "duration": 1.25},
        "events": [{"event": "RunStarted", "created_at": T_BASE, "run_id": "r-rich"}],
        "step_results": [{"step_name": "s1", "content": "x", "created_at": T_BASE}],
        "citations": {"sources": ["a"]},
    }
    db = _FakeSyncDb(_session("workflow", [run], workflow_id="wf-1"))
    app = _build_app(db)
    client = TestClient(app)

    original = client.get(f"/sessions/{SESSION_ID}/runs", params={"type": "workflow"}).json()

    assert module.apply_session_runs_threaded(app, {"default": [db]}) == 1
    patched = client.get(f"/sessions/{SESSION_ID}/runs", params={"type": "workflow"}).json()

    assert patched == original
    # 逐项确认嵌套结构确实被序列化出来（而不是两边都退化成空）
    assert patched[0]["content"] == {"answer": "ok", "score": 1.5}
    assert patched[0]["metrics"]["duration"] == 1.25
    assert patched[0]["events"][0]["event"] == "RunStarted"
    assert patched[0]["step_results"][0]["step_name"] == "s1"
    assert patched[0]["citations"] == {"sources": ["a"]}


def test_remote_db_branch_forwards_query_and_auth_header() -> None:
    """RemoteDb 分支保持原样：转发 query 参数与 Authorization 头，远端结果照常返回。"""
    remote = _FakeRemoteDb(id="remote", client=object())
    app = _build_app(remote)
    module.apply_session_runs_threaded(app, {"default": [remote]})

    response = TestClient(app).get(
        f"/sessions/{SESSION_ID}/runs",
        params={"type": "workflow", "created_after": 5},
        headers={"Authorization": "Bearer tok-1"},
    )

    assert response.status_code == 200
    assert response.json()[0]["run_id"] == "r-remote"
    call = remote.calls[0]
    assert call["session_id"] == SESSION_ID
    assert call["session_type"] is SessionType.WORKFLOW
    assert call["created_after"] == 5
    assert call["headers"] == {"Authorization": "Bearer tok-1"}


# ── 线程化读取的并发上限 ──


class _FakePool:
    """只实现容量查询的假 DB 连接池。"""

    def __init__(self, size: int, max_overflow: int = 0) -> None:
        self._size = size
        self._max_overflow = max_overflow

    def size(self) -> int:
        """返回池内常驻连接数。"""
        return self._size


def _db_with_pool(size: int, max_overflow: int = 0) -> Any:
    """构造只带假引擎/连接池的 DB 外壳（用于推导并发上限）。"""
    db = _FakeSyncDb(None)
    db.db_engine = SimpleNamespace(pool=_FakePool(size, max_overflow))
    return db


@pytest.mark.parametrize(
    "pools, expected",
    [
        ([], 8),  # 取不到连接池 → 默认值
        ([(5, 10)], 7),  # agno PostgresDb 默认 5+10=15 → 15 // 2
        ([(4, 0)], 2),
        ([(3, 0)], 1),  # 小池取到下限 1
        ([(1, 0)], 1),  # 容量不足时不会算出 0
        ([(40, 40)], 16),  # 大池取到上限 16
        ([(5, 10), (3, 0)], 1),  # 多 DB 取最小容量（3 // 2 = 1，再夹到下限 1）
    ],
)
def test_read_concurrency_derived_from_pool_capacity(pools: list, expected: int) -> None:
    """并发上限按最小连接池容量的一半推导，并夹在 [1, 16]。"""
    dbs = {"default": [_db_with_pool(size, overflow) for size, overflow in pools] or [_FakeSyncDb(None)]}

    assert module._resolve_read_concurrency(dbs) == expected


class _ConcurrencyProbeDb(_FakeSyncDb):
    """记录并发读库峰值的假 DB（连接池容量决定端点的并发上限）。"""

    def __init__(self, session: Optional[dict], pool_size: int = 4, delay: float = 0.08) -> None:
        super().__init__(session)
        self.delay = delay
        self.active = 0
        self.max_active = 0
        self.db_engine = SimpleNamespace(pool=_FakePool(pool_size, 0))
        self._lock = threading.Lock()

    def get_session(
        self,
        session_id: str,
        session_type: Optional[SessionType] = None,
        user_id: Optional[str] = None,
        deserialize: bool = True,
    ) -> Optional[dict]:
        """记录当前并发数，并停住一小段时间以制造重叠窗口。"""
        with self._lock:
            self.active += 1
            self.max_active = max(self.max_active, self.active)
        try:
            time.sleep(self.delay)
            return super().get_session(
                session_id=session_id,
                session_type=session_type,
                user_id=user_id,
                deserialize=deserialize,
            )
        finally:
            with self._lock:
                self.active -= 1


@pytest.mark.asyncio
@pytest.mark.parametrize("pool_size, expected_peak", [(4, 2), (8, 3)])
async def test_endpoint_bounds_concurrent_db_reads(pool_size: int, expected_peak: int) -> None:
    """并发上限随连接池容量变化：3 个并发请求最多同时读库"容量一半"次。

    两种池容量一起断言，才能说明峰值确实由信号量决定，而不是恰好等于请求数、
    也不是退化成串行（容量 8 → 上限 4 → 3 个请求全部重叠，峰值 3）。
    """
    db = _ConcurrencyProbeDb(_session("workflow", [_workflow_run("r1")]), pool_size=pool_size)
    app = _build_app(db)
    module.apply_session_runs_threaded(app, {"default": [db]})

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://t"
    ) as client:
        responses = await asyncio.gather(
            *(
                client.get(f"/sessions/{SESSION_ID}/runs", params={"type": "workflow"})
                for _ in range(3)
            )
        )

    assert [response.status_code for response in responses] == [200, 200, 200]
    assert len(db.calls) == 3
    assert db.max_active == expected_peak
