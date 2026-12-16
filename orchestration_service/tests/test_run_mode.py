# coding=utf-8
"""运行模式（``RUN_MODE``）配置与只读会话结果模式装配的测试。

覆盖：

- 运行模式的解析：缺省 full、容忍大小写与空白、非法取值启动期失败；
- 只读装配不产生副作用：不建表、不装载 workflow、不注册业务写路由与健康探针；
- 只读装配仍提供会话读接口（含线程化的 runs 端点）；
- 按约定不做路径校验：框架原生 session 写路由仍在（由 ingress 分流保证不转发）。
"""

from __future__ import annotations

import shutil
import tempfile
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from fastapi.routing import APIRoute

from configuration import (
    RUN_MODE_ENV,
    Configuration,
    DbConfiguration,
    RunMode,
    default_config,
    resolve_run_mode,
)
from session_readonly_app import build_session_readonly_app

# 只读模式下不应出现的项目自定义写路由（路径若出现在应用上，说明误装）。
_REMOVED_PATHS = {
    "/api/mailbox/envelopes",
    "/api/hitl/resume",
    "/api/webhook/jira",
    "/api/skill_digital_worker",
    "/workflows/{workflow_id}/sessions/{session_id}/fork",
}


@pytest.fixture()
def readonly_config() -> Iterator[Configuration]:
    """指向临时 SQLite 的只读模式配置（不连接、不建表）。

    刻意不用 pytest 的 ``tmp_path``：本仓库的 pytest 临时根目录在受限环境里可能
    不可写；这里只需要一个不会被真正连接的库文件路径。
    """
    temp_dir = Path(tempfile.mkdtemp())
    try:
        yield Configuration(
            run_mode=RunMode.SESSION_READ_ONLY,
            models=default_config.models,
            db=DbConfiguration(db_url=str(temp_dir / "readonly.db")),
        )
    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)


def _api_routes(app: Any) -> list[APIRoute]:
    """取应用上的 API 路由（排除 Mount / WebSocket 等）。"""
    return [route for route in app.router.routes if isinstance(route, APIRoute)]


def test_run_mode_defaults_to_full(monkeypatch):
    """未配置 ``RUN_MODE`` 时默认完整模式。"""
    monkeypatch.delenv(RUN_MODE_ENV, raising=False)
    assert resolve_run_mode() is RunMode.FULL
    assert resolve_run_mode("") is RunMode.FULL


@pytest.mark.parametrize(
    "raw",
    ["session-read-only", "SESSION-READ-ONLY", "  session-read-only  "],
)
def test_run_mode_accepts_readonly_spellings(monkeypatch, raw):
    """只读模式取值允许大小写与首尾空白差异。"""
    monkeypatch.setenv(RUN_MODE_ENV, raw)
    assert resolve_run_mode() is RunMode.SESSION_READ_ONLY


def test_invalid_run_mode_fails_fast(monkeypatch):
    """非法取值直接抛错，避免写错时静默按 full 启动并产生副作用。"""
    monkeypatch.setenv(RUN_MODE_ENV, "readonly")
    with pytest.raises(ValueError, match="RUN_MODE"):
        resolve_run_mode()


def test_readonly_app_requires_db():
    """只读服务缺少数据库时启动即失败（没有可读的数据源）。"""
    config = Configuration(
        run_mode=RunMode.SESSION_READ_ONLY,
        models=default_config.models,
        db=None,
    )
    with pytest.raises(RuntimeError, match="PGDB_URL"):
        build_session_readonly_app(config)


def test_readonly_app_assembly_has_no_side_effects(readonly_config):
    """只读装配不建表、不装载 workflow、不注册业务写路由。"""
    agent_os, app = build_session_readonly_app(readonly_config)
    routes = _api_routes(app)
    operations = {route.operation_id for route in routes}
    paths = {route.path for route in routes}

    # 启动期副作用：DDL 与启动遥测都关闭；不装载任何编排 workflow。
    assert agent_os.auto_provision_dbs is False
    assert agent_os.telemetry is False
    assert agent_os.workflows is None

    # 会话读接口齐备，且 runs 端点仍是线程化实现（与 full 模式一致的读优化）。
    assert {"get_sessions", "get_session_by_id", "get_session_runs", "get_session_run"} <= operations
    assert {"get_session_run_status", "query_session_run_statuses"} <= operations
    runs_route = next(route for route in routes if route.operation_id == "get_session_runs")
    assert runs_route.endpoint.__name__ == "get_session_runs_threaded"

    # 自定义写路由一律不挂载（只读模式不需要，且部分构造会访问外部系统）。
    assert _REMOVED_PATHS.isdisjoint(paths)

    # 只读 deployment 不配置探针：自定义探针与 graceful shutdown 的 drain 端点都不注册
    # （框架自带的 /health 是 AgentOS 内置路由，不属于本项目装配）。
    assert {"/health/live", "/health/ready", "/health/drain"}.isdisjoint(paths)

    # 按约定应用侧不做路径校验：框架原生写路由仍在，由 ingress 只转发读请求。
    assert "create_session" in operations
