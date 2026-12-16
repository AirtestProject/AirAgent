# coding=utf-8
"""完整应用装配的默认行为与扩展参数测试。"""

from __future__ import annotations

import os
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from agno.agent import Agent
from agno.team import Team
from agno.workflow import Workflow
from fastapi import FastAPI

os.environ.setdefault("SANDBOX_SERVER", "http://sandbox.test")
os.environ.setdefault("SANDBOX_SELF_SERVER", "http://sandbox.test")

import full_app
from configuration import Configuration, DbConfiguration, default_config


@pytest.fixture()
def assembly(monkeypatch):
    """隔离外部服务与全局状态，保留真实 AgentOS 和路由装配。"""
    config = Configuration(
        models=default_config.models,
        db=DbConfiguration(db_url=":memory:"),
        webhook_sources=[],
    )
    db = config.db.get_db()
    orchestration = Workflow(id="orchestration", name="Orchestration", db=db)
    dispatch = Workflow(id="dispatch", name="Dispatch", db=db)
    lifespan_factory = Mock(return_value=None)
    provider_factory = Mock()
    exporter_factory = Mock()
    instrumentor_factory = Mock()
    for attribute in (
        "init_jwt_issuer",
        "preload_sandbox_configs",
        "install_digital_worker_http_clients",
        "AgentSyncScheduler",
        "configure_repository",
        "_configure_token_usage_engine",
        "configure_sessions_table",
        "_configure_mailbox_engine",
    ):
        monkeypatch.setattr(full_app, attribute, Mock())
    monkeypatch.setattr(full_app, "httpx", Mock())
    monkeypatch.setattr(full_app, "set_default_async_client", Mock())
    monkeypatch.setattr(full_app, "set_default_sync_client", Mock())
    monkeypatch.setattr(full_app, "get_active_config", lambda: config)
    monkeypatch.setattr(full_app, "get_graceful_shutdown_manager", Mock())
    monkeypatch.setattr(
        full_app, "OrchestrationWorkflow", Mock(return_value=orchestration)
    )
    monkeypatch.setattr(full_app, "build_redis_event_stream", Mock(return_value=None))
    monkeypatch.setattr(full_app, "create_agent_sync_lifespan", lifespan_factory)
    monkeypatch.setattr(full_app, "TracerProvider", provider_factory)
    monkeypatch.setattr(full_app, "OTLPSpanExporter", exporter_factory)
    monkeypatch.setattr(full_app, "BatchSpanProcessor", Mock())
    monkeypatch.setattr(full_app, "AgnoInstrumentor", instrumentor_factory)
    monkeypatch.setattr(full_app.trace_api, "set_tracer_provider", Mock())
    for variable in ("OTEL_EXPORTER_OTLP_ENDPOINT", "OTEL_EXPORTER_OTLP_HEADERS"):
        monkeypatch.delenv(variable, raising=False)
    monkeypatch.setenv("LANGFUSE_BASE_URL", "https://tracing.example")
    monkeypatch.setenv("LANGFUSE_PUBLIC_KEY", "public")
    monkeypatch.setenv("LANGFUSE_SECRET_KEY", "secret")
    return SimpleNamespace(
        config=config,
        workflows=[orchestration],
        dispatch=dispatch,
        lifespan=lifespan_factory,
        provider=provider_factory,
        exporter=exporter_factory,
        instrumentor=instrumentor_factory,
    )


def test_full_app_defaults_remain_unchanged(assembly):
    """默认仍启用 tracing，但不注册未配置的 webhook 来源。"""
    agent_os, app = full_app.build_full_app(assembly.config)

    assert agent_os.name == "MultiAgentOrchestrator"
    assert agent_os.agents is None
    assert agent_os.teams is None
    assert agent_os.workflows == assembly.workflows
    assert isinstance(app, FastAPI)
    assembly.provider.assert_called_once_with()
    assembly.exporter.assert_called_once_with()
    assembly.instrumentor.return_value.instrument.assert_called_once_with(
        tracer_provider=assembly.provider.return_value
    )
    assert (
        assembly.lifespan.call_args.kwargs["tracer_provider"]
        is assembly.provider.return_value
    )
    assert (
        os.environ["OTEL_EXPORTER_OTLP_ENDPOINT"]
        == "https://tracing.example/api/public/otel"
    )
    assert os.environ["OTEL_EXPORTER_OTLP_HEADERS"] == (
        "Authorization=Basic cHVibGljOnNlY3JldA=="
    )


@pytest.mark.parametrize("configured", [False, True])
def test_disabling_tracing_has_no_tracing_side_effects(
    assembly, monkeypatch, configured
):
    """关闭 tracing 时不创建上报组件，也不改写已有 OTLP 环境变量。"""
    variables = ("OTEL_EXPORTER_OTLP_ENDPOINT", "OTEL_EXPORTER_OTLP_HEADERS")
    if configured:
        for variable in variables:
            monkeypatch.setenv(variable, "keep-existing")
    previous = {variable: os.environ.get(variable) for variable in variables}

    full_app.build_full_app(assembly.config, enable_tracing=False)

    assembly.provider.assert_not_called()
    assembly.exporter.assert_not_called()
    assembly.instrumentor.assert_not_called()
    full_app.trace_api.set_tracer_provider.assert_not_called()
    assert assembly.lifespan.call_args.kwargs["tracer_provider"] is None
    assert {variable: os.environ.get(variable) for variable in variables} == previous


@pytest.mark.parametrize(
    "missing_variable",
    ["LANGFUSE_BASE_URL", "LANGFUSE_PUBLIC_KEY", "LANGFUSE_SECRET_KEY"],
)
def test_missing_langfuse_env_degrades_tracing(assembly, monkeypatch, missing_variable):
    """Langfuse 环境变量缺失时降级为不启用 tracing，只打一条 warning。

    对应 ``_setup_tracing`` 的降级分支：不创建 provider/exporter、不安装
    instrumentor、不改写 OTLP 环境变量，且 warning 里点名缺失的变量（不打印取值）。
    """
    warnings: list[str] = []

    def _capture(message: object, *args: object, **_kwargs: object) -> None:
        # agno 的 logger 不向 pytest 的 ``caplog`` 传播，直接替换门面函数收集。
        warnings.append(message % args if args else str(message))

    monkeypatch.setattr(full_app, "log_warning", _capture)
    variables = ("OTEL_EXPORTER_OTLP_ENDPOINT", "OTEL_EXPORTER_OTLP_HEADERS")
    previous = {variable: os.environ.get(variable) for variable in variables}
    monkeypatch.delenv(missing_variable, raising=False)

    full_app.build_full_app(assembly.config)

    assembly.provider.assert_not_called()
    assembly.exporter.assert_not_called()
    assembly.instrumentor.assert_not_called()
    full_app.trace_api.set_tracer_provider.assert_not_called()
    assert assembly.lifespan.call_args.kwargs["tracer_provider"] is None
    assert {variable: os.environ.get(variable) for variable in variables} == previous
    assert len(warnings) == 1
    assert missing_variable in warnings[0]


def test_blank_langfuse_env_degrades_tracing(assembly, monkeypatch):
    """环境变量为空白串等同于未配置，同样降级而不是上报到空地址。"""
    warnings: list[str] = []

    def _capture(message: object, *_args: object, **_kwargs: object) -> None:
        warnings.append(str(message))

    monkeypatch.setattr(full_app, "log_warning", _capture)
    monkeypatch.setenv("LANGFUSE_BASE_URL", "   ")

    full_app.build_full_app(assembly.config)

    assembly.provider.assert_not_called()
    assembly.instrumentor.assert_not_called()
    assert len(warnings) == 1


def test_full_app_registers_extensions_before_building_routes(assembly):
    """额外对象在构造时注册，保留内置工作流和公共路由且不修改调用方列表。"""
    agents = [Agent(id="extra-agent", name="Extra agent")]
    teams = [Team(id="extra-team", name="Extra team", members=[])]
    workflows = [Workflow(id="extra-workflow", name="Extra workflow")]
    original_workflows = workflows.copy()

    agent_os, app = full_app.build_full_app(
        assembly.config,
        enable_tracing=False,
        name="ExtendedApp",
        extra_agents=agents,
        extra_teams=teams,
        extra_workflows=workflows,
    )

    assert agent_os.name == "ExtendedApp"
    assert agent_os.agents == agents
    assert agent_os.agents is not agents
    assert agent_os.teams == teams
    assert agent_os.teams is not teams
    assert agent_os.workflows == [*assembly.workflows, *original_workflows]
    assert workflows == original_workflows
    paths = {route.path for route in app.routes}
    assert {
        "/agents/{agent_id}/runs",
        "/teams/{team_id}/runs",
        "/workflows/{workflow_id}/runs",
        "/api/mailbox/envelopes",
        "/api/hitl/resume",
        "/workflows/{workflow_id}/runs/{run_id}/continue",
        "/workflows/{workflow_id}/sessions/{session_id}/fork",
    } <= paths
    continue_route = next(
        route
        for route in app.routes
        if route.path == "/workflows/{workflow_id}/runs/{run_id}/continue"
    )
    assert continue_route.endpoint.__module__ == "api.continue_background_router"


def test_full_app_default_has_no_private_webhook(assembly):
    """无来源时仅装配核心编排，不能因内部目录存在而自动启用。"""
    agent_os, app = full_app.build_full_app(assembly.config, enable_tracing=False)
    assert agent_os.workflows == assembly.workflows
    assert "/api/webhook/jira" not in {route.path for route in app.routes}
    assert app.state.additional_jwt_excluded_route_paths == ()
