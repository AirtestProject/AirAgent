"""鉴权不降级、操作人上下文及两入口运行体矩阵。"""

import inspect
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from agno.agent import RemoteAgent
from agno.exceptions import RunCancelledException
from agno.models.response import ToolExecution
from agno.team import RemoteTeam
from agno.workflow import RemoteWorkflow

import digital_worker.worker as worker_module
from digital_worker import request_context, streaming, transport
from digital_worker.hitl import continuation as continuation_module
from streaming_helpers import drive_stream
from digital_worker.types import DigitalWorkerPauseSignal
from digital_worker.worker import DigitalWorker
from schema.agent_info import AgentInfo
from digital_worker.request_context import get_x_user_id, reset_x_user_id, set_x_user_id


@pytest.fixture
def authenticated_dependencies(monkeypatch):
    """只替换签发和外部存储，保留真实请求构造及事件算法。"""
    issuer = SimpleNamespace(
        acquire_signing_key=AsyncMock(return_value="key"),
        issue=lambda agent, key, user_id=None: f"jwt:{user_id or 'service'}",
    )
    for module in (streaming, continuation_module, request_context):
        monkeypatch.setattr(module, "get_jwt_issuer", lambda: issuer)
    monkeypatch.setattr(worker_module, "get_hitl_registry", lambda: SimpleNamespace(
        is_workflow_cancelled=AsyncMock(return_value=False),
    ))
    monkeypatch.setattr(streaming, "get_cancel_registry", lambda: SimpleNamespace(
        register_child=AsyncMock(), unregister_child=AsyncMock(),
    ))
    import configuration
    monkeypatch.setattr(configuration, "get_active_config", lambda: SimpleNamespace(
        digital_worker_enable_background=False,
    ))
    return AgentInfo(
        agent_id="worker", name="worker", endpoint="http://remote/agents/worker",
        version="1", visible_scope=["public"], need_auth=True,
    )


@pytest.mark.parametrize("remote_class", [RemoteAgent, RemoteTeam, RemoteWorkflow])
def test_supported_local_framework_continue_explicitly_accepts_auth_token(remote_class):
    """生产工厂只构造标准 Remote*；固定框架三类接口均显式支持鉴权。"""
    assert "auth_token" in inspect.signature(remote_class.acontinue_run).parameters


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["agent", "team", "workflow"])
@pytest.mark.parametrize("operation", ["run", "continue", "cancel"])
async def test_missing_key_never_dispatches_unauthenticated_operation(
    monkeypatch, authenticated_dependencies, kind, operation,
):
    """三类运行体的启动、续跑、取消在缺少密钥时均不无鉴权出站。"""
    issuer = SimpleNamespace(
        acquire_signing_key=AsyncMock(return_value=None),
        issue=Mock(return_value=None),
    )
    for module in (streaming, continuation_module, request_context):
        monkeypatch.setattr(module, "get_jwt_issuer", lambda: issuer)
    agent = authenticated_dependencies.model_copy(update={
        "endpoint": f"http://remote/{kind}s/worker",
    })
    remote_class = {"agent": RemoteAgent, "team": RemoteTeam, "workflow": RemoteWorkflow}[kind]
    runnable = remote_class(base_url="http://remote", **{f"{kind}_id": "worker"})
    initial = Mock(side_effect=AssertionError("不应启动远端"))
    continuation = Mock(side_effect=AssertionError("不应续跑远端"))
    notification = AsyncMock()
    monkeypatch.setattr(runnable, "arun", initial)
    monkeypatch.setattr(runnable, "acontinue_run", continuation)
    monkeypatch.setattr(worker_module, "build_remote_runnable", lambda *args, **kwargs: runnable)
    monkeypatch.setattr(worker_module, "notify_remote_cancel_from_fields", notification)
    worker = DigitalWorker(agent)
    if operation == "cancel":
        assert await worker.cancel_run(remote_run_id="remote") is False
    else:
        if operation == "run":
            stream = worker.arun(
                "task", step_id="step", run_session_id=None, user_id="initiator",
            )
        else:
            stream = continuation_module.stream_remote_continue(
                step_id="step", agent_info=agent, paused_signal=DigitalWorkerPauseSignal(
                    remote_run_id="remote", accumulated_content="", runnable=runnable,
                    pause_event=SimpleNamespace(tools=[
                        ToolExecution(tool_call_id="tool", requires_confirmation=True),
                    ]),
                ), updated_tool=ToolExecution(tool_call_id="tool", confirmed=True),
                continue_session_id=None, user_id="operator",
                is_workflow_cancelled=AsyncMock(return_value=False),
            )
        with pytest.raises(ValueError, match="鉴权失败"):
            _ = [item async for item in stream]
    initial.assert_not_called()
    continuation.assert_not_called()
    notification.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("route", ["direct", "orchestrated"])
@pytest.mark.parametrize("kind", ["agent", "team", "workflow"])
async def test_initial_and_continue_auth_identity_matrix(
    monkeypatch, authenticated_dependencies, route, kind,
):
    """首次运行有用户令牌，续跑有服务令牌，内层事件不覆盖外层运行标识。"""
    agent = authenticated_dependencies.model_copy(update={
        "endpoint": f"http://remote/{kind}s/worker",
    })
    remote_class = {"agent": RemoteAgent, "team": RemoteTeam, "workflow": RemoteWorkflow}[kind]
    runnable = remote_class(base_url="http://remote", **{f"{kind}_id": "worker"})
    completed = {"agent": "RunCompleted", "team": "TeamRunCompleted", "workflow": "WorkflowCompleted"}[kind]
    captured = []

    def events():
        async def stream():
            if kind != "agent":
                yield SimpleNamespace(event="RunCompleted", run_id="member", metrics=None)
            yield SimpleNamespace(event=completed, run_id="outer", metrics=None)
        return stream()

    def initial(instruction, **kwargs):
        captured.append(("run", kwargs, get_x_user_id()))
        return events()

    def continuation(**kwargs):
        captured.append(("continue", kwargs, get_x_user_id()))
        return events()

    monkeypatch.setattr(runnable, "arun", initial)
    monkeypatch.setattr(runnable, "acontinue_run", continuation)
    monkeypatch.setattr(worker_module, "build_remote_runnable", lambda *args, **kwargs: runnable)
    output = [item async for item in DigitalWorker(agent).arun(
        "task", step_id=route, run_session_id="session",
        user_id="initiator", workflow_run_id="workflow",
    )]
    assert output[-1].remote_run_id == "outer"
    assert captured[0][1]["auth_token"] == "jwt:initiator"
    pause = DigitalWorkerPauseSignal(
        remote_run_id="outer", pause_event=SimpleNamespace(step_id="inner"),
        accumulated_content="", runnable=runnable, executor_run_id="executor",
    )
    token = set_x_user_id("previous")
    try:
        output = [item async for item in continuation_module.stream_remote_continue(
            step_id=route, agent_info=agent, paused_signal=pause,
            updated_tool=ToolExecution(tool_name="ask"),
            continue_session_id="session", user_id="operator",
            workflow_run_id="workflow",
            is_workflow_cancelled=AsyncMock(return_value=False),
        )]
        assert get_x_user_id() == "previous"
    finally:
        reset_x_user_id(token)
    _, kwargs, operator = captured[1]
    assert operator == "operator"
    assert kwargs["auth_token"] == "jwt:service"
    assert kwargs["run_id"] == "outer"
    assert kwargs["session_id"] == "session"
    assert kwargs["stream"] is True
    assert kwargs["stream_events"] is True
    assert "user_id" not in kwargs
    assert "background" not in kwargs
    assert "updated_tools" not in kwargs
    if kind == "workflow":
        assert kwargs["step_requirements"][0].executor_run_id == "executor"
    else:
        assert kwargs["requirements"][0].tool_execution.tool_name == "ask"
    assert output[-1].remote_run_id == "outer"


@pytest.mark.asyncio
@pytest.mark.parametrize("route", ["direct", "orchestrated"])
@pytest.mark.parametrize("kind", ["agent", "team", "workflow"])
async def test_real_continue_constructs_headers_before_resetting_operator(
    monkeypatch, authenticated_dependencies, route, kind,
):
    """使用框架真实续跑实现，覆盖 Workflow 延迟到 await 时才构造请求头的路径。"""
    remote_class = {"agent": RemoteAgent, "team": RemoteTeam, "workflow": RemoteWorkflow}[kind]
    runnable = remote_class(base_url="http://remote", **{f"{kind}_id": "worker"})
    completed = {
        "agent": "RunCompleted", "team": "TeamRunCompleted", "workflow": "WorkflowCompleted",
    }[kind]
    captured = {}

    async def events():
        yield SimpleNamespace(event=completed, run_id="outer", metrics=None)

    def continue_stream(**kwargs):
        captured.update(kwargs)
        return events()

    from agno_monkey_patch import _patch_base_remote_get_auth_headers
    _patch_base_remote_get_auth_headers()
    monkeypatch.setattr(
        runnable.agentos_client, f"continue_{kind}_run_stream", continue_stream,
    )
    if kind == "workflow":
        monkeypatch.setattr(runnable, "get_os_client", lambda: runnable.agentos_client)
    pause = DigitalWorkerPauseSignal(
        remote_run_id="outer", pause_event=SimpleNamespace(step_id="inner"),
        accumulated_content="", runnable=runnable, executor_run_id="executor",
    )
    token = set_x_user_id("previous")
    try:
        output = [item async for item in continuation_module.stream_remote_continue(
            step_id=route, agent_info=authenticated_dependencies, paused_signal=pause,
            updated_tool=ToolExecution(tool_name="ask"),
            continue_session_id="session", user_id="operator",
            is_workflow_cancelled=AsyncMock(return_value=False),
        )]
        assert get_x_user_id() == "previous"
    finally:
        reset_x_user_id(token)
    assert captured["headers"]["X-User-ID"] == "operator"
    assert captured["headers"]["Authorization"] == "Bearer jwt:service"
    assert not captured.get("user_id")
    assert "is_workflow_cancelled" not in captured
    assert output[-1].remote_run_id == "outer"

    later_request = {}

    def initial_stream(**kwargs):
        later_request.update(kwargs)
        return events()

    notification = AsyncMock()
    monkeypatch.setattr(
        runnable.agentos_client, f"run_{kind}_stream", initial_stream,
    )
    monkeypatch.setattr(
        runnable.agentos_client, f"cancel_{kind}_run", notification,
    )
    monkeypatch.setattr(
        worker_module, "build_remote_runnable", lambda *args, **kwargs: runnable,
    )
    _ = [item async for item in DigitalWorker(authenticated_dependencies).arun(
        "next task", step_id=route, run_session_id="next-session", user_id="initiator",
    )]
    assert later_request["headers"]["Authorization"] == "Bearer jwt:initiator"
    assert "X-User-ID" not in later_request["headers"]
    assert "is_workflow_cancelled" not in later_request
    assert await runnable.acancel_run("outer", auth_token="jwt:service")
    assert notification.await_args.kwargs["headers"] == {
        "Authorization": "Bearer jwt:service",
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["internal_type_error", "unsupported_signature"])
async def test_continue_type_error_never_retries_without_auth(
    monkeypatch, authenticated_dependencies, failure,
):
    """内部异常与不兼容签名均原样失败，不进行第二次调用或无鉴权重发。"""
    seen = []

    def internal(**kwargs):
        seen.append((kwargs, get_x_user_id()))
        raise TypeError("internal failure")

    def unsupported(run_id, stream, stream_events, session_id, requirements):
        seen.append("must not execute")

    runnable = SimpleNamespace(
        acontinue_run=internal if failure == "internal_type_error" else unsupported,
    )
    pause = DigitalWorkerPauseSignal(
        remote_run_id="outer", pause_event=None, accumulated_content="", runnable=runnable,
    )
    token = set_x_user_id("previous")
    try:
        with pytest.raises(TypeError):
            _ = [item async for item in continuation_module.stream_remote_continue(
                step_id="step", agent_info=authenticated_dependencies, paused_signal=pause,
                updated_tool=ToolExecution(tool_name="ask"),
                continue_session_id="session", user_id="operator",
                is_workflow_cancelled=AsyncMock(return_value=False),
            )]
        assert get_x_user_id() == "previous"
    finally:
        reset_x_user_id(token)
    if failure == "internal_type_error":
        assert len(seen) == 1
        assert seen[0][0]["auth_token"] == "jwt:service"
        assert seen[0][1] == "operator"
    else:
        assert seen == []


@pytest.mark.asyncio
@pytest.mark.parametrize("route", ["direct", "orchestrated"])
async def test_cancel_preserves_service_token_and_original_run(
    monkeypatch, authenticated_dependencies, route,
):
    """两路径取消使用未改写的外层标识及服务令牌。"""
    cancel = Mock()
    monkeypatch.setattr(streaming, "schedule_remote_cancel", cancel)

    async def raise_cancel(run_id):
        raise RunCancelledException("cancel")

    monkeypatch.setattr(streaming, "araise_if_cancelled", raise_cancel)
    async def events():
        yield SimpleNamespace(event="RunCompleted", run_id="outer")
    result = [item async for item in drive_stream(
        step_id=route, agent_info=authenticated_dependencies,
        runnable=RemoteAgent(base_url="http://remote", agent_id="worker"),
        initial_remote_run_id="outer", stream=events(), parent_run_id="parent",
    )]
    assert result[-1].status == "cancelled"
    assert cancel.call_args.kwargs["remote_run_id"] == "outer"
    assert cancel.call_args.kwargs["auth_token"] == "jwt:service"


@pytest.mark.asyncio
async def test_resume_transport_sends_auth_and_original_cursor():
    """断流续接的请求保留服务令牌和权威索引，不使用展示运行标识。"""
    runnable = RemoteAgent(base_url="http://remote", agent_id="worker")
    calls = []
    async def raw():
        yield 'data: {"event":"RunCompleted","run_id":"outer","event_index":8}'
    def post(endpoint, data, headers):
        calls.append((endpoint, data, headers))
        return raw()
    runnable.agentos_client._astream_post_form_data = post
    result = [item async for item in transport.build_resume_stream(
        runnable=runnable, remote_run_id="outer", last_event_index=7,
        session_id="session", auth_token="jwt:service",
    )]
    assert result[0][0] == 8
    assert calls[0][0] == "/agents/worker/runs/outer/resume"
    assert calls[0][1]["last_event_index"] == 7
    assert calls[0][2]["Authorization"] == "Bearer jwt:service"


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["agent", "team"])
async def test_capability_probes_preserve_auth_headers(monkeypatch, kind):
    """版本、数据库与适配器探测均带令牌；缓存不掩盖实际请求验证。"""
    import digital_worker.capabilities as capabilities

    remote_class = RemoteAgent if kind == "agent" else RemoteTeam
    runnable = remote_class(base_url="http://remote", **{f"{kind}_id": "worker"})

    def _fresh_cache():
        return capabilities._ProbeCache(
            ttl_seconds=capabilities._PROBE_CACHE_TTL_SECONDS,
            max_entries=capabilities._PROBE_CACHE_MAX_ENTRIES,
        )

    monkeypatch.setattr(capabilities, "_agno_version_cache", _fresh_cache())
    monkeypatch.setattr(capabilities, "_entity_capabilities_cache", _fresh_cache())
    info = AsyncMock(return_value={"agno_version": "3.1.10"})
    config = AsyncMock(return_value=SimpleNamespace(
        metadata={}, db_id="db", sandboxed=False, is_factory=False,
    ))
    monkeypatch.setattr(runnable.agentos_client, "_aget", info)
    monkeypatch.setattr(runnable.agentos_client, f"aget_{kind}", config)
    assert await capabilities.remote_agno_version_supports_background(
        runnable, auth_token="jwt:service",
    )
    assert await capabilities.remote_entity_has_db(runnable, auth_token="jwt:service")
    assert await capabilities.is_external_adapter_remote(runnable, auth_token="jwt:service") is False
    # 实体配置只请求一次，DB 与外部适配器探测共享同一份快照
    assert len(config.await_args_list) == 1
    for call in info.await_args_list + config.await_args_list:
        assert call.kwargs["headers"]["Authorization"] == "Bearer jwt:service"
