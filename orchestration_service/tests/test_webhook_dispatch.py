"""来源注册、非单据事件、幂等和公共接入调度测试。"""

from __future__ import annotations

import asyncio
import sys
from types import ModuleType, SimpleNamespace
from unittest.mock import AsyncMock, Mock

import httpx
import pytest
from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse

from registry.store import InMemoryAgentStore
from webhook_dispatch import (
    WebhookDispatchRequest,
    WebhookEvent,
    WebhookSource,
    build_webhook_bindings,
    load_webhook_sources,
)
from webhook_dispatch import dedup
from webhook_dispatch.router import get_webhook_router


class RepositoryAdapter:
    """测试来源不要求单号或字段变化，执行项目来自部署绑定。"""

    async def prepare(self, request):
        """将仓库推送转换为公共事件。"""
        payload = await request.json()
        return WebhookDispatchRequest(
            group_name="demo",
            event=WebhookEvent(
                event_type="push", event_key=payload["commit"],
                subject_id=payload["repository"],
                context={"commit": payload["commit"], "branch": "main"},
            ),
        )


@pytest.fixture()
def source_module(monkeypatch):
    """提供测试工厂，并隔离环境来源。"""
    monkeypatch.delenv("WEBHOOK_SOURCES_FILE", raising=False)
    monkeypatch.delenv("WEBHOOK_SOURCES_MODULE", raising=False)
    module = ModuleType("test_webhook_sources")
    module.build_source = Mock(
        side_effect=lambda: WebhookSource(adapter=RepositoryAdapter())
    )
    monkeypatch.setitem(sys.modules, module.__name__, module)
    return module


@pytest.fixture()
def public_app_config(monkeypatch, tmp_path):
    """用空配置验证公共默认值，不读取仓库内的部署配置。"""
    from settings import reset_settings

    config_file = tmp_path / "app.yaml"
    config_file.write_text("{}\n", encoding="utf-8")
    monkeypatch.setenv("APP_CONFIG_FILE", str(config_file))
    reset_settings()


def _spec(**overrides):
    """生成可覆盖字段的测试声明。"""
    return {
        "id": "repository",
        "factory": "test_webhook_sources:build_source",
        **overrides,
    }


def test_explicit_and_empty_sources(source_module, monkeypatch):
    """显式空列表关闭来源，不读取环境指定的缺失文件。"""
    monkeypatch.setenv("WEBHOOK_SOURCES_FILE", "missing.yaml")
    assert load_webhook_sources([]) == []
    assert load_webhook_sources([_spec()])[0][0] == "repository"
    source_module.build_source.assert_called_once_with()


def test_default_and_disabled_sources(source_module, public_app_config):
    """未配置或禁用时不导入内部来源。"""
    assert load_webhook_sources() == []
    assert load_webhook_sources([_spec(
        factory="missing_private_module:build_source", enabled=False,
    )]) == []


@pytest.mark.parametrize("override", [
    {"enabled": "false"}, {"id": "../unsafe"}, {"factory": "not-an-entry"},
    {"unknown": 1}, {"options": []},
])
def test_invalid_config_before_factory(source_module, override):
    """全部声明先校验，避免一半来源已初始化才发现错误。"""
    with pytest.raises(ValueError):
        load_webhook_sources([_spec(), _spec(**{"id": "another", **override})])
    source_module.build_source.assert_not_called()


def test_duplicate_ids_before_factory(source_module):
    """重复标识在调用工厂前失败。"""
    with pytest.raises(ValueError, match="重复"):
        load_webhook_sources([_spec(), _spec()])
    source_module.build_source.assert_not_called()


def test_missing_module_preserves_cause(source_module):
    """显式启用但不可导入时保留原始错误链。"""
    with pytest.raises(ValueError, match="repository") as error:
        load_webhook_sources([_spec(factory="missing_private_module:build_source")])
    assert isinstance(error.value.__cause__, ModuleNotFoundError)


def test_yaml_and_python_sources(source_module, monkeypatch, tmp_path):
    """两类来源使用同一声明校验；环境来源互斥。"""
    filename = tmp_path / "sources.yaml"
    filename.write_text(
        "webhook_sources:\n  - id: repository\n"
        "    factory: test_webhook_sources:build_source\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("WEBHOOK_SOURCES_FILE", str(filename))
    assert load_webhook_sources()[0][0] == "repository"
    monkeypatch.delenv("WEBHOOK_SOURCES_FILE")
    source_module.WEBHOOK_SOURCES = [_spec()]
    monkeypatch.setenv("WEBHOOK_SOURCES_MODULE", source_module.__name__)
    assert load_webhook_sources()[0][0] == "repository"
    monkeypatch.setenv("WEBHOOK_SOURCES_FILE", str(filename))
    with pytest.raises(ValueError):
        load_webhook_sources()


def test_yaml_duplicate_keys(source_module, monkeypatch, tmp_path):
    """安全加载不能静默覆盖重复键。"""
    filename = tmp_path / "duplicate.yaml"
    filename.write_text("webhook_sources: []\nwebhook_sources: []\n", encoding="utf-8")
    monkeypatch.setenv("WEBHOOK_SOURCES_FILE", str(filename))
    with pytest.raises(ValueError):
        load_webhook_sources()
    source_module.build_source.assert_not_called()


def test_invalid_source_contract(source_module):
    """来源必须具有异步适配接口。"""
    for result in (
        object(),
        WebhookSource(adapter=object()),
        WebhookSource(adapter=RepositoryAdapter(), requires_user_jwt="false"),
    ):
        source_module.build_source.side_effect = None
        source_module.build_source.return_value = result
        with pytest.raises(ValueError, match="repository"):
            load_webhook_sources([_spec()])


@pytest.mark.asyncio
async def test_dedup_namespaces(monkeypatch):
    """事件键相同但来源或执行项目不同，不应互相去重。"""
    client = SimpleNamespace(set=AsyncMock(return_value=True))
    monkeypatch.setattr(dedup, "get_async_redis_client", lambda: client)
    fingerprints = {
        (await dedup.check_and_mark(source, project, "commit")).fingerprint
        for source, project in [
            ("repository", "demo"), ("other", "demo"), ("repository", "another"),
        ]
    }
    assert len(fingerprints) == 3


@pytest.mark.asyncio
async def test_repository_request(monkeypatch):
    """非单据上下文直接进入公共工作流。"""
    monkeypatch.setattr(dedup, "get_async_redis_client", lambda: None)
    completed = asyncio.Event()
    captured = {}

    async def run(**kwargs):
        captured.update(kwargs)
        completed.set()

    app = FastAPI()
    app.include_router(get_webhook_router(
        "repository", RepositoryAdapter(), SimpleNamespace(arun=run),
    ))
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test",
    ) as client:
        response = await client.post("/api/webhook/repository", json={
            "repository": "demo/repo", "commit": "abc123",
        })
    await asyncio.wait_for(completed.wait(), 1)
    assert response.status_code == 202
    state = captured["session_state"]
    assert state["_webhook_source_id"] == "repository"
    assert state["_webhook_event"]["context"]["commit"] == "abc123"
    assert "ticket_id" not in state["_webhook_event"]
    assert state["_webhook_group_name"] == "demo"


@pytest.mark.asyncio
@pytest.mark.parametrize("reject", [False, True])
async def test_handshake_and_rejection(monkeypatch, reject):
    """握手与验签失败均不能进入派单。"""
    from webhook_dispatch import router

    class Adapter:
        async def prepare(self, request):
            if reject:
                raise HTTPException(403, "bad signature")
            return JSONResponse({"challenge": "ok"})

    mark = AsyncMock()
    workflow = SimpleNamespace(arun=AsyncMock())
    monkeypatch.setattr(router, "check_and_mark", mark)
    app = FastAPI()
    app.include_router(get_webhook_router("test", Adapter(), workflow))
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test",
    ) as client:
        response = await client.post("/api/webhook/test")
    assert response.status_code == (403 if reject else 200)
    mark.assert_not_called()
    workflow.arun.assert_not_called()


@pytest.mark.asyncio
async def test_duplicate_and_background_failure(monkeypatch):
    """重复不执行工作流，后台失败回滚公共指纹。"""
    from webhook_dispatch import router

    rolled_back = asyncio.Event()

    async def release(fingerprint):
        assert fingerprint == "fingerprint"
        rolled_back.set()

    monkeypatch.setattr(router, "check_and_mark", AsyncMock(side_effect=[
        dedup.DedupResult(is_duplicate=True, fingerprint="fingerprint"),
        dedup.DedupResult(is_duplicate=False, fingerprint="fingerprint"),
    ]))
    monkeypatch.setattr(router, "release", release)
    workflow = SimpleNamespace(arun=AsyncMock(side_effect=RuntimeError("failed")))
    app = FastAPI()
    app.include_router(get_webhook_router("repository", RepositoryAdapter(), workflow))
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test",
    ) as client:
        payload = {"repository": "repo", "commit": "abc"}
        response = await client.post("/api/webhook/repository", json=payload)
        assert response.status_code == 200
        workflow.arun.assert_not_called()
        response = await client.post("/api/webhook/repository", json=payload)
        assert response.status_code == 202
    await asyncio.wait_for(rolled_back.wait(), 1)
    workflow.arun.assert_awaited_once()


def test_binding_reuses_host_objects(source_module):
    """绑定只构造一个工作流，且复用宿主资源。"""
    from agno.db.sqlite import SqliteDb

    store = InMemoryAgentStore()
    db = SqliteDb(db_file=":memory:")
    bindings = build_webhook_bindings(
        load_webhook_sources([_spec()]), agent_store=store, db=db,
    )
    workflow = bindings[0].workflow
    assert workflow.db is db
    assert workflow.steps[1].executor.keywords["agent_store"] is store
    assert bindings[0].router.routes[0].path == "/api/webhook/repository"
    assert bindings[0].requires_user_jwt is True


@pytest.mark.asyncio
async def test_repository_decision_context_and_billing(monkeypatch):
    """事件事实进入模型，执行凭据不进入模型，来源计费标识仍被透传。"""
    from agno.workflow.types import StepOutput

    from schema.agent_info import AgentInfo
    from webhook_dispatch import TaskDispatchDecision
    from webhook_dispatch import steps

    fake_agent = SimpleNamespace(arun=AsyncMock(return_value=SimpleNamespace(
        content=TaskDispatchDecision(items=[], reason="无需处理"),
    )))
    builder = Mock(return_value=fake_agent)
    recorder = AsyncMock()
    monkeypatch.setattr(steps, "build_decision_agent", builder)
    monkeypatch.setattr(steps, "record_decision_usage", recorder)
    event = WebhookEvent(
        event_type="pull_request.synchronize", event_key="delivery",
        subject_id="repo#1", context={"head_commit": "abc"},
    )
    session = SimpleNamespace(
        session_id="session", runs=[],
        session_data={"session_state": {
            "_webhook_event": event.model_dump(),
            "_webhook_group_name": "demo",
            "_webhook_request_token": "execution-secret",
        }},
    )
    step_input = SimpleNamespace(
        workflow_session=session,
        get_step_output=lambda name: StepOutput(content=""),
    )
    store = SimpleNamespace(list_all=AsyncMock(return_value=[AgentInfo(
        agent_id="demo-worker", name="Worker", description="检查提交",
        version="1.0", endpoint="http://worker.invalid",
        visible_scope=["demo"],
    )]))
    source = WebhookSource(
        adapter=RepositoryAdapter(), instructions="仓库事件业务指引",
        decision_agent_id="repository_decision",
    )
    result = await steps.decision_step(step_input, agent_store=store, source=source)
    assert result.content.reason == "无需处理"
    model_input = fake_agent.arun.call_args.kwargs["input"]
    assert "head_commit" in model_input
    assert "execution-secret" not in model_input
    assert builder.call_args.kwargs["instructions"] == "仓库事件业务指引"
    assert recorder.call_args.kwargs["agent_id"] == "repository_decision"


@pytest.mark.asyncio
async def test_partial_dispatch_keeps_dedup_mark(monkeypatch):
    """部分成功不能整批回滚，避免重试重复创建已成功的会话。"""
    from schema.agent_info import AgentInfo
    from webhook_dispatch import TaskDispatchDecision, TaskDispatchItem
    from webhook_dispatch import steps

    event = WebhookEvent(event_type="push", event_key="delivery", subject_id="repo")
    decision = TaskDispatchDecision(items=[
        TaskDispatchItem(agent_id="demo-online", task="检查提交"),
        TaskDispatchItem(agent_id="demo-offline", task="检查接口"),
    ], reason="检查不同工作")
    step_input = SimpleNamespace(
        workflow_session=SimpleNamespace(session_data={"session_state": {
            "_webhook_event": event.model_dump(), "_webhook_group_name": "demo",
            "_webhook_request_token": "execution-token",
            "_webhook_dedup_fingerprint": "fingerprint",
        }}),
        get_step_output=lambda name: SimpleNamespace(content=decision),
    )
    store = SimpleNamespace(list_all=AsyncMock(return_value=[AgentInfo(
        agent_id="demo-online", name="Worker", description="检查提交",
        version="1.0", endpoint="http://worker.invalid",
        visible_scope=["demo"],
    )]))
    create_session = AsyncMock(return_value={"session_id": "created"})
    rollback = AsyncMock()
    monkeypatch.setattr(steps, "release", rollback)
    monkeypatch.setattr(
        "webapi.provider.get_default_webapi_client",
        lambda: SimpleNamespace(
            session=SimpleNamespace(create_session=create_session),
        ),
    )
    result = await steps.create_sessions_step(step_input, agent_store=store)
    assert result.content["session_ids"] == ["created"]
    assert create_session.call_args.kwargs["request_token"] == "execution-token"
    assert create_session.call_args.kwargs["group_name"] == "demo"
    assert create_session.call_args.kwargs["digital_workers"] == ["online"]
    rollback.assert_not_called()
