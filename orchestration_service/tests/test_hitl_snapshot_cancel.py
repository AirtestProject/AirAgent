"""暂停快照取消的鉴权、远程定位和会话归属契约。"""

from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import httpx
import pytest
from agno.agent import RemoteAgent
from agno.team import RemoteTeam
from agno.workflow import RemoteWorkflow

from digital_worker import cancel, request_context
from digital_worker.hitl.snapshot import HitlSnapshot
from registry.store import InMemoryAgentStore


@pytest.mark.asyncio
@pytest.mark.parametrize("remote_class,kind", [
    (RemoteAgent, "agent"), (RemoteTeam, "team"), (RemoteWorkflow, "workflow"),
])
@pytest.mark.parametrize("with_suffix", [False, True])
async def test_live_and_snapshot_cancel_share_endpoint_auth_and_session(
    monkeypatch, remote_class, kind, with_suffix,
):
    """对象与快照共用取消路由，剥除类型后缀且保留服务令牌与会话参数。"""
    requests = []

    def respond(request):
        """记录实际 HTTP 请求并返回成功，不访问外网。"""
        requests.append(request)
        return httpx.Response(200)

    client_factory = httpx.AsyncClient
    transport = httpx.MockTransport(respond)
    monkeypatch.setattr(cancel.httpx, "AsyncClient", lambda **kwargs: client_factory(
        transport=transport, **kwargs,
    ))
    endpoint = "https://remote.invalid/api"
    if with_suffix:
        endpoint += f"/{kind}s/entity"
    runnable = remote_class(base_url=endpoint, **{f"{kind}_id": "entity"})

    task = cancel.schedule_remote_cancel(
        runnable=runnable, remote_run_id="remote-run",
        auth_token="service-token", session_id="session with spaces",
    )
    assert task is not None
    assert await task
    assert await cancel.notify_remote_cancel_from_fields(
        endpoint=endpoint, kind=kind, remote_id="entity", remote_run_id="remote-run",
        auth_token="service-token", session_id="session with spaces",
    )

    assert len(requests) == 2
    for request in requests:
        assert request.method == "POST"
        assert request.url.path == f"/api/{kind}s/entity/runs/remote-run/cancel"
        assert request.url.params["session_id"] == "session with spaces"
        assert request.headers["Authorization"] == "Bearer service-token"


def _snapshot(**overrides) -> HitlSnapshot:
    """构造只带控制字段的暂停快照，默认值覆盖一次完整的远端取消定位。"""
    fields = {
        "hitl_id": "hitl-1",
        "workflow_run_id": "workflow-run",
        "session_id": "initial-session",
        "user_id": "initiator",
        "agent_id": "worker-1",
        "kind": "agent",
        "endpoint": "https://remote.invalid",
        "remote_id": "remote-entity",
        "remote_run_id": "remote-run",
        "step_id": "step-1",
    }
    fields.update(overrides)
    return HitlSnapshot(**fields)


def _patch_cancel_dependencies(
    monkeypatch, *, agent_info, signing_key, issued_token,
):
    """替换注册表、签发器和调度入口，返回三者供断言。"""
    store = SimpleNamespace(get=AsyncMock(return_value=agent_info))
    issuer = SimpleNamespace(
        acquire_signing_key=AsyncMock(return_value=signing_key),
        issue=Mock(return_value=issued_token),
    )
    notify = Mock()
    monkeypatch.setattr(InMemoryAgentStore, "get_instance", lambda: store)
    # 统一鉴权入口与同步签发共用 request_context 命名空间里的签发器。
    monkeypatch.setattr(request_context, "get_jwt_issuer", lambda: issuer)
    monkeypatch.setattr(cancel, "schedule_remote_cancel_from_fields", notify)
    return store, issuer, notify


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["agent", "team", "workflow"])
@pytest.mark.parametrize("continue_session_id", [None, "continue-session"])
async def test_snapshot_cancel_preserves_auth_and_session(
    monkeypatch, kind, continue_session_id,
):
    """各类型均按员工配置签发令牌，并优先使用续跑会话。"""
    snapshot = _snapshot(kind=kind, continue_session_id=continue_session_id)
    agent_info = SimpleNamespace(agent_id="worker-1", need_auth=True)
    store, issuer, notify = _patch_cancel_dependencies(
        monkeypatch, agent_info=agent_info,
        signing_key="signing-key", issued_token="signed-token",
    )

    await cancel.schedule_remote_cancel_from_snapshot(snapshot)

    store.get.assert_awaited_once_with("worker-1")
    issuer.acquire_signing_key.assert_awaited_once_with(agent_info)
    issuer.issue.assert_called_once_with(agent_info, "signing-key", None)
    notify.assert_called_once_with(
        endpoint="https://remote.invalid",
        kind=kind,
        remote_id="remote-entity",
        remote_run_id="remote-run",
        auth_token="signed-token",
        session_id=continue_session_id or "initial-session",
    )


@pytest.mark.asyncio
async def test_snapshot_cancel_skips_dispatch_when_token_unavailable(monkeypatch):
    """需要鉴权但拿不到签名密钥时不调度无鉴权取消请求，也不抛异常。"""
    snapshot = _snapshot()
    agent_info = SimpleNamespace(agent_id="worker-1", need_auth=True)
    _, issuer, notify = _patch_cancel_dependencies(
        monkeypatch, agent_info=agent_info, signing_key=None, issued_token=None,
    )

    await cancel.schedule_remote_cancel_from_snapshot(snapshot)

    issuer.acquire_signing_key.assert_awaited_once_with(agent_info)
    notify.assert_not_called()


@pytest.mark.asyncio
async def test_snapshot_cancel_skips_dispatch_when_agent_config_missing(monkeypatch):
    """本 pod 无法还原员工配置时无法判定鉴权要求，不降级发送取消请求。"""
    snapshot = _snapshot()
    store, _, notify = _patch_cancel_dependencies(
        monkeypatch, agent_info=None, signing_key=None, issued_token=None,
    )

    await cancel.schedule_remote_cancel_from_snapshot(snapshot)

    store.get.assert_awaited_once_with("worker-1")
    notify.assert_not_called()


@pytest.mark.asyncio
async def test_snapshot_cancel_skips_dispatch_without_agent_id(monkeypatch):
    """快照缺少 agent_id 时同样无法判定鉴权要求，不发送无鉴权请求。"""
    snapshot = _snapshot(agent_id="")
    store, _, notify = _patch_cancel_dependencies(
        monkeypatch, agent_info=None, signing_key=None, issued_token=None,
    )

    await cancel.schedule_remote_cancel_from_snapshot(snapshot)

    store.get.assert_not_awaited()
    notify.assert_not_called()


@pytest.mark.asyncio
async def test_snapshot_cancel_without_auth_dispatches_anonymously(monkeypatch):
    """无鉴权员工正常调度，取消请求不带认证头。"""
    snapshot = _snapshot()
    agent_info = SimpleNamespace(agent_id="worker-1", need_auth=False)
    store, issuer, notify = _patch_cancel_dependencies(
        monkeypatch, agent_info=agent_info, signing_key=None, issued_token=None,
    )

    await cancel.schedule_remote_cancel_from_snapshot(snapshot)

    store.get.assert_awaited_once_with("worker-1")
    issuer.acquire_signing_key.assert_awaited_once_with(agent_info)
    issuer.issue.assert_called_once_with(agent_info, None, None)
    assert notify.call_args.kwargs["auth_token"] is None
