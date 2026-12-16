# coding=utf-8
"""数字员工远端目标类型解析与探测契约。

覆盖：
- endpoint 符合 ``{base_url}/{agents|teams|workflows}/{id}`` 时直接解析，不探测；
- 不符合约定时 GET endpoint 本身，按 ``members`` / ``steps`` / agent 特征判定类型；
- agno 2.6.20 的 AgentResponse 没有 ``filesystem``，用 ``is_factory`` /
  ``is_component`` 等兜底，覆盖 2.6 / 3.x 两代响应；
- 实体 ID 取响应中的 ``id``，base_url 从 endpoint 路径剥离；
- 404 返回 None；非 404 的 HTTP 错误上抛；非 JSON / 缺少类型或 ID 返回 None；
- 需要鉴权的员工探测时携带服务令牌；
- 探测成功结果按 endpoint 进程级缓存（TTL + 有界 LRU），失败不缓存；
- 旧 HITL 快照缺少 kind 时复用同一解析入口重建 runnable。
"""

from __future__ import annotations

from contextlib import asynccontextmanager
import httpx
import pytest
from agno.agent import RemoteAgent
from agno.os.routers.agents.schema import AgentResponse
from agno.os.routers.teams.schema import TeamResponse
from agno.os.routers.workflows.schema import WorkflowResponse
from agno.team import RemoteTeam
from agno.workflow import RemoteWorkflow

import agno.client.os as client_module
import digital_worker.resolver as resolver_module
from digital_worker.resolver import (
    AgnoRemoteTarget,
    build_remote_runnable,
    resolve_remote_target,
)
from schema.agent_info import AgentInfo


def _agent(endpoint: str = "http://remote", **overrides) -> AgentInfo:
    base = {
        "agent_id": "worker",
        "name": "worker",
        "version": "1",
        "endpoint": endpoint,
        "visible_scope": ["public"],
    }
    base.update(overrides)
    return AgentInfo(**base)


@asynccontextmanager
async def _mock_client(monkeypatch, handler):
    """用 MockTransport 替换 agno 默认异步客户端，并保证关闭连接。"""
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        monkeypatch.setattr(client_module, "get_default_async_client", lambda: client)
        yield client


@pytest.mark.asyncio
async def test_conforming_endpoint_skips_probe(monkeypatch):
    """URL 已声明类型时直接解析，不发起任何实体配置请求。"""
    calls: list[str] = []

    def handler(request):
        calls.append(request.url.path)
        return httpx.Response(500)

    async with _mock_client(monkeypatch, handler):
        target = await resolve_remote_target(
            _agent("https://host/api/teams/worker", agent_id="user-filled-name")
        )

    assert target == AgnoRemoteTarget(
        kind="team", base_url="https://host/api", remote_id="worker"
    )
    assert calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("kind", "payload"),
    [
        ("agent", {"id": "remote-worker", "filesystem": False}),
        ("agent", {"id": "remote-worker", "extra_messages": {}}),
        ("agent", {"id": "remote-worker", "system_message": {"markdown": True}}),
        ("team", {"id": "remote-worker", "members": []}),
        ("team", {"id": "remote-worker", "mode": "coordinate"}),
        ("workflow", {"id": "remote-worker", "steps": []}),
        ("workflow", {"id": "remote-worker", "workflow_agent": False}),
    ],
)
async def test_probe_detects_kind_from_response_shape(monkeypatch, kind, payload):
    """GET endpoint 后按响应顶层字段判定类型，remote_id 取响应中的 id。"""
    calls: list[str] = []

    def handler(request):
        calls.append(request.url.path)
        return httpx.Response(200, json=payload)

    async with _mock_client(monkeypatch, handler):
        target = await resolve_remote_target(_agent())

    assert target == AgnoRemoteTarget(
        kind=kind, base_url="http://remote", remote_id="remote-worker"
    )
    assert calls == ["/"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("kind", "response"),
    [
        ("agent", AgentResponse(id="remote-worker")),
        (
            "team",
            TeamResponse(id="remote-worker", mode="coordinate", members=[]),
        ),
        ("workflow", WorkflowResponse(id="remote-worker")),
    ],
)
async def test_probe_detects_real_agno_response_models(monkeypatch, kind, response):
    """用 agno 实际响应模型校验特征字段，避免手写 payload 与框架漂移。"""
    payload = response.model_dump(exclude_none=True)

    def handler(request):
        return httpx.Response(200, json=payload)

    async with _mock_client(monkeypatch, handler):
        target = await resolve_remote_target(_agent())

    assert target == AgnoRemoteTarget(
        kind=kind, base_url="http://remote", remote_id="remote-worker"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("kind", "payload"),
    [
        (
            "agent",
            {"id": "remote-worker", "is_factory": False, "is_component": False},
        ),
        (
            "agent",
            {
                "id": "remote-worker",
                "is_factory": False,
                "system_message": {"system_message": "hi"},
                "is_component": False,
            },
        ),
        (
            "team",
            {
                "id": "remote-worker",
                "members": [],
                "is_factory": False,
                "is_component": False,
            },
        ),
        (
            "team",
            {
                "id": "remote-worker",
                "mode": "coordinate",
                "members": [],
                "is_factory": False,
                "is_component": False,
            },
        ),
        (
            "workflow",
            {
                "id": "remote-worker",
                "workflow_agent": False,
                "is_factory": False,
                "is_component": False,
            },
        ),
        (
            "workflow",
            {
                "id": "remote-worker",
                "steps": [],
                "workflow_agent": False,
                "is_factory": False,
                "is_component": False,
            },
        ),
    ],
)
async def test_probe_detects_agno_2_6_response_shapes(monkeypatch, kind, payload):
    """agno 2.6.20 的实体响应没有 filesystem，用真实 2.6 dump 验证兜底规则。"""
    def handler(request):
        return httpx.Response(200, json=payload)

    async with _mock_client(monkeypatch, handler):
        target = await resolve_remote_target(_agent())

    assert target == AgnoRemoteTarget(
        kind=kind, base_url="http://remote", remote_id="remote-worker"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("endpoint", "kind", "payload", "expected_base_url"),
    [
        (
            "http://remote/remote-worker",
            "team",
            {"id": "remote-worker", "members": []},
            "http://remote",
        ),
        (
            "http://remote/agent/remote-worker",
            "agent",
            {"id": "remote-worker", "filesystem": False},
            "http://remote",
        ),
        (
            "http://remote/api/remote-worker",
            "team",
            {"id": "remote-worker", "members": []},
            "http://remote/api",
        ),
        (
            "http://remote/api/remote%20worker",
            "team",
            {"id": "remote worker", "members": []},
            "http://remote/api",
        ),
        (
            "http://remote/api",
            "workflow",
            {"id": "remote-worker", "steps": []},
            "http://remote/api",
        ),
    ],
)
async def test_probe_derives_base_url_from_endpoint(
    monkeypatch, endpoint, kind, payload, expected_base_url
):
    """路径末段是实体 ID 时剥离该段；裸 base_url 原样使用。"""
    def handler(request):
        return httpx.Response(200, json=payload)

    async with _mock_client(monkeypatch, handler):
        target = await resolve_remote_target(_agent(endpoint))

    assert target == AgnoRemoteTarget(
        kind=kind, base_url=expected_base_url, remote_id=payload["id"]
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"id": "remote-worker"},
        {"members": []},
        {"steps": []},
        {"id": "", "filesystem": False},
        {"id": 7, "filesystem": False},
    ],
)
async def test_probe_returns_none_when_kind_or_id_missing(monkeypatch, payload):
    """响应缺少类型特征或实体 ID 时返回 None，不猜测。"""
    def handler(request):
        return httpx.Response(200, json=payload)

    async with _mock_client(monkeypatch, handler):
        target = await resolve_remote_target(_agent())

    assert target is None


@pytest.mark.asyncio
async def test_probe_returns_none_on_404(monkeypatch):
    """endpoint 自身 404 视为探测不到，返回 None 而不是列表或默认类型。"""
    calls: list[str] = []

    def handler(request):
        calls.append(request.url.path)
        return httpx.Response(404)

    async with _mock_client(monkeypatch, handler):
        target = await resolve_remote_target(_agent())

    assert target is None
    assert calls == ["/"]


@pytest.mark.asyncio
async def test_probe_uses_get_only(monkeypatch):
    """类型探测只使用一次 GET endpoint，不使用 POST 或拼接类型路径。"""
    methods: list[str] = []

    def handler(request):
        methods.append(request.method)
        return httpx.Response(200, json={"id": "remote-worker", "members": []})

    async with _mock_client(monkeypatch, handler):
        target = await resolve_remote_target(_agent())

    assert target is not None
    assert methods == ["GET"]


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [401, 403, 405, 500])
async def test_probe_does_not_guess_on_non_404(monkeypatch, status):
    """鉴权、方法或服务端错误不能证明实体不存在，应上抛且不猜测类型。"""
    calls: list[str] = []

    def handler(request):
        calls.append(request.url.path)
        return httpx.Response(status)

    with pytest.raises(httpx.HTTPStatusError):
        async with _mock_client(monkeypatch, handler):
            await resolve_remote_target(_agent())

    assert calls == ["/"]


@pytest.mark.asyncio
async def test_probe_returns_none_on_non_json_response(monkeypatch):
    """200 但不是 JSON（如网关 HTML）无法判定类型，按探测不到处理。"""
    def handler(request):
        return httpx.Response(200, text="<html>not an entity config</html>")

    async with _mock_client(monkeypatch, handler):
        target = await resolve_remote_target(_agent())

    assert target is None


@pytest.mark.asyncio
async def test_probe_result_is_reused_across_calls(monkeypatch):
    """同一 endpoint 的探测结果进程级复用，第二次解析不再发起请求。

    对应"每次新建 DigitalWorker 调用 arun 都要重新探测"的场景：探测成功后，
    新建实例走同一解析入口即可直接命中缓存。
    """
    calls: list[str] = []

    def handler(request):
        calls.append(request.url.path)
        return httpx.Response(200, json={"id": "remote-worker", "members": []})

    async with _mock_client(monkeypatch, handler):
        first = await resolve_remote_target(_agent())
        second = await resolve_remote_target(_agent())

    assert first == second == AgnoRemoteTarget(
        kind="team", base_url="http://remote", remote_id="remote-worker"
    )
    assert calls == ["/"]


@pytest.mark.asyncio
async def test_probe_result_expires_after_ttl(monkeypatch):
    """缓存到期后重新探测，避免远端配置变更被长期钉住。"""
    calls: list[str] = []

    def handler(request):
        calls.append(request.url.path)
        return httpx.Response(200, json={"id": "remote-worker", "members": []})

    now = {"value": 1_000.0}
    monkeypatch.setattr(resolver_module, "monotonic", lambda: now["value"])

    async with _mock_client(monkeypatch, handler):
        await resolve_remote_target(_agent())
        now["value"] += resolver_module._PROBED_TARGET_TTL_SECONDS - 1
        await resolve_remote_target(_agent())
        now["value"] += 2
        await resolve_remote_target(_agent())

    assert calls == ["/", "/"]


@pytest.mark.asyncio
async def test_probe_failure_is_not_cached(monkeypatch):
    """探测不到目标时不写缓存，下次解析重新探测（保持既有失败重试语义）。"""
    calls: list[str] = []

    def handler(request):
        calls.append(request.url.path)
        return httpx.Response(404)

    async with _mock_client(monkeypatch, handler):
        first = await resolve_remote_target(_agent())
        second = await resolve_remote_target(_agent())

    assert first is None
    assert second is None
    assert calls == ["/", "/"]


@pytest.mark.asyncio
async def test_probe_uses_service_token_for_auth_worker(monkeypatch):
    """need_auth 员工探测时签发服务令牌并携带 Bearer 认证头。"""
    seen: dict[str, str | None] = {}

    class _Issuer:
        async def acquire_signing_key(self, agent_info):
            return "signing-key"

        def issue(self, agent_info, signing_key, user_id=None):
            return "service-token"

    monkeypatch.setattr(
        "digital_worker.jwt_token_issuer.get_jwt_issuer", lambda: _Issuer()
    )
    monkeypatch.setattr(
        "digital_worker.request_context.get_jwt_issuer", lambda: _Issuer()
    )

    def handler(request):
        seen["authorization"] = request.headers.get("authorization")
        return httpx.Response(200, json={"id": "worker", "filesystem": False})

    async with _mock_client(monkeypatch, handler):
        target = await resolve_remote_target(_agent(need_auth=True))

    assert target.kind == "agent"
    assert seen["authorization"] == "Bearer service-token"


def test_build_remote_runnable_maps_all_three_kinds():
    """单值目标按 kind 构造对应 Remote* 运行体。"""
    targets = [
        AgnoRemoteTarget(kind="agent", base_url="https://host", remote_id="worker"),
        AgnoRemoteTarget(kind="team", base_url="https://host", remote_id="worker"),
        AgnoRemoteTarget(kind="workflow", base_url="https://host", remote_id="worker"),
    ]
    runnables = [build_remote_runnable(target) for target in targets]

    assert isinstance(runnables[0], RemoteAgent)
    assert isinstance(runnables[1], RemoteTeam)
    assert isinstance(runnables[2], RemoteWorkflow)
