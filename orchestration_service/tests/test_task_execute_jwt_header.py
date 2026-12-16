# coding=utf-8
"""验证 task_execute_tool 调用需要鉴权的数字员工时，真实 HTTP 请求头携带 JWT。

验证目标：通过 task_execute_tool → DigitalWorker.arun → stream_remote_run →
RemoteAgent.arun → AgentOSClient 的完整链路调用数字员工时，
最终落到 HTTP 请求头上的 ``Authorization: Bearer <JWT>`` 头存在且 JWT 内容正确
（RS256、kid、初始 /runs 的 sub 写真实用户）。

mock 策略：只替换最底层 httpx client（``agno.client.os.get_default_async_client``），
让「JWT 签发 → auth_token 参数 → agno _get_auth_headers 生成 Authorization 头 →
请求头随 HTTP 请求发出」整条链路真实执行，只有最后一行的"网络传输"被假 client
替换。假 client 会捕获 agno 实际发出的请求头，并返回伪造的 SSE 事件流
（RunStarted + RunCompleted）让远程调用正常完成。
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import os
from types import SimpleNamespace
from unittest.mock import patch

import jwt
import pytest
from cryptography.fernet import Fernet
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

from schema.agent_info import AgentInfo, AgentProto, DigitalWorkerSigningKey
from tools.task_tools import TaskToolkit
from digital_worker.jwt_token_issuer import (
    SigningKey,
    cache_signing_key,
    init_jwt_issuer,
    reset_jwt_issuer,
    reset_private_key_cache,
)

AGENT_ID = "dw-agent"
BASE_URL = "https://dw.example.com"
ENDPOINT = f"{BASE_URL}/agents/{AGENT_ID}"
REMOTE_RUN_ID = "run-remote-1"
USER_ID = "proj_user@example.com"


def _gen_rsa_private_pem() -> bytes:
    """生成 RS256 私钥 PEM。"""
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    return key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )


def _fernet() -> Fernet:
    """用与 digital_worker.jwt_token_issuer._get_fernet 相同的派生方式构造 Fernet 实例。

    两者都基于环境变量 ``DIGITAL_WORKER_FERNET_KEY`` 做 SHA-256 派生，保证测试
    里加密的私钥能被签发器成功解密。
    """
    key = os.getenv("DIGITAL_WORKER_FERNET_KEY")
    assert key, "DIGITAL_WORKER_FERNET_KEY 未设置"
    digest = hashlib.sha256(key.encode("utf-8")).digest()
    return Fernet(base64.urlsafe_b64encode(digest))


def _make_agent(
    *,
    need_auth: bool,
    signing_key: SigningKey | None = None,
) -> AgentInfo:
    """构造 need_auth 可控的数字员工 AgentInfo。

    ``need_auth=True`` 时携带用给定签名密钥 Fernet 加密后的私钥密文
    （kid=dw-kid-1），与真实"获取数字员工信息"接口返回的形态一致。
    """
    dw_signing_key = None
    if need_auth and signing_key is not None:
        encrypted = _fernet().encrypt(signing_key.private_key)
        dw_signing_key = DigitalWorkerSigningKey(
            kid=signing_key.kid,
            private_key_encrypted=encrypted.decode("utf-8"),
        )
    return AgentInfo(
        agent_id=AGENT_ID,
        name=AGENT_ID,
        description="远程数字员工",
        version="1.0.0",
        proto=AgentProto.AGNO,
        endpoint=ENDPOINT,
        visible_scope=["public"],
        need_auth=need_auth,
        signing_key=dw_signing_key,
    )


# ── 最底层 httpx client 的替身：捕获 agno 真实发出的请求头 ──


class _FakeResponse:
    """伪造的 httpx 响应：仅提供 raise_for_status 与 SSE 行迭代。"""

    def __init__(self, lines: list[str]) -> None:
        self._lines = lines

    def raise_for_status(self) -> None:
        return None

    def aiter_lines(self):
        async def _gen():
            for line in self._lines:
                yield line

        return _gen()


class _FakeStreamContext:
    """模拟 httpx.AsyncClient.stream 的 async context manager。"""

    def __init__(self, lines: list[str]) -> None:
        self._lines = lines

    async def __aenter__(self) -> _FakeResponse:
        return _FakeResponse(self._lines)

    async def __aexit__(self, *exc) -> bool:
        return False


class _FakeAsyncClient:
    """捕获 agno 发出的 POST 请求头，并返回伪造的 SSE 事件流。

    每次 ``stream(...)`` 把 (method, url, data, headers) 记入 ``captured``，
    让测试能断言真实请求头内容；响应流返回 RunStarted + RunCompleted，
    使远程调用按正常路径完成到 ``DigitalWorkerTerminalState(completed)``。
    """

    def __init__(self) -> None:
        self.captured: list[dict] = []

    def stream(self, method, url, *, data=None, headers=None, timeout=None):
        self.captured.append(
            {"method": method, "url": url, "data": data, "headers": headers}
        )
        lines = [
            "data: "
            + json.dumps(
                {"event": "RunStarted", "run_id": REMOTE_RUN_ID, "agent_id": AGENT_ID}
            ),
            "data: "
            + json.dumps(
                {
                    "event": "RunCompleted",
                    "run_id": REMOTE_RUN_ID,
                    "agent_id": AGENT_ID,
                    "content": "完成",
                }
            ),
        ]
        return _FakeStreamContext(lines)


@pytest.fixture
def jwt_env(monkeypatch):
    """初始化 JWT 签发器并设置 Fernet key，测试后重置全局状态。"""
    monkeypatch.setenv("DIGITAL_WORKER_FERNET_KEY", "integration-test-master-key")
    reset_jwt_issuer()
    reset_private_key_cache()
    init_jwt_issuer(
        issuer="orchestration-agent",
        audience="digital-worker",
        ttl_seconds=3600,
    )
    yield
    reset_jwt_issuer()
    reset_private_key_cache()


def _drive_task_execute_tool(
    agent: AgentInfo,
    signing_key: SigningKey | None,
    fake_client: _FakeAsyncClient,
) -> list[str]:
    """驱动 task_execute_tool 完整跑一遍远程数字员工调用，返回其 yield 的文本。

    ``_session_agents`` 里存 ``to_internal_state()`` 的 dict（不含 signing_key，
    exclude=True），与真实编排路径一致；需要鉴权时在协程内预写请求级
    sidecar 缓存（模拟 ``_prepare_session_agents`` 的预解密行为），使
    ``acquire_signing_key`` 命中缓存签发 JWT。
    """
    session_state = {
        "_session_agents": {AGENT_ID: agent.to_internal_state()},
        "_session_extra_data": {"real_user_id": USER_ID},
        "task_toolkit_state": {
            "plan_id": "plan_1",
            "plan_steps": [
                {
                    "step_id": "step_1",
                    "description": "测试任务",
                    "candidate_agent_ids": [AGENT_ID],
                    "agent_id": AGENT_ID,
                    "status": "pending",
                    "depends_on": [],
                }
            ],
        },
        "trace_id": "trace_1",
        "real_user_id": USER_ID,
    }
    run_context = SimpleNamespace(
        run_id="run_1",
        session_id="sess_1",
        user_id=USER_ID,
        session_state=session_state,
    )
    toolkit = TaskToolkit(agent_store=None)

    async def _drive():
        if signing_key is not None:
            cache_signing_key(AGENT_ID, signing_key)
        texts = []
        async for item in toolkit.task_execute_tool(
            step_id="step_1",
            instruction="执行测试任务",
            run_context=run_context,
        ):
            if isinstance(item, str):
                texts.append(item)
        return texts

    with patch("agno.client.os.get_default_async_client", return_value=fake_client):
        return asyncio.run(_drive())


def test_task_execute_tool_sends_jwt_header_when_need_auth(jwt_env):
    """need_auth=True：真实 HTTP 请求头携带 Authorization: Bearer <JWT>。"""
    signing_key = SigningKey(
        private_key=_gen_rsa_private_pem(), kid="dw-kid-1"
    )
    fake_client = _FakeAsyncClient()
    texts = _drive_task_execute_tool(
        _make_agent(need_auth=True, signing_key=signing_key),
        signing_key,
        fake_client,
    )

    # 远程调用正常完成（SSE 被正确消费，未 mock 掉执行链路）
    assert any("步骤执行完成" in text for text in texts), texts

    assert len(fake_client.captured) == 1
    request = fake_client.captured[0]
    # 确认请求确实发往数字员工端点
    assert request["method"] == "POST"
    assert request["url"].endswith(f"/agents/{AGENT_ID}/runs")

    headers = request["headers"] or {}
    auth_value = headers.get("Authorization")
    assert auth_value is not None, "请求头缺少 Authorization"
    assert auth_value.startswith("Bearer "), f"Authorization 头格式错误: {auth_value}"

    token = auth_value[len("Bearer "):]
    header = jwt.get_unverified_header(token)
    assert header["alg"] == "RS256"
    assert header.get("kid") == "dw-kid-1"
    payload = jwt.decode(token, options={"verify_signature": False})
    # 初始 /runs 路径把请求用户写入 JWT sub
    assert payload.get("sub") == USER_ID
    assert payload.get("aud") == "digital-worker"


def test_task_execute_tool_no_auth_header_when_no_auth_needed(jwt_env):
    """need_auth=False：请求头不携带 Authorization（不添加认证头）。"""
    fake_client = _FakeAsyncClient()
    texts = _drive_task_execute_tool(
        _make_agent(need_auth=False),
        None,
        fake_client,
    )

    assert any("步骤执行完成" in text for text in texts), texts
    assert len(fake_client.captured) == 1
    headers = fake_client.captured[0]["headers"] or {}
    assert "Authorization" not in headers


class _StubAgentStore:
    """最小 agent_store 替身：按 agent_id 返回完整 AgentInfo（含 signing_key）。"""

    def __init__(self, agent: AgentInfo) -> None:
        self._agent = agent

    async def get(self, agent_id: str) -> AgentInfo | None:
        if agent_id == self._agent.agent_id:
            return self._agent
        return None


def _drive_task_execute_tool_reload_from_store(
    agent: AgentInfo,
    fake_client: _FakeAsyncClient,
) -> list[str]:
    """驱动 task_execute_tool，但**不预写**请求级私钥缓存。

    模拟 workflow continue/resume 场景：agno 从暂停步骤（loop_execute）恢复执行，
    不会重跑 ``_prepare_session_agents``，新请求的 ContextVar 缓存为空。此时
    ``_session_agents`` 里的序列化态（不含 signing_key）无法解密私钥，修复后
    ``task_execute_tool`` 会回退从 agent_store 重载完整 AgentInfo（含 signing_key）。
    """
    session_state = {
        "_session_agents": {AGENT_ID: agent.to_internal_state()},
        "_session_extra_data": {"real_user_id": USER_ID},
        "task_toolkit_state": {
            "plan_id": "plan_1",
            "plan_steps": [
                {
                    "step_id": "step_1",
                    "description": "测试任务",
                    "candidate_agent_ids": [AGENT_ID],
                    "agent_id": AGENT_ID,
                    "status": "pending",
                    "depends_on": [],
                }
            ],
        },
        "trace_id": "trace_1",
        "real_user_id": USER_ID,
    }
    run_context = SimpleNamespace(
        run_id="run_1",
        session_id="sess_1",
        user_id=USER_ID,
        session_state=session_state,
    )
    toolkit = TaskToolkit(agent_store=_StubAgentStore(agent))

    async def _drive():
        texts = []
        async for item in toolkit.task_execute_tool(
            step_id="step_1",
            instruction="执行测试任务",
            run_context=run_context,
        ):
            if isinstance(item, str):
                texts.append(item)
        return texts

    with patch("agno.client.os.get_default_async_client", return_value=fake_client):
        return asyncio.run(_drive())


def test_task_execute_tool_reloads_signing_key_from_store_when_cache_missing(jwt_env):
    """continue 场景（无请求级缓存）：从 agent_store 重载私钥并签发 JWT。"""
    signing_key = SigningKey(
        private_key=_gen_rsa_private_pem(), kid="dw-kid-1"
    )
    fake_client = _FakeAsyncClient()
    texts = _drive_task_execute_tool_reload_from_store(
        _make_agent(need_auth=True, signing_key=signing_key),
        fake_client,
    )

    assert any("步骤执行完成" in text for text in texts), texts
    assert len(fake_client.captured) == 1
    headers = fake_client.captured[0]["headers"] or {}
    auth_value = headers.get("Authorization")
    assert auth_value is not None, "请求头缺少 Authorization（store 重载失败）"
    assert auth_value.startswith("Bearer ")

    token = auth_value[len("Bearer "):]
    header = jwt.get_unverified_header(token)
    assert header["alg"] == "RS256"
    assert header.get("kid") == "dw-kid-1"
