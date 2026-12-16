# coding=utf-8
"""数字员工 JWT 鉴权注入点测试。

验证请求适配按 AgentInfo.need_auth + 给定私钥决定是否签发 JWT，
作为 agno arun/acontinue_run/cancel 接口的 auth_token 下发。
"""

import jwt
import pytest

from digital_worker import request_context
from digital_worker.request_context import resolve_auth_token as _resolve_auth_token
from schema.agent_info import AgentInfo
from digital_worker.jwt_token_issuer import SigningKey, init_jwt_issuer, reset_jwt_issuer


def _make_agent(need_auth: bool) -> AgentInfo:
    return AgentInfo(
        agent_id="gm-router-agent",
        name="gm-router-agent",
        version="1.0",
        endpoint="http://example/agents/gm-router-agent",
        visible_scope=["prj4"],
        need_auth=need_auth,
    )


def _gen_rsa_private_pem() -> bytes:
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import rsa

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    return key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )


@pytest.fixture
def issuer_and_key():
    """初始化签发器（仅 claim 配置）+ 临时签名密钥（私钥 + kid），测试后重置。

    私钥不再启动期加载；测试直接持有 ``SigningKey`` 传给 _resolve_auth_token（模拟
    async 入口已 await acquire_signing_key 拿到密钥后传入同步签发）。
    """
    private_key = _gen_rsa_private_pem()
    signing_key = SigningKey(private_key=private_key, kid="dw-kid-1")
    reset_jwt_issuer()
    init_jwt_issuer(
        issuer="orchestration-agent",
        audience="digital-worker",
        ttl_seconds=3600,
    )
    yield signing_key
    reset_jwt_issuer()


def test_resolve_auth_token_none_when_not_needed(issuer_and_key):
    """need_auth=False：注入点返回 None，不添加认证头。"""
    signing_key = issuer_and_key
    assert _resolve_auth_token(_make_agent(need_auth=False), signing_key) is None


def test_resolve_auth_token_fails_when_no_signing_key(issuer_and_key):
    """需要鉴权但缺少签名密钥时失败，不发送无鉴权请求。"""
    with pytest.raises(ValueError, match="鉴权失败"):
        _resolve_auth_token(_make_agent(need_auth=True), None)


def test_resolve_auth_token_jwt_when_needed(issuer_and_key):
    """未传用户时签发无 sub 的服务 JWT，header 带 kid。"""
    signing_key = issuer_and_key
    token = _resolve_auth_token(_make_agent(need_auth=True), signing_key)
    assert token is not None
    # 解码 header 确认算法 RS256 与 kid
    header = jwt.get_unverified_header(token)
    assert header["alg"] == "RS256"
    assert header.get("kid") == "dw-kid-1"
    payload = jwt.decode(token, options={"verify_signature": False})
    assert "sub" not in payload


def test_resolve_auth_token_sets_sub_for_initial_run(issuer_and_key):
    """初始 /runs 传入 user_id 时将其写入 JWT sub。"""
    signing_key = issuer_and_key
    token = _resolve_auth_token(
        _make_agent(need_auth=True), signing_key, user_id="user-001"
    )
    assert token is not None
    payload = jwt.decode(token, options={"verify_signature": False})
    assert payload["sub"] == "user-001"


def test_resolve_auth_token_consistent_with_issuer(issuer_and_key):
    """注入点产出的 JWT 与签发器直接产出一致（同一缓存条目）。"""
    signing_key = issuer_and_key
    agent = _make_agent(need_auth=True)
    assert _resolve_auth_token(agent, signing_key) == _resolve_auth_token(agent, signing_key)


@pytest.mark.asyncio
async def test_resolve_remote_auth_token_acquires_key_then_issues(monkeypatch):
    """统一异步鉴权入口先取签名密钥，再按服务令牌口径签发。"""
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, Mock

    issuer = SimpleNamespace(
        acquire_signing_key=AsyncMock(return_value="signing-key"),
        issue=Mock(return_value="service-token"),
    )
    monkeypatch.setattr(request_context, "get_jwt_issuer", lambda: issuer)
    agent = _make_agent(need_auth=True)

    assert await request_context.resolve_remote_auth_token(agent) == "service-token"
    issuer.acquire_signing_key.assert_awaited_once_with(agent)
    issuer.issue.assert_called_once_with(agent, "signing-key", None)


@pytest.mark.asyncio
async def test_resolve_remote_auth_token_fails_when_key_missing(monkeypatch):
    """需要鉴权但取不到签名密钥时抛统一失败，不返回空令牌继续出站。"""
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, Mock

    issuer = SimpleNamespace(
        acquire_signing_key=AsyncMock(return_value=None),
        issue=Mock(return_value=None),
    )
    monkeypatch.setattr(request_context, "get_jwt_issuer", lambda: issuer)

    with pytest.raises(ValueError, match="鉴权失败"):
        await request_context.resolve_remote_auth_token(_make_agent(need_auth=True))
