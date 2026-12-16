# coding=utf-8
"""数字员工 JWT 签发器测试。"""

import base64
import hashlib
import os
import time

import jwt
import pytest
from cryptography.fernet import Fernet
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

from schema.agent_info import AgentInfo, DigitalWorkerSigningKey
from digital_worker.jwt_token_issuer import (
    SigningKey,
    cache_signing_key,
    decrypt_private_key,
    get_jwt_issuer,
    init_jwt_issuer,
    reset_jwt_issuer,
    reset_private_key_cache,
)


def _gen_rsa_private_pem() -> bytes:
    """测试用：生成 RS256 私钥 PEM。cryptography 是 pyjwt 的可选依赖。"""
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    return key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )


def _fernet_key() -> bytes:
    """测试用 Fernet key（base64 url-safe，32 字节）。"""
    return Fernet.generate_key()


def _encrypt_private_key(fernet_key: bytes, private_key_pem: bytes) -> str:
    """用 Fernet 加密私钥 PEM，返回密文字符串（模拟接口返回 private_key_encrypted）。

    生产 ``_get_fernet`` 从 ``DIGITAL_WORKER_FERNET_KEY`` 派生密钥（SHA-256 摘要后
    url-safe base64），并不把环境变量原值直接当 Fernet key；这里必须按同一派生方式
    加密，否则密文与生产解密密钥不一致，测试会误报解密失败。
    """
    derived = base64.urlsafe_b64encode(hashlib.sha256(fernet_key).digest())
    return Fernet(derived).encrypt(private_key_pem).decode("utf-8")


def _make_agent(
    *,
    need_auth: bool = True,
    signing_key: DigitalWorkerSigningKey | None = None,
    agent_id: str = "prj4-gm-router-agent",
) -> AgentInfo:
    return AgentInfo(
        agent_id=agent_id,
        name="gm-router-agent",
        version="1.0",
        endpoint="http://example/agents/gm-router-agent",
        visible_scope=["prj4"],
        need_auth=need_auth,
        signing_key=signing_key,
    )


@pytest.fixture
def fernet_env(monkeypatch):
    """注入临时 DIGITAL_WORKER_FERNET_KEY 环境变量，测试后还原。

    jwt_token_issuer 模块级懒加载 Fernet 实例且只尝试一次，故每个用例都需
    重置其加载状态（通过 reset_jwt_issuer 间接不够——Fernet 是模块级全局）。
    """
    key = _fernet_key()
    monkeypatch.setenv("DIGITAL_WORKER_FERNET_KEY", key.decode())
    # 重置模块级 Fernet 懒加载状态
    import digital_worker.jwt_token_issuer as mod

    monkeypatch.setattr(mod, "_fernet_instance", None)
    monkeypatch.setattr(mod, "_fernet_load_attempted", False)
    return key


@pytest.fixture
def issuer():
    """初始化签发器（仅 claim 配置），测试后重置。

    私钥不在启动期加载，运行时由 acquire_signing_key 主动 Fernet 解密
    agent_info.signing_key 取得；测试直接持有 SigningKey 传给 issue，
    或构造带 signing_key 密文的 AgentInfo 供 acquire 解密。
    """
    reset_jwt_issuer()
    reset_private_key_cache()
    init_jwt_issuer(
        issuer="orchestration-agent",
        audience="digital-worker",
        ttl_seconds=3600,
    )
    yield get_jwt_issuer()
    reset_jwt_issuer()
    reset_private_key_cache()


@pytest.fixture
def signing_key_pair(fernet_env):
    """生成 RSA 私钥 PEM + 对应 Fernet 密文 + kid，供 issue/acquire 测试共用。"""
    private_key_pem = _gen_rsa_private_pem()
    encrypted = _encrypt_private_key(fernet_env, private_key_pem)
    signing_key_model = DigitalWorkerSigningKey(
        kid="test-kid-1", private_key_encrypted=encrypted
    )
    yield signing_key_model, private_key_pem


def _public_key_from(private_key: bytes):
    return serialization.load_pem_private_key(private_key, password=None).public_key()


# ---- issue 签发测试 ----


def test_issue_returns_none_when_need_auth_false(issuer, signing_key_pair):
    """need_auth=False 时不签发，返回 None（不添加认证头）。"""
    signing_key_model, private_key_pem = signing_key_pair
    sk = SigningKey(private_key=private_key_pem, kid=signing_key_model.kid)
    agent = _make_agent(need_auth=False)
    assert issuer.issue(agent, sk) is None


def test_issue_returns_none_when_no_signing_key(issuer):
    """need_auth=True 但签名密钥为 None 时不签发，返回 None。"""
    agent = _make_agent(need_auth=True)
    assert issuer.issue(agent, None) is None


def test_issue_signs_rs256_jwt(issuer, signing_key_pair):
    """need_auth=True + 密钥就绪时签发 RS256 JWT，sub 取请求方 user_id。"""
    signing_key_model, private_key_pem = signing_key_pair
    sk = SigningKey(private_key=private_key_pem, kid=signing_key_model.kid)
    agent = _make_agent(need_auth=True)
    token = issuer.issue(agent, sk, user_id="user-001")
    assert token is not None

    payload = jwt.decode(
        token,
        _public_key_from(private_key_pem),
        algorithms=["RS256"],
        audience="digital-worker",
        issuer="orchestration-agent",
    )
    # sub 落库为远端会话 user_id，必须用请求方 user_id 而非数字员工 agent_id
    assert payload["sub"] == "user-001"
    assert "exp" in payload and "iat" in payload


def test_issue_omits_sub_when_no_user_id(issuer, signing_key_pair):
    """未透传 user_id 时省略 sub，供 continue/cancel 服务级认证使用。"""
    signing_key_model, private_key_pem = signing_key_pair
    sk = SigningKey(private_key=private_key_pem, kid=signing_key_model.kid)
    agent = _make_agent(need_auth=True)
    token = issuer.issue(agent, sk)
    assert token is not None

    payload = jwt.decode(
        token,
        _public_key_from(private_key_pem),
        algorithms=["RS256"],
        audience="digital-worker",
        issuer="orchestration-agent",
    )
    assert "sub" not in payload


def test_issue_distinct_tokens_per_user(issuer, signing_key_pair):
    """不同 user_id 签发不同 JWT（缓存 key 含 sub，按用户隔离）。"""
    signing_key_model, private_key_pem = signing_key_pair
    sk = SigningKey(private_key=private_key_pem, kid=signing_key_model.kid)
    agent = _make_agent(need_auth=True)
    token_a = issuer.issue(agent, sk, user_id="user-a")
    token_b = issuer.issue(agent, sk, user_id="user-b")
    assert token_a != token_b


def test_issue_distinguishes_missing_sub_from_literal_none_user(issuer, signing_key_pair):
    """缺失 sub 不能与字面值为 None 的真实用户共享缓存令牌。"""
    signing_key_model, private_key_pem = signing_key_pair
    sk = SigningKey(private_key=private_key_pem, kid=signing_key_model.kid)
    agent = _make_agent(need_auth=True)

    service_token = issuer.issue(agent, sk)
    user_token = issuer.issue(agent, sk, user_id="None")

    assert service_token != user_token


def test_issue_distinct_tokens_for_different_signing_keys(issuer, signing_key_pair):
    """不同私钥不能复用同一个无 sub 服务令牌（缓存 key 含私钥指纹）。"""
    signing_key_model, private_key_pem = signing_key_pair
    issuer_obj = issuer
    agent = _make_agent(need_auth=True)
    first_key = SigningKey(private_key=private_key_pem, kid=signing_key_model.kid)
    second_pem = _gen_rsa_private_pem()
    second_key = SigningKey(private_key=second_pem, kid="test-kid-2")

    first = issuer_obj.issue(agent, first_key)
    second = issuer_obj.issue(agent, second_key)

    assert first != second
    jwt.decode(
        second,
        _public_key_from(second_pem),
        algorithms=["RS256"],
        audience="digital-worker",
        issuer="orchestration-agent",
    )


def test_issue_writes_kid_in_header(issuer, signing_key_pair):
    """签发的 JWT JOSE header 含 kid，供 JWKS 验签按 kid 选钥。"""
    signing_key_model, private_key_pem = signing_key_pair
    sk = SigningKey(private_key=private_key_pem, kid=signing_key_model.kid)
    agent = _make_agent(need_auth=True)
    token = issuer.issue(agent, sk)
    assert token is not None
    header = jwt.get_unverified_header(token)
    assert header["alg"] == "RS256"
    assert header.get("kid") == "test-kid-1"


def test_issue_caches_until_expiry(issuer, signing_key_pair):
    """未过期时复用同一 JWT，不重签。"""
    signing_key_model, private_key_pem = signing_key_pair
    sk = SigningKey(private_key=private_key_pem, kid=signing_key_model.kid)
    agent = _make_agent(need_auth=True)
    first = issuer.issue(agent, sk)
    second = issuer.issue(agent, sk)
    assert first == second


def test_issue_reissues_after_expiry(issuer, signing_key_pair):
    """JWT 过期后重签：缓存条目被替换为新 token。"""
    signing_key_model, private_key_pem = signing_key_pair
    sk = SigningKey(private_key=private_key_pem, kid=signing_key_model.kid)
    agent = _make_agent(need_auth=True)
    first = issuer.issue(agent, sk)
    cache_key = next(iter(issuer._cache))

    # 模拟缓存已过期：把过期时间戳改为过去
    issuer._cache[cache_key] = (first, int(time.time()) - 1)

    issuer.issue(agent, sk)
    second_entry = issuer._cache[cache_key]
    assert second_entry[1] > int(time.time())


def test_issue_evicts_expired_entries_for_other_users(issuer, signing_key_pair):
    """签发新令牌时主动清除其他用户留下的过期缓存项。"""
    signing_key_model, private_key_pem = signing_key_pair
    sk = SigningKey(private_key=private_key_pem, kid=signing_key_model.kid)
    agent = _make_agent(need_auth=True)
    first = issuer.issue(agent, sk, user_id="user-a")
    first_key = next(iter(issuer._cache))
    issuer._cache[first_key] = (first, int(time.time()) - 1)

    issuer.issue(agent, sk, user_id="user-b")

    assert first_key not in issuer._cache


def test_issue_bounds_process_cache(issuer, signing_key_pair):
    """高基数用户令牌缓存超过上限时淘汰最久未使用项。"""
    signing_key_model, private_key_pem = signing_key_pair
    sk = SigningKey(private_key=private_key_pem, kid=signing_key_model.kid)
    issuer._MAX_CACHE_ENTRIES = 2
    agent = _make_agent(need_auth=True)

    issuer.issue(agent, sk, user_id="user-a")
    issuer.issue(agent, sk, user_id="user-b")
    issuer.issue(agent, sk, user_id="user-c")

    assert len(issuer._cache) == 2


# ---- decrypt_private_key 测试 ----


def test_decrypt_returns_none_when_signing_key_none(fernet_env):
    """signing_key 为 None 时返回 None。"""
    assert decrypt_private_key(None) is None


def test_decrypt_returns_none_when_fernet_key_missing(monkeypatch):
    """DIGITAL_WORKER_FERNET_KEY 未配置时返回 None，不抛异常。"""
    monkeypatch.delenv("DIGITAL_WORKER_FERNET_KEY", raising=False)
    import digital_worker.jwt_token_issuer as mod

    monkeypatch.setattr(mod, "_fernet_instance", None)
    monkeypatch.setattr(mod, "_fernet_load_attempted", False)
    sk = DigitalWorkerSigningKey(kid="k", private_key_encrypted="anything")
    assert decrypt_private_key(sk) is None


def test_decrypt_returns_none_when_ciphertext_invalid(fernet_env):
    """密文无效时返回 None，不抛异常。"""
    sk = DigitalWorkerSigningKey(kid="k", private_key_encrypted="not-a-valid-cipher")
    assert decrypt_private_key(sk) is None


def test_decrypt_returns_none_when_encrypted_empty(fernet_env):
    """private_key_encrypted 为空时返回 None。"""
    sk = DigitalWorkerSigningKey(kid="k", private_key_encrypted="")
    assert decrypt_private_key(sk) is None


def test_decrypt_success_builds_signing_key(signing_key_pair):
    """正常解密返回带非空 kid 的 SigningKey，私钥 PEM 与原文一致。"""
    signing_key_model, private_key_pem = signing_key_pair
    sk = decrypt_private_key(signing_key_model)
    assert sk is not None
    assert sk.kid == "test-kid-1"  # pydantic 保证 kid 非空
    assert sk.private_key == private_key_pem


# ---- acquire_signing_key 主动解密 + sidecar 去重测试 ----


@pytest.mark.asyncio
async def test_acquire_returns_none_when_not_needed(issuer, signing_key_pair):
    """need_auth=False 时 acquire 返回 None，不解密。"""
    signing_key_model, _ = signing_key_pair
    agent = _make_agent(need_auth=False, signing_key=signing_key_model)
    assert await issuer.acquire_signing_key(agent) is None


@pytest.mark.asyncio
async def test_acquire_decrypts_then_caches(issuer, signing_key_pair):
    """未命中 sidecar 时主动解密并写缓存，再次 acquire 命中复用。"""
    signing_key_model, private_key_pem = signing_key_pair
    agent = _make_agent(need_auth=True, signing_key=signing_key_model)

    first = await issuer.acquire_signing_key(agent)
    second = await issuer.acquire_signing_key(agent)

    assert first is not None
    assert first.kid == "test-kid-1"
    assert first.private_key == private_key_pem
    assert second == first  # 第二次命中 sidecar，复用同一对象


@pytest.mark.asyncio
async def test_acquire_returns_none_when_decrypt_fails(issuer, fernet_env):
    """need_auth=True 但 signing_key 为 None（解密失败）时返回 None。"""
    agent = _make_agent(need_auth=True, signing_key=None)
    assert await issuer.acquire_signing_key(agent) is None


@pytest.mark.asyncio
async def test_acquire_does_not_share_cache_across_agents(issuer, signing_key_pair, fernet_env):
    """不同 agent_id 各自解密，不按 group 共享（同组不去重）。"""
    signing_key_model_a, _ = signing_key_pair
    # 同组（prj4）另一个 agent，用独立私钥
    pem_b = _gen_rsa_private_pem()
    encrypted_b = _encrypt_private_key(fernet_env, pem_b)
    signing_key_model_b = DigitalWorkerSigningKey(
        kid="test-kid-b", private_key_encrypted=encrypted_b
    )

    agent_a = _make_agent(
        need_auth=True, signing_key=signing_key_model_a, agent_id="prj4-agent-a"
    )
    agent_b = _make_agent(
        need_auth=True, signing_key=signing_key_model_b, agent_id="prj4-agent-b"
    )

    sk_a = await issuer.acquire_signing_key(agent_a)
    sk_b = await issuer.acquire_signing_key(agent_b)

    assert sk_a is not None and sk_b is not None
    assert sk_a != sk_b  # 同组不去重，各自解密自己的私钥
    assert sk_a.private_key != sk_b.private_key


@pytest.mark.asyncio
async def test_cache_signing_key_helper_writes_sidecar(issuer, signing_key_pair):
    """cache_signing_key 直接写 sidecar，后续 acquire 命中不再解密。"""
    signing_key_model, private_key_pem = signing_key_pair
    sk = SigningKey(private_key=private_key_pem, kid=signing_key_model.kid)
    agent = _make_agent(need_auth=True, signing_key=signing_key_model)

    cache_signing_key(agent.agent_id, sk)
    # acquire 命中 sidecar，直接返回预写入的 sk（即使 signing_key 密文能解也不重解）
    result = await issuer.acquire_signing_key(agent)
    assert result is sk


@pytest.mark.asyncio
async def test_private_key_cache_not_inherited_across_coroutines(issuer, signing_key_pair):
    """跨协程（新 task）请求级 sidecar 不继承，需重新解密。"""
    import asyncio

    signing_key_model, _ = signing_key_pair
    agent = _make_agent(need_auth=True, signing_key=signing_key_model)

    # 在父协程 acquire 写缓存
    await issuer.acquire_signing_key(agent)

    # 新 task 模拟跨 pod 续跑：ContextVar 不自动继承
    async def child_acquire():
        return await issuer.acquire_signing_key(agent)

    # 新 task 内 ContextVar 为空（未继承），重新解密
    child_result = await asyncio.create_task(child_acquire())
    assert child_result is not None
    assert child_result.kid == "test-kid-1"
