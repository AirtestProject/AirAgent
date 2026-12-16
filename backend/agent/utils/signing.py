"""平台任务下发令牌（RS256 JWT）签名密钥工具。

职责：
- 生成 / 读取 active RSA 密钥对（惰性生成）
- 用主密钥（Fernet）加解密数据库中的私钥 PEM
- 签发下发任务的 RS256 JWT
- 构造公钥 JWKS

密钥所有权模型（三种并存）：
- 个人密钥：``owner`` 非空，同一 owner 下 ``name`` 唯一；DigitalWorker 可通过
  ``signing_key`` 外键显式绑定。
- 项目组密钥：``owner`` 为空、``group`` 非空，按组隔离（历史行为）。
- 全局默认：``owner`` 与 ``group`` 均为空，供无归属的数字员工回退使用。

签发时的密钥选取顺序（``sign_task_token``）：
1. ``worker.signing_key``（显式绑定优先，即便 ``is_active=False`` 也照用）
2. ``worker.group`` 的 active 密钥（组级回退）
3. 全局 active 密钥（惰性生成）

主密钥来源：settings.TOKEN_SIGNING_MASTER_KEY，缺省回退 SECRET_KEY 派生。
明文私钥仅在内存解密使用，绝不落库、不写日志。
"""

import base64
import hashlib
import logging
import time
import uuid

from cryptography.fernet import Fernet
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from jose import jwt

from django.conf import settings
from agent.models import PlatformSigningKey

logger = logging.getLogger(__name__)


def _fernet() -> Fernet:
    """由主密钥派生 32 字节 Fernet key。主密钥缺失时报错，绝不明文存私钥。"""
    master = getattr(settings, 'TOKEN_SIGNING_MASTER_KEY', '') or ''
    if not master:
        master = getattr(settings, 'SECRET_KEY', '') or ''
    if not master:
        raise RuntimeError('TOKEN_SIGNING_MASTER_KEY / SECRET_KEY 均缺失，无法加解密签名私钥')
    digest = hashlib.sha256(master.encode('utf-8')).digest()
    return Fernet(base64.urlsafe_b64encode(digest))


def _encrypt_private_key(pem: bytes) -> str:
    return _fernet().encrypt(pem).decode('utf-8')


def _decrypt_private_key(ciphertext: str) -> bytes:
    return _fernet().decrypt(ciphertext.encode('utf-8'))


def build_keypair(group=None) -> PlatformSigningKey:
    """构造一对 RSA 密钥对（私钥加密）但**不落库**，返回未保存的实例，供批量 bulk_create。"""
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    private_pem = private_key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )
    public_pem = private_key.public_key().public_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PublicFormat.SubjectPublicKeyInfo,
    )
    return PlatformSigningKey(
        kid=uuid.uuid4().hex,
        group=group,
        private_key_encrypted=_encrypt_private_key(private_pem),
        public_key_pem=public_pem.decode('utf-8'),
        is_active=True,
    )


def generate_keypair(group=None) -> PlatformSigningKey:
    """为指定项目组（group=None 表示全局默认）生成一对 RSA 密钥对并入库（私钥加密）。"""
    key = build_keypair(group)
    key.save()
    logger.info('[Signing] 生成新签名密钥对 kid=%s group=%s',
                key.kid, group.name if group else 'global')
    return key


def get_or_create_active_key(group=None) -> PlatformSigningKey:
    """读取指定组当前 active 密钥对，不存在则惰性生成。group=None 为全局默认。"""
    key = PlatformSigningKey.objects.filter(
        group=group, is_active=True).order_by('-created_at').first()
    if key is None:
        key = generate_keypair(group)
    return key


def _b64url_uint(n: int) -> str:
    raw = n.to_bytes((n.bit_length() + 7) // 8, 'big')
    return base64.urlsafe_b64encode(raw).rstrip(b'=').decode('ascii')


def public_key_to_jwks(key: PlatformSigningKey) -> dict:
    """将一条密钥记录的公钥转为 JWKS 条目（kty/n/e/kid/use/alg）。"""
    public_key = serialization.load_pem_public_key(key.public_key_pem.encode('utf-8'))
    numbers = public_key.public_numbers()
    return {
        'kty': 'RSA',
        'use': 'sig',
        'alg': 'RS256',
        'kid': key.kid,
        'n': _b64url_uint(numbers.n),
        'e': _b64url_uint(numbers.e),
    }


def resolve_signing_key(worker) -> PlatformSigningKey:
    """按选取顺序返回用于签发的密钥：显式绑定 → 组 active → 全局 active。"""
    explicit = getattr(worker, 'signing_key', None)
    if explicit is not None:
        return explicit
    group = getattr(worker, 'group', None)
    if group is None:
        logger.warning('[Signing] 数字员工 %s 无所属组，回退全局默认签名密钥',
                       getattr(worker, 'name', '') or '?')
    return get_or_create_active_key(group)


def sign_task_token(worker) -> str:
    """RS256 签发下发任务的 JWT。

    密钥选取顺序：``worker.signing_key`` → ``worker.group`` 的 active → 全局 active。
    显式绑定的密钥即使 ``is_active=False`` 也照用（用于兼容历史下发）。

    声明：iss=平台标识、sub=数字员工 name、group=组名、iat、exp（短有效期）；header 含 kid。
    明文私钥仅在此内存解密使用，不写日志。
    """
    key = resolve_signing_key(worker)
    group = getattr(worker, 'group', None)
    private_pem = _decrypt_private_key(key.private_key_encrypted)
    now = int(time.time())
    ttl = int(getattr(settings, 'TOKEN_TTL_SECONDS', 300))
    claims = {
        'iss': getattr(settings, 'TOKEN_ISSUER', 'ai-platform'),
        'sub': getattr(worker, 'name', '') or '',
        'group': group.name if group else '',
        # AgentOS RBAC 所需 scopes：读取 + 运行 agent
        'scopes': ['agents:read', 'agents:run'],
        'iat': now,
        'exp': now + ttl,
    }
    return jwt.encode(
        claims, private_pem.decode('utf-8'), algorithm='RS256',
        headers={'kid': key.kid},
    )


def build_auth_header(worker) -> dict:
    """构造下发数字员工请求的 Authorization 头。

    仅当 worker.auth_enabled 时用平台签发的 RS256 JWT；未开启鉴权或签发失败时
    返回空 dict（不再回退静态 agent_token，该字段已废弃）。
    """
    if getattr(worker, 'auth_enabled', False):
        try:
            token = sign_task_token(worker)
            return {'Authorization': f'Bearer {token}'}
        except Exception as exc:  # noqa: BLE001 - 签发失败不再降级到静态 token
            logger.warning('[Signing] JWT 签发失败: %s', exc)
    return {}
