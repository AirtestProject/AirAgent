"""组管理员「代发委托」JWT：签发、验签与校验。

独立于 DRF 默认 Token 的鉴权机制，仅 ``GenericAgnoTriggerView`` 消费；其它接口
仍走原 Token 认证，天然做到「只此接口能代发」。

Authorization 头方案：``JWT-Token <jwt>``（与 DRF 默认 ``Token`` 区分）。
"""
import logging
import time
from dataclasses import dataclass
from typing import Optional

from jose import jwt
from django.conf import settings
from django.contrib.auth.models import User

from agent.models import PlatformSigningKey
from agent.utils.signing import get_or_create_active_key, _decrypt_private_key
from api.models import AdminUser, GroupUser

logger = logging.getLogger(__name__)

# ── 委托 token 约定 ─────────────────────────────────────────────────────────
DELEGATION_TOKEN_MARKER = 'ai-platform:agno-generic-trigger-delegation'  # 专属标记
DELEGATION_TOKEN_SCOPE = 'delegate-trigger'
DELEGATION_TOKEN_TTL = 300  # 固定 5 分钟
DELEGATION_AUTH_SCHEME = 'JWT-Token'  # Authorization 头前缀


def sign_delegation_token(admin_username: str, target_email: str, group) -> tuple[str, int]:
    """组管理员为组内其他成员签发「代发委托」JWT（RS256，固定 5 分钟）。

    声明：iss=平台标识、sub=签发者（组管理员）、act=被代替人邮箱、group=项目名、
    scope=delegate-trigger、marker=专属标记、iat、exp。返回 (token, ttl)。
    """
    key = get_or_create_active_key(group)
    private_pem = _decrypt_private_key(key.private_key_encrypted)
    now = int(time.time())
    ttl = DELEGATION_TOKEN_TTL
    claims = {
        'iss': getattr(settings, 'TOKEN_ISSUER', 'qa-agent'),
        'sub': admin_username,
        'act': target_email,
        'group': group.name,
        'scope': DELEGATION_TOKEN_SCOPE,
        'marker': DELEGATION_TOKEN_MARKER,
        'iat': now,
        'exp': now + ttl,
    }
    token = jwt.encode(
        claims, private_pem.decode('utf-8'), algorithm='RS256',
        headers={'kid': key.kid},
    )
    return token, ttl


def verify_delegation_token(token: str) -> dict:
    """验签「代发委托」JWT，返回 claims。

    按 header.kid 反查 PlatformSigningKey 取公钥验签；``jwt.decode`` 会校验
    ``exp``（过期）与 ``iss``。签名/过期/未知 kid 均抛异常，调用方捕获后拒绝。
    """
    header = jwt.get_unverified_header(token)
    kid = header.get('kid')
    key = PlatformSigningKey.objects.filter(kid=kid).first()
    if key is None:
        raise ValueError(f'unknown kid: {kid}')
    return jwt.decode(
        token, key.public_key_pem, algorithms=['RS256'],
        issuer=getattr(settings, 'TOKEN_ISSUER', 'qa-agent'),
        options={'verify_aud': False},
    )


def extract_delegation_token(request) -> Optional[str]:
    """从 ``Authorization: JWT-Token <token>`` 提取 token；非此方案返回 None。"""
    auth_header = request.META.get('HTTP_AUTHORIZATION', '') or ''
    prefix = DELEGATION_AUTH_SCHEME + ' '
    if not auth_header.startswith(prefix):
        return None
    return auth_header[len(prefix):].strip()


@dataclass
class DelegationCheck:
    """委托 token 校验结果。

    status:
        - ``none``   非委托请求（无 JWT-Token 头），交回普通 Token 认证
        - ``ok``     校验通过，``target_user`` 为被代替人
        - ``reject`` 非法/越权，``reason`` 说明原因
    """
    status: str
    target_user: Optional[User] = None
    admin_username: str = ''
    target_email: str = ''
    reason: str = ''


def check_delegation_token(request, group_name: str) -> DelegationCheck:
    """校验请求携带的委托 token，返回 DelegationCheck。

    含：验签 → scope → 专属 marker → 项目绑定 → 签发者仍是组管理员 →
    被代替人存在且为组成员。任一不过即 reject。
    """
    token = extract_delegation_token(request)
    if token is None:
        return DelegationCheck(status='none')

    try:
        claims = verify_delegation_token(token)
    except Exception as e:
        return DelegationCheck(status='reject', reason=f'验签失败: {e}')

    admin_username = claims.get('sub') or ''
    target_email = claims.get('act') or ''

    def reject(reason: str) -> DelegationCheck:
        return DelegationCheck(
            status='reject', admin_username=admin_username,
            target_email=target_email, reason=reason)

    if claims.get('scope') != DELEGATION_TOKEN_SCOPE:
        return reject('token scope 非 delegate-trigger')

    # 专属标记：只有本流程签发的委托 token 才允许在此使用
    if claims.get('marker') != DELEGATION_TOKEN_MARKER:
        return reject('token marker 不匹配')

    # token 绑定的项目须与请求一致，防止跨组复用
    token_group = (claims.get('group') or '').lower()
    if token_group != (group_name or '').lower():
        return reject(f"token group '{token_group}' 与请求 '{group_name}' 不符")

    # 二次校验：签发者仍是该组管理员（防签发后权限被撤销）
    is_ga = GroupUser.objects.filter(
        username=admin_username, group__name=group_name, role='GA').exists()
    is_admin = AdminUser.objects.filter(username=admin_username).exists()
    if not (is_ga or is_admin):
        return reject(f'签发者 {admin_username} 已非 {group_name} 管理员')

    # 解析被代替人（邮箱优先，回退邮箱前缀作用户名）
    target_user = User.objects.filter(email=target_email).first()
    if target_user is None:
        target_user = User.objects.filter(
            username=target_email.split('@')[0]).first()
    if target_user is None:
        return reject(f'未找到被代替人 {target_email}')

    # 被代替人须是该组成员
    if not GroupUser.objects.filter(
            username=target_user.username, group__name=group_name).exists():
        return reject(f'被代替人 {target_user.username} 非 {group_name} 成员')

    return DelegationCheck(
        status='ok', target_user=target_user,
        admin_username=admin_username, target_email=target_email)
