# coding=utf-8
"""数字员工 JWT 鉴权签发器。

数字员工（AgentOS 部署）可配置要求 ``Authorization``，平台统一采用 JWT(RS256)。
编排方为每个 ``need_auth=True`` 的数字员工签发 JWT，经 agno 标准接口
（``arun`` / ``acontinue_run`` / cancel）的 ``auth_token`` 参数下发，由 agno
内部生成 ``Authorization: Bearer <jwt>`` 头。

私钥获取与缓存（核心设计）：
- 私钥 + kid **随"获取数字员工信息"接口一并返回**，挂在 ``AgentInfo.signing_key``
  （``DigitalWorkerSigningKey``：``kid`` + ``private_key_encrypted`` Fernet 密文），
  ``exclude=True`` 保证不进任何序列化态（不落库、不进 session_state / step 输出）。
- 解密逻辑集中在 ``decrypt_private_key(signing_key)``：用 Fernet 解密
  ``private_key_encrypted`` 得到 RS256 私钥 PEM，``kid`` 取自 ``signing_key.kid``
  （pydantic ``kid: str`` 非可选，保证非空）。Fernet key 从环境变量
  ``DIGITAL_WORKER_FERNET_KEY`` 读取，不进 ``Configuration`` 序列化/日志。
- ``acquire_signing_key`` **主动解密**：命中请求级 sidecar 直接返回，未命中调
  ``decrypt_private_key`` 解密、写 sidecar、返回。这是 run / continue HITL / cancel
  所有鉴权路径统一的解密入口——各路径只需在请求前 ``await acquire_signing_key``，
  无需各自插解密步骤。``_prepare_session_agents`` 在编排前预解密写 sidecar，使本轮
  后续命中免重复解密（性能优化，非唯一解密点）。
- 请求级 sidecar ``_PRIVATE_KEY_CACHE``（ContextVar，``dict[agent_id -> SigningKey]``）：
  在协程链路内透传、协程结束自动回收，天然"仅当前请求"，跨请求不复用（数字员工
  私钥可被轮换，跨请求复用有使用旧私钥风险）。按 ``agent_id`` 索引，同组不去重。
- 解密失败（``signing_key`` 为 None / 密文缺失 / Fernet key 未配置 / 密文无效）
  返回 ``None``，由调用路径按"失败终止"处理（``_prepare_session_agents`` 上报
  FAILED 终态终止 run；continue 终止该远程调用；cancel 只记录日志并跳过远端通知），
  不降级发出不带 token 的请求。
- 第二层缓存：签发器进程内存已签发的 JWT（按 ``exp`` 短期复用，避免 cancel/续跑
  多次重复签发）。

issue 拆两步（适配 agno 同步调用约定）：
- ``async acquire_signing_key(agent_info)``：按 ``need_auth`` 主动解密取签名密钥
  （私钥 + kid，命中 sidecar 直接返回，未命中解密写 sidecar）。
- ``issue(agent_info, signing_key)``：同步用给定签名密钥 RS256 签发 JWT，并把
  kid 写入 JOSE header。
- 拆两步的原因：agno 的 ``runnable.arun`` / ``acontinue_run`` 由同步闭包
  （``_open_stream`` / ``_build_continue_kwargs``）调用，``schedule_remote_cancel``
  也是同步 fire-and-forget 创建 task——``auth_token`` 必须同步就绪。故在各 async
  入口函数体顶部先 ``await acquire_signing_key`` 拿到签名密钥，再在同步闭包内调
  ``issue``。

claim 字段（``iss``/``aud``/``exp``/``iat``，可选 ``sub``）：初始 ``/runs`` 请求
传入 ``user_id`` 时写入 ``sub``，使远端会话按真实用户落库；``continue`` / ``cancel``
签发不带 ``sub`` 的服务令牌，使其与未启用 JWT 时一样不触发用户所有者检查。
其余为占位实现，集中在本模块，待平台约定后单点修改，对外接口保持不变。
"""

from __future__ import annotations

import hashlib
import json
import os
import time
import base64
from collections import OrderedDict
from contextvars import ContextVar
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import jwt
from agno.utils.log import log_error
from cryptography.fernet import Fernet, InvalidToken

if TYPE_CHECKING:
    from schema.agent_info import AgentInfo, DigitalWorkerSigningKey


@dataclass(frozen=True)
class SigningKey:
    """数字员工 JWT 签名密钥：私钥 PEM + 对应 ``kid``。

    ``kid`` 取自接口返回的 ``signing_key.kid``（pydantic ``kid: str`` 非可选，
    保证非空）。签发时写入 JWT JOSE header 的 ``kid`` 字段，供 AgentOS 侧
    ``jwks_file`` 验签按 ``kid`` 路由到对应公钥——JWKS 选钥严格按 ``kid`` 精确
    匹配，``n``/``e`` 相同也不被采纳，token 不带匹配 kid 会落到
    "No verification keys configured" 误导性错误。
    """

    private_key: bytes
    kid: str


# 请求级私钥缓存：``agent_id -> SigningKey``（解密后的私钥 PEM + kid）。
# 用 ContextVar 而非进程级 dict / session_state：
# - 不持久化到数据库（私钥敏感，不能进 session_state 等 checkpoint 结构）。
# - 在协程链路内透传，协程结束自动回收，天然匹配"仅当前请求缓存"语义——数字员工
#   私钥可被轮换，跨请求复用有使用旧私钥的风险，故请求级边界必须严格。
# - 按 agent_id 索引（私钥随每个数字员工返回），同组不去重：解密廉价，且避免
#   "同组密钥实际不同却被错误复用"的隐患。
# 跨 pod 续跑 / cancel 清理（新 asyncio task）ContextVar 不自动继承，调
# ``acquire_signing_key`` 会重新解密当前 ``agent_info.signing_key``，符合请求级语义。
#
# default 为 None 而非 {}：避免多个未进 scope 的协程共享同一个可变 default dict
# 互相污染。``_ensure_cache`` 在首次访问时为当前协程 set 一个独立 dict。
_PRIVATE_KEY_CACHE: ContextVar[dict[str, SigningKey] | None] = ContextVar(
    "jwt_private_key_cache",
    default=None,
)

# Fernet 实例模块级懒加载缓存：key 来自环境变量，进程内不变，避免每次解密重建。
_fernet_instance: Fernet | None = None
# 标记是否已尝试加载过 Fernet key（区分"未配置"与"尚未加载"，避免反复读环境变量）。
_fernet_load_attempted: bool = False


def _ensure_cache() -> dict[str, SigningKey]:
    """确保当前协程链路有独立私钥缓存 dict，返回它。

    若当前 ContextVar 为 None（未进 scope），为本协程 set 一个新 dict；
    否则返回已有的。这样 ``acquire_signing_key`` 写入不会污染全局 default。
    """
    cache = _PRIVATE_KEY_CACHE.get()
    if cache is None:
        cache = {}
        _PRIVATE_KEY_CACHE.set(cache)
    return cache


def _get_fernet() -> Fernet | None:
    """从环境变量 ``DIGITAL_WORKER_FERNET_KEY`` 懒加载 Fernet 实例。

    首次调用读取环境变量构造 ``Fernet`` 并缓存；未配置环境变量返回 ``None``。
    仅尝试加载一次，避免每次解密重复读环境变量。
    """
    global _fernet_instance, _fernet_load_attempted
    if _fernet_load_attempted:
        return _fernet_instance
    _fernet_load_attempted = True
    key = os.getenv("DIGITAL_WORKER_FERNET_KEY")
    if not key:
        return None
    try:
        master = key
        digest = hashlib.sha256(master.encode('utf-8')).digest()
        _fernet_instance = Fernet(base64.urlsafe_b64encode(digest))
    except Exception as exc:  # noqa: BLE001
        log_error(
            f"DIGITAL_WORKER_FERNET_KEY 环境变量不是合法 Fernet key: {exc}，"
            f"数字员工私钥解密将全部失败"
        )
        _fernet_instance = None
    return _fernet_instance


def decrypt_private_key(
    signing_key: "DigitalWorkerSigningKey | None",
) -> SigningKey | None:
    """Fernet 解密数字员工私钥密文，构造 ``SigningKey``。

    私钥 + kid 随"获取数字员工信息"接口返回，挂在 ``AgentInfo.signing_key``。
    本函数用 Fernet 解密 ``private_key_encrypted`` 得到 RS256 私钥 PEM，
    ``kid`` 取自 ``signing_key.kid``（pydantic 非可选，保证非空）。

    Args:
        signing_key: 数字员工签名密钥密文载体（``kid`` + ``private_key_encrypted``），
            为 ``None`` 时返回 ``None``。

    Returns:
        SigningKey | None: 解密成功返回 ``SigningKey``（私钥 PEM bytes + 非空 kid）；
        ``signing_key`` 为 ``None``、``private_key_encrypted`` 缺失、Fernet key 未配置
        或密文无效时返回 ``None``（记 ``log_error``，不抛异常）——由调用路径按
        "失败终止"处理，不降级发出不带 token 的请求。
    """
    if signing_key is None:
        return None
    encrypted = signing_key.private_key_encrypted
    if not encrypted:
        log_error("数字员工 signing_key.private_key_encrypted 为空，无法解密私钥")
        return None

    fernet = _get_fernet()
    if fernet is None:
        log_error(
            "DIGITAL_WORKER_FERNET_KEY 环境变量未配置，无法解密数字员工私钥"
        )
        return None

    try:
        private_key_pem = fernet.decrypt(encrypted.encode("utf-8"))
    except InvalidToken as exc:
        log_error(
            f"数字员工 private_key_encrypted 密文无效，解密失败: {exc}"
        )
        return None
    except Exception as exc:  # noqa: BLE001
        log_error(f"数字员工私钥解密异常: {exc}")
        return None

    return SigningKey(private_key=private_key_pem, kid=signing_key.kid)


class JwtTokenIssuer:
    """RS256 JWT 签发器，进程级单例。

    私钥不再在启动期加载，而是运行时按 agent_id 异步获取并缓存于 ContextVar。
    通过 ``init_jwt_issuer`` 初始化 claim 配置后，用 ``get_jwt_issuer`` 取全局实例。
    """

    _MAX_CACHE_ENTRIES = 1024

    def __init__(self) -> None:
        # 进程内已签发 JWT 缓存：claim 摘要 -> (jwt 字符串, 过期 unix 时间戳)
        # 私钥会话内稳定，JWT 按 exp 短期复用，避免 cancel / 续跑等多次调用重复签发。
        self._cache: OrderedDict[str, tuple[str, int]] = OrderedDict()
        self._config: dict[str, Any] = {}

    def configure(
        self,
        *,
        issuer: str,
        audience: str,
        ttl_seconds: int,
    ) -> None:
        """保存 claim 配置（启动期调用）。

        私钥不在启动期加载——运行时由 ``acquire_signing_key`` 主动 Fernet 解密
        ``agent_info.signing_key`` 取得（见 ``decrypt_private_key``）。
        """
        self._config = {
            "issuer": issuer,
            "audience": audience,
            "ttl_seconds": ttl_seconds,
        }
        self._cache.clear()

    def _build_claims(self, user_id: str | None) -> dict[str, Any]:
        """构造 claim，集中在此便于后续对齐平台约定。

        初始 ``/runs`` 传入请求方 ``user_id``，写入 JWT ``sub``。远端 AgentOS 的
        ``JWTMiddleware`` 默认以 ``sub`` 设置 ``request.state.user_id``，保证新会话
        与未启用 JWT 时通过表单传递 ``user_id`` 的落库行为一致。

        ``continue`` / ``cancel`` 不传 ``user_id``，令牌中省略 ``sub``。此时 Agno
        不建立用户作用域，与未启用 JWT 且请求未传 ``user_id`` 时一样跳过 run
        所有者检查；JWT 的签名、有效期与 scopes 校验仍然生效。
        """
        now = int(time.time())
        ttl = int(self._config.get("ttl_seconds", 3600))
        claims = {
            "iss": self._config.get("issuer", "qa-agent"),
            "aud": self._config.get("audience", "digital-worker"),
            "iat": now,
            "exp": now + ttl,
            "scopes": ["agents:*:run", "teams:*:run", "workflow:*:run"]
        }
        if user_id:
            claims["sub"] = user_id
        return claims

    async def acquire_signing_key(self, agent_info: "AgentInfo") -> SigningKey | None:
        """按 ``need_auth`` 主动解密取数字员工签名密钥（私钥 + kid）。

        - ``need_auth=False``：返回 ``None``（不签发、不添加认证头）。
        - ``need_auth=True``：先查请求级 sidecar 缓存（按 ``agent_id``，同请求去重），
          命中直接返回；未命中调 ``decrypt_private_key(agent_info.signing_key)``
          Fernet 解密取得私钥 + kid，成功写 sidecar 返回，失败返回 ``None``。

        这是 run / continue HITL / cancel 所有鉴权路径统一的解密入口——各路径只需
        在请求前 ``await acquire_signing_key``，无需各自插解密步骤。``_prepare_session_agents``
        在编排前预解密写 sidecar，使本轮后续命中免重复解密。

        解密返回 ``None``（``need_auth=True``）时由调用路径按"失败终止"处理，
        不降级发出不带 token 的请求。
        """
        if not getattr(agent_info, "need_auth", False):
            return None

        agent_id = agent_info.agent_id
        cache = _ensure_cache()
        cached = cache.get(agent_id)
        if cached is not None:
            return cached

        signing_key = decrypt_private_key(agent_info.signing_key)
        if signing_key is None:
            # 解密失败：返回 None 由调用方按失败终止处理，不写缓存（避免缓存失败态）
            return None
        # 写回当前协程链路缓存，后续同 agent_id 调用直接命中
        cache[agent_id] = signing_key
        return signing_key

    def issue(
        self,
        agent_info: "AgentInfo",
        signing_key: SigningKey | None,
        user_id: str | None = None,
    ) -> str | None:
        """用给定签名密钥同步签发 JWT（私钥验签 + kid 写入 JOSE header）。

        ``signing_key`` 由调用方经 ``await acquire_signing_key`` 取得后传入：
        - ``need_auth=False`` 或 ``signing_key`` 为 None：返回 ``None``（不添加认证头）。
        - 否则：RS256 签发 JWT，并把 ``signing_key.kid`` 写入 JOSE header 的 ``kid``
          字段供 JWKS 验签按 kid 选钥；未过期则复用进程内 JWT 缓存。

        ``user_id`` 非空时写入 JWT ``sub``，用于初始 ``/runs`` 的会话归属；为空时
        省略 ``sub``，用于 ``continue`` / ``cancel`` 的服务级认证。

        出站调用方不要直接用本方法判断"能否无鉴权发送"：``need_auth=True`` 且
        ``signing_key`` 为 None 时返回 ``None`` 只表示本次未签发，是否允许继续
        请求由 ``request_context.resolve_auth_token``（同步）或
        ``resolve_remote_auth_token``（异步）统一判定。
        """
        if not getattr(agent_info, "need_auth", False):
            return None
        if signing_key is None:
            return None

        claims = self._build_claims(user_id)
        cache_key = self._claims_cache_key(claims, signing_key)
        now = int(time.time())
        self._evict_expired(now)
        cached = self._cache.get(cache_key)
        if cached and cached[1] > now:
            self._cache.move_to_end(cache_key)
            return cached[0]

        # kid 写入 JOSE header：JWKS 验签按 kid 精确选钥，无 kid 会落到误导性
        # "No verification keys configured"。kid 由 pydantic 定义保证非空（取自
        # 接口返回 signing_key.kid），故始终写入。
        headers = {"kid": signing_key.kid}
        token = jwt.encode(claims, signing_key.private_key, algorithm="RS256", headers=headers)
        self._cache[cache_key] = (token, claims["exp"])
        self._cache.move_to_end(cache_key)
        while len(self._cache) > self._MAX_CACHE_ENTRIES:
            self._cache.popitem(last=False)
        return token

    @staticmethod
    def _claims_cache_key(claims: dict[str, Any], signing_key: SigningKey) -> str:
        """生成 claim 摘要作为 JWT 缓存 key。

        ``kid`` 可能跨项目组重复，因此始终加入私钥 SHA-256 指纹，避免无 ``sub``
        的服务令牌在不同签名密钥之间串用。指纹只用于进程内缓存，不会写入 JWT。
        ``exp`` / ``iat`` 随时间变化，不参与缓存键。
        """
        claim_identity = json.dumps(
            {
                "aud": claims.get("aud"),
                "iss": claims.get("iss"),
                "sub": claims.get("sub"),
                "sub_present": "sub" in claims,
            },
            ensure_ascii=True,
            separators=(",", ":"),
            sort_keys=True,
        )
        fingerprint = hashlib.sha256(signing_key.private_key).hexdigest()
        return f"{claim_identity}|kid={signing_key.kid}|key={fingerprint}"

    def _evict_expired(self, now: int) -> None:
        """移除所有已过期令牌，避免一次性用户缓存长期驻留。"""
        expired_keys = [
            key
            for key, (_, expires_at) in self._cache.items()
            if expires_at <= now
        ]
        for key in expired_keys:
            self._cache.pop(key, None)


# ---- 请求级 sidecar 缓存辅助 ----


def reset_private_key_cache() -> None:
    """清空当前协程链路的请求级私钥缓存（测试用）。

    ``_PRIVATE_KEY_CACHE`` 是请求级 ContextVar，正常协程结束自动回收；测试在
    复用同一 event loop 时需显式清空，避免用例间私钥缓存串扰。
    """
    _PRIVATE_KEY_CACHE.set(None)


def cache_signing_key(agent_id: str, signing_key: SigningKey) -> None:
    """写入请求级 sidecar 缓存（按 ``agent_id`` 索引）。

    供 ``_prepare_session_agents`` 预解密后写入，使本轮后续 ``acquire_signing_key``
    命中 sidecar 免重复解密。``acquire_signing_key`` 自身未命中时也会解密写缓存。
    """
    _ensure_cache()[agent_id] = signing_key


# ---- 进程级单例 ----

_global_issuer: JwtTokenIssuer | None = None


def init_jwt_issuer(
    *,
    issuer: str,
    audience: str,
    ttl_seconds: int,
) -> JwtTokenIssuer:
    """初始化全局签发器（启动期调用），保存 claim 配置。

    私钥不在启动期加载——运行时由 ``acquire_signing_key`` 主动 Fernet 解密
    ``agent_info.signing_key`` 取得。
    """
    global _global_issuer
    if _global_issuer is None:
        _global_issuer = JwtTokenIssuer()
    _global_issuer.configure(
        issuer=issuer,
        audience=audience,
        ttl_seconds=ttl_seconds,
    )
    return _global_issuer


def get_jwt_issuer() -> JwtTokenIssuer:
    """取全局签发器实例。"""
    global _global_issuer
    if _global_issuer is None:
        _global_issuer = JwtTokenIssuer()
    return _global_issuer


def reset_jwt_issuer() -> None:
    """重置全局签发器（测试用）。"""
    global _global_issuer
    _global_issuer = None


__all__ = [
    "JwtTokenIssuer",
    "SigningKey",
    "decrypt_private_key",
    "cache_signing_key",
    "init_jwt_issuer",
    "get_jwt_issuer",
    "reset_jwt_issuer",
    "reset_private_key_cache",
]
