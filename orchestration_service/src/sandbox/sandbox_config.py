# coding=utf-8
"""沙箱配置集中管理：多套配置按名选择。

对齐 ``configuration.py`` 的 ``_config_cache`` + ``use_config``/``get_active_config``
范式，但独立于 ``configuration.py``，仅在 sandbox 包内生效。

一套配置 = 一个 :class:`SandboxConfig`，把 client 侧（namespace/image/csi_secret）、
k8s 集群、S3 后端、PVC、session 侧（server/api_key）全部字段合一，保证
``SandboxClient`` 与 ``SandboxSession``/``AsyncSandboxSession`` 用的是同一套参数
（同源）。通过 :meth:`SandboxConfig.to_connection_config` 导出 opensandbox SDK
的 ``ConnectionConfig``。

多套配置对应不同沙箱 k8s 服务时：

- ``default`` profile 沿用现有无前缀环境变量名（零改动，向后兼容）。
- 其他 profile 用 ``SANDBOX_<NAME>_<VAR>`` 前缀，如 ``prod`` profile 读
  ``SANDBOX_PROD_SERVER`` / ``SANDBOX_PROD_NAMESPACE`` / ...。
  profile name 限英文字母、数字、``-``、``_``，首次读取时惰性加载。
- 也可用 :func:`set_sandbox_config` 程序化注入（测试场景）。
"""
from __future__ import annotations

from urllib.parse import urlparse

from pydantic import Field

from settings import get_sandbox_settings, get_settings
from settings.schema import SandboxProfile

DEFAULT_PROFILE = "default"


class SandboxConfig(SandboxProfile):
    """一套沙箱配置：指向同一个沙箱 k8s 服务的全部参数。

    client 侧（namespace/image/csi_secret）与 session 侧（server/api_key）合一，
    二者由同一套环境变量加载，保证 ``SandboxClient`` 建立 k8s 资源用的配置与
    ``SandboxSession`` 连 opensandbox server 用的配置同源。
    """

    k8s_token: str = Field(default="", repr=False)
    s3_access_key: str = Field(default="", repr=False)
    s3_secret_key: str = Field(default="", repr=False)
    api_key: str = Field(default="", repr=False)

    def to_connection_config(self):
        """导出 opensandbox SDK 的 ConnectionConfig（异步版）。

        server 用 urlparse 拆成 domain + protocol；request_timeout 沿用现状
        固定 10 分钟；use_server_proxy=True。

        opensandbox.config.ConnectionConfig 在函数内 import，避免模块加载时
        与 opensandbox 形成循环依赖。
        """
        from datetime import timedelta

        from opensandbox.config import ConnectionConfig
        from sandbox.availability import get_sandbox_availability

        get_sandbox_availability(config=self, require_image=False).require_enabled()
        parsed = urlparse(self.server)
        return ConnectionConfig(
            domain=parsed.netloc,
            protocol=parsed.scheme,
            api_key=self.api_key,
            request_timeout=timedelta(minutes=10),
            use_server_proxy=True,
        )


def _load_from_env(profile: str) -> SandboxConfig:
    """按 profile 从环境变量加载一套配置。

    profile="default" 读原无前缀变量（零改动，向后兼容）；
    profile="prod" 读 prod profile 变量（``SANDBOX_PROD_SERVER`` / ``SANDBOX_PROD_NAMESPACE``
    / ``SANDBOX_PROD_K8S_HOST`` / ``SANDBOX_PROD_S3_BUCKET`` / ...）。
    非敏感字段由统一配置门面合并，内部默认值为空，密钥只取环境变量。
    """
    return SandboxConfig.model_validate(get_sandbox_settings(profile))


# --------------------------------------------------------------------------
# registry：对齐 configuration.py 的 _config_cache + _active_key 范式
# --------------------------------------------------------------------------
_config_cache: dict[str, SandboxConfig] = {}
_active_key: str | None = None


def set_sandbox_config(key: str, config: SandboxConfig) -> SandboxConfig:
    """注册/覆盖一套配置，并将其设为 active。返回该 config。

    主要供测试程序化注入；运行时多套配置一般通过环境变量 + :func:`get_sandbox_config`
    惰性加载。
    """
    _config_cache[key] = config
    return use_sandbox_config(key)


def use_sandbox_config(key: str = DEFAULT_PROFILE) -> SandboxConfig:
    """切换全局 active 配置。返回该 config。

    切换后，所有 ``get_sandbox_config(None)`` / 不传 config_key 的调用方都会
    拿到这套配置（对齐 configuration.use_config 的全局激活语义）。
    """
    global _active_key
    _active_key = key
    return get_sandbox_config(key)


def get_sandbox_config(key: str | None = None) -> SandboxConfig:
    """按名取一套沙箱配置。

    key=None → 返回当前 active 配置（由 :func:`use_sandbox_config` 设过则用之，
    否则使用 YAML 的 ``sandbox.default_profile``，缺省为 default）。
    key=具体名 → 返回那套；不在缓存里则通过统一门面合并 YAML 与环境变量并缓存。
    """
    if key is None:
        key = _active_key or get_settings().sandbox.default_profile
    if key in _config_cache:
        return _config_cache[key]
    config = _load_from_env(key)
    _config_cache[key] = config
    return config


def get_active_sandbox_config() -> SandboxConfig:
    """返回当前 active 配置（与 configuration.get_active_config 对齐）。"""
    return get_sandbox_config(_active_key)


_PRELOAD_PROFILES: tuple[str, ...] = (DEFAULT_PROFILE, "self")


def preload_sandbox_configs(keys=None) -> None:
    """预加载指定配置并记录降级摘要；不连接服务，也不阻断应用启动。"""
    import logging

    from sandbox.availability import (
        SKILL_WORKER_SANDBOX_PROFILE,
        get_sandbox_availability,
        resolve_skill_worker_image,
    )

    for key in (keys if keys is not None else _PRELOAD_PROFILES):
        cfg = get_sandbox_config(key)
        availability = get_sandbox_availability(
            key, config=cfg,
            image=(
                resolve_skill_worker_image()
                if key == SKILL_WORKER_SANDBOX_PROFILE else None
            ),
        )
        if availability.reason:
            logging.getLogger(__name__).warning(
                "沙箱配置降级 profile=%s mode=%s reason=%s",
                key, availability.mode, availability.reason,
            )


__all__ = [
    "SandboxConfig",
    "DEFAULT_PROFILE",
    "set_sandbox_config",
    "use_sandbox_config",
    "get_sandbox_config",
    "get_active_sandbox_config",
    "preload_sandbox_configs",
]
