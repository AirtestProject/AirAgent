# coding=utf-8
"""沙箱子系统：配置集中管理 + 连接门面。

配置入口（多套配置按名选择，对齐 configuration.py 范式）::

    from sandbox import get_sandbox_config, use_sandbox_config
    cfg = get_sandbox_config()           # 当前 active（默认 default）
    cfg = get_sandbox_config("prod")     # 指定某套（按 SANDBOX_PROD_* 加载）
    use_sandbox_config("prod")           # 切全局 active 到 prod
"""
from sandbox.sandbox_config import (
    SandboxConfig,
    set_sandbox_config,
    use_sandbox_config,
    get_sandbox_config,
    get_active_sandbox_config,
    preload_sandbox_configs,
)
from sandbox.availability import (
    SandboxAvailability,
    SandboxDisabledError,
    get_run_sandbox_availability,
    get_sandbox_availability,
    get_skill_worker_availability,
)

__all__ = [
    "SandboxConfig",
    "set_sandbox_config",
    "use_sandbox_config",
    "get_sandbox_config",
    "get_active_sandbox_config",
    "preload_sandbox_configs",
    "SandboxAvailability",
    "SandboxDisabledError",
    "get_sandbox_availability",
    "get_skill_worker_availability",
    "get_run_sandbox_availability",
]
