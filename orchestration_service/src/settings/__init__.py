"""配置公共门面：业务模块只访问这里，不依赖加载器内部实现。"""

from copy import deepcopy
from functools import lru_cache
import os
from typing import TypeVar

from pydantic import BaseModel

from .loader import (
    EnvOverride, SANDBOX_SECRETS, load_extra_configs, load_settings, merge_env,
    profile_varname, sandbox_profile_data, validate_settings,
)
from .schema import AppSettings, SandboxProfile

ModuleSettings = TypeVar("ModuleSettings", bound=BaseModel)


@lru_cache(maxsize=1)
def _load_configuration() -> tuple[AppSettings, dict[str, dict]]:
    """同时缓存应用配置及扩展文件，配置错误在首次加载时统一暴露。"""
    settings = load_settings()
    return settings, load_extra_configs(settings.extra_config)


def get_settings() -> AppSettings:
    """首次访问加载并缓存配置，后续只读内存。"""
    return _load_configuration()[0]


def reset_settings() -> None:
    """清除配置缓存，仅供修改环境变量或配置文件的测试使用。"""
    _load_configuration.cache_clear()


def get_sandbox_settings(profile: str) -> dict:
    """返回指定沙箱的合并字段，凭据只从环境变量读取。"""
    configured = get_settings().sandbox.profiles.get(profile, SandboxProfile())
    data = sandbox_profile_data(profile, configured)
    data.update({
        field: os.environ.get(profile_varname(variable, profile), "")
        for field, variable in SANDBOX_SECRETS.items()
    })
    return data


def get_extra_config(name: str) -> dict:
    """返回指定模块的扩展配置副本；未配置时返回空字典。"""
    return deepcopy(_load_configuration()[1].get(name, {}))


def get_module_settings(
    name: str, model: type[ModuleSettings], env_map: dict[str, str],
) -> ModuleSettings:
    """读取模块扩展文件，按自身模型校验并逐字段覆盖环境变量。"""
    data = get_extra_config(name)
    location = get_settings().extra_config.get(name)
    validate_settings(
        model, data, f"extra_config.{name}.", strict=True,
        ignore_missing=True, location=location,
    )
    merge_env(data, {(field,): EnvOverride(variable) for field, variable in env_map.items()})
    return validate_settings(model, data, f"extra_config.{name}.", location=location)


def get_watchdog_environment() -> dict[str, str]:
    """把 YAML 看门狗字段转为原读取器输入，环境变量最后覆盖。"""
    values = get_settings().diagnostics.event_loop_watchdog.model_dump()
    environment = {
        f"EVENT_LOOP_WATCHDOG_{name.upper()}": (
            ",".join(map(str, value)) if isinstance(value, list) else str(value)
        )
        for name, value in values.items()
    }
    environment.update(os.environ)
    return environment


__all__ = [
    "get_settings", "reset_settings", "get_sandbox_settings",
    "get_extra_config", "get_module_settings", "get_watchdog_environment",
]
