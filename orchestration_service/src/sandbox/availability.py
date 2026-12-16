"""按用途和配置判断沙箱能力，不发起网络请求。"""

from __future__ import annotations

from typing import Literal
from urllib.parse import urlparse

from pydantic import BaseModel

from sandbox.sandbox_config import SandboxConfig, get_sandbox_config
from sandbox.skill_worker_settings import get_skill_worker_settings

USER_SANDBOX_PROFILE = "default"
SKILL_WORKER_SANDBOX_PROFILE = "self"
DEFAULT_SKILL_WORKER_IMAGE = ""


class SandboxDisabledError(RuntimeError):
    """沙箱配置缺失或本轮准备失败，不应继续调用基础设施。"""


class SandboxAvailability(BaseModel):
    """沙箱有效模式及可安全返回给调用方的降级原因。"""

    mode: Literal["disabled", "ephemeral", "persistent"]
    reason: str = ""

    @property
    def enabled(self) -> bool:
        """返回是否允许使用沙箱。"""
        return self.mode != "disabled"

    @property
    def persistent(self) -> bool:
        """返回是否允许准备和挂载持久化存储。"""
        return self.mode == "persistent"

    def require_enabled(self) -> None:
        """禁用时抛出可由工具和业务入口识别的异常。"""
        if not self.enabled:
            raise SandboxDisabledError(self.reason)


def resolve_skill_worker_image(image: str | None = None) -> str:
    """解析员工实际使用的镜像；未配置或显式空值均禁用。"""
    return (
        image if image is not None
        else get_skill_worker_settings().image
    ).strip()


def _valid_url(value: str) -> bool:
    """检查服务地址是否为包含主机的 HTTP 地址。"""
    try:
        parsed = urlparse(value.strip())
        return (
            parsed.scheme in ("http", "https") and bool(parsed.hostname)
            and (parsed.port is None or 0 < parsed.port <= 65535)
        )
    except ValueError:
        return False


def get_sandbox_availability(
    profile: str = USER_SANDBOX_PROFILE,
    *,
    config: SandboxConfig | None = None,
    image: str | None = None,
    require_image: bool = True,
) -> SandboxAvailability:
    """按指定配置及实际镜像返回执行、存储能力，缺失信息不包含配置值。"""
    config = config if config is not None else get_sandbox_config(profile)
    required = {
        "server": _valid_url(config.server),
        "image": not require_image
        or bool((config.image if image is None else image).strip()),
        "k8s_host": _valid_url(config.k8s_host),
        "k8s_token": bool(config.k8s_token.strip()),
        "namespace": bool(config.namespace.strip()),
    }
    missing = [field for field, valid in required.items() if not valid]
    if missing:
        return SandboxAvailability(
            mode="disabled",
            reason=f"沙箱已禁用：缺少或无效配置（{', '.join(missing)}）。",
        )
    storage = {
        "s3_bucket": bool(config.s3_bucket.strip()),
        "s3_endpoint": _valid_url(config.s3_endpoint),
        "csi_secret": bool(config.csi_secret.strip()),
    }
    missing = [field for field, valid in storage.items() if not valid]
    if missing:
        return SandboxAvailability(
            mode="ephemeral",
            reason=f"持久化存储不可用（{', '.join(missing)}），"
            "使用临时沙箱，沙箱重建后文件不保留。",
        )
    return SandboxAvailability(mode="persistent")


def get_skill_worker_availability() -> SandboxAvailability:
    """返回员工沙箱能力，不依赖用户沙箱的配置和激活状态。"""
    return get_sandbox_availability(
        SKILL_WORKER_SANDBOX_PROFILE, image=resolve_skill_worker_image(),
    )


def get_run_sandbox_availability(
    run_context=None, *, profile: str = USER_SANDBOX_PROFILE,
    session_state: dict | None = None,
) -> SandboxAvailability:
    """优先检查部署配置，再读取本轮准备失败的原因，防止沿用旧沙箱标识。"""
    availability = get_sandbox_availability(profile)
    state = (
        session_state if session_state is not None
        else getattr(run_context, "session_state", None) or {}
    )
    reason = state.get("_sandbox_disabled_reason")
    if availability.enabled and reason and profile == USER_SANDBOX_PROFILE:
        return SandboxAvailability(mode="disabled", reason=str(reason))
    return availability
