"""应用配置的数据契约与公开默认值，不依赖业务模块。"""

from __future__ import annotations

from typing import Annotated, Any

from pydantic import (
    BaseModel, ConfigDict, Field, ValidationInfo, field_validator, model_validator,
)

ProfileName = Annotated[str, Field(pattern=r"^[A-Za-z0-9_-]+$")]
NonEmptyStr = Annotated[str, Field(min_length=1)]
PositiveInt = Annotated[int, Field(gt=0)]
NonNegativeInt = Annotated[int, Field(ge=0)]
PositiveFloat = Annotated[float, Field(gt=0)]
NonNegativeFloat = Annotated[float, Field(ge=0)]


def is_empty_config(value: Any) -> bool:
    """判断空值或字段全部留空的配置占位项，数值和布尔值不视为空。"""
    if value is None or isinstance(value, str) and not value.strip():
        return True
    if isinstance(value, dict):
        return all(is_empty_config(item) for item in value.values())
    return isinstance(value, list) and not value


class SettingsSection(BaseModel):
    """拒绝未知字段的配置段。"""

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)


class SandboxProfile(SettingsSection):
    """一个沙箱的非敏感配置；凭据仅由环境变量注入。"""

    namespace: str = ""
    image: str = ""
    csi_secret: str = ""
    enable_workspace: bool = True
    k8s_host: str = ""
    k8s_verify_ssl: bool = False
    s3_bucket: str = ""
    s3_prefix: str = ""
    s3_endpoint: str = ""
    s3_region: str = "us-east-1"
    pvc_size: str = "5Gi"
    pvc_bind_timeout_s: NonNegativeInt = 60
    server: str = ""


class SandboxSettings(SettingsSection):
    """按名称组织的沙箱配置。"""

    default_profile: ProfileName = "default"
    profiles: dict[ProfileName, SandboxProfile] = Field(default_factory=dict)

    @field_validator("profiles", mode="before")
    @classmethod
    def skip_empty_profiles(cls, value: Any) -> Any:
        """跳过留空的沙箱条目，非空配置仍由字段模型严格校验。"""
        if value is None:
            return {}
        if isinstance(value, dict):
            return {
                name: item for name, item in value.items() if not is_empty_config(item)
            }
        return value


class CatalogEntry(SettingsSection):
    """网页端模型标识、上游标识与历史别名。"""

    id: NonEmptyStr
    upstream_id: NonEmptyStr
    max_tokens: PositiveInt
    aliases: list[NonEmptyStr] = Field(default_factory=list)
    model_class: str | None = None


class ModelRole(SettingsSection):
    """模型角色的构造参数。"""

    upstream_id: NonEmptyStr
    max_tokens: PositiveInt
    # None 表示不下发思考开关，兼容不支持该字段的模型实现类。
    disable_thinking: bool | None = None
    retries: int = Field(default=0, ge=0)
    delay_between_retries: float = Field(default=1, ge=0)
    model_class: str | None = None


class ModelRoles(SettingsSection):
    """主模型、兜底、轻量、标题与视觉角色。"""

    main: ModelRole = Field(default_factory=lambda: ModelRole(
        upstream_id="deepseek-flash", max_tokens=32768,
        disable_thinking=True, retries=1, delay_between_retries=5,
    ))
    fallback: ModelRole = Field(default_factory=lambda: ModelRole(
        upstream_id="deepseek-v4-pro", max_tokens=32768,
        disable_thinking=True, retries=1, delay_between_retries=5,
    ))
    flash: ModelRole = Field(default_factory=lambda: ModelRole(
        upstream_id="deepseek-flash", max_tokens=4096,
    ))
    title: ModelRole = Field(default_factory=lambda: ModelRole(
        upstream_id="deepseek-flash", max_tokens=100,
        disable_thinking=True,
    ))
    vision: ModelRole = Field(default_factory=lambda: ModelRole(
        upstream_id="gpt-6-luna", max_tokens=16384,
    ))


class ModelsSettings(SettingsSection):
    """模型目录整体替换，角色按字段覆盖。"""

    catalog: list[CatalogEntry] = Field(default_factory=lambda: [
        CatalogEntry(
            id="kimi-k2.6", upstream_id="kimi-k2.6", max_tokens=32768,
            aliases=["kimi-k2.5"],
        ),
        *[
            CatalogEntry(id=name, upstream_id=name, max_tokens=32768)
            for name in (
                "deepseek-v4-pro", "claude-opus-4-8", "claude-opus-4-6",
                "gemini-3.1-pro", "glm-5.2", "glm-5.1",
            )
        ],
    ])
    roles: ModelRoles = Field(default_factory=ModelRoles)

    @model_validator(mode="after")
    def unique_identifiers(self) -> ModelsSettings:
        """拒绝目录及别名重复，避免注册顺序改变解析结果。"""
        identifiers = [
            name for entry in self.catalog for name in (entry.id, *entry.aliases)
        ]
        if len(identifiers) != len(set(identifiers)):
            raise ValueError("models.catalog 的 id 与 aliases 必须唯一")
        return self


class HitlSettings(SettingsSection):
    """HITL 等待与巡检的共享参数。"""

    max_wait_seconds: int = Field(default=86400, gt=0)
    reaper_interval_seconds: int = Field(default=600, gt=0)
    reaper_lock_ttl_seconds: int = Field(default=300, gt=0)

    @model_validator(mode="after")
    def validate_intervals(self, info: ValidationInfo) -> HitlSettings:
        """巡检必须早于最长等待窗口结束。"""
        if (
            not (info.context or {}).get("yaml_types_only")
            and self.reaper_interval_seconds >= self.max_wait_seconds
        ):
            raise ValueError("hitl.reaper_interval_seconds 必须小于 hitl.max_wait_seconds")
        return self


class MailboxSettings(SettingsSection):
    """邮箱额度、预算、租约与会话占用参数。"""

    max_content_bytes: PositiveInt = 262144
    session_quota: NonNegativeInt = 20
    drain_timeout_seconds: PositiveFloat = 10
    claim_stage_timeout_seconds: PositiveFloat = 5
    finalize_stage_timeout_seconds: PositiveFloat = 5
    lease_seconds: NonNegativeInt = 600
    drain_max_messages: PositiveInt = 5
    drain_max_chars: PositiveInt = 8000
    stale_claim_seconds: PositiveInt = 1800
    wait_poll_seconds: PositiveFloat = 2
    session_active_ttl_seconds: PositiveInt = 3600
    session_paused_ttl_seconds: PositiveInt = 604800
    session_touch_interval_seconds: PositiveInt = 60


class PlatformHttpSettings(SettingsSection):
    """平台 HTTP 分阶段超时及重试策略。"""

    timeout: PositiveFloat = 10
    connect_timeout: PositiveFloat = 3
    retry_max_attempts: NonNegativeInt = 3
    retry_backoff: NonNegativeFloat = 5


class DigitalWorkerHttpSettings(SettingsSection):
    """数字员工 HTTP 读取超时。"""

    read_timeout: PositiveFloat = 1800


class HttpSettings(SettingsSection):
    """按调用目标区分的 HTTP 参数。"""

    platform: PlatformHttpSettings = Field(default_factory=PlatformHttpSettings)
    digital_worker: DigitalWorkerHttpSettings = Field(default_factory=DigitalWorkerHttpSettings)


class EventStorageSettings(SettingsSection):
    """事件体积与落库策略。"""

    max_event_bytes: NonNegativeInt = 262144
    content_max_bytes: NonNegativeInt = 102400
    strip_event_executor_runs: bool = True
    dedupe_executor_runs: bool = True
    agent_run_persist_offload: bool = True
    checkpoint_skip_session_row: bool = True


class CoalesceSettings(SettingsSection):
    """实时内容合并的条数与时间窗口。"""

    enabled: bool = True
    max_events: int = Field(default=5, gt=0)
    window_ms: int = Field(default=30, gt=0)


class ShutdownSettings(SettingsSection):
    """优雅关闭开关与排空时限。"""

    enabled: bool = True
    reject_requests: bool = True
    timeout_seconds: PositiveFloat = 82800
    stale_entry_seconds: PositiveFloat = 3600


class CheckpointSettings(SettingsSection):
    """检查点孤儿清理及续跑互斥锁。"""

    orphan_grace_seconds: NonNegativeInt = 86400
    orphan_sweep_interval_seconds: PositiveInt = 3600
    continue_lock_ttl_seconds: PositiveInt = 3600


class MultimodalSettings(SettingsSection):
    """图片读取的体积和时间上限。"""

    max_image_bytes: PositiveInt = 15 * 1024 * 1024
    image_fetch_timeout: PositiveFloat = 30


class WatchdogSettings(SettingsSection):
    """仅校验类型；语义约束由看门狗校验并安全回退。"""

    model_config = ConfigDict(extra="forbid", allow_inf_nan=True)

    enabled: bool = True
    heartbeat_seconds: float = 0.5
    check_seconds: float = 0.5
    stall_seconds: float = 2
    max_samples: int = 3
    max_record_bytes: int = 32768
    file_bytes: int = 5242880
    file_count: int = 3
    episodes_per_minute: int = 6
    startup_wait_seconds: float = 1
    stop_wait_seconds: float = 1
    fault_handler_enabled: bool = False


class DiagnosticsSettings(SettingsSection):
    """进程诊断参数。"""

    event_loop_watchdog: WatchdogSettings = Field(default_factory=WatchdogSettings)


class RegistrySettings(SettingsSection):
    """员工注册表同步周期。"""

    sync_interval_seconds: PositiveFloat = 60


class RedisSettings(SettingsSection):
    """Redis 连接健康检查周期。"""

    health_check_interval: NonNegativeInt = 30


class AppSettings(SettingsSection):
    """进程级应用配置。"""

    sandbox: SandboxSettings = Field(default_factory=SandboxSettings)
    models: ModelsSettings = Field(default_factory=ModelsSettings)
    hitl: HitlSettings = Field(default_factory=HitlSettings)
    agent_mailbox: MailboxSettings = Field(default_factory=MailboxSettings)
    http: HttpSettings = Field(default_factory=HttpSettings)
    event_storage: EventStorageSettings = Field(default_factory=EventStorageSettings)
    live_content_coalesce: CoalesceSettings = Field(default_factory=CoalesceSettings)
    graceful_shutdown: ShutdownSettings = Field(default_factory=ShutdownSettings)
    checkpoint: CheckpointSettings = Field(default_factory=CheckpointSettings)
    multimodal: MultimodalSettings = Field(default_factory=MultimodalSettings)
    diagnostics: DiagnosticsSettings = Field(default_factory=DiagnosticsSettings)
    registry: RegistrySettings = Field(default_factory=RegistrySettings)
    redis: RedisSettings = Field(default_factory=RedisSettings)
    # 主 Agent 触发上下文压缩的 token 数。
    compress_token_limit: PositiveInt = 500000
    enable_tracing: bool = True
    digital_worker_enable_background: bool = True
    holiday_calendar_file: str = ""
    webhook_sources: list[dict[str, Any]] = Field(default_factory=list, repr=False)
    extension_installers: list[NonEmptyStr] = Field(default_factory=list)
    extra_config: dict[NonEmptyStr, str | None] = Field(default_factory=dict, repr=False)

    @field_validator("webhook_sources", mode="before")
    @classmethod
    def skip_empty_sources(cls, value: Any) -> Any:
        """跳过空来源占位项，保留非空来源供注册阶段校验。"""
        if value is None:
            return []
        if isinstance(value, list):
            return [item for item in value if not is_empty_config(item)]
        return value
