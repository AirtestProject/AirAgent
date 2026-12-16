# coding=utf-8
from enum import StrEnum
from os import getenv
from settings import get_settings
from pydantic import BaseModel, Field, PrivateAttr, model_validator
from agno.models.base import Model
from agno.db.base import BaseDb, AsyncBaseDb
from agno.db.sqlite import SqliteDb
from agno.db.postgres import PostgresDb, AsyncPostgresDb

from db.legacy_loop_session import build_session_compatible_db
from models import llm_model, vlm_model, flash_llm_model, dev_llm_model, dev_vlm_model
from diagnostics.event_loop_watchdog import (
    EventLoopWatchdogConfig,
    parse_event_loop_watchdog_config,
)
from webhook_dispatch import WebhookSourceSpec


def _getenv_bool(name: str, default: bool) -> bool:
    """从环境变量读取布尔配置。"""
    value = getenv(name)
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


class RunMode(StrEnum):
    """进程运行模式（见 docs/run-modes.md）。

    - ``FULL``：完整服务，接收全部请求，负责编排、续跑、HITL、mailbox 等全部能力；
    - ``SESSION_READ_ONLY``：只读会话结果服务，只接收 ``/sessions`` 下的读接口。
      请求分流由 ingress 负责，应用侧不做路径校验；但所有启动期后台任务、DDL、
      外部系统初始化都不装配，避免纯读 pod 产生副作用；
    - ``FAULT_TEST``：故障注入验证用。装配与 ``FULL`` 相同（关闭 tracing），额外
      安装按请求参数注入事件循环阻塞/GIL 占用的中间件，用于验证停顿诊断能力。
      只用于受控验证环境，不进部署链路。
    """

    FULL = "full"
    SESSION_READ_ONLY = "session-read-only"
    FAULT_TEST = "fault-test"


#: 读取运行模式的环境变量名。
RUN_MODE_ENV = "RUN_MODE"


def resolve_run_mode(raw: str | None = None) -> RunMode:
    """解析运行模式；取值来自参数或 ``RUN_MODE`` 环境变量。

    非法取值直接抛错而不是回退到 full：写错模式时若静默按 full 启动，只读 pod 会
    拉起 HITL 清理、建表等有副作用的启动项，故障隐蔽且影响共享数据库。

    Args:
        raw: 待解析的取值；None 时读 ``RUN_MODE`` 环境变量，缺省/空值视为 full。

    Returns:
        解析后的运行模式。

    Raises:
        ValueError: 取值不在 :class:`RunMode` 的合法值内。
    """
    value = (raw if raw is not None else (getenv(RUN_MODE_ENV) or "")).strip().lower()
    if not value:
        return RunMode.FULL
    try:
        return RunMode(value)
    except ValueError:
        allowed = " / ".join(mode.value for mode in RunMode)
        raise ValueError(
            f"{RUN_MODE_ENV}={value!r} 不是合法取值，可选：{allowed}"
        ) from None


class ModelConfiguration(BaseModel):
    llm_model: Model
    vlm_model: Model
    flash_llm_model: Model


class DbConfiguration(BaseModel):
    db_url: str
    db_class: type[BaseDb | AsyncBaseDb] | None = None
    # 缓存的 db 实例。同一 DbConfiguration 多次调用 get_db() 返回同一实例，
    # 而非每次 new 新对象。详见 get_db() 的实现说明。
    _db_instance: BaseDb | AsyncBaseDb | None = PrivateAttr(default=None)

    @staticmethod
    def _detect_db_class(db_url: str) -> type[BaseDb | AsyncBaseDb]:
        """根据 db_url 自动识别数据库类型。

        识别规则：
        - sqlite:// 或文件路径（无 :// scheme） → SqliteDb
        - postgresql+*psycopg_async* → AsyncPostgresDb
        - postgresql（其余情况） → PostgresDb
        """
        db_url_lower = db_url.lower()

        # SQLite 识别：明确 sqlite scheme，或不含 :// 的文件路径
        if db_url_lower.startswith("sqlite"):
            return SqliteDb
        if "://" not in db_url:
            # 纯文件路径，视为 SQLite
            return SqliteDb

        # PostgreSQL 识别
        if db_url_lower.startswith("postgresql"):
            # 异步驱动识别（psycopg_async、asyncpg 等）
            if "_async" in db_url_lower or "asyncpg" in db_url_lower:
                return AsyncPostgresDb
            return PostgresDb

        raise ValueError(
            f"无法根据 db_url 自动识别数据库类型: {db_url!r}。"
            f"目前仅支持 PostgreSQL（postgresql://）和 SQLite（sqlite://），"
            f"请显式指定 db_class。"
        )

    @model_validator(mode="after")
    def _auto_resolve_db_class(self):
        """如果 db_class 未指定，则根据 db_url 自动识别并赋值。"""
        if self.db_class is None:
            self.db_class = self._detect_db_class(self.db_url)
        return self

    def get_db(self) -> BaseDb | AsyncBaseDb:
        """返回缓存的 db 实例，同一 DbConfiguration 复用同一实例。

        ## 为什么缓存而非每次新建

        新版 agno 的 ``PostgresDb`` / ``SqliteDb`` 在未显式传 ``id`` 时，用
        确定性 ``uuid5(db_url # schema)`` 作为 ``id``（见
        ``agno/db/postgres/postgres.py:135-139``、``agno/db/sqlite/sqlite.py:108-110``）。
        因此每次 ``new`` 出来的实例 ``id`` 都相同，但对象不同。AgentOS 启动时
        ``_populate_registry_components`` 会把 ``AgentOS.db`` 与各 workflow 的
        ``db`` 都收进 Registry，多个同 id 不同实例触发
        ``Registry: multiple distinct databases share id ...`` warning。

        缓存后所有调用方拿到同一实例，``Registry.add_db`` 走
        ``existing is db`` 早退分支，warning 消失。

        ## 附带收益：复用 SQLAlchemy 连接池

        ``PostgresDb.__init__`` 在未传 ``db_engine`` 时每次 ``create_engine``
        新建一个连接池（``postgres.py:122-128``）。原 ``get_db()`` 只传
        ``db_url``，每次调用都会新建连接池；缓存后全进程只建一个。

        ## 并发与生命周期

        AgentOS 启动为单线程，无并发竞态；运行时若新建 agent/workflow 再调
        ``get_db()`` 也命中缓存。缓存实例挂在 ``DbConfiguration`` 上，后者
        生命周期与 config（进程）一致，engine 随进程退出释放。
        """
        if self._db_instance is None:
            self._db_instance = build_session_compatible_db(
                self.db_class, db_url=self.db_url
            )
        return self._db_instance

class Configuration(BaseModel):
    webhook_sources: list[WebhookSourceSpec] | None = None
    # 运行模式：由 RUN_MODE 环境变量读取（见 docs/run-modes.md）。
    # 在类定义期解析，非法取值会让进程启动即失败，不会静默退回 full。
    run_mode: RunMode = resolve_run_mode()
    models: ModelConfiguration
    db: DbConfiguration | None = None
    debug_mode: bool = False
    is_async: bool = False
    # Redis 事件缓冲区 URL：配置后事件缓冲与实时 tail 都走 Redis Stream
    # （见 redis_event_buffer / redis_event_stream），不配置则保持框架内存模式。
    event_buffer_redis_url: str | None = getenv("EVENT_BUFFER_REDIS_URL", None)
    # 是否使用 Redis Cluster 模式。true 时 event_buffer_redis_url 应指向任意一个
    # cluster 节点的地址（URL 中不要带 /N 数据库号，Cluster 只支持 db0）。
    event_buffer_redis_cluster: bool = _getenv_bool("EVENT_BUFFER_REDIS_CLUSTER", False)
    # 单条事件写入 Redis event_buffer 的最大体积（字节），超过则截断结果/内容字段。
    # 防御数字员工异常产出的大 content/result（实测单条可达 15-31MB）撑爆单个
    # Redis Stream key 导致内存告急。默认 256KB：高于正常事件(<8KB)与典型大工具
    # 结果(~200KB)，远低于病态事件(15-31MB)，单 key 内存风险被有效封顶。
    event_buffer_max_event_bytes: int = get_settings().event_storage.max_event_bytes
    # Kubernetes 优雅关闭配置。
    graceful_shutdown_enabled: bool = get_settings().graceful_shutdown.enabled
    graceful_shutdown_reject_requests: bool = get_settings().graceful_shutdown.reject_requests
    # 排空等待上限（秒）。默认 82800（23 小时）：k8s terminationGracePeriodSeconds
    # 为 24h，主动提前 1 小时退出（剩余时间留给 tracer flush 等收尾），优于被 SIGKILL。
    graceful_shutdown_timeout_seconds: float = get_settings().graceful_shutdown.timeout_seconds
    # 排空期间"陈旧条目闲置阈值"（秒）。draining 中某条目超过该时长没有任何活动信号即被
    # 剔除出等待条件并告警，避免泄漏条目把发布拖满 23h 硬上限。
    # 下限必须大于最长合法静默期（数字员工远程读超时默认 1800 秒与 HITL 心跳间隔
    # ~60 秒的最大者），配置低于下限时会在 GracefulShutdownManager 内被向上收敛到
    # 下限（见 utils/graceful_shutdown.MIN_STALE_ENTRY_THRESHOLD_SECONDS）。
    # 若把会话级数字员工读超时（session_timeout）调到超过本阈值，必须同步上调本配置。
    graceful_shutdown_stale_entry_seconds: float = get_settings().graceful_shutdown.stale_entry_seconds

    # ---- 数字员工运行行为配置 ----
    # 远端数字员工 background 执行（detached run / durable queue + event_buffer +
    # /resume 断线重连）总开关。默认开启：能力探测（worker_type / agno 版本 / DB /
    # 外部适配器 / sandbox）通过的员工发 background，不通过的自动回退普通请求
    # （run 绑定连接、断开即取消）。需要全局回滚时置 False。
    digital_worker_enable_background: bool = get_settings().digital_worker_enable_background

    # ---- tracing 配置 ----
    # 是否初始化并上报 OTLP/Langfuse tracing（full_app.build_full_app 消费）。
    # 默认开启；本地调试可在 .env 设 ENABLE_TRACING=false 关闭上报。
    enable_tracing: bool = get_settings().enable_tracing

    # ---- HITL 配置 ----
    # paused 状态下 HITL 最长等待时长（秒）。超时由 ``digital_worker.hitl.reaper`` 巡检
    # 触发 acancel_run。默认 24 小时。
    hitl_max_wait_seconds: int = get_settings().hitl.max_wait_seconds
    # paused reaper 巡检间隔（秒）。默认 10 分钟。
    hitl_reaper_interval_seconds: int = get_settings().hitl.reaper_interval_seconds

    # ---- /continue background 续跑互斥锁配置 ----
    # run_id 级 continue 锁的 Redis TTL（秒）。同一 paused run 被并发 /continue
    # 唤醒时，仅抢到锁的 pod 启动 detached 续跑 task，抢输方返回 in_progress。
    # TTL 为续跑预期最长时长的安全上界，兜底防 pod 崩溃锁不释放；detached task
    # 正常结束主动释放。默认 1 小时。
    continue_lock_ttl_seconds: int = get_settings().checkpoint.continue_lock_ttl_seconds

    # ---- mailbox 空闲会话唤醒：会话占用标记配置 ----
    # "该会话是否有活跃 run"的标记 TTL（秒）。标记在 run 登记时写入、事件流推进时
    # 刷新（节流，见下一项）、执行体退出时注销；TTL 是"进程被强制终止（无注销机会）"
    # 时的自愈上界。取值需大于"活跃 run 可能完全静默的时长"（无事件、也不在 wait 轮询
    # 的极端静默期），否则会误判空闲并多起一轮 run。默认 1 小时。
    session_active_ttl_seconds: int = get_settings().agent_mailbox.session_active_ttl_seconds
    # 暂停态（HITL paused）会话占用标记的 TTL（秒）。paused 表示会话仍在等待人工介入，
    # 不释放占用；其 TTL 应大于主 Agent HITL 的过期/取消上限（默认按 7 天），
    # 使"过期后被唤醒"与"仍可能被续跑"之间保持足够的安全间隔。
    session_paused_ttl_seconds: int = get_settings().agent_mailbox.session_paused_ttl_seconds
    # 会话占用标记的心跳节流间隔（秒）：事件流逐事件刷新标记会按该间隔节流，
    # 避免每个 token 事件都产生一次 Redis 往返。默认 60 秒（远小于 TTL）。
    session_touch_interval_seconds: int = get_settings().agent_mailbox.session_touch_interval_seconds

    # ---- 实时内容事件合并配置（见 docs/live-content-event-coalescing.md）----
    # 运行期把连续的纯文本内容增量（RunContent / TeamRunContent /
    # RunIntermediateContent）在进入事件处理器之前合并为一条，减少 Redis 写入
    # 与 SSE 帧数。默认开启；非内容事件的消费确认屏障保证会话终态的发布顺序。
    # 配置在进程启动时读取，调整环境变量后需要重新加载进程。
    live_content_coalesce_enabled: bool = get_settings().live_content_coalesce.enabled
    # 单段最多合并的原始事件数。达到上限立即冲刷。
    live_content_coalesce_max_events: int = get_settings().live_content_coalesce.max_events
    # 单段最长等待时间（毫秒）。超时由独立定时信号触发冲刷，不重启上游读取。
    live_content_coalesce_window_ms: int = get_settings().live_content_coalesce.window_ms

    # ---- 数字员工 JWT 鉴权配置 ----
    # 数字员工（AgentOS 部署）可配置要求 Authorization，平台统一采用 JWT(RS256)。
    # 编排方为 need_auth=True 的数字员工签发 JWT，经 agno 标准接口
    # (arun/acontinue_run/cancel)的 auth_token 下发。私钥运行时按项目组(group_name)
    # 通过 WebApiClient 异步获取，会话级 ContextVar 缓存（见
    # digital_worker/jwt_token_issuer.py），不在此配置、不走环境变量。
    # jwt_issuer/jwt_audience：claim 占位值，待平台约定后对齐。
    # jwt_ttl_seconds：JWT 有效期（秒），过期后重签。
    jwt_issuer: str = getenv("JWT_ISSUER", "qa-agent")
    jwt_audience: str = getenv("JWT_AUDIENCE", "digital-worker")
    jwt_ttl_seconds: int = int(getenv("JWT_TTL_SECONDS", str(3600)))

    # ---- 事件循环停顿诊断配置 ----
    # 由 EVENT_LOOP_WATCHDOG_ 前缀的环境变量解析（见 diagnostics/event_loop_watchdog.py
    # 与 docs/event-loop-stall-diagnostics.md）。非法取值整体回退安全默认值并记录
    # config_error，由看门狗在启动后限频上报状态，不会阻止业务启动。
    # 只在 full / local-dev 的装配路径被消费；只读模式不安装诊断生命周期。
    event_loop_watchdog: EventLoopWatchdogConfig = Field(
        default_factory=parse_event_loop_watchdog_config
    )


default_config = Configuration(
    models=ModelConfiguration(
        llm_model=llm_model,
        vlm_model=vlm_model,
        flash_llm_model=flash_llm_model,
    ),
    db=DbConfiguration(
        db_url="postgresql+psycopg://postgres:postgres@localhost:5432/agno_db",
    ),    
    debug_mode=False,
)

dev_config = Configuration(
    models=ModelConfiguration(
        llm_model=dev_llm_model,
        vlm_model=dev_vlm_model,
        flash_llm_model=flash_llm_model,
    ),
    db=DbConfiguration(
        db_url=getenv("PGDB_URL"),
    ) if getenv("PGDB_URL") else None,
    debug_mode=True,
)

prod_config = Configuration(
    models=ModelConfiguration(
        llm_model=llm_model,
        vlm_model=vlm_model,
        flash_llm_model=flash_llm_model,
    ),
    db=DbConfiguration(
        db_url=getenv("PGDB_URL"),
    ) if getenv("PGDB_URL") else None,
    debug_mode=False,
)


_config_cache: dict[str, Configuration] = {
    "default": default_config,
    "dev": dev_config,
    "prod": prod_config,
}

_active_key = "default"


def set_config(key: str, config: Configuration) -> Configuration:
    _config_cache[key] = config
    return use_config(key)


def use_config(key: str = "default") -> Configuration:
    global _active_key
    _active_key = key
    return _config_cache.get(key, default_config)


def get_active_config() -> Configuration:
    return _config_cache.get(_active_key, default_config)


__all__ = [
    "RUN_MODE_ENV",
    "Configuration",
    "DbConfiguration",
    "ModelConfiguration",
    "RunMode",
    "get_active_config",
    "resolve_run_mode",
    "set_config",
    "use_config",
]
