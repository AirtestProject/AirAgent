"""远程 background 能力探测与进程级缓存。

探测分两类端点：
- ``GET /info``：远端 agno 版本是否支持 background，按 base_url 缓存；
- ``GET /agents/{id}`` / ``GET /teams/{id}``：实体配置快照。一次请求同时解析
  外部适配器 / 沙箱标记、factory 标记和 db_id，供两个实体能力函数共享。

探测一律按“宁可漏开，不可误发”的保守口径：失败、超时或不可判定时禁用
background，不阻断 run。
"""

from __future__ import annotations

import asyncio
import re
from dataclasses import dataclass
from time import monotonic
from typing import Any, Generic, TypeVar

from agno.agent import RemoteAgent
from agno.team import RemoteTeam
from agno.utils.log import log_warning

from digital_worker.events import (
    runnable_entity_id as _extract_runnable_remote_id,
)


# ---------- 探测参数 ----------
# 单次远端探测超时：远端挂起也不拖慢 run 启动
_REMOTE_PROBE_TIMEOUT_SECONDS = 3.0

# 探测结果缓存 TTL（进程级；探测失败不缓存，下次运行重试）
_PROBE_CACHE_TTL_SECONDS = 300.0

# 单类探测缓存容量上限：超出后优先淘汰探测发起最早的条目，避免字典随
# 探测过的实体 / 服务地址数量持续膨胀
_PROBE_CACHE_MAX_ENTRIES = 1024

# 远端 agno 版本下限：background 需要 >= 2.6.0
_AGNO_BACKGROUND_MIN_VERSION = (2, 6, 0)

# 实体配置探测键：(base_url, kind, entity_id)。kind 入键防同名 agent/team 互相污染。
_EntityKey = tuple[str, str, str]

_K = TypeVar("_K")
_V = TypeVar("_V")


class _ProbeCache(Generic[_K, _V]):
    """进程级探测结果缓存：TTL 过期 + 容量上限。

    条目值同时记录探测发起时刻，既用于 TTL 判定，也用于并发回写排序。
    过期条目在读取命中时删除；未访问的过期条目会在容量达到上限时按最旧
    发起时刻优先淘汰，因此字典不会无限增长。
    """

    def __init__(self, *, ttl_seconds: float, max_entries: int) -> None:
        self._ttl_seconds = ttl_seconds
        self._max_entries = max_entries
        self._entries: dict[_K, tuple[_V, float]] = {}

    def __len__(self) -> int:
        return len(self._entries)

    def get(self, key: _K, *, now: float) -> _V | None:
        """读取未过期结果；过期条目就地删除后按未命中处理。"""
        entry = self._entries.get(key)
        if entry is None:
            return None
        value, probe_started = entry
        if now - probe_started >= self._ttl_seconds:
            del self._entries[key]
            return None
        return value

    def store(self, key: _K, value: _V, *, probe_started: float) -> _V:
        """并发探测竞态下安全回写探测缓存，返回本次应采用（回写或已存在）的结论。

        探测在发起后最长 ``_REMOTE_PROBE_TIMEOUT_SECONDS`` 才完成，期间另一路对
        同一 key 的并发探测可能已完成回写。若仍无条件
        ``cache[key] = (value, 发起时刻)``，“发起更早、返回更晚”的陈旧结论会
        后写覆盖更新鲜的结论（last-writer-wins）——最危险方向是陈旧 False
        （保留 background）覆盖新 True（禁用）：远端重部署为外部适配器后，后续
        run 仍按旧 False 带 background 启动，直接 encode 崩溃。故仅当缓存现有
        条目的发起时刻不晚于本次发起时刻时才回写；已存在更鲜条目（发起更晚）
        则不覆盖、直接采用其值。时间戳统一记录探测**发起**时刻，它才是结论所
        对应观测的新鲜度。asyncio 单线程下 get/set 之间无 await，判断与回写原子。
        """
        existing = self._entries.get(key)
        if existing is not None and existing[1] > probe_started:
            return existing[0]
        self._entries[key] = (value, probe_started)
        self._evict_oldest()
        return value

    def _evict_oldest(self) -> None:
        """容量超限时淘汰探测发起时刻最早的条目（过期条目必然最先被淘汰）。"""
        while len(self._entries) > self._max_entries:
            oldest_key = min(self._entries, key=lambda key: self._entries[key][1])
            del self._entries[oldest_key]


@dataclass(frozen=True, kw_only=True)
class _EntityCapabilities:
    """实体配置中与 background 决策相关的字段快照。

    一次配置读取同时解析，供 ``is_external_adapter_remote`` /
    ``remote_entity_has_db`` 共享，避免同一实体重复请求配置。
    """

    is_factory: bool
    external_adapter_or_sandbox: bool
    has_db: bool


# 两类探测的键空间和值类型不同（实体配置按实体、版本按 base_url），分别使用
# 同一套 TTL/容量缓存机制，避免异构键值混在同一字典里；两类容量各自受限。
_entity_capabilities_cache: _ProbeCache[_EntityKey, _EntityCapabilities] = _ProbeCache(
    ttl_seconds=_PROBE_CACHE_TTL_SECONDS,
    max_entries=_PROBE_CACHE_MAX_ENTRIES,
)
_agno_version_cache: _ProbeCache[str, bool] = _ProbeCache(
    ttl_seconds=_PROBE_CACHE_TTL_SECONDS,
    max_entries=_PROBE_CACHE_MAX_ENTRIES,
)


def _entity_key(runnable: Any) -> _EntityKey | None:
    """返回实体配置探测的缓存键；非 agent/team 实体或缺少实体 ID 时返回 None。"""
    if isinstance(runnable, RemoteAgent):
        kind = "agent"
    elif isinstance(runnable, RemoteTeam):
        kind = "team"
    else:
        return None
    entity_id = _extract_runnable_remote_id(runnable)
    if not entity_id:
        return None
    return (getattr(runnable, "base_url", "") or "", kind, entity_id)


def _entity_capabilities_from_config(config: Any) -> _EntityCapabilities:
    """从远端实体配置中解析 background 决策相关字段。

    - ``metadata.framework``：agno 2.6 外部适配器 minimal response 的标记；
    - ``metadata.sdk``：agno 3.x 起外部适配器 minimal response 的标记（2.6 没有
      该键）；任一存在都按外部适配器处理；
    - ``sandboxed=True``：agno 3.x 新增的沙箱实体标记。旧版没有该字段，显式
      ``is True`` 兼容缺失，也避免 MagicMock 自动属性把标准实体误判为沙箱。
    """
    metadata = getattr(config, "metadata", None)
    metadata = metadata if isinstance(metadata, dict) else {}
    return _EntityCapabilities(
        is_factory=bool(getattr(config, "is_factory", False)),
        external_adapter_or_sandbox=bool(
            metadata.get("framework")
            or metadata.get("sdk")
            or getattr(config, "sandboxed", None) is True
        ),
        has_db=bool(getattr(config, "db_id", None)),
    )


async def _read_entity_capabilities(
    runnable: Any, *, auth_token: str | None
) -> _EntityCapabilities | None:
    """读取远端实体配置并缓存能力快照。

    ``GET /agents/{id}`` / ``GET /teams/{id}`` 的返回体一次解析出 metadata、
    sandboxed 和 db_id；同一实体的两个能力函数共享该快照。接口不可达 / 探测
    超时（``_REMOTE_PROBE_TIMEOUT_SECONDS``）/ 非 agent-team 实体均返回
    ``None``，且不缓存失败结果，下次运行重试；配置字段缺失按能力的保守方向
    解析（非外部适配器、无 DB）。

    ``auth_token`` 非空时以 ``Authorization: Bearer <jwt>`` 请求，覆盖
    ``need_auth`` 员工（其远端 ``/agents/{id}`` 受 JWT 中间件保护，不带会 401）。
    """
    key = _entity_key(runnable)
    client = getattr(runnable, "agentos_client", None)
    if key is None or client is None:
        return None
    probe_started = monotonic()
    cached = _entity_capabilities_cache.get(key, now=probe_started)
    if cached is not None:
        return cached
    _, kind, entity_id = key
    try:
        if auth_token:
            headers = runnable._get_auth_headers(auth_token)
            coro = (
                client.aget_agent(entity_id, headers=headers)
                if kind == "agent"
                else client.aget_team(entity_id, headers=headers)
            )
        else:
            coro = (
                runnable.get_agent_config()
                if kind == "agent"
                else runnable.get_team_config()
            )
        config = await asyncio.wait_for(coro, timeout=_REMOTE_PROBE_TIMEOUT_SECONDS)
    except Exception as exc:  # noqa: BLE001 —— 探测失败/超时无法判定，保守禁用 background
        log_warning(
            "digital_worker 实体配置探测失败 url=%s kind=%s entity_id=%s，"
            "不缓存本次结果（下次运行重试）: %r",
            key[0],
            kind,
            entity_id,
            exc,
        )
        return None
    return _entity_capabilities_cache.store(
        key,
        _entity_capabilities_from_config(config),
        probe_started=probe_started,
    )


async def is_external_adapter_remote(runnable: Any, *, auth_token: str | None = None) -> bool | None:
    """探测远端数字员工是否为外部框架适配器 / 沙箱实体，或不可静态判定的
    实体（factory）。

    背景：外部适配器（如 claude agent、opencode）与沙箱实体对
    ``background`` 的支持随 agno 版本不同：
    - agno 2.6：``BaseExternalAgent.arun`` 没有 background 参数，参数被
      ``**kwargs`` 静默吞掉、仍产出原始事件对象；远端 resumable streamer 透传给
      StreamingResponse 会触发 ``RunStartedEvent.encode`` 崩溃；
    - agno 3.x：``BaseExternalAgent`` 已显式支持 background，但第三方
      ``AgentProtocol`` 适配器仍可能忽略该参数；带 sandbox 的实体还会先走
      ``sandbox_run_response``，要求远端配置 durable queue。
    因此这里仍按"确认是标准 agno Agent/Team 之外一律禁用 background"的保守口径
    判定：宁可漏开，不可误发。

    判定依据是 ``_read_entity_capabilities`` 读取的实体配置快照，与
    ``remote_entity_has_db`` 共用同一次 ``GET /agents/{id}`` /
    ``GET /teams/{id}`` 请求及缓存：
    - ``metadata.framework`` / ``metadata.sdk``：外部适配器标记；
    - ``sandboxed=True``：沙箱实体标记（缺失按非沙箱处理）。

    ``AgentFactory`` / ``TeamFactory`` 注册实体（``is_factory=True``）运行时才
    resolve 出真实对象，无法静态判定 resolve 结果是否支持 background，保守返回
    ``None``。配置快照本身按 TTL 缓存（factory 标记在远端注册信息不变时保持
    稳定），本次调用不重复请求。

    返回三态：
    - ``True``：确认是外部适配器或沙箱实体，调用方应禁用 background；
    - ``False``：确认是标准 agno Agent/Team（无 framework/sdk 标记、非沙箱），
      可保留 background；
    - ``None``：探测失败（网络错误 / 远端不可达 / 鉴权失败 / 挂起超时 / client
      缺失等）或 factory 等不可判定实体，无法判定——调用方应保守禁用 background。
      对旧版外部适配器而言，400 降级兜底无效（其 arun 静默吞掉 background、不返回
      400），探测失败若保留 background 会直接触发 encode 崩溃，故失败方向必须取
      "禁用"。

    仅 ``RemoteAgent`` / ``RemoteTeam`` 需要探测（RemoteWorkflow 已在
    ``stream_remote_run`` 按类型排除；其余对象视为非远程实体返回 False）。
    无法取得配置快照时不缓存，下次运行重试。
    """
    if not isinstance(runnable, (RemoteAgent, RemoteTeam)):
        return False
    capabilities = await _read_entity_capabilities(runnable, auth_token=auth_token)
    if capabilities is None or capabilities.is_factory:
        return None
    return capabilities.external_adapter_or_sandbox


def _is_agno_version_sufficient(version: str) -> bool:
    """判断远端 agno 版本号是否达到 ``_AGNO_BACKGROUND_MIN_VERSION``（2.6.0）。

    版本号形如 ``2.6.20`` / ``2.6.0rc1``，取前三个数字段按 (major, minor, patch)
    比较；解析不出完整三段视为不达标（返回 False）。
    """
    numbers = re.findall(r"\d+", version or "")
    if len(numbers) < 3:
        return False
    try:
        parts = tuple(int(numbers[i]) for i in range(3))
    except ValueError:
        return False
    return parts >= _AGNO_BACKGROUND_MIN_VERSION


async def remote_agno_version_supports_background(
    runnable: Any, *, auth_token: str | None = None
) -> bool:
    """探测远端 agno 版本是否支持 background（>= 2.6.0）。

    通过远端 ``GET /info`` 返回的 ``agno_version`` 字段判定；接口不可达 / 字段
    缺失 / 版本号解析失败 / 探测超时（``_REMOTE_PROBE_TIMEOUT_SECONDS``）均视为
    不达标（返回 False，禁用 background）。``/info`` 在 AgentOS JWT 中间件白名单内
    （无需鉴权），仍统一带 auth headers 兼容旧服务。
    结果按 base_url 缓存 TTL；探测失败不缓存，下次运行重试。
    """
    client = getattr(runnable, "agentos_client", None)
    if client is None:
        return False
    base_url = getattr(runnable, "base_url", "") or ""
    probe_started = monotonic()
    cached = _agno_version_cache.get(base_url, now=probe_started)
    if cached is not None:
        return cached
    try:
        data = await asyncio.wait_for(
            client._aget("/info", headers=runnable._get_auth_headers(auth_token)),
            timeout=_REMOTE_PROBE_TIMEOUT_SECONDS,
        )
        ok = _is_agno_version_sufficient(str((data or {}).get("agno_version", "")))
    except Exception as exc:  # noqa: BLE001 —— 探测失败不阻断 run，按不达标禁用 background
        log_warning(
            "digital_worker agno 版本探测失败 url=%s/info，按不达标禁用 background"
            "（不缓存，下次运行重试）: %r",
            base_url,
            exc,
        )
        return False
    return _agno_version_cache.store(base_url, ok, probe_started=probe_started)


async def remote_entity_has_db(
    runnable: Any, *, auth_token: str | None = None
) -> bool:
    """探测远端实体是否配置了 DB。

    ``GET /agents/{id}`` / ``GET /teams/{id}`` 返回的 ``db_id`` 非空视为配置了
    DB——background 依赖 DB 缓冲 detached run 的事件，未配 DB 的实体带
    ``background=True`` 会被远端 400 拒绝。与 ``is_external_adapter_remote``
    共用同一份实体配置快照和缓存：先调用者发起一次请求，后调用者直接命中。
    接口不可达 / 字段缺失 / 探测超时（``_REMOTE_PROBE_TIMEOUT_SECONDS``）视为
    不支持（返回 False，禁用 background）；探测失败不缓存，下次运行重试。
    仅 agent / team 需要探测（workflow 已在 ``stream_remote_run`` 按"非 workflow"
    条件排除）。
    """
    capabilities = await _read_entity_capabilities(runnable, auth_token=auth_token)
    return capabilities.has_db if capabilities is not None else False
