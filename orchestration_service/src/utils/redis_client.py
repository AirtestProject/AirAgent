# coding=utf-8
"""项目全局 Redis 客户端工厂（同步 / 异步）。

## 为什么收敛到本模块

此前各业务模块（``utils/continue_lock``、``utils/hitl_registry``、
``utils/digital_worker_inflight``）都从
``agno.os.managers.event_buffer`` 上借 ``.r`` / ``.ar`` 句柄拿 Redis 客户端。
这样做有三个问题：

1. 事件缓冲是"事件传输"抽象，不是连接池提供者。借句柄让业务模块耦合框架单例的
   内部属性——agno 3.x 已把事件缓冲抽成可插拔的 ``get_event_stream()``，缓冲实现
   一变（例如不再暴露 ``.r``），业务模块就会静默退化为"Redis 不可用"；
2. "是否配置了 Redis"被隐式绑定成"monkey patch 是否已生效"，模块 import 顺序不同
   会拿到不同实现，行为难以推理；
3. 客户端构造参数（``decode_responses``、健康检查、超时、连接上限）散落在多个模块。

因此项目规定：**所有需要 Redis 客户端的地方一律经本模块获取**，不再从事件缓冲
取句柄。Redis 是否可用统一由 ``EVENT_BUFFER_REDIS_URL`` 配置判定，未配置时所有
getter 返回 None，调用方沿用既有降级策略（进程内锁 / 放行去重 / HITL 不可用）。

## 三类客户端

- **共享单例**：:func:`get_sync_redis_client` / :func:`get_async_redis_client`，
  供业务短命令使用（``SET NX EX`` 锁、HGET pending、去重标记等）。进程内按 URL
  缓存，多个模块共用一个连接池，不再各自建池。
- **独立实例**：:func:`create_sync_redis_client` / :func:`create_async_redis_client`，
  每次调用新建，调用方独占连接池。给需要与业务短命令隔离的组件使用（事件缓冲的
  XADD / XREAD BLOCK、取消状态管理），避免相互争用；也可通过 ``max_connections`` /
  ``socket_timeout`` 等参数为长阻塞命令定制容量与超时。

客户端统一 ``decode_responses=False``（与事件缓冲一致）：redis-py 返回 bytes，
由调用方按需解码，跨模块语义一致。

连接参数优先级：**调用方显式传入的参数 > URL 查询串 > 工厂默认值**。redis-py 的
``from_url`` 本身是"查询串优先"，本例会在构造前摘掉与显式参数同名的查询参数
（:func:`_drop_url_params`），保证调用方显式指定的超时、容量等"必须生效"的参数
不被 ``EVENT_BUFFER_REDIS_URL`` 里的同名参数反杀。

## cluster 分支

项目 Redis 为单实例部署。``cluster_mode`` 分支仅用于保留既有
``EVENT_BUFFER_REDIS_CLUSTER`` 配置的原有行为（该配置缺省关闭），新增业务不得依赖。
"""

from __future__ import annotations

from settings import get_settings
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import redis
import redis.asyncio as aioredis
from redis.asyncio.cluster import RedisCluster as AsyncRedisCluster
from redis.cluster import RedisCluster

from agno.utils.log import log_warning

# 空闲连接健康检查间隔（秒）。连接空闲超过该时长后，下次复用前先发 PING 探测：
#  - 探活：被代理/服务端掐掉的 stale 连接会在 PING 处暴露并重连，避免复用死连接
#    时撞 ECONNRESET（104）；PING 流量本身也让托管 Redis 代理不把连接当空闲回收。
#  - 取值应小于托管 Redis 代理的空闲连接超时（未知时保守取 30s）；0 表示禁用。
# 覆盖方式：REDIS_HEALTH_CHECK_INTERVAL 环境变量。
DEFAULT_HEALTH_CHECK_INTERVAL = get_settings().redis.health_check_interval

# 共享单例缓存：URL -> 客户端，None 表示该 URL 构造失败。按 URL 作 key，配置变更
# （含测试注入）时自然换新客户端，不会拿到陈旧连接。失败结果一并缓存（负缓存）：
# 构造失败是确定性的（``from_url`` 不建连，只有 URL 非法或 redis-py 不可用才会失败，
# 不随运行期网络状况变化），不缓存会让每次调用都重试构造并重复告警。
_shared_sync_clients: dict[str, redis.Redis | RedisCluster | None] = {}
_shared_async_clients: dict[str, aioredis.Redis | AsyncRedisCluster | None] = {}


def get_redis_url() -> str | None:
    """返回当前生效配置里的 Redis 连接 URL。

    Returns:
        URL 字符串；未配置时返回 None（此时 Redis 特性整体不可用）。
    """
    from configuration import get_active_config

    return get_active_config().event_buffer_redis_url


def is_redis_configured() -> bool:
    """判断当前是否配置了 Redis（不看连通性，只看 ``EVENT_BUFFER_REDIS_URL``）。"""
    return bool(get_redis_url())


def _resolve_target(
    redis_url: str | None,
    cluster_mode: bool | None,
) -> tuple[str | None, bool]:
    """归一化构造参数：URL / cluster 模式缺省时取自当前生效配置。

    Args:
        redis_url: 显式 URL；None 表示取当前生效配置。
        cluster_mode: 显式 cluster 开关；None 表示取当前生效配置。

    Returns:
        ``(redis_url, cluster_mode)`` 二元组。
    """
    if redis_url is None or cluster_mode is None:
        from configuration import get_active_config

        config = get_active_config()
        if redis_url is None:
            redis_url = config.event_buffer_redis_url
        if cluster_mode is None:
            cluster_mode = config.event_buffer_redis_cluster
    return redis_url, bool(cluster_mode)


def _drop_url_params(redis_url: str, names: set[str]) -> str:
    """摘掉 URL 中与显式参数同名的查询参数。

    redis-py 的 ``from_url`` 语义是"querystring 优先于关键字参数"（内部
    ``kwargs.update(parse_url(url))``），因此 ``?socket_timeout=3`` 会反过来覆盖
    调用方显式传入的 ``socket_timeout``。显式超时与连接上限是调用方"必须生效"的
    安全不变量，故在 ``from_url`` 之前把同名查询参数从 URL 中摘掉，让显式参数
    最终生效。

    只摘同名参数：URL 里其它参数（``client_name`` / ``retry_on_timeout`` / ``db``
    等）仍按 redis-py 语义生效。

    Args:
        redis_url: 原始连接 URL。
        names: 需要摘除的查询参数名集合。

    Returns:
        摘除同名参数后的 URL；URL 无查询串、无匹配参数或解析失败时原样返回
        （解析失败交由 ``from_url`` 抛它自己的错误）。
    """
    if not names:
        return redis_url
    try:
        parts = urlsplit(redis_url)
        if not parts.query:
            return redis_url
        pairs = parse_qsl(parts.query, keep_blank_values=True)
        kept = [(key, value) for key, value in pairs if key not in names]
        if len(kept) == len(pairs):
            return redis_url
        return urlunsplit(parts._replace(query=urlencode(kept)))
    except ValueError:
        return redis_url


def _explicit_param_names(**pairs: Any) -> set[str]:
    """挑出显式指定（非 None）的连接参数名。"""
    return {name for name, value in pairs.items() if value is not None}


def _client_kwargs(
    cluster_mode: bool,
    health_check_interval: int,
    max_connections: int | None,
    **extra: Any,
) -> dict[str, Any]:
    """组装客户端连接参数，剔除未显式指定的可选项。

    显式传 None 会覆盖 redis-py 的默认值（如 ``socket_keepalive=None``），故只把
    调用方真正指定的参数透传下去。调用方显式指定的连接参数保证最终生效——构造前
    会先摘掉 URL 中的同名查询参数，见 :func:`_drop_url_params`。

    cluster 模式只支持 db0，且连接上限由 cluster 自身管理，故 ``max_connections``
    在 cluster 分支被忽略（与改造前行为一致）。
    """
    kwargs: dict[str, Any] = {
        "decode_responses": False,
        "health_check_interval": health_check_interval,
    }
    if not cluster_mode and max_connections is not None:
        kwargs["max_connections"] = max_connections
    for name, value in extra.items():
        if value is not None:
            kwargs[name] = value
    return kwargs


def create_sync_redis_client(
    redis_url: str | None = None,
    *,
    cluster_mode: bool | None = None,
    health_check_interval: int = DEFAULT_HEALTH_CHECK_INTERVAL,
    max_connections: int | None = None,
) -> redis.Redis | RedisCluster | None:
    """新建一个同步 Redis 客户端（独立连接池，调用方持有）。

    与 :func:`get_sync_redis_client` 的区别：本函数每次调用都新建实例，不与业务
    短命令共享连接池。

    Args:
        redis_url: Redis 连接 URL；None 时取当前生效配置。
        cluster_mode: 是否 cluster 模式；None 时取当前生效配置。
        health_check_interval: 空闲连接健康检查间隔（秒），语义见模块常量。
        max_connections: 连接池上限；None 表示不限制（cluster 模式忽略本参数）。

    Returns:
        同步客户端；未配置 Redis URL 时返回 None。

    Raises:
        ValueError: URL 非法（redis-py 解析失败）等构造异常，由调用方决定降级方式。
    """
    redis_url, cluster_mode = _resolve_target(redis_url, cluster_mode)
    if not redis_url:
        return None
    # 显式参数优先：from_url 中 querystring 优先级更高，先摘掉同名参数。
    redis_url = _drop_url_params(
        redis_url, _explicit_param_names(max_connections=max_connections)
    )
    kwargs = _client_kwargs(cluster_mode, health_check_interval, max_connections)
    if cluster_mode:
        # Redis Cluster 只支持 db0，URL 中不应带 /N 数据库号。
        return RedisCluster.from_url(redis_url, **kwargs)
    return redis.Redis.from_url(redis_url, **kwargs)


def create_async_redis_client(
    redis_url: str | None = None,
    *,
    cluster_mode: bool | None = None,
    health_check_interval: int = DEFAULT_HEALTH_CHECK_INTERVAL,
    max_connections: int | None = None,
    socket_timeout: float | None = None,
    socket_connect_timeout: float | None = None,
    socket_keepalive: bool | None = None,
) -> aioredis.Redis | AsyncRedisCluster | None:
    """新建一个异步 Redis 客户端（独立连接池，调用方持有）。

    Args:
        redis_url: Redis 连接 URL；None 时取当前生效配置。
        cluster_mode: 是否 cluster 模式；None 时取当前生效配置。
        health_check_interval: 空闲连接健康检查间隔（秒），语义见模块常量。
        max_connections: 连接池上限；None 表示不限制（cluster 模式忽略本参数）。
        socket_timeout: 单条命令的 socket 超时（秒）；长阻塞命令（如
            ``XREAD BLOCK``）需要显式设置，否则半开连接会让 await 永久挂起。
        socket_connect_timeout: 建连/重连超时（秒），防止连接网关黑洞时无限等待。
        socket_keepalive: 是否开启内核级保活探测。

    上面这些连接参数一旦显式传入就保证生效：URL 查询串里的同名参数会被摘掉，
    避免 redis-py 的 querystring 优先语义反过来覆盖调用方强制值。

    Returns:
        异步客户端；未配置 Redis URL 时返回 None。

    Raises:
        ValueError: URL 非法（redis-py 解析失败）等构造异常，由调用方决定降级方式。
    """
    redis_url, cluster_mode = _resolve_target(redis_url, cluster_mode)
    if not redis_url:
        return None
    # 显式参数优先：from_url 中 querystring 优先级更高，先摘掉同名参数。
    redis_url = _drop_url_params(
        redis_url,
        _explicit_param_names(
            max_connections=max_connections,
            socket_timeout=socket_timeout,
            socket_connect_timeout=socket_connect_timeout,
            socket_keepalive=socket_keepalive,
        ),
    )
    kwargs = _client_kwargs(
        cluster_mode,
        health_check_interval,
        max_connections,
        socket_timeout=socket_timeout,
        socket_connect_timeout=socket_connect_timeout,
        socket_keepalive=socket_keepalive,
    )
    if cluster_mode:
        return AsyncRedisCluster.from_url(redis_url, **kwargs)
    return aioredis.Redis.from_url(redis_url, **kwargs)


def get_sync_redis_client() -> redis.Redis | RedisCluster | None:
    """返回进程内共享的同步 Redis 客户端（业务短命令用）。

    首次调用时按当前配置构造并按 URL 缓存，后续调用复用同一连接池。构造失败只记
    告警并返回 None——调用方据此走"Redis 不可用"的降级分支，不因 Redis 故障中断
    主流程；失败结果同样按 URL 缓存，避免每次调用重复构造与刷告警。

    Returns:
        同步客户端；未配置 Redis 或构造失败时返回 None。
    """
    redis_url = get_redis_url()
    if not redis_url:
        return None
    if redis_url in _shared_sync_clients:
        return _shared_sync_clients[redis_url]
    client: redis.Redis | RedisCluster | None = None
    try:
        client = create_sync_redis_client(redis_url)
    except Exception as exc:  # noqa: BLE001 - Redis 不可用必须降级而非抛出
        log_warning("创建共享同步 Redis 客户端失败，Redis 视为不可用: %s", exc)
    _shared_sync_clients[redis_url] = client
    return client


def get_async_redis_client() -> aioredis.Redis | AsyncRedisCluster | None:
    """返回进程内共享的异步 Redis 客户端（业务短命令用，async 协程内调用）。

    语义与 :func:`get_sync_redis_client` 一致：按 URL 缓存连接池（含失败负缓存），
    构造失败返回 None。

    Returns:
        异步客户端；未配置 Redis 或构造失败时返回 None。
    """
    redis_url = get_redis_url()
    if not redis_url:
        return None
    if redis_url in _shared_async_clients:
        return _shared_async_clients[redis_url]
    client: aioredis.Redis | AsyncRedisCluster | None = None
    try:
        client = create_async_redis_client(redis_url)
    except Exception as exc:  # noqa: BLE001 - Redis 不可用必须降级而非抛出
        log_warning("创建共享异步 Redis 客户端失败，Redis 视为不可用: %s", exc)
    _shared_async_clients[redis_url] = client
    return client


__all__ = [
    "DEFAULT_HEALTH_CHECK_INTERVAL",
    "create_async_redis_client",
    "create_sync_redis_client",
    "get_async_redis_client",
    "get_redis_url",
    "get_sync_redis_client",
    "is_redis_configured",
]
