"""数字员工专用连接池，不参与 agno 默认客户端的清理。"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Iterator
from contextlib import AsyncExitStack, contextmanager
from contextvars import ContextVar
from threading import Lock

import httpx

_client_lock = Lock()
_async_client: httpx.AsyncClient | None = None
_sync_client: httpx.Client | None = None
_response_cleanup: ContextVar[AsyncExitStack | None] = ContextVar(
    "digital_worker_response_cleanup", default=None,
)
_response_observer: ContextVar[Callable[[httpx.Response], None] | None] = ContextVar(
    "digital_worker_response_observer", default=None,
)

# 并发连接上限，对异步池与同步池取同一口径。
# 数字员工调用以 SSE 长连接为主，一个执行中的 run 在整个执行期间独占一条连接，
# 该上限实际就是单进程可并行的数字员工 run 数（直连与编排两条路径共用本池）。
# 100 在会话并发升高后会把排队表现为 PoolTimeout（归类 stream_interrupt，不可
# 重试），故抬高到 500；空闲连接另受 max_keepalive_connections 约束，不随上限堆积。
_MAX_CONNECTIONS = 500


async def _read_error_body(response: httpx.Response) -> None:
    """登记本轮响应的关闭责任，并预读错误响应供诊断和后台降级使用。"""
    cleanup = _response_cleanup.get()
    if cleanup is not None:
        cleanup.push_async_callback(response.aclose)
    observer = _response_observer.get()
    if observer is not None:
        observer(response)
    if response.status_code >= 400:
        try:
            await response.aread()
        except Exception:
            pass


@contextmanager
def capture_stream_responses(
    cleanup: AsyncExitStack,
    on_response: Callable[[httpx.Response], None] | None = None,
) -> Iterator[None]:
    """在一次拉取期间登记 HTTP 响应，由本轮消费退出时关闭。

    agno 多层生成器未完整转发关闭，单独关闭最外层不能保证连接释放。这里直接登记
    响应，不复制框架请求方法；只在拉取事件时绑定，交付事件前恢复上下文，避免并行流串用。
    """
    token = _response_cleanup.set(cleanup)
    observer_token = _response_observer.set(on_response)
    try:
        yield
    finally:
        _response_observer.reset(observer_token)
        _response_cleanup.reset(token)


def _get_async_client() -> httpx.AsyncClient:
    """返回进程内复用的数字员工异步客户端。"""
    global _async_client
    with _client_lock:
        if _async_client is None or _async_client.is_closed:
            _async_client = httpx.AsyncClient(
                limits=httpx.Limits(
                    max_connections=_MAX_CONNECTIONS,
                    max_keepalive_connections=20,
                ),
                timeout=httpx.Timeout(60.0, connect=10.0),
                http2=False,
                follow_redirects=True,
                event_hooks={"response": [_read_error_body]},
            )
        return _async_client


def _get_sync_client() -> httpx.Client:
    """返回进程内复用的数字员工同步客户端，用于远程配置查询。"""
    global _sync_client
    with _client_lock:
        if _sync_client is None or _sync_client.is_closed:
            _sync_client = httpx.Client(
                limits=httpx.Limits(
                    max_connections=_MAX_CONNECTIONS,
                    max_keepalive_connections=20,
                ),
                timeout=httpx.Timeout(60.0, connect=10.0),
                http2=False,
                follow_redirects=True,
            )
        return _sync_client


def install_digital_worker_http_clients() -> None:
    """为 AgentOSClient 安装独立连接池，重复调用不重建客户端。

    当前 agno 未提供客户端注入参数。相比复制请求方法或替换框架全局客户端，
    只重绑该模块的两个取用入口，保留请求序列化、鉴权与逐请求超时实现，
    且不影响模型等其它调用方使用的默认客户端。
    """
    import agno.client.os as agentos_client

    agentos_client.get_default_async_client = _get_async_client
    agentos_client.get_default_sync_client = _get_sync_client


async def close_digital_worker_http_clients() -> None:
    """排空完成或等待超时后关闭专用连接池，同步清理在线程池执行。"""
    global _async_client, _sync_client
    with _client_lock:
        async_client, sync_client = _async_client, _sync_client
        _async_client = None
        _sync_client = None
    try:
        if async_client is not None and not async_client.is_closed:
            await async_client.aclose()
    finally:
        if sync_client is not None and not sync_client.is_closed:
            await asyncio.to_thread(sync_client.close)
