# coding=utf-8
"""项目侧事件流访问门面（agno 3.x）。

agno 3.x 把"run 事件传输"抽成可插拔的 ``BaseEventStream``：run 状态登记、事件写入、
回放与实时 tail 全在事件流对象上，由 ``agno.os.event_streams.get_event_stream()``
取用；``agno.os.managers`` 上的 ``event_buffer`` / ``sse_subscriber_manager`` 单例
只留给框架自身的遗留调用点（如 ``Workflow._persist_errored_run_stream``，且项目不再
替换该单例，见 ``redis_event_stream`` 模块说明）。

因此**业务代码一律经本模块访问事件流**，不再直接读写那两个单例：

- ``get_run_event_stream()``：取全局事件流实例（``add_event`` / ``get_last_index`` /
  ``replay`` 等能力都在它上面）；
- ``acomplete_run()``：写 run 终态（状态 + 唤醒所有 tail 的哨兵），并承载项目扩展的
  ``paused`` 保留时长——框架 ``BaseEventStream.complete_run`` 没有该形参，故在此按
  实现能力分派。

为什么不让调用方直接 ``from agno.os.event_streams import get_event_stream``：

1. ``retention`` 是项目对 Redis 适配器的扩展，需要一个统一的按能力分派点，否则每个
   调用方都要自己探测实现能力；
2. 框架模块路径或实现变化时只改本模块一处，与 ``utils.redis_client`` 收敛 Redis
   客户端的做法一致（历史教训：直接依赖框架内部单例，agno 一换实现就静默失效）。
"""

from __future__ import annotations

from typing import Optional

from agno.os.event_streams import get_event_stream
from agno.os.event_streams.base import BaseEventStream
from agno.run.base import RunStatus

from redis_event_stream import RedisBufferEventStream


def get_run_event_stream() -> BaseEventStream:
    """取当前全局事件流实例。

    未配置 Redis（或 Redis 启动不可达）时返回框架默认的
    ``InMemoryEventStream``；配置且可达时返回 ``RedisBufferEventStream``
    （由 ``full_app`` 经 ``AgentOS(event_stream=...)`` 在启动早期安装，
    见 ``redis_event_stream.build_redis_event_stream``）。

    Returns:
        BaseEventStream: 全局唯一的事件流实例。
    """
    return get_event_stream()


async def acomplete_run(
    run_id: str,
    status: RunStatus,
    *,
    retention: Optional[int] = None,
) -> None:
    """标记 run 终态并唤醒该 run 的所有 tail。

    框架契约下 ``paused`` 对事件流同样是终态（可续跑）：写状态 + 写哨兵，已订阅的
    SSE 连接立即收敛，不必等空闲探测。

    Args:
        run_id: run 标识。
        status: 终态（completed / error / cancelled / paused）；传入非终态时框架实现
            会按契约强制为 completed。
        retention: ``paused`` 态的事件保留时长（秒）。项目扩展，仅 Redis 适配器支持
            （内存实现无 TTL 概念，直接忽略）；未传或短于缓冲默认值时取适配器自身的
            ``retention_sec``（26h）。适配器保证重复写 paused 终态只延长、不缩短既有
            TTL，因此驱动收尾再写一次不会覆盖工作流按 HITL deadline 延长的窗口。
    """
    stream = get_run_event_stream()
    if retention is not None and isinstance(stream, RedisBufferEventStream):
        await stream.complete_run(run_id, status, retention=retention)
        return
    await stream.complete_run(run_id, status)


__all__ = ["acomplete_run", "get_run_event_stream"]
