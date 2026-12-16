# coding=utf-8
"""把项目的 :class:`RedisEventsBuffer` 适配成 agno 3.x 原生的 ``BaseEventStream``。

背景（为什么需要这个适配器）：
agno 3.x 把事件缓冲抽象成可插拔的 ``get_event_stream()``，默认实现是
``InMemoryEventStream``——它只是**旧同步 ``EventsBuffer`` 接口的包装器**：
``add_event`` → ``buffer.add_event``、``replay`` → ``buffer.get_events``、
``get_event_count``/``get_last_index``/``get_run_status`` 全部落到同步方法。
若把项目带 Redis 同步客户端的 ``RedisEventsBuffer`` 直接装进这条链路，框架的每一条
发布/读取都会在事件循环里做一次同步 Redis 往返（``add_event`` 的 Lua、
``get_events`` 的 XRANGE、``HGET`` 状态）。这也正是此前必须 monkey patch
``/resume`` 生成器的根因。

本模块用一个薄适配器把缓冲**已有的异步接口**（``add_event_async`` /
``aget_events`` / 异步孪生的状态与计数方法）接到框架的异步契约上：框架的
后台生产者（``Workflow._apublish_stream_event``）、``/resume`` 路由、
续跑流状态辅助（``amark_continue_stream_running`` 等）拿到本适配器后全程
异步，无需再覆写框架路由。项目业务代码经 :mod:`utils.event_stream` 门面
（``get_run_event_stream`` / ``acomplete_run``）取同一个实例。

**安装点**：:func:`build_redis_event_stream` 负责按配置构造实例，由
``full_app`` 作为 ``AgentOS(event_stream=...)`` 传入；``AgentOS.__init__``
会先于 agents/workflows 初始化与 ``queue`` 接线调用 ``set_event_stream()``。
未配置 Redis（或构造失败降级）时返回 ``None``，框架保持默认的内存事件流。
此前这一步藏在 ``agno_monkey_patch._replace_managers`` 里（随事件缓冲单例替换
一起做，该函数已删除），现按框架原生入口显式安装；``agno.os.managers`` 上的
``event_buffer`` / ``sse_subscriber_manager`` 单例**不再被替换**。

设计取舍：

- **复用而非重写**：事件载荷压缩（``_alias_keys``）、超限截断
  （``_truncate_event_payload``）、上下文快照去重（``ctx:<hash>``）、TTL 与
  HITL 保留时长（25h 兜底 / 26h paused）全部留在 ``RedisEventsBuffer`` 内，
  适配器只做接口转换。备选方案是把这些能力搬进 ``RedisEventStream`` 子类，
  但那会复制一份成熟的压缩/截断实现，且拉长升级 diff 面。
- **实时 tail 用 Stream 游标续接**：``tail`` 先用 ``aget_events_with_cursor``
  回放前缀并取得扫描结束时的 message id，再用 ``aread_event_batch`` 从该 id
  起 XREAD BLOCK。回放与实时读同一条 Stream、同一个游标，故"扫描结束 → 实时
  读取开始"之间写入的事件既不会漏（游标之后的都被 XREAD 捕获），也不会重
  （与回放前缀的重叠按 ``event_index`` 去重）——不需要额外的进程内订阅对象。
  旧实现（``RedisSSESubscriberManager`` + ``_StreamQueue``）是 agno 2.x
  "缓冲与订阅两条通道"的遗留：它每次挂载 tail 都在事件循环里做一次同步
  XREVRANGE 解析 ``$``，空闲兜底里还做同步 HGET。agno 3.1.2 的断线重连只认
  ``get_event_stream()`` 的 ``replay`` / ``tail``（框架自带的 ``RedisEventStream``
  同样没有订阅管理器），该实现已随适配器内联而删除。
- **刻意不实现写入代际栅栏**：``begin_attempt`` 保持基线的 no-op。项目的缓冲
  没有 generation 概念，跨 pod 单写者由 ``utils/continue_lock.py`` 的分布式锁
  保证；引入栅栏需要给 Lua 脚本加字段并改 key 布局，属于独立变更。
"""

from __future__ import annotations

import contextlib
from typing import Any, AsyncIterator, List, Optional, Tuple

from agno.os.event_streams.base import BaseEventStream
from agno.os.utils import format_sse_event_with_index
from agno.run.base import RunStatus
from agno.utils.log import log_debug, log_info, log_warning

from redis_event_buffer import RedisEventsBuffer

# 与框架内各实现保持一致的"流视角终态"：paused 对 stream 而言也是终态（可续跑）。
_TERMINAL_STATUSES = (
    RunStatus.completed,
    RunStatus.error,
    RunStatus.cancelled,
    RunStatus.paused,
)

# 单次 XREAD BLOCK 的时长。它同时是"生产者异常退出且未写哨兵"的探测周期：
# 阻塞超时后查一次 run 状态，终态/未知即收尾。取 5s 是为了让兜底收敛足够快，
# 又不至于把每次空转都变成一次状态读取。
_TAIL_BLOCK_MS = 5000


class RedisBufferEventStream(BaseEventStream):
    """项目 Redis 事件缓冲的 ``BaseEventStream`` 适配器。

    该实例由 :func:`build_redis_event_stream` 构造，并在 ``full_app`` 里作为
    ``AgentOS(event_stream=...)`` 传入（``AgentOS.__init__`` 内部调用
    ``set_event_stream()``），替代默认的 ``InMemoryEventStream``，使框架所有的事件流
    调用都走异步 Redis。缓冲区实例只由本适配器持有：``agno.os.managers.event_buffer``
    单例保持框架的内存实现不动（它的写入对任何读路径都不可见，故不再替换）。

    Args:
        buffer: 项目 :class:`RedisEventsBuffer` 实例，只由本适配器持有；
            ``agno.os.managers.event_buffer`` 保持框架的内存实现不动（它的写入
            对任何读路径都不可见，故不再替换）。业务代码一律经
            ``utils.event_stream`` 门面访问事件流。实时 tail 也从该缓冲的同一条
            Stream 读取，故不需要第二个协作者对象。
    """

    def __init__(self, buffer: RedisEventsBuffer) -> None:
        self._buffer = buffer

    # ------------------------------------------------------------------
    # run 生命周期
    # ------------------------------------------------------------------

    async def register_run(self, run_id: str, status: RunStatus = RunStatus.pending) -> None:
        """预登记 run（幂等，已有状态不被覆盖）。"""
        await self._buffer.aregister_run(run_id, status)

    async def set_run_status(
        self, run_id: str, status: RunStatus, generation: Optional[int] = None
    ) -> None:
        """更新已登记 run 的状态；``generation`` 未使用（无代际栅栏，见模块 docstring）。"""
        await self._buffer.aset_run_status(run_id, status)

    async def get_run_status(self, run_id: str) -> Optional[RunStatus]:
        """返回 run 状态；未知/读取失败返回 None（框架据此走 DB 回放）。"""
        return await self._buffer.aget_run_status(run_id)

    async def complete_run(
        self,
        run_id: str,
        status: RunStatus,
        generation: Optional[int] = None,
        *,
        retention: Optional[int] = None,
    ) -> None:
        """标记终态：一次写入完成状态、TTL 与哨兵（唤醒所有 tail）。

        Args:
            retention: ``paused`` 态的事件保留时长（秒）。**项目扩展**：框架
                ``BaseEventStream.complete_run`` 没有该形参，用于按 HITL deadline
                延长跨节假日等待期的回放窗口；未传时取缓冲默认 ``retention_sec``。
                缓冲实现保证重复写 paused 终态只延长、不缩短既有 TTL（工作流暂停
                路径与驱动收尾都会写一次），框架自身的调用点行为与扩展前一致。
        """
        if status not in _TERMINAL_STATUSES:
            # 契约：本方法即"标记终态"。非终态入参（生产者在状态切换中途竞争）
            # 仍须结束所有 tail，按框架内两个实现的一致做法强制为 completed。
            status = RunStatus.completed
        # 哨兵由缓冲的终态写入一并完成（同一条 pipeline，先 xadd 再 expire），
        # 因此这里不再需要单独的订阅管理器：阻塞在 XREAD 上的 tail 都能被唤醒。
        await self._buffer.aset_run_completed(run_id, status, retention=retention)

    async def reopen_run(
        self, run_id: str, include_error: bool = False, floor: Optional[int] = None
    ) -> bool:
        """原子重开 PAUSED（可选 ERROR）的 run，供续跑追加同一 Stream。"""
        return await self._buffer.areopen_run(
            run_id, include_error=include_error, floor=floor
        )

    async def cleanup_run(self, run_id: str) -> None:
        """清除该 run 的元数据与事件 Stream（一般由 TTL 自动完成）。"""
        await self._buffer.acleanup_run(run_id)

    async def reset_run_events(
        self, run_id: str, generation: Optional[int] = None
    ) -> None:
        """丢弃事件但保留序号计数器与登记（重试场景下保持索引单调）。"""
        await self._buffer.areset_run_events(run_id)

    async def begin_attempt(self, run_id: str, generation: int) -> None:
        """刻意 no-op：项目缓冲无写入代际，跨 pod 单写者由 continue 分布式锁保证。"""
        return None

    # ------------------------------------------------------------------
    # 事件
    # ------------------------------------------------------------------

    async def add_event(
        self, run_id: str, event: Any, generation: Optional[int] = None
    ) -> int:
        """写入一条事件并返回其序号（走异步 Lua 脚本，不阻塞事件循环）。

        除写入 Stream 外还需把序号回填到事件对象上：run 行会原样序列化
        ``run.events``，框架的 DB 回放（``stored_event_replay_dicts``）依赖这个
        ``event_index`` 按客户端 floor 精确截断；缺失时会退化为按位置重新编号，
        在重试/续跑造成的索引空洞下会给重连客户端重放重复事件。

        实时 tail 直接从 Stream 读取（``aread_event_batch``），故这里无需再做
        SSE 格式化或向订阅者推送：事件写进 Stream 即已对重连客户端可见。
        """
        event_index = await self._buffer.add_event_async(run_id, event)
        if event_index >= 0:
            # 事件对象可能是第三方 dataclass，回填失败不能影响发布本身。
            with contextlib.suppress(Exception):
                event.event_index = event_index
        return event_index

    async def replay(
        self, run_id: str, last_event_index: Optional[int] = None
    ) -> List[Tuple[int, Any]]:
        """回放 ``last_event_index`` 之后缓冲的事件。

        返回 ``(event_index, 事件对象)`` 列表（``aget_events`` 已内含内容增量/
        心跳收敛与分批打包）；框架的 ``replayed_payload_to_sse`` 对结构化对象与
        SSE 字符串两种载荷都兼容。
        """
        return await self._buffer.aget_events(run_id, last_event_index=last_event_index)

    async def aiter_replay_pages(
        self, run_id: str, last_event_index: Optional[int] = None
    ) -> AsyncIterator[List[Tuple[int, Any]]]:
        """按页回放事件（项目扩展，供分页 ``/resume`` 生成器消费）。

        ``BaseEventStream`` 没有该方法；这是本项目为"首帧不等全量读取"加的扩展，
        与 :meth:`replay` 的事件内容、顺序、``event_index`` 语义一致，只是逐页产出。
        框架/适配器没有该能力时，分页生成器会退回 :meth:`replay`（整段一次读出）。

        Yields:
            ``list[(event_index, 事件对象)]``：本页合并、打包后的事件。
        """
        async for page in self._buffer.aiter_replay_pages(
            run_id, last_event_index=last_event_index
        ):
            yield page

    async def get_last_index(self, run_id: str) -> int:
        """最后一个事件的序号，无事件返回 -1。"""
        return await self._buffer.aget_last_index(run_id)

    async def get_event_count(self, run_id: str) -> int:
        """当前缓冲的事件条数（含已被收敛打包的原始条数口径）。"""
        return await self._buffer.aget_event_count(run_id)

    async def get_physical_event_count(self, run_id: str) -> int:
        """事件 Stream 的物理 entry 数；底层适配器不支持时返回 -1。

        供 ``/resume`` PATH 2 区分"元数据残留但 Stream 已删"与"流仍在、
        客户端只是已追齐 floor"。
        """
        probe = getattr(self._buffer, "aget_physical_event_count", None)
        if probe is None:
            return -1
        return await probe(run_id)

    # ------------------------------------------------------------------
    # 实时 tail
    # ------------------------------------------------------------------

    async def tail(
        self, run_id: str, last_event_index: Optional[int] = None
    ) -> AsyncIterator[Tuple[int, str]]:
        """回放前缀后，从回放游标起继续实时转发事件，按 ``event_index`` 去重。

        竞态安全来自"回放与实时读共用同一条 Stream 的同一个游标"：游标取自回放
        扫描的最后一条 entry，XREAD 从该 id 之后继续，故扫描结束到实时读取开始
        之间写入的事件不会漏；与回放前缀的重叠由序号去重吸收。

        终止条件：读到终态哨兵（run 已终态，立即收敛，不必等空闲探测）；或 XREAD
        空闲后探测到 run 已终态／状态未知（生产者异常退出未写哨兵、meta 过期时
        同样收尾，不会无限阻塞）。
        """
        last_yielded = last_event_index if last_event_index is not None else -1

        replayed, cursor = await self._buffer.aget_events_with_cursor(
            run_id, last_event_index=last_event_index
        )
        for ev_index, payload in replayed:
            yield ev_index, self._to_sse(payload, ev_index, run_id)
            last_yielded = max(last_yielded, ev_index)

        # 回放期间 run 可能已终态：终态哨兵在有 tail 之前就写完了，实时读取不会再
        # 收到它；此时补一次回放并收尾，避免 SSE 一直挂到空闲兜底。
        if await self._arun_settled(run_id):
            async for item in self._areplay_after(run_id, last_yielded):
                yield item
            return

        log_debug(
            f"Event stream tail attached: run_id={run_id}, "
            f"last_event_index={last_event_index}"
        )
        while True:
            batch = await self._buffer.aread_event_batch(
                run_id, cursor, block_ms=_TAIL_BLOCK_MS
            )
            cursor = batch.last_redis_id
            for ev_index, event in batch.events:
                if ev_index <= last_yielded:
                    continue
                last_yielded = ev_index
                yield ev_index, self._to_sse(event, ev_index, run_id)
            if batch.saw_sentinel:
                # 本批事件已产出；哨兵之前的存量事件都在此前的批次里，可以收尾。
                return
            if batch.events:
                # 本批有数据：直接把游标往后推继续读，不必等满一个 block 周期。
                continue
            if await self._arun_settled(run_id):
                async for item in self._areplay_after(run_id, last_yielded):
                    yield item
                return

    async def _arun_settled(self, run_id: str) -> bool:
        """run 是否已收敛（终态或状态未知）——tail 据此收尾。

        状态未知（meta 过期/被清理）也按收敛处理：继续阻塞只会在 Stream key 一起
        过期后无限空转，与框架自带 ``RedisEventStream.tail`` 的判定一致。
        """
        status = await self._buffer.aget_run_status(run_id)
        return status is None or status in _TERMINAL_STATUSES

    async def _areplay_after(
        self, run_id: str, last_yielded: int
    ) -> AsyncIterator[Tuple[int, str]]:
        """收尾补读：把 ``last_yielded`` 之后的存量事件补出来，确保不漏最后一批。"""
        for ev_index, payload in await self._buffer.aget_events(
            run_id, last_event_index=last_yielded
        ):
            yield ev_index, self._to_sse(payload, ev_index, run_id)

    @staticmethod
    def _to_sse(payload: Any, event_index: int, run_id: str) -> str:
        """回放载荷转 SSE 帧：结构化事件走框架格式化，已是字符串则原样透传。"""
        if isinstance(payload, str):
            return payload
        return format_sse_event_with_index(payload, event_index=event_index, run_id=run_id)


def build_redis_event_stream() -> Optional[RedisBufferEventStream]:
    """按配置构造项目 Redis 事件流；不可用时返回 ``None``。

    由 ``full_app`` 在构造 ``AgentOS(event_stream=...)`` 时调用一次。``None`` 表示
    "不安装"：``AgentOS`` 跳过 ``set_event_stream()``，框架沿用默认的内存事件流
    （单进程可用，多 pod 的断线重连不可用）。

    降级语义（与项目其它 Redis 组件一致；旧 ``_replace_managers`` 已删除）：

    - 未配置 ``EVENT_BUFFER_REDIS_URL`` → 返回 ``None``（静默，属正常单进程模式）；
    - 配置了但 Redis 客户端构造失败（URL 非法等）→ 记 warning 并返回 ``None``。

    单条事件体积上限（``event_buffer_max_event_bytes``）与 cluster 开关
    （``event_buffer_redis_cluster``）从当前生效配置读取；此处不缓存实例——调用方
    （``AgentOS``）即为唯一持有者。

    Returns:
        已构造的 :class:`RedisBufferEventStream`；未配置或构造失败时为 ``None``。
    """
    from configuration import get_active_config
    from redis_event_buffer import create_redis_event_buffer

    config = get_active_config()
    redis_url = config.event_buffer_redis_url
    if not redis_url:
        return None

    cluster_mode = getattr(config, "event_buffer_redis_cluster", False)
    # 单条事件体积上限（字节），超阈值截断结果/内容字段，防御大事件撑爆单 Stream key。
    max_event_bytes = getattr(config, "event_buffer_max_event_bytes", 256 * 1024)
    try:
        buffer = create_redis_event_buffer(
            redis_url, cluster_mode=cluster_mode, max_event_bytes=max_event_bytes
        )
    except Exception as exc:  # noqa: BLE001 - 构造失败降级为内存事件流
        log_warning(f"Failed to create Redis event buffer, keeping in-memory: {exc}")
        return None

    log_info("event stream switched to RedisBufferEventStream (async)")
    return RedisBufferEventStream(buffer)
