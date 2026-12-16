# coding=utf-8
"""实时内容增量事件合并（live content event coalescing）。

运行期内容增量事件目前逐条写事件流、逐条推 SSE。本模块在 workflow 的事件出口
（``OrchestrationWorkflow._aiter_coalesced_loop_events``）把极短窗口（默认
5 条 / 30 毫秒）内连续的纯文本内容增量压成一条，只拼接 ``content`` /
``reasoning_content``。合并后的事件是普通内容事件：字段与类型不变，只是文本更长，
因此事件流写入、索引分配、SSE 帧格式、落库合并与回放合并都不需要改动。

模块分三层：

- ``ContentEventCoalescer``：纯内存的分段 / 窗口 / 拼接逻辑，无 I/O，时钟可注入。
- ``acoalesce_content_events``：异步包装器。由**单个**抽水泵任务推进源流，窗口
  超时用独立定时信号（``FlushWindow``）投递，不按次创建任务。
- ``create_live_content_coalescer`` / ``wrap_live_content_events`` /
  ``aclose_live_content_stream``：调用点门面（开关关闭时全部退化为直通）。

设计取舍见 ``openspec/changes/coalesce-live-content-events/design.md``。
"""

from __future__ import annotations

import asyncio
import time
from collections import Counter, deque
from contextvars import copy_context
from dataclasses import dataclass, field
from dataclasses import fields as dataclass_fields
from dataclasses import replace as dataclass_replace
from typing import TYPE_CHECKING, Any, AsyncIterator, Awaitable, Callable, Dict, List, Optional, Tuple

from agno.run.agent import RunEvent
from agno.run.team import TeamRunEvent
from agno.utils.log import log_warning

if TYPE_CHECKING:
    from configuration import Configuration

# 允许合并的事件类型值（按事件的 ``event`` 字段匹配）。
# 三种类型互不合并：RunContent 属于 Agent 流，TeamRunContent 属于 Team 主输出，
# RunIntermediateContent 是工作流中间内容。TeamRunIntermediateContent 只用于
# 实时展示、不落库，保持原样透传，不在本集合内。
_COALESCABLE_EVENT_VALUES = frozenset(
    {
        RunEvent.run_content.value,
        RunEvent.run_intermediate_content.value,
        TeamRunEvent.run_content.value,
    }
)

# 出现任一非空值即视为“带媒体或引用”的事件，原样透传不参与合并。
_MEDIA_OR_REFERENCE_FIELDS = ("citations", "image", "response_audio", "references")

# 事件队列容量上限（实现内部常量，不做运维配置）。
# 作用是保持与现状相同的背压：源流不会被无限预读，队列满时抽水泵阻塞在 put 上。
_DEFAULT_EVENT_QUEUE_MAXSIZE = 8

# 默认值与默认窗口参数（与 configuration.py 的默认值保持一致）。
_DEFAULT_MAX_EVENTS = 5
_DEFAULT_WINDOW_MS = 30

# 冲刷原因标识（用于观测统计）。
_FLUSH_REASON_MAX_EVENTS = "max_events"
_FLUSH_REASON_TIMEOUT = "timeout"
_FLUSH_REASON_BARRIER = "barrier"
_FLUSH_REASON_STREAM_END = "stream_end"
_FLUSH_REASON_STREAM_ERROR = "stream_error"
_FLUSH_REASON_CLOSED = "closed"


def _replace_only_declared(event: Any, **changes: Any) -> Any:
    """替换事件对象上**实际声明**的字段，其余字段保持原值。

    agno 的 ``IntermediateRunContentEvent`` 没有 ``reasoning_content`` 字段，直接
    ``dataclasses.replace`` 会抛 ``TypeError``。本函数先按 dataclass 字段过滤，
    非 dataclass 事件原样返回（合并逻辑只处理已知内容事件，这里是最后一道防御）。

    Args:
        event: 待替换字段的事件对象。
        **changes: 字段名到新值的映射；未声明的键会被丢弃。

    Returns:
        替换后的新事件对象；无法替换时返回原对象。
    """
    try:
        valid_names = {item.name for item in dataclass_fields(event)}
    except TypeError:
        return event
    return dataclass_replace(event, **{key: value for key, value in changes.items() if key in valid_names})


@dataclass
class CoalesceStats:
    """单次执行体的合并统计（仅观测，不参与冲刷决策）。"""

    raw_events: int = 0
    """进入合并段的原始内容事件数。"""
    segments: int = 0
    """产生的合并段数（含只含一条事件的段）。"""
    output_events: int = 0
    """合并后实际输出的内容事件数。"""
    window_timeouts: int = 0
    """窗口超时冲刷次数。"""
    max_segment_chars: int = 0
    """单段最大字符数（content 与 reasoning_content 之和，仅观测）。"""
    flush_reasons: Counter = field(default_factory=Counter)
    """冲刷原因分布。"""
    degraded: bool = False
    """是否发生过降级（合并异常后退回逐条）。"""
    degraded_reason: str = ""
    """降级原因。"""

    @property
    def merge_ratio(self) -> float:
        """实际合并倍数；没有输出时为 0。"""
        if self.output_events <= 0:
            return 0.0
        return self.raw_events / self.output_events


class ContentEventCoalescer:
    """内容增量事件的合并器（纯内存、无 I/O、时钟可注入）。

    同一时刻只有一个待写段，因此段输出顺序天然与到达顺序一致。每次执行体
    （``OrchestrationWorkflow._aiter_coalesced_loop_events``）创建一个实例，随生成器
    结束销毁；**禁止**挂到 workflow 实例属性或类级字典上长期驻留（跨 run 串段）。

    Args:
        max_events: 单段最多合并的原始事件数，达到即冲刷。
        window_ms: 单段最长等待时间（毫秒），由包装器的定时信号触发冲刷。
        clock: 单调时钟，用于时间窗口判定；测试可注入。
    """

    def __init__(
        self,
        *,
        max_events: int = _DEFAULT_MAX_EVENTS,
        window_ms: int = _DEFAULT_WINDOW_MS,
        clock: Optional[Callable[[], float]] = None,
    ) -> None:
        if max_events <= 0:
            log_warning(f"live content coalescer: max_events={max_events} 非法，回退 {_DEFAULT_MAX_EVENTS}")
            max_events = _DEFAULT_MAX_EVENTS
        if window_ms <= 0:
            log_warning(f"live content coalescer: window_ms={window_ms} 非法，回退 {_DEFAULT_WINDOW_MS}")
            window_ms = _DEFAULT_WINDOW_MS
        self._max_events = max_events
        self._window_ms = window_ms
        self._clock = clock or time.monotonic
        self._stats = CoalesceStats()
        # 当前待写段：事件对象列表，段首为身份字段来源。
        self._segment: List[Any] = []
        # 当前窗口标识：None 表示没有打开窗口。单调递增，用于识别过期超时信号。
        self._window_id: Optional[int] = None
        self._next_window_id = 0
        self._window_started_at = 0.0
        self._key: Optional[Tuple[Any, ...]] = None
        self._disabled = False
        self._unconsumed_events: List[Any] = []

    # ------------------------------------------------------------------
    # 只读属性
    # ------------------------------------------------------------------
    @property
    def stats(self) -> CoalesceStats:
        """合并统计。"""
        return self._stats

    @property
    def disabled(self) -> bool:
        """是否已降级为逐条透传。"""
        return self._disabled

    @property
    def max_events(self) -> int:
        """单段事件数上限。"""
        return self._max_events

    @property
    def window_seconds(self) -> float:
        """单段等待上限（秒），供包装器注册定时器。"""
        return self._window_ms / 1000.0

    @property
    def window_id(self) -> Optional[int]:
        """当前窗口标识；没有待写段时为 None。"""
        return self._window_id

    @property
    def is_full(self) -> bool:
        """当前段是否已达到事件数上限。"""
        return len(self._segment) >= self._max_events

    @property
    def window_remaining_seconds(self) -> float:
        """返回当前窗口的剩余等待秒数，供提前触发的定时器重新注册。"""
        return max(0.0, self.window_seconds - (self._clock() - self._window_started_at))

    def retain_unconsumed_events(self, events: List[Any]) -> None:
        """保留关闭时无法产出的事件，供调用方通过恢复通道处理。"""
        self._unconsumed_events.extend(events)

    def take_unconsumed_events(self) -> List[Any]:
        """取出并清空关闭时保留的事件；返回值按原始到达顺序排列。"""
        events, self._unconsumed_events = self._unconsumed_events, []
        return events

    # ------------------------------------------------------------------
    # 判定与分段
    # ------------------------------------------------------------------
    @staticmethod
    def is_content_event(event: Any) -> bool:
        """判断是否为本能力覆盖的内容类型，包含无需合并的媒体及结构化内容。"""
        return getattr(event, "event", None) in _COALESCABLE_EVENT_VALUES

    @staticmethod
    def is_coalescable(event: Any) -> bool:
        """判断事件是否允许参与实时合并。

        必须全部满足：事件类型属于三种内容事件；``content_type`` 为 ``"str"``；
        ``content`` 与 ``reasoning_content`` 均为空或字符串；``citations`` /
        ``image`` / ``response_audio`` / ``references`` 全部为空。

        Args:
            event: 待判断的事件对象。

        Returns:
            True 表示可以参与合并；False 表示必须原样透传。
        """
        if getattr(event, "event", None) not in _COALESCABLE_EVENT_VALUES:
            return False
        if getattr(event, "content_type", None) != "str":
            return False
        content = getattr(event, "content", None)
        if content is not None and not isinstance(content, str):
            return False
        reasoning = getattr(event, "reasoning_content", None)
        if reasoning is not None and not isinstance(reasoning, str):
            return False
        for field_name in _MEDIA_OR_REFERENCE_FIELDS:
            if getattr(event, field_name, None):
                return False
        return True

    @staticmethod
    def segment_key(event: Any) -> Tuple[Any, ...]:
        """构造分段键：事件类型与全部身份字段，**不含**字段形状。

        不区分 ``content`` / ``reasoning_content`` 的有无组合：同一段内允许两种
        字段混合出现，各自按到达顺序拼接（跨字段相对顺序被压平，这是明确接受的
        取舍）。

        Args:
            event: 内容事件。

        Returns:
            分段键元组。
        """
        return (
            getattr(event, "event", None),
            getattr(event, "run_id", None),
            getattr(event, "agent_id", None),
            getattr(event, "team_id", None),
            getattr(event, "step_id", None),
            getattr(event, "nested_depth", None),
            getattr(event, "content_type", None),
        )

    # ------------------------------------------------------------------
    # 入段与冲刷
    # ------------------------------------------------------------------
    def offer(self, event: Any, now: Optional[float] = None) -> bool:
        """尝试把事件加入当前合并段。

        返回 False 时**调用方必须先把待写段冲刷掉**；冲刷后段为空，再调用本方法
        即可开新段。已降级或事件不可合并时也返回 False，此时调用方应原样透传。

        Args:
            event: 待合并的内容事件。
            now: 当前单调时间（秒）；None 时取注入的时钟。

        Returns:
            True 表示事件已入段；False 表示需要先冲刷并由调用方决定是否重试。
        """
        if self._disabled or not self.is_coalescable(event):
            return False
        key = self.segment_key(event)
        if self._segment:
            # 段键变化或段已满：交给调用方先冲刷，再由其重试入段。
            if key != self._key or self.is_full:
                return False
        else:
            # 开新段：分配单调递增的窗口标识，供超时信号判定是否过期。
            self._next_window_id += 1
            self._window_id = self._next_window_id
            self._window_started_at = self._clock() if now is None else now
            self._key = key
        self._segment.append(event)
        self._stats.raw_events += 1
        return True

    def flush_all(self, reason: str = _FLUSH_REASON_BARRIER, now: Optional[float] = None) -> List[Any]:
        """冲刷待写段并返回待输出事件。

        Args:
            reason: 冲刷原因标识，用于观测统计。
            now: 保留参数，便于调用点统一传参（当前实现不强依赖时间）。

        Returns:
            合并后的事件列表（0 或 1 条）；降级时返回段内原始事件（按到达顺序）。
        """
        return self._flush(reason)

    def flush_due(self, window_id: int, now: Optional[float] = None) -> List[Any]:
        """按窗口标识与时间窗口冲刷待写段。

        只有标识与当前窗口一致、且已超过等待上限时才冲刷；过期信号返回空列表。

        Args:
            window_id: 定时信号携带的窗口标识。
            now: 当前单调时间（秒）；None 时取注入的时钟。

        Returns:
            合并后的事件列表（0 或 1 条）。
        """
        if self._disabled or self._window_id is None or window_id != self._window_id:
            return []
        current = self._clock() if now is None else now
        if current - self._window_started_at < self.window_seconds:
            return []
        self._stats.window_timeouts += 1
        return self._flush(_FLUSH_REASON_TIMEOUT)

    def disable(self, reason: str) -> None:
        """把合并器切成逐条透传模式（本次执行体后续事件不再合并）。

        Args:
            reason: 降级原因，写入统计并输出告警。
        """
        if self._disabled:
            return
        self._disabled = True
        self._stats.degraded = True
        self._stats.degraded_reason = reason
        log_warning(f"live content coalescing disabled for this run: {reason}")

    def summary_line(self) -> str:
        """生成一行 run 级合并汇总（debug 日志用）。

        Returns:
            形如 ``live_content_coalesce raw=... segments=... ratio=...`` 的字符串。
        """
        reasons = ",".join(f"{name}={count}" for name, count in sorted(self._stats.flush_reasons.items()))
        line = (
            "live_content_coalesce "
            f"raw={self._stats.raw_events} "
            f"segments={self._stats.segments} "
            f"output={self._stats.output_events} "
            f"ratio={self._stats.merge_ratio:.2f} "
            f"window_timeouts={self._stats.window_timeouts} "
            f"max_segment_chars={self._stats.max_segment_chars} "
            f"flush=[{reasons}]"
        )
        if self._stats.degraded:
            line += f" degraded={self._stats.degraded_reason or 'unknown'}"
        return line

    # ------------------------------------------------------------------
    # 内部实现
    # ------------------------------------------------------------------
    def _flush(self, reason: str) -> List[Any]:
        """清空当前段并返回要输出的事件。

        合并或拼接抛异常时降级：把段内原始事件按到达顺序原样返回，并关闭本次
        执行体的合并。异常 MUST NOT 中断 run、MUST NOT 丢事件。
        """
        segment = self._segment
        self._segment = []
        self._window_id = None
        self._key = None
        if not segment:
            return []
        self._stats.segments += 1
        self._stats.flush_reasons[reason] += 1
        self._stats.max_segment_chars = max(self._stats.max_segment_chars, _segment_chars(segment))
        if len(segment) == 1:
            # 单条段不复制对象，保证未合并事件与引入本能力之前完全同一对象。
            self._stats.output_events += 1
            return [segment[0]]
        try:
            merged = _build_merged_event(segment)
        except Exception as exc:  # noqa: BLE001 —— 合并失败只降级，不上抛
            log_warning(f"live content coalescing merge failed, fallback to passthrough: {exc}")
            self.disable(f"merge failed: {exc}")
            self._stats.output_events += len(segment)
            return list(segment)
        self._stats.output_events += 1
        return [merged]


def _segment_chars(segment: List[Any]) -> int:
    """统计段内 content 与 reasoning_content 的字符数（仅观测用）。"""
    total = 0
    for event in segment:
        content = getattr(event, "content", None)
        if isinstance(content, str):
            total += len(content)
        reasoning = getattr(event, "reasoning_content", None)
        if isinstance(reasoning, str):
            total += len(reasoning)
    return total


def _build_merged_event(segment: List[Any]) -> Any:
    """把同段事件合并为一条新事件。

    规则：

    - ``content`` / ``reasoning_content``：段内非空值按到达顺序分别拼接；某字段
      整段为空时保持段首事件的取值（不引入空串）；
    - ``created_at``：取段内最后一条；
    - ``model_provider_data`` / ``references`` / ``reasoning_steps`` /
      ``reasoning_messages``：取段内最后一个非空值。前两者在 agno 2.x 就是"最后一个
      覆盖前一个"的语义；后两者是本仓适配 agno 3 时补上的——3.1.2 的
      ``RunContentEvent`` 会带上 run_response 上不断累积的推理步骤与推理消息，取段首
      会让推送出去的结构化推理停在窗口开头；
    - 其余字段：取段首事件，不改写；
    - 只替换事件类**实际声明**的字段。

    Args:
        segment: 同段事件列表（长度 >= 2）。

    Returns:
        合并后的新事件对象。
    """
    base = segment[0]
    last = segment[-1]
    content_parts: List[str] = []
    reasoning_parts: List[str] = []
    # 段内"最后一个非空值"承载的字段：都是整段累积型载荷，最新值才是完整状态。
    carried_field_names = (
        "model_provider_data",
        "references",
        "reasoning_steps",
        "reasoning_messages",
    )
    carried: Dict[str, Any] = {}
    for event in segment:
        content = getattr(event, "content", None)
        if isinstance(content, str) and content:
            content_parts.append(content)
        reasoning = getattr(event, "reasoning_content", None)
        if isinstance(reasoning, str) and reasoning:
            reasoning_parts.append(reasoning)
        for field_name in carried_field_names:
            current_value = getattr(event, field_name, None)
            if current_value:
                carried[field_name] = current_value

    changes: Dict[str, Any] = {"created_at": getattr(last, "created_at", None)}
    if content_parts:
        changes["content"] = "".join(content_parts)
    if reasoning_parts:
        changes["reasoning_content"] = "".join(reasoning_parts)
    changes.update(carried)
    return _replace_only_declared(base, **changes)


@dataclass(frozen=True)
class FlushWindow:
    """窗口超时信号：只承载窗口标识，不携带业务状态。

    定时回调只投递本信号，不做合并、不碰业务状态；消费者收到后先比对窗口标识，
    一致才冲刷（过期信号直接忽略）。
    """

    window_id: int


async def acoalesce_content_events(
    source: AsyncIterator[Any],
    coalescer: ContentEventCoalescer,
    *,
    queue_maxsize: int = _DEFAULT_EVENT_QUEUE_MAXSIZE,
    on_close: Optional[Callable[[Any], Awaitable[Any]]] = None,
) -> AsyncIterator[Any]:
    """把内容事件流按窗口合并后再输出。

    结构：**单个**抽水泵任务推进源流，把源事件、源结束、源异常投递到事件队列；
    消费者在调用方任务里按消息类型处理。窗口超时用独立定时信号投递，不取消也不
    重启上游读取。

    上下文语义（MUST 保留在实现注释中）：源流全程在抽水泵任务内推进，跨读取的
    ContextVar 修改在流内保持一致（``iterate_with_checkpoint_capture_scope`` 等
    依赖该语义的代码因此不受影响）。消费方与源流之间只有**一次**上下文边界
    （创建抽水泵时复制）。流关闭并完成源流清理后，仅把源流修改过的 ContextVar
    回传消费方，保证下一步骤继承更新；流尚未关闭时不依赖上下文外泄。

    Args:
        source: workflow 事件流（``_adapt_loop_workflow_events`` 的异步生成器）。
        coalescer: 合并器，由调用点按执行体创建。
        queue_maxsize: 源事件队列容量上限，保证与现状相同的背压。
        on_close: 关闭时恢复未产出事件的异步回调；缺省时由合并器保留供调用方取出。

    Yields:
        合并后的内容事件，以及原样透传的非内容事件（顺序与源流一致）。
    """
    loop = asyncio.get_running_loop()
    queue: "asyncio.Queue[Tuple[str, Any]]" = asyncio.Queue(maxsize=queue_maxsize)
    # 队列满时定时信号无法入队的退化标记：记录待冲刷的窗口标识，消费者取到下一
    # 条消息后补做冲刷。信号不会因此丢失，事件顺序也不受影响（队列里的源事件都
    # 早于信号产生）。
    dropped_flush_window: Optional[int] = None
    timer_handle: Optional[asyncio.TimerHandle] = None
    timer_window_id: Optional[int] = None
    initial_context = copy_context()
    source_context = initial_context.copy()
    closing = False
    missing = object()
    unsubmitted_event: Any = missing
    held_event: Any = missing
    pending_output: deque[Any] = deque()
    # 非内容事件是发布屏障：入队不代表外层已发布，必须等其 yield 正常恢复。
    barrier_consumed = asyncio.Event()

    def _post_flush_signal(window_id: int) -> None:
        """定时回调：只投递信号（不合并、不读写业务状态）。"""
        nonlocal dropped_flush_window, timer_handle, timer_window_id
        if timer_window_id == window_id:
            timer_handle = None
            timer_window_id = None
        try:
            queue.put_nowait(("flush_window", FlushWindow(window_id)))
        except asyncio.QueueFull:
            dropped_flush_window = window_id

    def _cancel_timer() -> None:
        nonlocal timer_handle, timer_window_id
        if timer_handle is not None:
            timer_handle.cancel()
            timer_handle = None
        timer_window_id = None

    def _sync_timer() -> None:
        """按当前窗口状态挂上或撤掉定时器（同一时刻最多一个待触发定时器）。"""
        nonlocal timer_handle, timer_window_id
        window_id = coalescer.window_id
        if window_id is None:
            _cancel_timer()
            return
        if timer_handle is not None and timer_window_id == window_id:
            return
        _cancel_timer()
        timer_window_id = window_id
        timer_handle = loop.call_later(coalescer.window_remaining_seconds, _post_flush_signal, window_id)

    async def _pump() -> None:
        """在同一任务和上下文内推进、关闭源流，并投递包括取消在内的终止信号。"""
        nonlocal unsubmitted_event
        terminal_error: Optional[BaseException] = None
        try:
            async for item in source:
                # 内容仍可预读以填满窗口；屏障之后的源流副作用（例如结束哨兵）
                # 不得越过消费者发布。不能仅缩小队列，也不能在关闭时冒充确认。
                is_barrier = not coalescer.is_content_event(item)
                if is_barrier:
                    barrier_consumed.clear()
                unsubmitted_event = item
                await queue.put(("event", item))
                unsubmitted_event = missing
                if is_barrier:
                    await barrier_consumed.wait()
        except BaseException as exc:
            if closing:
                raise
            terminal_error = exc
        finally:
            aclose = getattr(source, "aclose", None)
            if aclose is not None:
                try:
                    await aclose()
                except Exception as exc:
                    log_warning(f"live content coalesce source aclose failed: {exc}")
        if terminal_error is None:
            await queue.put(("done", None))
        else:
            await queue.put(("error", terminal_error))

    pump_task = asyncio.create_task(_pump(), name="live-content-coalesce-pump", context=source_context)
    try:
        while True:
            kind, payload = await queue.get()
            if kind == "event":
                held_event = payload

            # 上次因队列满被丢弃的超时信号：先补做冲刷，再处理刚取到的消息。
            if dropped_flush_window is not None:
                window_id = dropped_flush_window
                dropped_flush_window = None
                pending_output.extend(coalescer.flush_due(window_id))
                while pending_output:
                    yield pending_output.popleft()
                _sync_timer()

            if kind == "flush_window":
                pending_output.extend(coalescer.flush_due(payload.window_id))
                while pending_output:
                    yield pending_output.popleft()
                _sync_timer()
                continue

            if kind == "event":
                accepted = False
                if not coalescer.disabled and coalescer.is_coalescable(payload):
                    accepted = coalescer.offer(payload)
                    # 段键变化或段满：先冲刷再重试；冲刷后段为空，重试必然成功。
                    while not accepted and not coalescer.disabled:
                        pending_output.extend(coalescer.flush_all(_FLUSH_REASON_BARRIER))
                        while pending_output:
                            yield pending_output.popleft()
                        accepted = coalescer.offer(payload)
                        if not accepted and coalescer.window_id is None:
                            # 段已清空仍被拒绝：已降级，退回逐条。
                            break
                if accepted:
                    held_event = missing
                    if coalescer.is_full:
                        pending_output.extend(coalescer.flush_all(_FLUSH_REASON_MAX_EVENTS))
                        while pending_output:
                            yield pending_output.popleft()
                    _sync_timer()
                    continue
                # 不可合并 / 已降级：先冲刷待写段，再原样透传本条事件。
                pending_output.extend(coalescer.flush_all(_FLUSH_REASON_BARRIER))
                while pending_output:
                    yield pending_output.popleft()
                _sync_timer()
                held_event = missing
                yield payload
                # 必须位于正常恢复路径，不能放 finally：取消/关闭不代表发布成功。
                if not coalescer.is_content_event(payload):
                    barrier_consumed.set()
                continue

            if kind == "done":
                pending_output.extend(coalescer.flush_all(_FLUSH_REASON_STREAM_END))
                while pending_output:
                    yield pending_output.popleft()
                _cancel_timer()
                return

            if kind == "error":
                pending_output.extend(coalescer.flush_all(_FLUSH_REASON_STREAM_ERROR))
                while pending_output:
                    yield pending_output.popleft()
                _cancel_timer()
                raise payload

            # 未知消息类型：防御性忽略。
            continue
    finally:
        _cancel_timer()
        closing = True
        await _arelease_stream(pump_task)
        for variable, value in source_context.items():
            if initial_context.get(variable, missing) is not value:
                variable.set(value)
        pending_output.extend(coalescer.flush_all(_FLUSH_REASON_CLOSED))
        if held_event is not missing:
            pending_output.append(held_event)
        while not queue.empty():
            kind, payload = queue.get_nowait()
            if kind == "event":
                pending_output.append(payload)
        if unsubmitted_event is not missing:
            pending_output.append(unsubmitted_event)
        # 关闭中的异步生成器不能再 yield；改走 on_close 把未产出的段与在途事件
        # 交给调用方恢复（本仓由 workflow 出口直接补写事件流，供重连回放）。
        while pending_output:
            event = pending_output.popleft()
            if on_close is None:
                coalescer.retain_unconsumed_events([event])
                continue
            try:
                await on_close(event)
            except Exception as exc:
                coalescer.retain_unconsumed_events([event])
                log_warning(f"live content coalesce pending event recovery failed: {exc}")


async def _arelease_stream(pump_task: "asyncio.Task[None]") -> None:
    """取消抽水泵并等待其在原上下文内关闭源流；失败只记告警。

    Args:
        pump_task: 抽水泵任务。
    """
    pump_task.cancel()
    try:
        await pump_task
    except asyncio.CancelledError:
        # 正常路径：泵任务被本函数取消。若当前任务自身被取消，同样落到这里：
        # 清理已尽力完成，交由调用方继续其取消流程。
        pass
    except Exception as exc:  # noqa: BLE001 —— 关闭失败不掩盖原始异常
        log_warning(f"live content coalesce pump release failed: {exc}")


def create_live_content_coalescer(config: Optional["Configuration"] = None) -> Optional[ContentEventCoalescer]:
    """按配置创建合并器；开关关闭时返回 None（调用点完全不做包装）。

    Args:
        config: 配置对象；None 时读取当前活动配置。

    Returns:
        开关打开时返回新的合并器实例，否则返回 None。
    """
    if config is None:
        from configuration import get_active_config

        config = get_active_config()
    if not config.live_content_coalesce_enabled:
        return None
    return ContentEventCoalescer(
        max_events=config.live_content_coalesce_max_events,
        window_ms=config.live_content_coalesce_window_ms,
    )


def wrap_live_content_events(
    source: AsyncIterator[Any],
    coalescer: Optional[ContentEventCoalescer],
    *,
    on_close: Optional[Callable[[Any], Awaitable[Any]]] = None,
) -> AsyncIterator[Any]:
    """包装 workflow 事件流；未启用合并时原样返回源流（不建队列、不建泵任务）。

    Args:
        source: workflow 事件流。
        coalescer: 合并器；None 表示关闭。
        on_close: 包装器关闭时恢复未产出事件的异步回调。

    Returns:
        合并包装器，或源流本身。
    """
    if coalescer is None:
        return source
    return acoalesce_content_events(source, coalescer, on_close=on_close)


async def aclose_live_content_stream(
    stream: Optional[AsyncIterator[Any]],
    coalescer: Optional[ContentEventCoalescer],
) -> None:
    """确定性关闭合并包装器（未启用合并时是空操作）。

    调用点用 ``try/finally`` 调用本函数，覆盖 ``break`` / ``return`` / 异常三条
    提前退出路径，保证不残留抽水泵任务与定时器。

    Args:
        stream: ``wrap_live_content_events`` 的返回值。
        coalescer: 合并器；None 表示本能力关闭，此时不关闭源流（行为与引入前一致）。
    """
    if stream is None or coalescer is None:
        return
    aclose = getattr(stream, "aclose", None)
    if aclose is None:
        return
    try:
        await aclose()
    except Exception as exc:  # noqa: BLE001 —— 关闭失败只记告警
        log_warning(f"live content coalesce stream aclose failed: {exc}")


__all__ = [
    "CoalesceStats",
    "ContentEventCoalescer",
    "FlushWindow",
    "acoalesce_content_events",
    "aclose_live_content_stream",
    "create_live_content_coalescer",
    "wrap_live_content_events",
]
