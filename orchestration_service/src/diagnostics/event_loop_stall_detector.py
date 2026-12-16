# coding=utf-8
"""事件循环停顿检测：心跳快照、现场抓栈与状态机。

本模块只负责“如何判定停顿、抓哪段栈、写哪些事件”，线程与生命周期见
:mod:`diagnostics.event_loop_watchdog`，事件编码与输出通道见
:mod:`diagnostics.event_loop_diagnostics`。

设计约束（见 ``openspec/changes/add-event-loop-stall-diagnostics/design.md``）：

- 心跳只发布不可变快照，不执行 I/O、不读任何进程/系统性能指标、不使用业务
  logger、不获取看门狗锁；
- 状态机由看门狗单线程独占，单元测试直接驱动 :meth:`StallDetector.tick`；
- 归因只用 ``observed`` / ``recovered_only`` 检测模式、样本有效性与区间时长，
  不读取 CPU、内存、负载、cgroup 限流等指标，也不调用 ``time.process_time``。
"""

from __future__ import annotations

import sys
import time
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Callable, Mapping, Protocol

from diagnostics.event_loop_diagnostics import (
    DiagnosticsContext,
    build_event,
    format_timestamp,
    iter_stack_locations,
)

if TYPE_CHECKING:
    from diagnostics.event_loop_watchdog import EventLoopWatchdogConfig

#: 单次停顿最多抓取的栈帧数（只保留最内层）。
MAX_STACK_FRAMES = 64

#: 心跳快照中的恢复通知缓冲容量（条）。
NOTIFICATION_CAPACITY = 64

DETECTION_MODE_OBSERVED = "observed"
DETECTION_MODE_RECOVERED_ONLY = "recovered_only"

EVENT_STALL_DETECTED = "event_loop_stall_detected"
EVENT_STALL_SAMPLE = "event_loop_stall_sample"
EVENT_STALL_RECOVERED = "event_loop_stall_recovered"
EVENT_WATCHDOG_STATUS = "event_loop_watchdog_status"

STATUS_ENABLED = "enabled"
STATUS_DEGRADED = "degraded"
STATUS_OUTPUT_FAILED = "output_failed"
STATUS_STOPPED = "stopped"

REASON_INSTALLED = "installed"
REASON_CONFIG_INVALID = "config_invalid"
REASON_NATIVE_DEFERRED = "native_fallback_deferred"
REASON_PERIODIC = "periodic"
REASON_OUTPUT_FAILED = "output_failed"
REASON_DIAGNOSTICS_FAILURE = "diagnostics_failure"
REASON_STOPPED = "stopped"

#: 详细停顿预算、状态统计窗口与失败上报的最小间隔（秒）。
DETAIL_BUDGET_WINDOW_SECONDS = 60.0
STATUS_WINDOW_SECONDS = 60.0
FAILURE_REPORT_INTERVAL_SECONDS = 60.0


def utc_now() -> datetime:
    """当前 UTC 墙上时间。"""
    return datetime.now(timezone.utc)


@dataclass(frozen=True, slots=True)
class HeartbeatSnapshot:
    """不可变心跳快照：事件循环写、看门狗线程读。"""

    sequence: int
    monotonic_seconds: float
    utc_time: datetime


@dataclass(frozen=True, slots=True)
class HeartbeatGapNotification:
    """一次超过阈值的心跳间隔（看门狗漏掉现场时用于补报）。"""

    previous_sequence: int
    sequence: int
    previous_monotonic_seconds: float
    monotonic_seconds: float
    previous_utc_time: datetime
    utc_time: datetime

    @property
    def gap_seconds(self) -> float:
        """该区间的心跳缺口（秒）。"""
        return max(0.0, self.monotonic_seconds - self.previous_monotonic_seconds)


class HeartbeatChannel:
    """心跳与看门狗之间唯一的共享状态（无锁）。

    只允许事件循环追加、看门狗线程消费；所有操作都是 CPython 下的单步原子
    操作（属性赋值、``deque.append``/``popleft``），不等待线程锁。
    """

    def __init__(self, *, capacity: int = NOTIFICATION_CAPACITY) -> None:
        self.snapshot: HeartbeatSnapshot | None = None
        self.dropped_notifications = 0
        self._capacity = capacity
        self._notifications: deque[HeartbeatGapNotification] = deque()

    def publish(
        self,
        snapshot: HeartbeatSnapshot,
        previous: HeartbeatSnapshot | None,
        *,
        stall_threshold_seconds: float,
    ) -> None:
        """发布新快照；心跳间隔超阈值时追加一条恢复通知。"""
        self.snapshot = snapshot
        if previous is None:
            return
        gap = snapshot.monotonic_seconds - previous.monotonic_seconds
        if gap < stall_threshold_seconds:
            return
        if len(self._notifications) >= self._capacity:
            self.dropped_notifications += 1
            return
        self._notifications.append(
            HeartbeatGapNotification(
                previous_sequence=previous.sequence,
                sequence=snapshot.sequence,
                previous_monotonic_seconds=previous.monotonic_seconds,
                monotonic_seconds=snapshot.monotonic_seconds,
                previous_utc_time=previous.utc_time,
                utc_time=snapshot.utc_time,
            )
        )

    def read(self) -> HeartbeatSnapshot | None:
        """读取最新心跳快照（返回不可变对象，无需加锁）。"""
        return self.snapshot

    def drain_notifications(self) -> list[HeartbeatGapNotification]:
        """取走当前全部恢复通知（只在看门狗线程调用）。"""
        drained: list[HeartbeatGapNotification] = []
        while True:
            try:
                drained.append(self._notifications.popleft())
            except IndexError:
                return drained


@dataclass(frozen=True, slots=True)
class FrameLocation:
    """一个栈帧的代码位置（只含文件名、函数名与行号）。"""

    file: str
    function: str
    line: int


@dataclass(frozen=True, slots=True)
class StackCapture:
    """一次现场抓栈的结果。"""

    locations: tuple[FrameLocation, ...] = ()
    frame_count: int = 0
    frame_available: bool = False


def capture_event_loop_stack(
    thread_ident: int,
    *,
    max_frames: int = MAX_STACK_FRAMES,
) -> StackCapture:
    """抓取指定线程当前的 Python 调用栈。

    只读取 ``co_filename`` / ``co_name`` / ``f_lineno`` 并保留最内层
    ``max_frames`` 帧，不访问局部变量、源码行或对象 ``repr``；返回前丢弃
    全部帧引用。不跨线程遍历 asyncio Task。

    Args:
        thread_ident: 目标线程的 ``threading.get_ident()``。
        max_frames: 保留的最大帧数。

    Returns:
        抓栈结果；目标线程不存在时为 ``frame_available=False``。
    """
    frames = sys._current_frames()
    frame = frames.get(thread_ident)
    if frame is None:
        frames.clear()
        return StackCapture()
    locations: list[FrameLocation] = []
    total = 0
    current = frame
    try:
        while current is not None:
            total += 1
            if len(locations) < max_frames:
                code = current.f_code
                locations.append(
                    FrameLocation(
                        file=code.co_filename,
                        function=code.co_name,
                        line=current.f_lineno,
                    )
                )
            current = current.f_back
    finally:
        # 及时释放帧引用；不持有可能阻止对象回收的调用栈
        current = None
        frame = None
        frames.clear()
    return StackCapture(
        locations=tuple(locations),
        frame_count=total,
        frame_available=True,
    )


class DiagnosticsSink(Protocol):
    """看门狗线程依赖的输出端契约（实现见 diagnostics.event_loop_diagnostics）。"""

    evidence_name: str | None
    evidence_broken: bool
    evidence_error: str | None
    summary_broken: bool
    summary_error: str | None
    summary_dropped: int
    encode_error: str | None
    encode_error_count: int

    def emit(
        self,
        event: Mapping[str, Any],
        *,
        summary_extra: Mapping[str, Any] | None = None,
        should_continue: Callable[[], bool] | None = None,
    ) -> bool:
        """尽力写出一条记录。"""
        ...


@dataclass(slots=True)
class _StatusWindow:
    """一分钟状态窗口的累计量（最大/平均心跳年龄、检查次数）。"""

    started_monotonic: float
    check_count: int = 0
    age_sum: float = 0.0
    age_max: float = 0.0

    def observe(self, age: float) -> None:
        """记录一次心跳年龄观测。"""
        self.check_count += 1
        self.age_sum += age
        if age > self.age_max:
            self.age_max = age

    def mean_age(self) -> float:
        """窗口内平均心跳年龄。"""
        return self.age_sum / self.check_count if self.check_count else 0.0


@dataclass(slots=True)
class _StallEpisode:
    """一次停顿的进行中状态（只在看门狗线程内读写）。"""

    stall_id: str
    accepted: bool
    detection_mode: str
    heartbeat_sequence: int
    last_heartbeat_monotonic: float
    last_heartbeat_utc: datetime
    detected_monotonic: float
    detected_utc: datetime
    detected_age_seconds: float
    max_observed_age_seconds: float
    next_sample_index: int = 0
    sample_count: int = 0
    valid_sample_count: int = 0
    watchdog_wakeups: int = 1


class StallDetector:
    """停顿检测状态机。

    全部方法都在看门狗线程内调用（单元测试直接驱动 :meth:`tick`），
    不做 I/O、不加锁、不读取任何进程/系统性能指标。
    """

    def __init__(
        self,
        *,
        context: DiagnosticsContext,
        config: "EventLoopWatchdogConfig",
        channel: HeartbeatChannel,
        sink: DiagnosticsSink,
        should_continue: Callable[[], bool],
        monotonic: Callable[[], float] = time.monotonic,
        clock: Callable[[], datetime] = utc_now,
        sampler: Callable[[int], StackCapture] = capture_event_loop_stack,
        status_window_seconds: float = STATUS_WINDOW_SECONDS,
        failure_report_interval_seconds: float = FAILURE_REPORT_INTERVAL_SECONDS,
    ) -> None:
        """
        Args:
            context: 进程与事件循环线程身份。
            config: :class:`diagnostics.event_loop_watchdog.EventLoopWatchdogConfig`。
            channel: 心跳通道。
            sink: 输出端（本地证据 + Pod 摘要）。
            should_continue: 停止检查，返回 False 时不再写出。
            monotonic: 单调时钟（测试注入）。
            clock: 墙钟（测试注入）。
            sampler: 事件循环线程抓栈函数（测试注入）。
            status_window_seconds: 状态统计窗口长度。
            failure_report_interval_seconds: 同一失败原因的最小上报间隔。
        """
        self._context = context
        self._config = config
        self._channel = channel
        self._sink = sink
        self._should_continue = should_continue
        self._monotonic = monotonic
        self._clock = clock
        self._sampler = sampler
        self._status_window_seconds = status_window_seconds
        self._failure_report_interval_seconds = failure_report_interval_seconds

        self._origin = monotonic()
        self._episode: _StallEpisode | None = None
        self._stall_counter = 0
        self._covered_sequence = 0
        self._accepted_starts: deque[float] = deque()
        self._check_count = 0
        self._suppressed_episodes = 0
        self._window = _StatusWindow(started_monotonic=self._origin)
        self._status_times: dict[str, float] = {}
        self._emitted_reasons: set[str] = set()
        # 输出失败时未能写出的“一次性状态”，由后续 tick 限频重试
        self._pending_once: list[tuple[str, str, str | None, bool]] = []
        # 初始视为两路健康：若摘要通道在启动后立即熔断，第一次检查即可上报
        self._last_health: tuple[bool, bool] = (False, False)
        self._failure_count = 0
        self._reported_failure_count = 0
        self._last_failure: str | None = None

    # ── 只读状态（供生命周期与测试观察） ──

    @property
    def check_count(self) -> int:
        """看门狗累计检查次数。"""
        return self._check_count

    @property
    def suppressed_episode_count(self) -> int:
        """因预算或输出失败未详细记录的停顿次数。"""
        return self._suppressed_episodes

    @property
    def stall_open(self) -> bool:
        """当前是否处于停顿状态。"""
        return self._episode is not None

    # ── 生命周期钩子 ──

    def report_started(self) -> None:
        """输出启用状态；配置非法与原生兜底请求在此说明。"""
        self._emit_status_once(
            STATUS_ENABLED,
            REASON_INSTALLED,
            detail=(
                f"heartbeat={self._config.heartbeat_seconds:g}s "
                f"check={self._config.check_seconds:g}s "
                f"stall={self._config.stall_seconds:g}s"
            ),
            summary=False,
        )
        if self._config.config_error:
            self._emit_status_once(
                STATUS_DEGRADED,
                REASON_CONFIG_INVALID,
                detail=f"配置非法，已整体回退安全默认值: {self._config.config_error}",
                summary=True,
            )
        if self._config.fault_handler_requested:
            # 原生兜底本期不实现：仅尽力报告一次，绝不创建 timer/线程/文件。
            self._emit_status_once(
                STATUS_DEGRADED,
                REASON_NATIVE_DEFERRED,
                detail=(
                    "原生 faulthandler 长停顿兜底本期未实现，实际启用状态为 false；"
                    "基础检测继续运行"
                ),
                summary=True,
            )

    def report_stopped(self) -> None:
        """输出停止状态（尽力而为，不等待输出完成）。

        停止时运行许可已撤销，本条记录按“收尾记录”处理：只跳过停止检查，
        仍是一次尽力而为的单条写，不会等待队列、flush 或线程退出。
        """
        self._emit_status_once(
            STATUS_STOPPED,
            REASON_STOPPED,
            detail=None,
            summary=False,
            force=True,
        )

    def report_degraded(self, reason: str, detail: str | None) -> None:
        """报告一次降级状态（如心跳任务失败导致监测停止）。"""
        self._emit_status_once(
            STATUS_DEGRADED,
            reason,
            detail=detail,
            summary=True,
            force=True,
        )

    def note_failure(self, reason: str, exc: BaseException) -> None:
        """把工作线程内捕获的异常收敛为有界内存状态。"""
        self._failure_count += 1
        self._last_failure = f"{reason}: {type(exc).__name__}: {exc}"[:512]

    # ── 检测主循环 ──

    def tick(self, now: float | None = None) -> None:
        """执行一次检查（由看门狗线程按检查周期调用）。"""
        if not self._should_continue():
            return
        moment = self._monotonic() if now is None else float(now)
        snapshot = self._channel.read()
        if snapshot is None:
            return

        self._check_count += 1
        self._observe_notifications(moment)

        # 通知处理期间心跳可能已经推进：重新读取快照并重算年龄，避免用
        # 排空前的旧快照制造同一个区间的第二个（假）停顿。
        snapshot = self._channel.read()
        if snapshot is None:  # pragma: no cover - 快照只会被替换不会被清空
            return
        age = max(0.0, moment - snapshot.monotonic_seconds)
        self._window.observe(age)

        episode = self._episode
        if episode is None:
            if age >= self._config.stall_seconds:
                self._enter_stall(moment, snapshot, age)
        else:
            episode.max_observed_age_seconds = max(
                episode.max_observed_age_seconds, age
            )
            if snapshot.sequence != episode.heartbeat_sequence:
                self._recover(moment, snapshot)
            else:
                episode.watchdog_wakeups += 1
                sample = self._capture_sample(moment, snapshot)
                if sample is not None:
                    self._emit_sample(episode, sample)

        self._maybe_report_failure(moment)
        self._maybe_report_output_failure(moment)
        self._retry_pending_statuses(moment)
        self._maybe_emit_periodic(moment)

    # ── 停顿状态机 ──

    def _enter_stall(
        self,
        moment: float,
        snapshot: HeartbeatSnapshot,
        age: float,
    ) -> None:
        """进入停顿状态：分配 ``stall_id`` 并在预算内输出发现事件。"""
        accepted = self._claim_detail_budget(moment)
        episode = _StallEpisode(
            stall_id=self._next_stall_id(),
            accepted=accepted,
            detection_mode=DETECTION_MODE_OBSERVED,
            heartbeat_sequence=snapshot.sequence,
            last_heartbeat_monotonic=snapshot.monotonic_seconds,
            last_heartbeat_utc=snapshot.utc_time,
            detected_monotonic=moment,
            detected_utc=self._clock(),
            detected_age_seconds=age,
            max_observed_age_seconds=age,
            watchdog_wakeups=1,
        )
        self._episode = episode
        if not accepted:
            return

        sample = self._capture_sample(moment, snapshot)
        lag = max(0.0, age - self._config.heartbeat_seconds)
        self._emit(
            EVENT_STALL_DETECTED,
            stall_id=episode.stall_id,
            detection_mode=DETECTION_MODE_OBSERVED,
            extra={
                "detected_at": format_timestamp(episode.detected_utc),
                "last_heartbeat_at": format_timestamp(snapshot.utc_time),
                "last_heartbeat_monotonic_offset_seconds": round(
                    snapshot.monotonic_seconds - self._origin, 3
                ),
                "last_heartbeat_sequence": snapshot.sequence,
                "heartbeat_interval_seconds": self._config.heartbeat_seconds,
                "heartbeat_age_seconds": round(age, 3),
                "scheduling_lag_estimate_seconds": round(lag, 3),
                "threshold_seconds": self._config.stall_seconds,
                "watchdog_wakeups": episode.watchdog_wakeups,
                "evidence_available": True,
                "suppressed_episode_count": self._suppressed_episodes,
                "dropped_notification_count": self._channel.dropped_notifications,
                "age_semantics": "interval_since_last_heartbeat",
            },
            summary=True,
            summary_extra={
                "heartbeat_age_seconds": round(age, 3),
                "watchdog_wakeups": episode.watchdog_wakeups,
            },
        )
        if sample is not None:
            self._emit_sample(episode, sample)

    def _capture_sample(
        self, moment: float, snapshot: HeartbeatSnapshot
    ) -> dict[str, Any] | None:
        """采集并校验现场栈，只准备样本字段，不执行输出。

        首次发现停顿立即抓栈（即使采样偏移首值大于阈值）；之后的样本按
        相对最后心跳的偏移目标触发，索引为“本停顿的第几次采样”。

        Args:
            moment: 本次检查的单调时间。
            snapshot: 本次检查读到的心跳快照。

        Returns:
            已校验的样本字段；未到采样目标、停止或抓栈失败时为 None。
        """
        episode = self._episode
        if episode is None or not episode.accepted:
            return
        if episode.sample_count >= self._config.max_samples:
            return
        offsets = self._config.sample_offsets_seconds
        if episode.sample_count > 0:
            if episode.next_sample_index >= len(offsets):
                return
            target = (
                episode.last_heartbeat_monotonic
                + offsets[episode.next_sample_index]
            )
            if moment < target:
                return

        sample_index = episode.sample_count + 1
        if not self._should_continue():
            # 停止中的采样不抓栈、不写记录
            return
        try:
            capture = self._sampler(self._context.event_loop_thread_ident)
        except Exception as exc:
            self.note_failure("capture_failed", exc)
            return None
        if not self._should_continue():
            # 抓栈期间收到停止：丢弃该样本
            return
        after = self._channel.read()

        invalid_reason: str | None = None
        if after is None:
            invalid_reason = "heartbeat_unavailable"
        elif after.sequence != episode.heartbeat_sequence:
            invalid_reason = "heartbeat_advanced_during_capture"
        elif not capture.frame_available:
            invalid_reason = "event_loop_thread_frame_unavailable"
        elif not capture.locations:
            invalid_reason = "event_loop_thread_stack_empty"
        valid = invalid_reason is None

        episode.sample_count += 1
        if valid:
            episode.valid_sample_count += 1
        reference = after or snapshot
        age_now = max(0.0, moment - reference.monotonic_seconds)
        frames = iter_stack_locations(capture.locations)

        sample = {
            "sampled_at": format_timestamp(self._clock()),
            "sample_index": sample_index,
            "sample_count": episode.sample_count,
            "heartbeat_age_seconds": round(age_now, 3),
            "heartbeat_sequence": reference.sequence,
            "capture_valid": valid,
            "capture_invalid_reason": invalid_reason,
            "watchdog_wakeups": episode.watchdog_wakeups,
            "stack": frames,
            "stack_frame_count": capture.frame_count,
            "stack_truncated_frames": max(0, capture.frame_count - len(frames)),
            "age_semantics": "interval_since_last_heartbeat",
        }

        # 推进到下一个尚未越过的采样目标：只保留当前实际可得的样本，不补造历史栈。
        next_index = episode.next_sample_index
        while (
            next_index < len(offsets)
            and episode.last_heartbeat_monotonic + offsets[next_index] <= moment
        ):
            next_index += 1
        episode.next_sample_index = next_index
        return sample

    def _emit_sample(self, episode: _StallEpisode, sample: Mapping[str, Any]) -> None:
        """输出已采集的样本字段，使用停顿身份关联发现与恢复事件。"""
        self._emit(
            EVENT_STALL_SAMPLE,
            stall_id=episode.stall_id,
            detection_mode=episode.detection_mode,
            extra=sample,
            summary=True,
            summary_extra={
                "sample_index": sample["sample_index"],
                "capture_valid": sample["capture_valid"],
                "heartbeat_age_seconds": sample["heartbeat_age_seconds"],
            },
        )

    def _recover(self, moment: float, snapshot: HeartbeatSnapshot) -> None:
        """心跳恢复：关闭当前停顿并输出恢复摘要。"""
        episode = self._episode
        if episode is None:
            return
        self._episode = None
        self._covered_sequence = max(self._covered_sequence, snapshot.sequence)
        gap = max(0.0, snapshot.monotonic_seconds - episode.last_heartbeat_monotonic)
        if not episode.accepted:
            self._suppressed_episodes += 1
            return

        self._emit(
            EVENT_STALL_RECOVERED,
            stall_id=episode.stall_id,
            detection_mode=episode.detection_mode,
            extra={
                "recovered_at": format_timestamp(snapshot.utc_time),
                "heartbeat_sequence": snapshot.sequence,
                "last_heartbeat_at": format_timestamp(episode.last_heartbeat_utc),
                "heartbeat_gap_seconds": round(gap, 3),
                "observed_stall_seconds": round(
                    moment
                    - episode.detected_monotonic
                    + episode.detected_age_seconds,
                    3,
                ),
                "max_observed_age_seconds": round(
                    episode.max_observed_age_seconds, 3
                ),
                "watchdog_wakeups": episode.watchdog_wakeups,
                "sample_count": episode.sample_count,
                "valid_sample_count": episode.valid_sample_count,
                "evidence_available": True,
                "suppressed_episode_count": self._suppressed_episodes,
                "dropped_notification_count": self._channel.dropped_notifications,
                "age_semantics": "interval_since_last_heartbeat",
            },
            summary=True,
            summary_extra={
                "heartbeat_gap_seconds": round(gap, 3),
                "sample_count": episode.sample_count,
                "watchdog_wakeups": episode.watchdog_wakeups,
            },
        )

    def _observe_notifications(self, moment: float) -> None:
        """处理恢复通知：去重已观察区间，补报漏报的停顿。"""
        for notification in self._channel.drain_notifications():
            episode = self._episode
            if episode is not None:
                if notification.previous_sequence == episode.heartbeat_sequence:
                    # 正是当前停顿的恢复区间：由状态机收尾，避免二次报告
                    self._recover(
                        moment, _snapshot_from_notification(notification)
                    )
                    continue
                if notification.previous_sequence < episode.heartbeat_sequence:
                    # 区间早于已观察到的停顿起点，已有现场记录覆盖
                    continue
                # 通知比当前停顿更晚：先用通知起点收尾当前停顿
                self._recover(
                    moment, _snapshot_from_previous_heartbeat(notification)
                )
            if notification.sequence <= self._covered_sequence:
                continue
            self._report_recovered_only(moment, notification)

    def _report_recovered_only(
        self,
        moment: float,
        notification: HeartbeatGapNotification,
    ) -> None:
        """补报看门狗未在现场观察到的停顿（无现场栈）。"""
        gap = notification.gap_seconds
        self._covered_sequence = max(self._covered_sequence, notification.sequence)
        if not self._claim_detail_budget(moment):
            self._suppressed_episodes += 1
            return

        stall_id = self._next_stall_id()
        lag = max(0.0, gap - self._config.heartbeat_seconds)
        self._emit(
            EVENT_STALL_DETECTED,
            stall_id=stall_id,
            detection_mode=DETECTION_MODE_RECOVERED_ONLY,
            extra={
                "detected_at": format_timestamp(notification.utc_time),
                "last_heartbeat_at": format_timestamp(
                    notification.previous_utc_time
                ),
                "last_heartbeat_monotonic_offset_seconds": round(
                    notification.previous_monotonic_seconds - self._origin, 3
                ),
                "last_heartbeat_sequence": notification.previous_sequence,
                "heartbeat_interval_seconds": self._config.heartbeat_seconds,
                "heartbeat_age_seconds": round(gap, 3),
                "scheduling_lag_estimate_seconds": round(lag, 3),
                "threshold_seconds": self._config.stall_seconds,
                "watchdog_wakeups": 0,
                "evidence_available": False,
                "suppressed_episode_count": self._suppressed_episodes,
                "dropped_notification_count": self._channel.dropped_notifications,
                "age_semantics": "interval_since_last_heartbeat",
            },
            summary=True,
            summary_extra={"heartbeat_age_seconds": round(gap, 3)},
        )
        self._emit(
            EVENT_STALL_RECOVERED,
            stall_id=stall_id,
            detection_mode=DETECTION_MODE_RECOVERED_ONLY,
            extra={
                "recovered_at": format_timestamp(notification.utc_time),
                "heartbeat_sequence": notification.sequence,
                "last_heartbeat_at": format_timestamp(
                    notification.previous_utc_time
                ),
                "heartbeat_gap_seconds": round(gap, 3),
                "observed_stall_seconds": 0.0,
                # 看门狗未观察到该区间，因此“观测到的最大年龄”为 0
                "max_observed_age_seconds": 0.0,
                "watchdog_wakeups": 0,
                "sample_count": 0,
                "valid_sample_count": 0,
                "evidence_available": False,
                "suppressed_episode_count": self._suppressed_episodes,
                "dropped_notification_count": self._channel.dropped_notifications,
                "age_semantics": "interval_since_last_heartbeat",
            },
            summary=True,
            summary_extra={
                "heartbeat_gap_seconds": round(gap, 3),
                "sample_count": 0,
            },
        )

    # ── 预算、状态与失败上报 ──

    def _claim_detail_budget(self, moment: float) -> bool:
        """按每分钟预算接纳一次停顿的详细输出。"""
        while (
            self._accepted_starts
            and moment - self._accepted_starts[0] >= DETAIL_BUDGET_WINDOW_SECONDS
        ):
            self._accepted_starts.popleft()
        if len(self._accepted_starts) >= self._config.episodes_per_minute:
            return False
        self._accepted_starts.append(moment)
        return True

    def _next_stall_id(self) -> str:
        """分配本进程内递增、跨重建可区分的 ``stall_id``。"""
        self._stall_counter += 1
        return (
            f"{self._context.identity.process_instance_id}"
            f"-s{self._stall_counter:06d}"
        )

    def _maybe_emit_periodic(self, moment: float) -> None:
        """窗口结束时输出一条状态统计（不抓栈、不占预算、不写摘要）。"""
        window = self._window
        elapsed = moment - window.started_monotonic
        if elapsed < self._status_window_seconds:
            return
        degraded = (
            self._sink.evidence_broken
            or self._sink.summary_broken
            or self._sink.encode_error is not None
        )
        self._emit(
            EVENT_WATCHDOG_STATUS,
            extra={
                "status": STATUS_DEGRADED if degraded else STATUS_ENABLED,
                "reason": REASON_PERIODIC,
                "detail": None,
                "native_fault_handler_enabled": False,
                "window": {
                    "started_monotonic_offset_seconds": round(
                        window.started_monotonic - self._origin, 3
                    ),
                    "seconds": round(elapsed, 3),
                    "check_count": window.check_count,
                    "max_heartbeat_age_seconds": round(window.age_max, 3),
                    "mean_heartbeat_age_seconds": round(window.mean_age(), 3),
                    "watchdog_wakeups": window.check_count,
                    "watchdog_wakeups_total": self._check_count,
                    "suppressed_episode_count": self._suppressed_episodes,
                    "dropped_notification_count": (
                        self._channel.dropped_notifications
                    ),
                    "summary_dropped_count": self._sink.summary_dropped,
                    "encode_error_count": self._sink.encode_error_count,
                },
            },
            summary=False,
        )
        self._window = _StatusWindow(started_monotonic=moment)

    def _maybe_report_failure(self, moment: float) -> None:
        """把工作线程内累计的诊断异常限频上报。"""
        if self._failure_count == self._reported_failure_count:
            return
        self._reported_failure_count = self._failure_count
        self._report_throttled(
            STATUS_DEGRADED,
            REASON_DIAGNOSTICS_FAILURE,
            self._last_failure,
            moment,
        )

    def _maybe_report_output_failure(self, moment: float) -> None:
        """输出通道健康状态变化时限频上报（全部失败时允许静默）。"""
        encode_failed = self._sink.encode_error is not None
        health = (
            self._sink.evidence_broken or encode_failed,
            self._sink.summary_broken,
        )
        if health == self._last_health:
            return
        self._last_health = health
        if health == (False, False):
            return
        all_broken = health[0] and health[1]
        detail = "; ".join(
            part
            for part in (
                f"local={self._sink.evidence_error}"
                if self._sink.evidence_broken
                else None,
                f"encode={self._sink.encode_error}" if encode_failed else None,
                f"summary={self._sink.summary_error}"
                if self._sink.summary_broken
                else None,
            )
            if part
        )
        self._report_throttled(
            STATUS_OUTPUT_FAILED if all_broken else STATUS_DEGRADED,
            REASON_OUTPUT_FAILED,
            detail or None,
            moment,
        )

    def _report_throttled(
        self,
        status: str,
        reason: str,
        detail: str | None,
        moment: float,
    ) -> None:
        """按最小间隔上报同一原因的状态，避免刷屏。"""
        last = self._status_times.get(reason)
        if (
            last is not None
            and moment - last < self._failure_report_interval_seconds
        ):
            return
        self._status_times[reason] = moment
        self._emit_status(status, reason, detail, summary=True)

    def _emit_status_once(
        self,
        status: str,
        reason: str,
        *,
        detail: str | None,
        summary: bool,
        force: bool = False,
    ) -> None:
        """同一原因只成功输出一次的状态事件。

        输出失败时把该状态放入有界重试队列（每类原因一条），由后续 tick 在
        失败上报间隔内限频重试；避免首次写失败后状态永久丢失。
        """
        if reason in self._emitted_reasons:
            return
        if self._emit_status(status, reason, detail, summary=summary, force=force):
            self._emitted_reasons.add(reason)
            return
        if all(item[1] != reason for item in self._pending_once):
            self._pending_once.append((status, reason, detail, summary))
            # 重试队列本身有界：只保留最近 8 条
            if len(self._pending_once) > 8:
                del self._pending_once[0]

    def _retry_pending_statuses(self, moment: float) -> None:
        """限频重试此前未能写出的一次性状态。"""
        if not self._pending_once:
            return
        last = self._status_times.get("pending_retry")
        if (
            last is not None
            and moment - last < self._failure_report_interval_seconds
        ):
            return
        self._status_times["pending_retry"] = moment
        for item in list(self._pending_once):
            status, reason, detail, summary = item
            if self._emit_status(status, reason, detail, summary=summary):
                self._emitted_reasons.add(reason)
                self._pending_once.remove(item)

    def _emit_status(
        self,
        status: str,
        reason: str,
        detail: str | None,
        *,
        summary: bool,
        force: bool = False,
    ) -> bool:
        """输出一条状态事件，返回是否被本地证据通道接受。"""
        return self._emit(
            EVENT_WATCHDOG_STATUS,
            extra={
                "status": status,
                "reason": reason,
                "detail": detail,
                "native_fault_handler_enabled": False,
            },
            summary=summary,
            summary_extra={"status": status, "reason": reason},
            force=force,
        )

    def _emit(
        self,
        event: str,
        *,
        stall_id: str | None = None,
        detection_mode: str | None = None,
        extra: Mapping[str, Any] | None = None,
        summary: bool = False,
        summary_extra: Mapping[str, Any] | None = None,
        force: bool = False,
    ) -> bool:
        """构造并尽力写出事件；输出失败只记录有界状态。

        Args:
            event: 事件名。
            stall_id: 关联停顿标识。
            detection_mode: 检测模式。
            extra: 事件专属字段。
            summary: 是否同时投递 Pod 摘要。
            summary_extra: 摘要附加字段。
            force: True 时跳过停止检查，只用于停止状态这一条收尾记录。
        """
        event_payload = build_event(
            self._context,
            event,
            timestamp=format_timestamp(self._clock()),
            monotonic_offset=self._monotonic() - self._origin,
            stall_id=stall_id,
            detection_mode=detection_mode,
            extra=extra,
        )
        try:
            return self._sink.emit(
                event_payload,
                summary_extra=summary_extra if summary else None,
                should_continue=None if force else self._should_continue,
            )
        except Exception as exc:  # noqa: BLE001 - 输出失败不得打断看门狗
            self.note_failure("emit_failed", exc)
            return False


def _snapshot_from_notification(
    notification: HeartbeatGapNotification,
) -> HeartbeatSnapshot:
    """把通知终点视为一次恢复心跳快照。"""
    return HeartbeatSnapshot(
        sequence=notification.sequence,
        monotonic_seconds=notification.monotonic_seconds,
        utc_time=notification.utc_time,
    )


def _snapshot_from_previous_heartbeat(
    notification: HeartbeatGapNotification,
) -> HeartbeatSnapshot:
    """把通知起点视为一次恢复心跳快照（通知缺口丢失时的收敛点）。"""
    return HeartbeatSnapshot(
        sequence=notification.previous_sequence,
        monotonic_seconds=notification.previous_monotonic_seconds,
        utc_time=notification.previous_utc_time,
    )


__all__ = [
    "DETECTION_MODE_OBSERVED",
    "DETECTION_MODE_RECOVERED_ONLY",
    "EVENT_STALL_DETECTED",
    "EVENT_STALL_RECOVERED",
    "EVENT_STALL_SAMPLE",
    "EVENT_WATCHDOG_STATUS",
    "MAX_STACK_FRAMES",
    "REASON_CONFIG_INVALID",
    "REASON_DIAGNOSTICS_FAILURE",
    "REASON_INSTALLED",
    "REASON_NATIVE_DEFERRED",
    "REASON_OUTPUT_FAILED",
    "REASON_PERIODIC",
    "REASON_STOPPED",
    "STATUS_DEGRADED",
    "STATUS_ENABLED",
    "STATUS_OUTPUT_FAILED",
    "STATUS_STOPPED",
    "DiagnosticsSink",
    "FrameLocation",
    "HeartbeatChannel",
    "HeartbeatGapNotification",
    "HeartbeatSnapshot",
    "StackCapture",
    "StallDetector",
    "capture_event_loop_stack",
    "utc_now",
]
