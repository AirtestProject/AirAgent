# coding=utf-8
"""事件循环停顿诊断测试的公共替身与隔离目录。

所有测试产生的临时项目根、证据文件与子进程输出统一放在 ``src/tmp/`` 下
（仓库约定：临时文件只写 ``src/tmp``），用例结束时尽力清理。
"""

from __future__ import annotations

import json
import shutil
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Mapping
from uuid import uuid4

from diagnostics.event_loop_diagnostics import DiagnosticsContext, ProcessIdentity
from diagnostics.event_loop_stall_detector import (
    FrameLocation,
    HeartbeatChannel,
    HeartbeatSnapshot,
    StackCapture,
    StallDetector,
)
from diagnostics.event_loop_watchdog import EventLoopWatchdogConfig

#: 仓库根目录。
REPO_ROOT = Path(__file__).resolve().parents[1]
#: 仓库 ``src`` 目录（测试临时文件必须落在它下面的 tmp/）。
SRC_ROOT = REPO_ROOT / "src"
#: 允许写临时文件的根目录。
TMP_ROOT = SRC_ROOT / "tmp"
#: 本能力专用临时目录。
CASE_ROOT = TMP_ROOT / "event-loop-watchdog"

#: 事件公共字段（事件契约测试复用）。
COMMON_EVENT_FIELDS = (
    "schema_version",
    "event",
    "stall_id",
    "timestamp",
    "monotonic_offset_seconds",
    "process_instance_id",
    "pid",
    "run_mode",
    "pod_name",
    "pod_namespace",
    "build_id",
    "event_loop_thread_ident",
    "event_loop_thread_native_id",
    "detection_mode",
    "output_truncated",
)

#: 统一的墙钟基准（UTC），测试可注入偏移模拟前跳/回拨。
BASE_UTC = datetime(2026, 1, 1, tzinfo=timezone.utc)


def make_case_root(name: str) -> Path:
    """在 ``src/tmp`` 下创建隔离项目根（含同级的 ``src`` 目录模拟项目布局）。"""
    root = CASE_ROOT / f"{name}-{uuid4().hex[:8]}"
    (root / "src").mkdir(parents=True, exist_ok=True)
    return root


def cleanup_case_root(root: Path) -> None:
    """尽力清理用例目录，不因清理失败影响断言结果。"""
    shutil.rmtree(root, ignore_errors=True)


def wall_clock(offset_seconds: float) -> datetime:
    """返回基准 UTC 加偏移的墙钟时间。"""
    return BASE_UTC + timedelta(seconds=offset_seconds)


def read_events(path: Path) -> list[dict[str, Any]]:
    """读取 JSONL 证据文件，逐行解析为事件字典。"""
    events: list[dict[str, Any]] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.strip():
            events.append(json.loads(line))
    return events


def read_events_in(directory: Path) -> list[dict[str, Any]]:
    """读取目录内所有证据文件的事件（按文件名顺序）。"""
    events: list[dict[str, Any]] = []
    for path in sorted(directory.glob("event-loop-*.jsonl")):
        events.extend(read_events(path))
    return events


def make_config(**overrides: Any) -> EventLoopWatchdogConfig:
    """构造一份合法的小周期配置，供状态机与生命周期测试使用。"""
    defaults: dict[str, Any] = {
        "heartbeat_seconds": 0.5,
        "check_seconds": 0.5,
        "stall_seconds": 2.0,
        "sample_offsets_seconds": (2.0, 5.0, 10.0),
        "max_samples": 3,
        "episodes_per_minute": 6,
        "startup_wait_seconds": 0.5,
        "stop_wait_seconds": 0.5,
    }
    defaults.update(overrides)
    return EventLoopWatchdogConfig(**defaults)


def make_context(instance_id: str = "test01") -> DiagnosticsContext:
    """构造固定身份的事件上下文。"""
    identity = ProcessIdentity(
        process_instance_id=instance_id,
        pid=4242,
        run_mode="test",
        pod_name="pod-a",
        pod_namespace="ns-a",
        build_id="build-a",
    )
    return DiagnosticsContext(
        identity=identity,
        event_loop_thread_ident=12345,
        event_loop_thread_native_id=67890,
    )


def make_stack(
    *names: tuple[str, str, int],
) -> StackCapture:
    """构造一份抓栈结果（文件名、函数名、行号）。"""
    locations = tuple(
        FrameLocation(file=file, function=function, line=line)
        for file, function, line in names
    )
    return StackCapture(locations=locations, frame_count=len(locations), frame_available=True)


class RecordingSink:
    """记录事件与摘要的替身输出端，可模拟失败与熔断。"""

    def __init__(self) -> None:
        self.events: list[dict[str, Any]] = []
        self.summaries: list[dict[str, Any]] = []
        self.evidence_name: str | None = "event-loop-test.jsonl"
        self.evidence_broken = False
        self.evidence_error: str | None = None
        self.summary_broken = False
        self.summary_error: str | None = None
        self.summary_dropped = 0
        self.encode_error: str | None = None
        self.encode_error_count = 0
        self.fail_on_emit = False

    def emit(
        self,
        event: Mapping[str, Any],
        *,
        summary_extra: Mapping[str, Any] | None = None,
        should_continue: Any = None,
    ) -> bool:
        """记录一条事件；``fail_on_emit`` 时抛错以验证降级。"""
        if self.fail_on_emit:
            raise RuntimeError("sink unavailable")
        self.events.append(dict(event))
        if summary_extra is not None:
            self.summaries.append(dict(summary_extra))
        return True

    def names(self) -> list[str]:
        """事件名列表。"""
        return [str(event["event"]) for event in self.events]

    def by_name(self, name: str) -> list[dict[str, Any]]:
        """按事件名过滤。"""
        return [event for event in self.events if event["event"] == name]

    def clear(self) -> None:
        """清空已记录事件（保留替身配置）。"""
        self.events.clear()
        self.summaries.clear()


class FakeClock:
    """可推进的单调时钟。"""

    def __init__(self, start: float = 1000.0) -> None:
        self.now = float(start)

    def monotonic(self) -> float:
        """返回当前单调时间。"""
        return self.now

    def advance(self, seconds: float) -> float:
        """推进单调时间并返回新值。"""
        self.now += float(seconds)
        return self.now


class DetectorHarness:
    """驱动 :class:`StallDetector` 的测试夹具（不启动任何线程）。"""

    def __init__(
        self,
        *,
        config: EventLoopWatchdogConfig | None = None,
        sink: RecordingSink | None = None,
        clock: FakeClock | None = None,
        channel: HeartbeatChannel | None = None,
        stack: StackCapture | None = None,
        on_sample: Any = None,
        should_continue: Any = None,
        wall: Any = None,
        detector_kwargs: dict[str, Any] | None = None,
    ) -> None:
        self.config = config or make_config()
        self.sink = sink or RecordingSink()
        self.clock = clock or FakeClock()
        self.channel = channel or HeartbeatChannel()
        self.stack = stack or make_stack(
            ("/app/src/workflow/orchestration_workflow.py", "blocking_write", 128),
            ("/app/src/workflow/orchestration_workflow.py", "run_steps", 64),
        )
        self.sample_calls: list[tuple[float, StackCapture]] = []
        self._on_sample = on_sample
        self._wall_offset = 0.0
        self._wall = wall
        self.detector = StallDetector(
            context=make_context(),
            config=self.config,
            channel=self.channel,
            sink=self.sink,
            should_continue=should_continue or (lambda: True),
            monotonic=self.clock.monotonic,
            clock=self._clock_now,
            sampler=self._sampler,
            **(detector_kwargs or {}),
        )

    def _clock_now(self) -> datetime:
        if self._wall is not None:
            return self._wall()
        return wall_clock(self.clock.now - 1000.0 + self._wall_offset)

    def _sampler(self, thread_ident: int) -> StackCapture:
        self.sample_calls.append((self.clock.now, self.stack))
        if self._on_sample is not None:
            self._on_sample(self)
        return self.stack

    def start(self) -> None:
        """发布首个心跳。"""
        snapshot = HeartbeatSnapshot(
            sequence=1,
            monotonic_seconds=self.clock.now,
            utc_time=self._clock_now(),
        )
        self.channel.publish(
            snapshot, None, stall_threshold_seconds=self.config.stall_seconds
        )

    def beat(self, interval: float | None = None) -> None:
        """推进时钟并发布下一次心跳（间隔默认取心跳周期）。"""
        previous = self.channel.read()
        assert previous is not None, "先调用 start() 发布首个心跳"
        self.clock.advance(
            self.config.heartbeat_seconds if interval is None else interval
        )
        snapshot = HeartbeatSnapshot(
            sequence=previous.sequence + 1,
            monotonic_seconds=self.clock.now,
            utc_time=self._clock_now(),
        )
        self.channel.publish(
            snapshot,
            previous,
            stall_threshold_seconds=self.config.stall_seconds,
        )

    def tick(self) -> None:
        """按当前时钟执行一次检查。"""
        self.detector.tick(self.clock.now)

    def run_for(self, seconds: float, *, step: float | None = None) -> None:
        """按固定步长推进时钟并逐次检查（步长默认取检查周期）。"""
        step = self.config.check_seconds if step is None else step
        elapsed = 0.0
        while elapsed < seconds:
            self.clock.advance(step)
            elapsed += step
            self.tick()

    def wall_jump(self, seconds: float) -> None:
        """让墙钟相对单调时间跳变（模拟 NTP 前跳/回拨）。"""
        self._wall_offset += seconds


def thread_names() -> list[str]:
    """当前进程线程名列表（用于断言诊断线程数量）。"""
    import threading

    return [thread.name for thread in threading.enumerate()]


def wait_until(predicate: Any, timeout: float = 5.0, interval: float = 0.01) -> bool:
    """轮询等待条件成立（只用于测试同步，不参与生产路径）。"""
    import time

    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return bool(predicate())
