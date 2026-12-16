# coding=utf-8
"""事件循环停顿诊断的隔离进程探针。

由 ``tests/test_event_loop_watchdog_isolated.py`` 通过受硬超时约束的
``subprocess`` 调用。每个模式在独立解释器里制造真实阻塞或输出挂起，并把
观测结果写到 ``<root>/result.json``；子进程必须经正常解释器收尾自行退出
（不得使用 ``os._exit``）。
"""

from __future__ import annotations

import argparse
import asyncio
import itertools
import json
import logging
import os
import sys
import threading
import time
import traceback
from pathlib import Path

_SRC = Path(__file__).resolve().parents[1] / "src"
if str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))

from fastapi import FastAPI

import diagnostics.event_loop_diagnostics as diagnostics_module
from diagnostics.event_loop_diagnostics import (
    DiagnosticsChannels,
    LocalEvidenceFile,
    SummaryChannel,
    build_process_identity,
)
from diagnostics.event_loop_watchdog import (
    EventLoopWatchdogConfig,
    install_event_loop_watchdog,
)

#: 被禁止调用的原生 timer API（任何一次调用都让用例失败）。
_NATIVE_CALLS: list[str] = []


# ── 通用工具 ──


def _config(**overrides) -> EventLoopWatchdogConfig:
    values = {
        "heartbeat_seconds": 0.05,
        "check_seconds": 0.05,
        "stall_seconds": 0.2,
        "sample_offsets_seconds": (0.2, 0.4, 0.6),
        "max_samples": 3,
        # 与生产默认一致：初始化/停止等待留足余量，避免负载下误判超时；
        # 需要验证超时行为的模式显式改小。
        "startup_wait_seconds": 1.0,
        "stop_wait_seconds": 1.0,
    }
    values.update(overrides)
    return EventLoopWatchdogConfig(**values)


def _make_app() -> FastAPI:
    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def _base(app):
        yield {"base": "ready"}

    return FastAPI(lifespan=_base)


def _install(root: Path, config: EventLoopWatchdogConfig | None = None) -> FastAPI:
    app = _make_app()
    installed = install_event_loop_watchdog(
        app,
        config or _config(),
        run_mode="probe",
        identity=build_process_identity("probe", environ={}, instance_id="probe01"),
        project_root=root,
    )
    if not installed:
        raise RuntimeError("diagnostics lifecycle was not installed")
    return app


def _blocking_work(seconds: float) -> None:
    """纯同步忙等：故意阻塞事件循环线程。"""
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        time.sleep(0.002)


def _busy_python(seconds: float) -> None:
    """纯 Python 忙循环：持续占用 GIL。"""
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        pass


def _read_events(root: Path) -> list[dict]:
    """容错读取证据文件：写入挂起可能留下截断末行。"""
    events: list[dict] = []
    directory = root / "diagnostics"
    if not directory.is_dir():
        return events
    for path in sorted(directory.glob("event-loop-*.jsonl")):
        for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
            if not line.strip():
                continue
            try:
                events.append(json.loads(line))
            except json.JSONDecodeError:
                continue
    return events


def _summarize(root: Path) -> list[dict]:
    """把事件压缩为父进程断言需要的字段。"""
    summary: list[dict] = []
    for event in _read_events(root):
        summary.append(
            {
                "event": event.get("event"),
                "stall_id": event.get("stall_id"),
                "detection_mode": event.get("detection_mode"),
                "capture_valid": event.get("capture_valid"),
                "capture_invalid_reason": event.get("capture_invalid_reason"),
                "heartbeat_gap_seconds": event.get("heartbeat_gap_seconds"),
                "sample_count": event.get("sample_count"),
                "reason": event.get("reason"),
                "stack_functions": [
                    frame.get("function") for frame in event.get("stack") or []
                ],
                "truncated": event.get("output_truncated"),
            }
        )
    return summary


class _BusinessCounter:
    """统计事件循环在阻塞期间仍能推进的次数。"""

    def __init__(self) -> None:
        self.count = 0
        self._stop = asyncio.Event()

    async def run(self) -> None:
        while not self._stop.is_set():
            self.count += 1
            await asyncio.sleep(0.01)

    def stop(self) -> None:
        self._stop.set()


def _forbid_native_apis() -> None:
    """把原生 timer API 替换为抛错实现，任何调用都会失败。"""
    import faulthandler

    def _forbidden(name: str):
        def _raise(*args, **kwargs):
            _NATIVE_CALLS.append(name)
            raise AssertionError(f"diagnostics must not call faulthandler.{name}")

        return _raise

    for name in (
        "dump_traceback_later",
        "cancel_dump_traceback_later",
        "enable",
        "disable",
        "is_enabled",
    ):
        setattr(faulthandler, name, _forbidden(name))


# ── 模式：真实同步阻塞 ──


async def _run_sync_block(root: Path, result: dict) -> None:
    app = _install(root)
    async with app.router.lifespan_context(app):
        result["ready"] = app.state.event_loop_watchdog_runtime.ready
        await asyncio.sleep(0.3)  # 正常异步等待：不得误报
        _blocking_work(0.4)
        await asyncio.sleep(0.35)  # 恢复后让心跳/看门狗推进
    result["events"] = _summarize(root)


# ── 模式：业务日志锁 + 摘要标准输出背压 ──


def _hold_logging_lock(seconds: float) -> threading.Thread:
    acquired = threading.Event()

    def _run() -> None:
        logging._lock.acquire()
        acquired.set()
        try:
            time.sleep(seconds)
        finally:
            logging._lock.release()

    thread = threading.Thread(target=_run, name="probe-logging-lock", daemon=True)
    thread.start()
    acquired.wait(2.0)
    return thread


async def _run_stdout_backpressure(root: Path, result: dict) -> None:
    # 把 fd 1 指向无人读取的管道：摘要消费者写满管道后阻塞在 os.write
    read_fd, write_fd = os.pipe()
    os.dup2(write_fd, 1)
    small_summary = _force_small_summary_queue()
    _start_stdout_filler()

    holder = _hold_logging_lock(0.9)
    app = _install(root, _config(episodes_per_minute=600))
    try:
        async with app.router.lifespan_context(app):
            counter = _BusinessCounter()
            task = asyncio.create_task(counter.run())
            try:
                for _ in range(3):
                    _blocking_work(0.25)
                    await asyncio.sleep(0.15)
                result["responsive_checks"] = counter.count
                runtime = app.state.event_loop_watchdog_runtime
                channels = runtime._channels
                result["summary_dropped"] = (
                    None if channels is None else channels.summary_dropped
                )
                result["summary_broken"] = (
                    None if channels is None else channels.summary_broken
                )
                result["watchdog_threads"] = _watchdog_thread_count()
            finally:
                counter.stop()
                task.cancel()
                try:
                    await task
                except (asyncio.CancelledError, Exception):
                    pass
    finally:
        small_summary()
        holder.join(timeout=2.0)
        time.sleep(0.1)
        try:
            os.close(read_fd)
        except OSError:
            pass
    result["events"] = _summarize(root)


def _force_small_summary_queue():
    """把摘要队列容量压到 2，让背压在有界时间内可观测。"""
    original = SummaryChannel.__init__

    def _init(self, *, capacity=2, **kwargs):
        original(self, capacity=2, **kwargs)

    SummaryChannel.__init__ = _init

    def _restore():
        SummaryChannel.__init__ = original

    return _restore


def _start_stdout_filler() -> None:
    """持续写满 fd 1 的管道，模拟下游不再消费标准输出。"""

    def _run() -> None:
        chunk = b"x" * 8192
        while True:
            try:
                os.write(1, chunk)
            except OSError:
                return

    threading.Thread(target=_run, name="probe-stdout-filler", daemon=True).start()
    time.sleep(0.15)


def _watchdog_thread_count() -> int:
    return len([t for t in threading.enumerate() if "event-loop-watchdog" in t.name])


# ── 模式：GIL 长占用 ──


async def _run_gil_hold(root: Path, result: dict) -> None:
    _forbid_native_apis()
    app = _install(root, _config(episodes_per_minute=600))
    sys.setswitchinterval(2.0)  # 让忙循环尽量长时间持有 GIL
    iterations = 8
    async with app.router.lifespan_context(app):
        result["ready"] = app.state.event_loop_watchdog_runtime.ready
        if not result["ready"]:
            result["startup_detail"] = (
                app.state.event_loop_watchdog_runtime.startup_detail
            )
        for _ in range(iterations):
            holder = threading.Thread(
                target=_busy_python, args=(0.5,), name="probe-gil-holder", daemon=True
            )
            holder.start()
            await asyncio.sleep(0.75)  # 事件循环与看门狗同时被 GIL 饿死
            holder.join(timeout=5.0)
            await asyncio.sleep(0.35)
    result["iterations"] = iterations
    result["native_calls"] = list(_NATIVE_CALLS)
    result["events"] = _summarize(root)


# ── 模式：初始化挂起 / 迟到返回 ──


async def _run_initialization_hang(root: Path, result: dict) -> None:
    release = threading.Event()
    real_open = DiagnosticsChannels.open
    summary_starts = {"count": 0}
    real_summary_start = SummaryChannel.start

    def _counting_summary_start(self):
        summary_starts["count"] += 1
        return real_summary_start(self)

    def _blocked_open(**kwargs):
        release.wait(20.0)
        return real_open(**kwargs)

    DiagnosticsChannels.open = classmethod(lambda cls, **kw: _blocked_open(**kw))
    SummaryChannel.start = _counting_summary_start
    app = _install(root, _config(startup_wait_seconds=0.2, stop_wait_seconds=0.2))
    try:
        counter = _BusinessCounter()
        async with app.router.lifespan_context(app):
            runtime = app.state.event_loop_watchdog_runtime
            result["ready"] = runtime.ready
            result["startup_detail"] = runtime.startup_detail
            task = asyncio.create_task(counter.run())
            await asyncio.sleep(0.4)  # 业务在初始化等待期间仍可推进
            counter.stop()
            task.cancel()
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass
            result["responsive_checks"] = counter.count
            release.set()  # 迟到返回：线程应只清理自身资源后退出
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline and _watchdog_thread_count():
                await asyncio.sleep(0.02)
            result["threads_after_late_return"] = _watchdog_thread_count()
            result["summary_starts"] = summary_starts["count"]
            result["detector"] = runtime.detector is not None
            result["watchdog_threads"] = _watchdog_thread_count()
        result["events"] = _summarize(root)
    finally:
        release.set()
        DiagnosticsChannels.open = real_open
        SummaryChannel.start = real_summary_start


async def _run_initialization_hang_forever(root: Path, result: dict) -> None:
    never = threading.Event()

    def _blocked_open(**kwargs):
        never.wait()  # 永久不返回

    DiagnosticsChannels.open = classmethod(lambda cls, **kw: _blocked_open(**kw))
    app = _install(root, _config(startup_wait_seconds=0.2, stop_wait_seconds=0.2))
    counter = _BusinessCounter()
    async with app.router.lifespan_context(app):
        runtime = app.state.event_loop_watchdog_runtime
        result["ready"] = runtime.ready
        result["startup_detail"] = runtime.startup_detail
        task = asyncio.create_task(counter.run())
        await asyncio.sleep(0.4)
        counter.stop()
        task.cancel()
        try:
            await task
        except (asyncio.CancelledError, Exception):
            pass
        result["responsive_checks"] = counter.count
        result["watchdog_threads"] = _watchdog_thread_count()
    result["events"] = _summarize(root)


# ── 模式：运行期写入永久挂起 ──


async def _run_write_hang_forever(root: Path, result: dict) -> None:
    """运行期写入永久挂起：停止后不得等待写入，进程仍需自行退出。"""
    real_write = LocalEvidenceFile.write
    calls = {"count": 0}

    def _hanging_write(self, payload, *, should_continue=None):
        calls["count"] += 1
        # 前两条（启用状态、停顿发现）正常写出，第三条（首次采样）起永久挂起
        if calls["count"] > 2:
            threading.Event().wait()
            return False
        return real_write(self, payload, should_continue=should_continue)

    LocalEvidenceFile.write = _hanging_write
    app = _install(root, _config(stop_wait_seconds=0.2))
    try:
        counter = _BusinessCounter()
        async with app.router.lifespan_context(app):
            task = asyncio.create_task(counter.run())
            await asyncio.sleep(0.05)
            _blocking_work(0.3)
            await asyncio.sleep(0.3)
            counter.stop()
            task.cancel()
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass
            result["responsive_checks"] = counter.count
            result["write_calls"] = calls["count"]
            started = time.monotonic()
        result["stop_elapsed"] = round(time.monotonic() - started, 3)
        result["events"] = _summarize(root)
    finally:
        LocalEvidenceFile.write = real_write


# ── 模式：全部输出失败 / 部分线程启动失败 ──


async def _run_all_outputs_fail(root: Path, result: dict) -> None:
    directory = root / "diagnostics"
    directory.parent.mkdir(parents=True, exist_ok=True)
    directory.write_text("not a directory", encoding="utf-8")

    def _denied_dup(fd):
        raise OSError(9, "bad file descriptor")

    diagnostics_module.os.dup = _denied_dup
    app = _install(root)
    counter = _BusinessCounter()
    async with app.router.lifespan_context(app):
        runtime = app.state.event_loop_watchdog_runtime
        result["ready"] = runtime.ready
        result["startup_detail"] = runtime.startup_detail
        task = asyncio.create_task(counter.run())
        await asyncio.sleep(0.4)
        counter.stop()
        task.cancel()
        try:
            await task
        except (asyncio.CancelledError, Exception):
            pass
        result["responsive_checks"] = counter.count
        result["watchdog_threads"] = _watchdog_thread_count()
    result["events"] = _summarize(root)


async def _run_partial_thread_failure(root: Path, result: dict) -> None:
    def _explode(self):
        raise RuntimeError("summary thread start failed")

    SummaryChannel.start = _explode
    app = _install(root)
    counter = _BusinessCounter()
    async with app.router.lifespan_context(app):
        runtime = app.state.event_loop_watchdog_runtime
        result["ready"] = runtime.ready
        result["startup_detail"] = runtime.startup_detail
        task = asyncio.create_task(counter.run())
        await asyncio.sleep(0.4)
        counter.stop()
        task.cancel()
        try:
            await task
        except (asyncio.CancelledError, Exception):
            pass
        result["responsive_checks"] = counter.count
        result["watchdog_threads"] = _watchdog_thread_count()
    result["events"] = _summarize(root)


# ── 模式：空闲/并发负载开销对照 ──


def _cpu_seconds() -> float:
    """当前进程累计 CPU 秒数（用于开销对照）。

    这里由**测试宿主**测量自身开销，可以使用 ``time.process_time``；
    被测诊断组件内部禁止调用该接口（由单元测试断言）。
    """
    return time.process_time()


async def _run_overhead(root: Path, result: dict, *, enabled: bool) -> None:
    config = _config(episodes_per_minute=600)
    if enabled:
        app = _install(root, config)
    else:
        app = _make_app()
        install_event_loop_watchdog(
            app,
            EventLoopWatchdogConfig(enabled=False),
            run_mode="probe",
            identity=build_process_identity("probe", environ={}, instance_id="probe01"),
            project_root=root,
        )

    ticks: list[float] = []
    async with app.router.lifespan_context(app):
        await asyncio.sleep(0.3)  # 预热，排除启动成本
        if enabled:
            runtime = app.state.event_loop_watchdog_runtime
            detector = runtime.detector
            original_tick = detector.tick

            def _recorded_tick(now=None):
                ticks.append(time.monotonic())
                return original_tick(now)

            detector.tick = _recorded_tick  # 测试探针：记录唤醒时刻

        base_cpu = _cpu_seconds()
        started = time.monotonic()
        await asyncio.sleep(3.0)
        result["idle_seconds"] = round(time.monotonic() - started, 3)
        result["idle_cpu_seconds"] = round(_cpu_seconds() - base_cpu, 4)

        base_cpu = _cpu_seconds()
        started = time.monotonic()
        workers = [
            asyncio.create_task(_load_worker()) for _ in range(20)
        ]
        await asyncio.sleep(2.0)
        for worker in workers:
            worker.cancel()
        await asyncio.gather(*workers, return_exceptions=True)
        result["load_seconds"] = round(time.monotonic() - started, 3)
        result["load_cpu_seconds"] = round(_cpu_seconds() - base_cpu, 4)

        result["threads"] = sorted(
            thread.name for thread in threading.enumerate()
        )
        if enabled:
            runtime = app.state.event_loop_watchdog_runtime
            channel = runtime._channel
            result["heartbeat_sequence"] = (
                None if channel.read() is None else channel.read().sequence
            )
            result["checks"] = len(ticks)
            intervals = [
                round(later - earlier, 4)
                for earlier, later in itertools.pairwise(ticks)
            ]
            result["check_intervals"] = intervals
            if intervals:
                ordered = sorted(intervals)
                result["check_interval_median"] = ordered[len(ordered) // 2]
                result["check_interval_max"] = ordered[-1]
            directory = root / "diagnostics"
            files = sorted(directory.glob("event-loop-*.jsonl"))
            result["evidence_files"] = len(files)
            result["evidence_bytes"] = sum(path.stat().st_size for path in files)
        else:
            result["checks"] = 0
            result["evidence_files"] = 0
            result["evidence_bytes"] = 0

        if enabled:
            result["heartbeat_publish_us"] = _benchmark_heartbeat_publish()


def _benchmark_heartbeat_publish(iterations: int = 20000) -> float:
    """微基准：事件循环路径上发布一次心跳的耗时（微秒）。

    只测心跳发布这一处事件循环内的固定开销；看门狗检查在工作线程执行。
    """
    from datetime import datetime, timezone

    from diagnostics.event_loop_stall_detector import (
        HeartbeatChannel,
        HeartbeatSnapshot,
    )

    channel = HeartbeatChannel()
    channel.publish(
        HeartbeatSnapshot(1, time.monotonic(), datetime.now(timezone.utc)),
        None,
        stall_threshold_seconds=2.0,
    )
    started = time.perf_counter_ns()
    for index in range(iterations):
        previous = channel.read()
        snapshot = HeartbeatSnapshot(
            index + 2, time.monotonic(), previous.utc_time
        )
        channel.publish(snapshot, previous, stall_threshold_seconds=2.0)
    elapsed_ns = time.perf_counter_ns() - started
    return round(elapsed_ns / iterations / 1000, 3)


async def _load_worker() -> None:
    """并发负载：短异步等待 + 少量序列化计算。"""
    payload = {"index": list(range(50))}
    while True:
        await asyncio.sleep(0.01)
        json.dumps(payload)


async def _run_overhead_enabled(root: Path, result: dict) -> None:
    await _run_overhead(root, result, enabled=True)


async def _run_overhead_disabled(root: Path, result: dict) -> None:
    await _run_overhead(root, result, enabled=False)


_MODES = {
    "sync-block": _run_sync_block,
    "stdout-backpressure": _run_stdout_backpressure,
    "gil-hold": _run_gil_hold,
    "init-hang": _run_initialization_hang,
    "init-hang-forever": _run_initialization_hang_forever,
    "write-hang-forever": _run_write_hang_forever,
    "all-outputs-fail": _run_all_outputs_fail,
    "partial-thread-failure": _run_partial_thread_failure,
    "overhead-enabled": _run_overhead_enabled,
    "overhead-disabled": _run_overhead_disabled,
}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", required=True, choices=sorted(_MODES))
    parser.add_argument("--root", required=True)
    arguments = parser.parse_args()

    root = Path(arguments.root)
    result: dict = {"mode": arguments.mode, "pid": os.getpid(), "ok": False}
    try:
        asyncio.run(_MODES[arguments.mode](root, result))
        result["ok"] = True
    except BaseException as exc:
        result["error"] = f"{type(exc).__name__}: {exc}"
        result["traceback"] = traceback.format_exc()
    finally:
        result["native_calls"] = list(_NATIVE_CALLS)
        result["watchdog_threads_after_run"] = _watchdog_thread_count()
        (root / "result.json").write_text(
            json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8"
        )
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
