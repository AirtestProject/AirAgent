# coding=utf-8
"""事件循环停顿诊断：配置解析、看门狗生命周期与安装门面。

能力边界（详见 ``openspec/changes/add-event-loop-stall-diagnostics/design.md``）：

- 心跳协程只发布不可变快照，不执行磁盘/网络 I/O、不读取任何进程/系统性能
  指标、不使用业务 logger、不等待线程锁（实现见
  :mod:`diagnostics.event_loop_stall_detector`）；
- 独立 daemon 看门狗线程拥有全部诊断状态机与输出 I/O；初始化、写入挂起时
  业务不等待，所有等待都以单调时钟截止时间为界；
- 原生 ``faulthandler`` 兜底本期不实现：即使配置请求启用也只报告未支持，
  不创建原生线程、文件或 timer。

对外门面是 :func:`install_event_loop_watchdog` 与
:func:`parse_event_loop_watchdog_config`；配置类型与校验函数一并导出，供文档、
配置装配与测试引用。调用方不应访问内部线程或可变状态。
"""

from __future__ import annotations

import asyncio
import math
import threading
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Mapping

from settings import get_watchdog_environment
from settings.schema import WatchdogSettings

from diagnostics.event_loop_diagnostics import (
    FILE_BYTES_FLOOR,
    MAX_FILE_COUNT_LIMIT,
    MAX_RECORD_BYTES_CEILING,
    MAX_RECORD_BYTES_FLOOR,
    DiagnosticsAborted,
    DiagnosticsChannels,
    DiagnosticsContext,
    DiagnosticsPathError,
    ProcessIdentity,
    build_process_identity,
)
from diagnostics.event_loop_stall_detector import (
    MAX_STACK_FRAMES,
    STATUS_ENABLED,
    HeartbeatChannel,
    HeartbeatSnapshot,
    StackCapture,
    StallDetector,
    capture_event_loop_stack,
    utc_now,
)

#: 诊断配置的环境变量前缀。
ENV_PREFIX = "EVENT_LOOP_WATCHDOG_"

#: 就绪/停止轮询间隔上限（秒）。事件循环只做非阻塞状态检查。
_STARTUP_POLL_SECONDS = 0.05
_STOP_POLL_SECONDS = 0.05

#: 启动/停止等待配置的合法区间（秒）。
_WAIT_SECONDS_FLOOR = 0.1
_WAIT_SECONDS_CEILING = 5.0

#: 每分钟允许详细输出的停顿次数上限。
_MAX_EPISODES_PER_MINUTE = 600

STARTUP_STATE_STARTING = "starting"
STARTUP_STATE_READY = "ready"
STARTUP_STATE_FAILED = "failed"

_WATCHDOG_DEFAULTS = WatchdogSettings()
DEFAULT_HEARTBEAT_SECONDS = _WATCHDOG_DEFAULTS.heartbeat_seconds
DEFAULT_CHECK_SECONDS = _WATCHDOG_DEFAULTS.check_seconds
DEFAULT_STALL_SECONDS = _WATCHDOG_DEFAULTS.stall_seconds
DEFAULT_SAMPLE_OFFSETS_SECONDS = (2.0, 5.0, 10.0)
DEFAULT_MAX_SAMPLES = _WATCHDOG_DEFAULTS.max_samples
DEFAULT_MAX_RECORD_BYTES = _WATCHDOG_DEFAULTS.max_record_bytes
DEFAULT_FILE_BYTES = _WATCHDOG_DEFAULTS.file_bytes
DEFAULT_FILE_COUNT = _WATCHDOG_DEFAULTS.file_count
DEFAULT_EPISODES_PER_MINUTE = _WATCHDOG_DEFAULTS.episodes_per_minute
DEFAULT_STARTUP_WAIT_SECONDS = _WATCHDOG_DEFAULTS.startup_wait_seconds
DEFAULT_STOP_WAIT_SECONDS = _WATCHDOG_DEFAULTS.stop_wait_seconds


@dataclass(frozen=True, slots=True)
class EventLoopWatchdogConfig:
    """事件循环停顿诊断的不可变配置。

    Attributes:
        enabled: 是否启用基础检测；关闭时不创建线程、任务、目录或文件。
        heartbeat_seconds: 心跳发布间隔。
        check_seconds: 看门狗检查间隔（也是线程唤醒周期）。
        stall_seconds: 心跳年龄阈值，达到即视为停顿。
        sample_offsets_seconds: 相对最后心跳的采样目标（秒，严格递增）。
        max_samples: 单次停顿最多采样次数。
        max_record_bytes: 单条本地记录（含换行）的字节上限。
        file_bytes: 单个证据文件字节上限，超过即轮转。
        file_count: 本进程保留的证据文件数。
        episodes_per_minute: 每分钟允许详细输出的停顿次数。
        startup_wait_seconds: 就绪等待上限；超时撤销许可并继续业务启动。
        stop_wait_seconds: 所有诊断线程共享的停止等待上限。
        fault_handler_requested: 是否请求启用原生兜底（本期一律不启用）。
        config_error: 非配置项：环境变量非法时的回退原因，None 表示配置合法。
    """

    enabled: bool = _WATCHDOG_DEFAULTS.enabled
    heartbeat_seconds: float = DEFAULT_HEARTBEAT_SECONDS
    check_seconds: float = DEFAULT_CHECK_SECONDS
    stall_seconds: float = DEFAULT_STALL_SECONDS
    sample_offsets_seconds: tuple[float, ...] = DEFAULT_SAMPLE_OFFSETS_SECONDS
    max_samples: int = DEFAULT_MAX_SAMPLES
    max_record_bytes: int = DEFAULT_MAX_RECORD_BYTES
    file_bytes: int = DEFAULT_FILE_BYTES
    file_count: int = DEFAULT_FILE_COUNT
    episodes_per_minute: int = DEFAULT_EPISODES_PER_MINUTE
    startup_wait_seconds: float = DEFAULT_STARTUP_WAIT_SECONDS
    stop_wait_seconds: float = DEFAULT_STOP_WAIT_SECONDS
    fault_handler_requested: bool = _WATCHDOG_DEFAULTS.fault_handler_enabled
    config_error: str | None = None

    @property
    def valid(self) -> bool:
        """配置是否通过校验（非法配置会整体回退安全默认值）。"""
        return self.config_error is None


#: 安全默认配置（同时是非法环境变量的回退目标）。
DEFAULT_WATCHDOG_CONFIG = EventLoopWatchdogConfig()


class _EnvReader:
    """按 ``EVENT_LOOP_WATCHDOG_`` 前缀读取并严格解析环境变量。"""

    def __init__(self, environ: Mapping[str, str]) -> None:
        self._environ = environ

    def _raw(self, name: str) -> str | None:
        value = self._environ.get(f"{ENV_PREFIX}{name}")
        if value is None:
            return None
        text = value.strip()
        return text or None

    def read_bool(self, name: str, default: bool) -> bool:
        """读取布尔值；只接受 1/0、true/false、yes/no、on/off。"""
        text = self._raw(name)
        if text is None:
            return default
        lowered = text.lower()
        if lowered in {"1", "true", "yes", "on"}:
            return True
        if lowered in {"0", "false", "no", "off"}:
            return False
        raise ValueError(f"{ENV_PREFIX}{name}={text!r} 不是合法布尔值")

    def read_float(self, name: str, default: float) -> float:
        """读取有限浮点值。"""
        text = self._raw(name)
        if text is None:
            return default
        try:
            value = float(text)
        except ValueError as exc:
            raise ValueError(f"{ENV_PREFIX}{name}={text!r} 不是合法数值") from exc
        if not math.isfinite(value):
            raise ValueError(f"{ENV_PREFIX}{name}={text!r} 不是有限数值")
        return value

    def read_int(self, name: str, default: int) -> int:
        """读取整数值。"""
        text = self._raw(name)
        if text is None:
            return default
        try:
            return int(text, 10)
        except ValueError as exc:
            raise ValueError(f"{ENV_PREFIX}{name}={text!r} 不是合法整数") from exc

    def read_float_tuple(
        self,
        name: str,
        default: tuple[float, ...],
    ) -> tuple[float, ...]:
        """读取逗号分隔的有限浮点列表。"""
        text = self._raw(name)
        if text is None:
            return default
        parts = [part.strip() for part in text.split(",")]
        if not parts or any(not part for part in parts):
            raise ValueError(f"{ENV_PREFIX}{name}={text!r} 含空白采样偏移")
        values: list[float] = []
        for part in parts:
            try:
                value = float(part)
            except ValueError as exc:
                raise ValueError(f"{ENV_PREFIX}{name}={text!r} 不是合法数值列表") from exc
            if not math.isfinite(value):
                raise ValueError(f"{ENV_PREFIX}{name}={text!r} 含非有限数值")
            values.append(value)
        return tuple(values)


def validate_event_loop_watchdog_config(
    config: EventLoopWatchdogConfig,
) -> str | None:
    """校验配置取值与跨字段约束。

    Args:
        config: 待校验的配置。

    Returns:
        None 表示合法；否则返回可写入状态事件的原因字符串。
    """
    for name in ("heartbeat_seconds", "check_seconds", "stall_seconds"):
        value = getattr(config, name)
        if not math.isfinite(value) or value <= 0:
            return f"{name} 必须为有限正数，实际为 {value!r}"

    # 阈值至少为心跳和检查周期最大值的两倍，避免正常调度抖动触发停顿。
    floor = 2 * max(config.heartbeat_seconds, config.check_seconds)
    if config.stall_seconds < floor:
        return f"stall_seconds 必须不小于 {floor:g}（心跳/检查周期最大值的两倍）"

    offsets = config.sample_offsets_seconds
    if not offsets:
        return "sample_offsets_seconds 不能为空"
    if any(not math.isfinite(value) or value <= 0 for value in offsets):
        return "sample_offsets_seconds 必须全为有限正数"
    if any(later <= earlier for earlier, later in zip(offsets, offsets[1:])):
        return "sample_offsets_seconds 必须严格递增"
    if offsets[0] < config.stall_seconds:
        return "sample_offsets_seconds 首值必须不小于 stall_seconds"

    if config.max_samples < 1:
        return "max_samples 必须为正整数"
    if not MAX_RECORD_BYTES_FLOOR <= config.max_record_bytes <= MAX_RECORD_BYTES_CEILING:
        return (
            "max_record_bytes 必须在 "
            f"{MAX_RECORD_BYTES_FLOOR}..{MAX_RECORD_BYTES_CEILING} 之间"
        )
    if config.file_bytes < FILE_BYTES_FLOOR:
        return f"file_bytes 必须不小于 {FILE_BYTES_FLOOR}"
    if not 1 <= config.file_count <= MAX_FILE_COUNT_LIMIT:
        return f"file_count 必须在 1..{MAX_FILE_COUNT_LIMIT} 之间"
    if not 1 <= config.episodes_per_minute <= _MAX_EPISODES_PER_MINUTE:
        return f"episodes_per_minute 必须在 1..{_MAX_EPISODES_PER_MINUTE} 之间"

    for name in ("startup_wait_seconds", "stop_wait_seconds"):
        value = getattr(config, name)
        if not (_WAIT_SECONDS_FLOOR <= value <= _WAIT_SECONDS_CEILING):
            return (
                f"{name} 必须在 {_WAIT_SECONDS_FLOOR}..{_WAIT_SECONDS_CEILING} 秒之间"
            )
    return None


def parse_event_loop_watchdog_config(
    environ: Mapping[str, str] | None = None,
) -> EventLoopWatchdogConfig:
    """从 ``EVENT_LOOP_WATCHDOG_`` 前缀环境变量解析配置。

    非法取值整体回退安全默认值（``config_error`` 记录原因），不阻止业务启动。
    例外：``ENABLED`` 只要本身合法，回退时也保留其取值——操作员显式关闭诊断
    后，不应因为其他配置残留非法值而被重新打开（否则回滚开关失效）。

    Args:
        environ: 环境变量映射，缺省读 ``os.environ``（测试可注入）。

    Returns:
        解析后的不可变配置。
    """
    reader = _EnvReader(get_watchdog_environment() if environ is None else environ)
    try:
        enabled = reader.read_bool("ENABLED", DEFAULT_WATCHDOG_CONFIG.enabled)
    except ValueError as exc:
        return EventLoopWatchdogConfig(config_error=str(exc))
    try:
        config = EventLoopWatchdogConfig(
            enabled=enabled,
            heartbeat_seconds=reader.read_float(
                "HEARTBEAT_SECONDS", DEFAULT_HEARTBEAT_SECONDS
            ),
            check_seconds=reader.read_float("CHECK_SECONDS", DEFAULT_CHECK_SECONDS),
            stall_seconds=reader.read_float("STALL_SECONDS", DEFAULT_STALL_SECONDS),
            sample_offsets_seconds=reader.read_float_tuple(
                "SAMPLE_OFFSETS_SECONDS", DEFAULT_SAMPLE_OFFSETS_SECONDS
            ),
            max_samples=reader.read_int("MAX_SAMPLES", DEFAULT_MAX_SAMPLES),
            max_record_bytes=reader.read_int(
                "MAX_RECORD_BYTES", DEFAULT_MAX_RECORD_BYTES
            ),
            file_bytes=reader.read_int("FILE_BYTES", DEFAULT_FILE_BYTES),
            file_count=reader.read_int("FILE_COUNT", DEFAULT_FILE_COUNT),
            episodes_per_minute=reader.read_int(
                "EPISODES_PER_MINUTE", DEFAULT_EPISODES_PER_MINUTE
            ),
            startup_wait_seconds=reader.read_float(
                "STARTUP_WAIT_SECONDS", DEFAULT_STARTUP_WAIT_SECONDS
            ),
            stop_wait_seconds=reader.read_float(
                "STOP_WAIT_SECONDS", DEFAULT_STOP_WAIT_SECONDS
            ),
            fault_handler_requested=reader.read_bool("FAULT_HANDLER_ENABLED", False),
        )
    except ValueError as exc:
        return EventLoopWatchdogConfig(enabled=enabled, config_error=str(exc))
    problem = validate_event_loop_watchdog_config(config)
    if problem is not None:
        return EventLoopWatchdogConfig(enabled=enabled, config_error=problem)
    return config


def _current_native_id() -> int | None:
    """当前线程的原生线程号（不可用时为 None）。"""
    getter = getattr(threading, "get_native_id", None)
    if getter is None:  # pragma: no cover - 3.12 恒有
        return None
    try:
        return int(getter())
    except Exception:  # noqa: BLE001 - 取不到标识不影响诊断
        return None


class _Permit:
    """运行许可：事件循环可撤销，工作线程只读检查。"""

    __slots__ = ("_granted", "_reason")

    def __init__(self) -> None:
        self._granted = True
        self._reason: str | None = None

    @property
    def granted(self) -> bool:
        return self._granted

    @property
    def reason(self) -> str | None:
        return self._reason

    def revoke(self, reason: str) -> None:
        """撤销许可并记录原因（只由事件循环在启动失败/停止时调用）。"""
        self._reason = reason
        self._granted = False


class _WatchdogRuntime:
    """一次 lifespan 期间的诊断运行时。

    对象创建不做任何副作用；线程、心跳任务与文件句柄只在 :meth:`start` / 线程
    入口之后创建。
    """

    def __init__(
        self,
        *,
        config: EventLoopWatchdogConfig,
        identity: ProcessIdentity,
        project_root: Path | None = None,
        sampler: Callable[[int], StackCapture] | None = None,
        monotonic: Callable[[], float] = time.monotonic,
        clock: Callable[[], datetime] = utc_now,
        summary_write_fd: int | None = None,
    ) -> None:
        self._config = config
        self._identity = identity
        self._project_root = project_root
        self._sampler = sampler or capture_event_loop_stack
        self._monotonic = monotonic
        self._clock = clock
        self._summary_write_fd = summary_write_fd

        self._channel = HeartbeatChannel()
        self._permit = _Permit()
        self._stop_event = threading.Event()
        self._startup_state = STARTUP_STATE_STARTING
        self._startup_detail: str | None = None
        self._context: DiagnosticsContext | None = None
        self._channels: DiagnosticsChannels | None = None
        self._detector: StallDetector | None = None
        self._thread: threading.Thread | None = None
        self._heartbeat_task: asyncio.Task[None] | None = None
        self._started = False
        self._stopped = False

    # ── 只读状态（供生命周期与测试观察） ──

    @property
    def ready(self) -> bool:
        """监测是否已就绪（停止或许可被撤销后恒为 False）。"""
        return (
            self._startup_state == STARTUP_STATE_READY
            and not self._stopped
            and self._permit.granted
        )

    @property
    def startup_detail(self) -> str | None:
        """启动失败或超时的原因。"""
        return self._startup_detail

    @property
    def detector(self) -> StallDetector | None:
        """内部状态机（测试用；生产调用方不应访问）。"""
        return self._detector

    @property
    def thread(self) -> threading.Thread | None:
        """内部看门狗线程（测试用）。"""
        return self._thread

    @property
    def channels(self) -> DiagnosticsChannels | None:
        """内部输出通道（由工作线程创建，仅供存活判定与测试读取）。"""
        return self._channels

    @property
    def config(self) -> EventLoopWatchdogConfig:
        """本次运行实际使用的配置（只读；入口非法配置已回退）。"""
        return self._config

    # ── 生命周期 ──

    async def start(self) -> bool:
        """发布首个心跳、启动心跳任务与看门狗线程并等待就绪。

        Returns:
            True 表示在截止时间内就绪；False 表示已降级（进程名额被占用、
            初始化失败或超时）。无论结果如何都不阻止业务启动。
        """
        if self._stopped:
            return False
        if self._started:
            return self.ready
        self._started = True

        if not _claim_process_slot(self):
            self._startup_state = STARTUP_STATE_FAILED
            self._startup_detail = "process_slot_busy"
            return False

        self._context = DiagnosticsContext(
            identity=self._identity,
            event_loop_thread_ident=threading.get_ident(),
            event_loop_thread_native_id=_current_native_id(),
        )
        self._publish_initial_heartbeat()
        self._heartbeat_task = asyncio.create_task(
            self._heartbeat_loop(),
            name="event-loop-watchdog-heartbeat",
        )
        thread = threading.Thread(
            target=self._thread_main,
            name="event-loop-watchdog",
            daemon=True,
        )
        self._thread = thread
        thread.start()

        ready = await self._await_startup()
        if not ready:
            self._permit.revoke(
                "startup_failed"
                if self._startup_state == STARTUP_STATE_FAILED
                else "startup_timeout"
            )
            self._stop_event.set()
            await self._stop_heartbeat()
            return False
        return True

    async def stop(self) -> None:
        """停止诊断：先撤销许可与心跳，再在共享预算内异步等待线程退出。

        超时直接返回：不等待告警、队列排空或文件关闭，也不同步 join。
        截止时间在入口取一次，心跳收尾与线程等待共用同一笔预算。
        """
        if self._stopped:
            return
        self._stopped = True
        deadline = self._monotonic() + self._config.stop_wait_seconds
        self._stop_event.set()
        self._permit.revoke("stopped")
        await self._stop_heartbeat()

        thread = self._thread
        while thread is not None and thread.is_alive():
            remaining = deadline - self._monotonic()
            if remaining <= 0:
                break
            await asyncio.sleep(min(_STOP_POLL_SECONDS, remaining))
        _release_process_slot(self)

    async def _await_startup(self) -> bool:
        """异步轮询就绪状态，截止时间不因中间状态而重置。"""
        deadline = self._monotonic() + self._config.startup_wait_seconds
        while True:
            state = self._startup_state
            if state == STARTUP_STATE_READY:
                return True
            if state == STARTUP_STATE_FAILED:
                if self._startup_detail is None:
                    self._startup_detail = "startup_failed"
                return False
            remaining = deadline - self._monotonic()
            if remaining <= 0:
                self._startup_detail = "startup_timeout"
                return False
            await asyncio.sleep(min(_STARTUP_POLL_SECONDS, remaining))

    def _publish_initial_heartbeat(self) -> None:
        """发布首个心跳，保证看门狗启动即有基线。"""
        snapshot = HeartbeatSnapshot(
            sequence=1,
            monotonic_seconds=self._monotonic(),
            utc_time=self._clock(),
        )
        self._channel.publish(
            snapshot,
            None,
            stall_threshold_seconds=self._config.stall_seconds,
        )

    async def _heartbeat_loop(self) -> None:
        """心跳循环：只发布不可变快照，不补跑积压心跳。"""
        interval = self._config.heartbeat_seconds
        previous = self._channel.read()
        while True:
            await asyncio.sleep(interval)
            if self._stop_event.is_set() or not self._permit.granted:
                return
            try:
                if previous is None:  # pragma: no cover - start() 已发布首个心跳
                    previous = self._channel.read()
                    if previous is None:
                        return
                snapshot = HeartbeatSnapshot(
                    sequence=previous.sequence + 1,
                    monotonic_seconds=self._monotonic(),
                    utc_time=self._clock(),
                )
                self._channel.publish(
                    snapshot,
                    previous,
                    stall_threshold_seconds=self._config.stall_seconds,
                )
                previous = snapshot
            except Exception as exc:  # noqa: BLE001 - 心跳异常必须停止监测而非误报
                # 心跳任务自身失败时撤销许可并停止监测：否则“心跳停了”会被
                # 误判为业务停顿，制造假告警。
                self._startup_detail = (
                    f"heartbeat_failed: {type(exc).__name__}: {exc}"[:512]
                )
                self._permit.revoke("heartbeat_failed")
                self._stop_event.set()
                return

    async def _stop_heartbeat(self) -> None:
        """取消并收尾只含异步等待的心跳任务。

        被测任务被取消时正常返回；若“当前任务”本身被外部取消（ASGI 取消），
        必须把 ``CancelledError`` 继续向上传播，不能吞掉。
        """
        task = self._heartbeat_task
        self._heartbeat_task = None
        if task is None or task.done():
            return
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            current = asyncio.current_task()
            if current is not None and current.cancelling():
                raise
        except Exception:  # noqa: BLE001 - 心跳收尾异常不影响业务结果
            pass

    def _should_continue(self) -> bool:
        """工作线程的停止检查（心跳快照读取与写出的每个阶段都会调用）。"""
        return not self._stop_event.is_set() and self._permit.granted

    def _thread_main(self) -> None:
        """看门狗线程入口：初始化输出、跑状态机、自行清理。"""
        channels: DiagnosticsChannels | None = None
        try:
            try:
                channels = DiagnosticsChannels.open(
                    project_root=self._project_root,
                    instance_id=self._identity.process_instance_id,
                    max_record_bytes=self._config.max_record_bytes,
                    max_file_bytes=self._config.file_bytes,
                    file_count=self._config.file_count,
                    summary_write_fd=self._summary_write_fd,
                    should_continue=self._should_continue,
                )
            except DiagnosticsAborted:
                # 初始化超时/停止后才轮到本线程：open() 已关闭已取得句柄，
                # 且没有启动摘要线程；这里不重新监测、不改变启动原因。
                if self._startup_detail is None:
                    self._startup_detail = "permit_revoked"
                return
            except DiagnosticsPathError as exc:
                self._startup_detail = f"evidence_unavailable: {exc}"
                self._startup_state = STARTUP_STATE_FAILED
                return
            except Exception as exc:  # noqa: BLE001 - 初始化失败只降级诊断
                self._startup_detail = f"open_failed: {type(exc).__name__}: {exc}"[:512]
                self._startup_state = STARTUP_STATE_FAILED
                return

            self._channels = channels
            if not self._should_continue():
                # 初始化超时/停止后迟到返回：只在自身线程清理已取得的资源，
                # 不重新进入监测，也不再打开文件或启动摘要线程。
                channels.close()
                return

            context = self._context
            if context is None:  # pragma: no cover - start() 保证已构造
                self._startup_state = STARTUP_STATE_FAILED
                self._startup_detail = "missing_context"
                return
            detector = StallDetector(
                context=context,
                config=self._config,
                channel=self._channel,
                sink=channels,
                should_continue=self._should_continue,
                monotonic=self._monotonic,
                clock=self._clock,
                sampler=self._sampler,
            )
            self._detector = detector
            self._startup_state = STARTUP_STATE_READY
            try:
                detector.report_started()
            except Exception as exc:  # noqa: BLE001 - 状态输出失败不影响检测
                detector.note_failure("report_started_failed", exc)

            while not self._stop_event.wait(self._config.check_seconds):
                if not self._permit.granted:
                    break
                try:
                    detector.tick()
                except Exception as exc:  # noqa: BLE001 - 单次检查失败只降级
                    detector.note_failure("tick_failed", exc)

            # 非正常停止（如心跳任务失败）先记录降级原因，再记录停止状态
            permit_reason = self._permit.reason
            if permit_reason is not None and permit_reason not in {"stopped"}:
                try:
                    detector.report_degraded(
                        permit_reason,
                        self._startup_detail or permit_reason,
                    )
                except Exception as exc:  # noqa: BLE001 - 状态输出尽力而为
                    detector.note_failure("report_degraded_failed", exc)
            try:
                detector.report_stopped()
            except Exception as exc:  # noqa: BLE001 - 停止状态尽力而为
                detector.note_failure("report_stopped_failed", exc)
        except BaseException as exc:  # noqa: BLE001 - 不让默认线程异常钩子写共享标准流
            self._startup_state = STARTUP_STATE_FAILED
            self._startup_detail = f"thread_failed: {type(exc).__name__}: {exc}"[:512]
            detector = self._detector
            if detector is not None:
                detector.note_failure("thread_failed", exc)
        finally:
            if channels is not None:
                try:
                    channels.close()
                except Exception:  # noqa: BLE001 - 收尾失败无可上报通道
                    pass


#: 进程级名额：单进程最多一个看门狗线程。只在事件循环生命周期中读写，无锁。
_PROCESS_SLOT: _WatchdogRuntime | None = None


def _runtime_threads_alive(runtime: _WatchdogRuntime) -> bool:
    """该实例是否仍有诊断线程存活（含可能卡在写出的摘要线程）。"""
    thread = runtime.thread
    if thread is not None and thread.is_alive():
        return True
    channels = runtime.channels
    return channels is not None and channels.summary_alive


def _claim_process_slot(runtime: _WatchdogRuntime) -> bool:
    """申请进程级监测名额；存活实例（含超时后未退出的失效实例）继续占用。"""
    global _PROCESS_SLOT
    current = _PROCESS_SLOT
    if current is not None and current is not runtime and _runtime_threads_alive(current):
        return False
    _PROCESS_SLOT = runtime
    return True


def _release_process_slot(runtime: _WatchdogRuntime) -> None:
    """释放进程级名额（仅当全部诊断线程已退出且仍是当前记录时）。"""
    global _PROCESS_SLOT
    if _PROCESS_SLOT is not runtime:
        return
    if _runtime_threads_alive(runtime):
        # 失效/挂起线程仍存活时保留名额，避免新实例再建替代线程
        return
    _PROCESS_SLOT = None


#: 安装标识在 ``app.state`` 上的属性名。
_INSTALLED_STATE_ATTR = "event_loop_watchdog_installed"
#: 运行时实例在 ``app.state`` 上的属性名（供运维/测试观察状态）。
_RUNTIME_STATE_ATTR = "event_loop_watchdog_runtime"


def install_event_loop_watchdog(
    app: Any,
    config: EventLoopWatchdogConfig,
    *,
    run_mode: str = "full",
    identity: ProcessIdentity | None = None,
    project_root: Path | None = None,
    sampler: Callable[[int], StackCapture] | None = None,
) -> bool:
    """在应用的最外层 lifespan 安装事件循环停顿诊断。

    必须在业务/框架 lifespan 安装之后调用（诊断生命周期包在最外层），这样
    退出时先让内层完成排空与框架清理，再停止诊断。

    Args:
        app: FastAPI 应用（``AgentOS.get_app()`` 的返回值）。
        config: 诊断配置；``enabled=False`` 时只记录安装标识，不创建任何资源。
        run_mode: 运行模式名，用于事件身份字段。
        identity: 可注入的进程身份，缺省按白名单环境变量构造。
        project_root: 项目根目录（与 ``src`` 同级），缺省按模块位置解析。
        sampler: 可注入的抓栈函数（测试用）。

    Returns:
        True 表示已安装诊断生命周期；False 表示未安装（已禁用或重复安装）。
    """
    state = getattr(app, "state", None)
    if state is not None and getattr(state, _INSTALLED_STATE_ATTR, False):
        return False
    if state is not None:
        setattr(state, _INSTALLED_STATE_ATTR, True)

    # 调用方可能直接构造配置而跳过 parser：入口再校验一次，非法值回退安全默认
    # （保留 enabled），避免 check_seconds<=0 之类导致忙等或无限等待。
    problem = validate_event_loop_watchdog_config(config)
    if problem is not None and config.config_error is None:
        config = EventLoopWatchdogConfig(
            enabled=config.enabled,
            config_error=problem,
        )
    if not config.enabled:
        return False

    resolved_identity = identity or build_process_identity(run_mode)
    previous_lifespan = app.router.lifespan_context

    @asynccontextmanager
    async def _diagnostics_lifespan(inner_app: Any):
        runtime = _WatchdogRuntime(
            config=config,
            identity=resolved_identity,
            project_root=project_root,
            sampler=sampler,
        )
        if state is not None:
            setattr(state, _RUNTIME_STATE_ATTR, runtime)
        try:
            await runtime.start()
        except Exception:  # noqa: BLE001 - 诊断启动失败只降级，不阻止业务启动
            pass
        try:
            async with previous_lifespan(inner_app) as inner_state:
                yield inner_state
        finally:
            try:
                await runtime.stop()
            except Exception:  # noqa: BLE001 - 诊断停止失败不影响内层结果
                pass

    app.router.lifespan_context = _diagnostics_lifespan
    return True


__all__ = [
    "DEFAULT_WATCHDOG_CONFIG",
    "ENV_PREFIX",
    "MAX_STACK_FRAMES",
    "STATUS_ENABLED",
    "EventLoopWatchdogConfig",
    "install_event_loop_watchdog",
    "parse_event_loop_watchdog_config",
    "validate_event_loop_watchdog_config",
]
