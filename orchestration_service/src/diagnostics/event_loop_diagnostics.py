# coding=utf-8
"""事件循环停顿诊断的事件契约、编码与独立输出通道。

本模块只回答“诊断事件长什么样、写到哪里”，检测状态机与生命周期见
:mod:`diagnostics.event_loop_watchdog`。设计约束（见
``openspec/changes/add-event-loop-stall-diagnostics/design.md`` D4/D5）：

- 目录解析、可写性校验、目录创建、文件打开与轮转全部由调用方的专用 daemon
  线程执行；本模块不在事件循环线程做任何文件系统或阻塞操作。
- 本地证据使用线程独占的原始文件描述符（``os.write``）写出，不共享 Python
  缓冲文件对象，因此解释器退出时不会因 flush 共享缓冲而等待。
- Pod 摘要由独立 daemon 线程消费有界队列，用线程自行 ``os.dup`` 得到的标准
  输出描述符写出；不调用 logging、不写 ``sys.stdout``、不修改共享描述符的
  阻塞属性。
- 所有输出失败都收敛为本模块内的有界状态（布尔与计数），由看门狗线程决定
  是否限频上报，不向业务抛出异常，也不注册解释器退出钩子。
"""

from __future__ import annotations

import json
import os
import queue
import threading
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping

#: 诊断事件格式版本；字段语义发生不兼容变化时递增。
SCHEMA_VERSION = 1

#: 身份类字符串（Pod 名、命名空间、构建标识等）的最大字符数。
MAX_IDENTITY_CHARS = 256

#: 单条 Pod 摘要的最大字节数（含行前缀与换行）。
MAX_SUMMARY_BYTES = 2048

#: 证据目录名，固定与 ``src`` 同级（Pod 中为 ``/app/diagnostics``）。
EVIDENCE_DIRECTORY_NAME = "diagnostics"

#: 单条记录里栈帧路径与函数名的裁剪长度。
MAX_FRAME_PATH_CHARS = 512
MAX_FRAME_NAME_CHARS = 128

#: Pod 摘要行前缀，便于在容器日志里检索本能力产生的行。
SUMMARY_LINE_PREFIX = b"[event-loop-watchdog] "

#: 单条记录大小配置的合法区间。下限保证裁剪后的核心记录仍能完整落盘，
#: 上限避免配置出远超单条事件实际需要的内存放大。
MAX_RECORD_BYTES_FLOOR = 2 * 1024
MAX_RECORD_BYTES_CEILING = 4 * 1024 * 1024

#: 单文件大小配置下限与单进程保留文件数上限。
FILE_BYTES_FLOOR = 64 * 1024
MAX_FILE_COUNT_LIMIT = 10

#: 裁剪时始终保留的核心字段：事件类型、时间与身份。
CORE_EVENT_FIELDS = (
    "schema_version",
    "event",
    "stall_id",
    "timestamp",
    "monotonic_offset_seconds",
    "process_instance_id",
    "pid",
    "run_mode",
    "event_loop_thread_ident",
    "detection_mode",
    "output_truncated",
)

_O_BINARY = getattr(os, "O_BINARY", 0)

#: 摘要通道的有界队列容量（条）。
_SUMMARY_QUEUE_CAPACITY = 128

#: 摘要消费者等待新条目的单次上限（秒）；只影响线程自身退出延迟。
_SUMMARY_GET_TIMEOUT_SECONDS = 0.2


class DiagnosticsPathError(RuntimeError):
    """证据目录不可用：不可写、路径逃逸或同名路径不是目录。"""


class DiagnosticsAborted(RuntimeError):
    """初始化期间运行许可已被撤销：已取得资源已关闭，不得再启动其他线程。"""


def _safe_file_component(value: str, limit: int = 64) -> str:
    """把进程实例标识收敛为可安全拼入文件名的片段。

    只保留 ASCII 字母数字与 ``._-``，其余字符替换为 ``_`` 并限长；即使调用方
    注入含 ``/``、``\\`` 或 ``..`` 的 identity，也不会让文件名逃出证据目录。
    """
    cleaned = "".join(
        ch if (ch.isascii() and (ch.isalnum() or ch in "._-")) else "_"
        for ch in str(value)
    )
    return cleaned[:limit] or "instance"


@dataclass(frozen=True, slots=True)
class ProcessIdentity:
    """白名单内的进程身份。

    只允许输出这些字段，不扫描完整环境变量，也不读取其他进程信息。
    """

    process_instance_id: str
    pid: int
    run_mode: str
    pod_name: str | None = None
    pod_namespace: str | None = None
    build_id: str | None = None


@dataclass(frozen=True, slots=True)
class DiagnosticsContext:
    """事件的公共上下文：进程身份与事件循环线程标识。"""

    identity: ProcessIdentity
    event_loop_thread_ident: int
    event_loop_thread_native_id: int | None = None


def _clip_identity(value: str | None, limit: int = MAX_IDENTITY_CHARS) -> str | None:
    """裁剪身份字符串；空白字符串视为缺失（返回 None）。"""
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    return text[:limit]


def build_process_identity(
    run_mode: str,
    *,
    environ: Mapping[str, str] | None = None,
    pid: int | None = None,
    instance_id: str | None = None,
) -> ProcessIdentity:
    """构造白名单进程身份。

    仅读取 ``HOSTNAME``（K8s Pod 名的仓库惯例）、``POD_NAMESPACE`` /
    ``NAMESPACE``、``BUILD_ID`` / ``GIT_COMMIT``，不扫描其他环境变量。

    Args:
        run_mode: 运行模式名（``RunMode`` 或字符串）。
        environ: 环境变量映射，缺省读 ``os.environ``（测试可注入）。
        pid: 进程号，缺省取 ``os.getpid()``。
        instance_id: 进程实例标识，缺省按 PID + 随机后缀生成，保证 Pod 重建
            后不会与旧实例重名。

    Returns:
        裁剪后的 :class:`ProcessIdentity`。
    """
    env = os.environ if environ is None else environ
    mode = getattr(run_mode, "value", run_mode)
    resolved_pid = os.getpid() if pid is None else int(pid)
    generated = f"{resolved_pid:x}-{uuid.uuid4().hex[:12]}"
    resolved_instance = _clip_identity(instance_id) or generated
    return ProcessIdentity(
        process_instance_id=resolved_instance,
        pid=resolved_pid,
        run_mode=_clip_identity(str(mode)) or "unknown",
        pod_name=_clip_identity(env.get("HOSTNAME")),
        pod_namespace=_clip_identity(env.get("POD_NAMESPACE") or env.get("NAMESPACE")),
        build_id=_clip_identity(env.get("BUILD_ID") or env.get("GIT_COMMIT")),
    )


def format_timestamp(moment: datetime) -> str:
    """把带时区的时间格式化为毫秒精度的 UTC ISO 8601 字符串。"""
    return moment.astimezone(timezone.utc).isoformat(timespec="milliseconds")


def build_event(
    context: DiagnosticsContext,
    event: str,
    *,
    timestamp: str,
    monotonic_offset: float,
    stall_id: str | None = None,
    detection_mode: str | None = None,
    extra: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """构造一条诊断事件的完整字段。

    Args:
        context: 进程与事件循环线程身份。
        event: 事件名（``event_loop_stall_detected`` 等）。
        timestamp: 事件时间（UTC ISO 8601）。
        monotonic_offset: 相对诊断启动的单调时钟秒数，用于跨事件对齐。
        stall_id: 关联同一次停顿的标识，状态事件为 None。
        detection_mode: ``observed`` / ``recovered_only``，状态事件为 None。
        extra: 事件专属字段。

    Returns:
        可直接交给 :func:`encode_jsonl` 的事件字典。
    """
    payload: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "event": event,
        "stall_id": stall_id,
        "timestamp": timestamp,
        "monotonic_offset_seconds": round(float(monotonic_offset), 3),
        "process_instance_id": context.identity.process_instance_id,
        "pid": context.identity.pid,
        "run_mode": context.identity.run_mode,
        "pod_name": context.identity.pod_name,
        "pod_namespace": context.identity.pod_namespace,
        "build_id": context.identity.build_id,
        "event_loop_thread_ident": context.event_loop_thread_ident,
        "event_loop_thread_native_id": context.event_loop_thread_native_id,
        "detection_mode": detection_mode,
        "output_truncated": False,
    }
    if extra:
        payload.update(extra)
    return payload


def _json_bytes(payload: Mapping[str, Any]) -> bytes:
    """把字典编码为单行 UTF-8 JSON（带换行）。"""
    text = json.dumps(payload, ensure_ascii=False, separators=(",", ":"), default=str)
    return text.encode("utf-8") + b"\n"


def _shrink_value(value: Any, *, text_limit: int, depth: int = 0) -> Any:
    """递归截短字符串，保留结构以便读取端仍能解析。"""
    if isinstance(value, str):
        return value[:text_limit]
    if depth >= 4:
        return value
    if isinstance(value, Mapping):
        return {
            str(key): _shrink_value(item, text_limit=text_limit, depth=depth + 1)
            for key, item in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [
            _shrink_value(item, text_limit=text_limit, depth=depth + 1) for item in value
        ]
    return value


def encode_jsonl(event: Mapping[str, Any], *, max_bytes: int) -> bytes:
    """把诊断事件编码为不超过 ``max_bytes`` 的单行 JSON。

    裁剪顺序遵循设计 D5：先丢弃外围栈帧，再截短文本，最后退化为只保留
    事件类型、时间与身份的核心记录；任何一步都保证输出仍是完整可解析的 JSON。

    Args:
        event: 事件字典。
        max_bytes: 单条记录（含换行）的字节上限。

    Returns:
        UTF-8 编码的单行记录，长度不超过 ``max_bytes``。
    """
    data = dict(event)
    payload = _json_bytes(data)
    if len(payload) <= max_bytes:
        return payload

    data["output_truncated"] = True

    stack = data.get("stack")
    if isinstance(stack, list) and stack:
        dropped = int(data.get("stack_truncated_frames") or 0)
        keep = len(stack)
        while keep > 0:
            keep //= 2
            candidate = dict(data)
            candidate["stack"] = stack[:keep]
            candidate["stack_truncated_frames"] = dropped + (len(stack) - keep)
            payload = _json_bytes(candidate)
            if len(payload) <= max_bytes:
                return payload
            # 继续以更小的候选为基础，避免后续裁剪把已丢弃的栈帧又带回来
            data = candidate
            stack = candidate["stack"]
            dropped = candidate["stack_truncated_frames"]

    shrunk = _shrink_value(data, text_limit=MAX_FRAME_PATH_CHARS)
    payload = _json_bytes(shrunk)
    if len(payload) <= max_bytes:
        return payload

    minimal = {
        field: _shrink_value(shrunk.get(field), text_limit=MAX_IDENTITY_CHARS // 4)
        for field in CORE_EVENT_FIELDS
    }
    minimal["output_truncated"] = True
    payload = _json_bytes(minimal)
    if len(payload) <= max_bytes:
        return payload

    # 核心字段本身有界（身份字符串 ≤ 256 字符），配置下限是 2KiB，
    # 因此这里只可能在实现被改坏时触发：抛出由调用方降级，绝不写半条 JSON。
    raise ValueError("诊断记录核心字段超出单条上限，无法在不产生非法 JSON 的前提下裁剪")


def _is_within(path: Path, root: Path) -> bool:
    """判断 ``path`` 是否位于 ``root`` 之内（含相等）。"""
    try:
        return path.is_relative_to(root)
    except (AttributeError, ValueError):  # pragma: no cover - 3.12 恒有 is_relative_to
        return str(path).startswith(str(root))


def _default_project_root() -> Path:
    """由模块文件位置解析项目根目录（与 ``src`` 同级的目录）。"""
    return Path(__file__).resolve().parents[2]


class LocalEvidenceFile:
    """线程独占的本地 JSONL 证据文件，负责目录校验、创建与轮转。

    实例只允许在创建它的 daemon 线程内使用：打开、写入、轮转与关闭都不跨线程。
    """

    def __init__(
        self,
        *,
        project_root: Path | None,
        instance_id: str,
        pid: int,
        max_file_bytes: int,
        file_count: int,
    ) -> None:
        self._project_root = (
            Path(project_root) if project_root is not None else _default_project_root()
        )
        # 文件名片段单独收敛，避免注入字符让证据文件逃出目录
        self._instance_id = _safe_file_component(instance_id)
        self._pid = int(pid)
        self._max_file_bytes = int(max_file_bytes)
        self._file_count = max(1, int(file_count))
        self._directory: Path | None = None
        self._fd: int | None = None
        self._index = -1
        self._size = 0
        self._path: Path | None = None
        self._broken = False
        self._error: str | None = None

    @property
    def directory(self) -> Path | None:
        """证据目录绝对路径；未成功打开时为 None。"""
        return self._directory

    @property
    def path(self) -> Path | None:
        """当前写入文件的绝对路径。"""
        return self._path

    @property
    def broken(self) -> bool:
        """是否已熔断（打开或写入失败后不再尝试）。"""
        return self._broken

    @property
    def error(self) -> str | None:
        """最近一次失败原因，仅用于本进程内的状态上报。"""
        return self._error

    def open(self) -> None:
        """解析并创建证据目录，打开首个证据文件。

        Raises:
            DiagnosticsPathError: 目录不可用（不可写、路径逃逸、同名普通文件）。
        """
        directory = self._prepare_directory()
        self._directory = directory
        self._open_slot(0)
        if self._fd is None:
            raise DiagnosticsPathError(self._error or "证据文件打开失败")

    def _prepare_directory(self) -> Path:
        """解析、校验、创建证据目录并验证可写性。"""
        try:
            root_resolved = self._project_root.resolve()
        except OSError as exc:
            raise DiagnosticsPathError(f"无法解析项目根目录: {exc}") from exc
        target = root_resolved / EVIDENCE_DIRECTORY_NAME
        if target.exists() and not target.is_dir():
            raise DiagnosticsPathError(f"{target} 已存在但不是目录")
        try:
            target.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            raise DiagnosticsPathError(f"无法创建证据目录 {target}: {exc}") from exc

        try:
            resolved = target.resolve()
        except OSError as exc:
            raise DiagnosticsPathError(f"无法解析证据目录 {target}: {exc}") from exc
        # 解析后必须仍在预期根路径内：拒绝符号链接逃逸，不静默改写到别处。
        if not _is_within(resolved, root_resolved):
            raise DiagnosticsPathError(f"证据目录解析后逃逸预期根路径: {resolved}")
        self._verify_writable(resolved)
        return resolved

    def _verify_writable(self, directory: Path) -> None:
        """用一次性探针文件验证目录可写；失败即拒绝该位置。"""
        probe = directory / (
            f".event-loop-watchdog-probe-{self._pid}-{self._instance_id}"
        )
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | _O_BINARY
        try:
            fd = os.open(probe, flags, 0o600)
        except OSError as exc:
            raise DiagnosticsPathError(f"证据目录不可写 {directory}: {exc}") from exc
        try:
            os.close(fd)
        except OSError:  # pragma: no cover - 关闭探针失败不影响判定
            pass
        finally:
            try:
                os.unlink(probe)
            except OSError:  # pragma: no cover - 探针清理失败不影响判定
                pass

    def _file_name(self, index: int) -> str:
        """按进程实例命名的证据文件名。"""
        return f"event-loop-{self._instance_id}-{self._pid}-{index}.jsonl"

    def _open_slot(self, index: int) -> None:
        """打开（或复用）本实例的轮转槽位；失败时熔断。"""
        if self._directory is None:  # pragma: no cover - 由 open() 保证
            self._mark_broken("证据目录尚未解析")
            return
        path = self._directory / self._file_name(index)
        try:
            # 文件级符号链接可能把写入引到目录外，见到即拒绝（不跟随）
            if path.is_symlink():
                self._mark_broken(f"证据文件是符号链接，拒绝写入: {path}")
                return
        except OSError:  # pragma: no cover - lstat 失败按普通打开处理
            pass
        # O_TRUNC 用于复用本实例自己的轮转槽位（循环覆盖），O_APPEND 保证
        # 同一描述符上的后续写入不会回退覆盖已写内容。
        flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_APPEND | _O_BINARY
        try:
            fd = os.open(path, flags, 0o640)
        except OSError as exc:
            self._mark_broken(f"无法打开证据文件 {path}: {exc}")
            return
        self._fd = fd
        self._index = index
        self._size = 0
        self._path = path

    def _mark_broken(self, reason: str) -> None:
        """熔断本地输出：关闭已取得的描述符并记录原因。"""
        self._broken = True
        self._error = reason
        self._close_fd()

    def _close_fd(self) -> None:
        """关闭本实例持有的描述符（只由所属线程调用）。"""
        fd = self._fd
        self._fd = None
        if fd is None:
            return
        try:
            os.close(fd)
        except OSError:  # pragma: no cover - 描述符已失效
            pass

    def _rotate(self) -> None:
        """轮转到本实例的下一个槽位，只覆盖本实例自己的文件。"""
        self._close_fd()
        next_index = (self._index + 1) % self._file_count
        self._open_slot(next_index)
        if self._fd is None:
            raise OSError(self._error or "证据文件轮转失败")

    def write(
        self,
        payload: bytes,
        *,
        should_continue: Callable[[], bool] | None = None,
    ) -> bool:
        """写出一条完整记录；短写时继续写完剩余字节。

        Args:
            payload: 已编码的单行记录（含换行）。
            should_continue: 停止检查，返回 False 时立即放弃本条剩余字节，
                接受可能留下截断末行的代价。

        Returns:
            True 表示整条记录写完；False 表示已熔断、已停止或写出失败。
        """
        if self._broken or self._fd is None:
            return False
        if should_continue is not None and not should_continue():
            return False
        try:
            if self._size > 0 and self._size + len(payload) > self._max_file_bytes:
                self._rotate()
            fd = self._fd
            if fd is None:  # pragma: no cover - _rotate 失败时已熔断
                return False
            view = memoryview(payload)
            while view:
                if should_continue is not None and not should_continue():
                    return False
                written = os.write(fd, view)
                if written <= 0:  # pragma: no cover - os.write 正常时不会返回 0
                    raise OSError("证据文件短写返回 0")
                view = view[written:]
            self._size += len(payload)
            return True
        except OSError as exc:
            self._mark_broken(f"证据文件写入失败: {exc}")
            return False

    def close(self) -> None:
        """关闭描述符；由所属线程在收尾时调用，等待其他线程无意义。"""
        self._close_fd()


class SummaryChannel:
    """Pod 摘要通道：有界队列 + 独立 daemon 线程 + 线程自行复制的 stdout。

    生产者（看门狗线程）只做 ``put_nowait``，队列满时丢弃并累计计数，绝不等待；
    消费者（本实例的线程）先从队列取走条目再写出，不在持有队列锁时执行输出。
    """

    def __init__(
        self,
        *,
        capacity: int = _SUMMARY_QUEUE_CAPACITY,
        max_bytes: int = MAX_SUMMARY_BYTES,
        write_fd: int | None = None,
        enabled: bool = True,
    ) -> None:
        self._queue: queue.Queue[bytes] = queue.Queue(maxsize=max(1, capacity))
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._max_bytes = max_bytes
        self._write_fd = write_fd
        self._enabled = enabled
        self._dropped = 0
        self._broken = False
        self._error: str | None = None

    @property
    def broken(self) -> bool:
        """是否已熔断（描述符不可用或写出失败）。"""
        return self._broken

    @property
    def dropped(self) -> int:
        """因队列满被丢弃的摘要条数（只由生产者累加）。"""
        return self._dropped

    @property
    def error(self) -> str | None:
        """最近一次失败原因。"""
        return self._error

    @property
    def alive(self) -> bool:
        """消费线程是否仍在运行（用于进程级名额判定，不 join）。"""
        thread = self._thread
        return thread is not None and thread.is_alive()

    def start(self) -> None:
        """启动消费线程；重复调用幂等。"""
        if not self._enabled or self._thread is not None or self._broken:
            return
        thread = threading.Thread(
            target=self._run,
            name="event-loop-watchdog-summary",
            daemon=True,
        )
        self._thread = thread
        thread.start()

    def submit(self, payload: bytes) -> None:
        """非阻塞投递一条摘要；队列满时丢弃并计数。"""
        if not self._enabled or self._broken or self._stop.is_set():
            return
        try:
            self._queue.put_nowait(payload[: self._max_bytes])
        except queue.Full:
            self._dropped += 1

    def request_stop(self) -> None:
        """请求消费线程退出；不等待队列排空，也不 join。"""
        self._stop.set()

    def _run(self) -> None:
        """消费循环：线程内复制标准输出描述符，自行收尾。"""
        injected = self._write_fd is not None
        fd: int | None
        if injected:
            fd = self._write_fd
        else:
            try:
                fd = os.dup(1)
            except OSError as exc:
                self._broken = True
                self._error = f"无法复制标准输出描述符: {exc}"
                return
        if fd is None or fd < 0:
            self._broken = True
            self._error = "标准输出描述符不可用"
            return
        try:
            while not self._stop.is_set():
                try:
                    payload = self._queue.get(timeout=_SUMMARY_GET_TIMEOUT_SECONDS)
                except queue.Empty:
                    continue
                # 锁已在 get() 返回时释放；此处的写出不持有队列访问锁。
                if not self._write_all(fd, payload):
                    return
        except Exception as exc:  # noqa: BLE001 - 线程内异常不外溢到默认钩子
            self._broken = True
            self._error = f"摘要线程异常: {type(exc).__name__}: {exc}"
        finally:
            if not injected and fd is not None:
                try:
                    os.close(fd)
                except OSError:  # pragma: no cover - 描述符已失效
                    pass

    def _write_all(self, fd: int, payload: bytes) -> bool:
        """写出完整摘要；失败即熔断摘要通道（不影响本地证据）。"""
        view = memoryview(payload)
        try:
            while view:
                if self._stop.is_set():
                    return False
                written = os.write(fd, view)
                if written <= 0:  # pragma: no cover - os.write 正常时不会返回 0
                    raise OSError("摘要短写返回 0")
                view = view[written:]
            return True
        except OSError as exc:
            self._broken = True
            self._error = f"摘要写出失败: {exc}"
            return False


#: 摘要中允许出现的字段（白名单）：身份、时间、关联标识与计数。
_SUMMARY_FIELDS = (
    "event",
    "stall_id",
    "timestamp",
    "process_instance_id",
    "pid",
    "run_mode",
    "pod_name",
    "pod_namespace",
    "detection_mode",
    "status",
    "reason",
    "heartbeat_age_seconds",
    "heartbeat_gap_seconds",
    "sample_count",
    "sample_index",
    "capture_valid",
    "watchdog_wakeups",
)


def _encode_summary(
    event: Mapping[str, Any],
    extra: Mapping[str, Any] | None,
    *,
    max_bytes: int,
    evidence_name: str | None,
) -> bytes:
    """按白名单裁剪并编码一条 Pod 摘要行。"""
    payload = {field: event.get(field) for field in _SUMMARY_FIELDS if field in event}
    if extra:
        payload.update({key: value for key, value in extra.items() if value is not None})
    payload["evidence_file"] = evidence_name
    body = encode_jsonl(payload, max_bytes=max_bytes - len(SUMMARY_LINE_PREFIX))
    return SUMMARY_LINE_PREFIX + body


class DiagnosticsChannels:
    """本地证据 + Pod 摘要的组合输出通道。

    实例由看门狗线程创建、使用并关闭；事件循环与其他线程不得持有或操作它。
    """

    def __init__(
        self,
        *,
        evidence: LocalEvidenceFile,
        summary: SummaryChannel | None,
        max_record_bytes: int,
    ) -> None:
        self._evidence = evidence
        self._summary = summary
        self._max_record_bytes = int(max_record_bytes)
        self._encode_error: str | None = None
        self._encode_error_count = 0
        self._closed = False

    @classmethod
    def open(
        cls,
        *,
        project_root: Path | None,
        instance_id: str,
        max_record_bytes: int,
        max_file_bytes: int,
        file_count: int,
        summary_enabled: bool = True,
        summary_write_fd: int | None = None,
        should_continue: Callable[[], bool] | None = None,
    ) -> "DiagnosticsChannels":
        """打开两路输出通道；必须在看门狗线程内调用。

        Args:
            project_root: 项目根目录（与 ``src`` 同级），None 表示按模块位置解析。
            instance_id: 进程实例标识，用于证据文件命名。
            max_record_bytes: 单条记录字节上限。
            max_file_bytes: 单文件字节上限，超过即轮转。
            file_count: 保留的文件数。
            summary_enabled: 是否启用 Pod 摘要。
            summary_write_fd: 测试注入的摘要描述符；生产传入 None，由线程自行复制。
            should_continue: 初始化许可检查；证据文件打开后、摘要线程启动前调用，
                许可被撤销时关闭已取得的句柄并抛 :class:`DiagnosticsAborted`，
                避免超时失效实例在迟到返回时再启动摘要线程。

        Raises:
            DiagnosticsPathError: 证据目录不可用。
            DiagnosticsAborted: 初始化期间许可被撤销（已清理资源）。
        """
        evidence = LocalEvidenceFile(
            project_root=project_root,
            instance_id=instance_id,
            pid=os.getpid(),
            max_file_bytes=max_file_bytes,
            file_count=file_count,
        )
        evidence.open()
        summary: SummaryChannel | None = None
        try:
            if should_continue is not None and not should_continue():
                raise DiagnosticsAborted("初始化许可已撤销，放弃启动摘要线程")
            if summary_enabled:
                summary = SummaryChannel(
                    write_fd=summary_write_fd, max_bytes=MAX_SUMMARY_BYTES
                )
                summary.start()
        except BaseException:
            # 部分启动失败或许可撤销：按同一停止规则收尾已创建的资源（只关句柄）
            summary = None
            evidence.close()
            raise
        return cls(
            evidence=evidence,
            summary=summary,
            max_record_bytes=max_record_bytes,
        )

    @property
    def evidence_name(self) -> str | None:
        """当前证据文件名（不含目录），用于摘要与文档关联。"""
        path = self._evidence.path
        return path.name if path is not None else None

    @property
    def evidence_broken(self) -> bool:
        """本地证据通道是否已熔断。"""
        return self._evidence.broken

    @property
    def evidence_error(self) -> str | None:
        """本地证据通道的失败原因。"""
        return self._evidence.error

    @property
    def summary_broken(self) -> bool:
        """Pod 摘要通道是否已熔断（未启用摘要时不算熔断）。"""
        return self._summary is not None and self._summary.broken

    @property
    def summary_error(self) -> str | None:
        """Pod 摘要通道的失败原因（未启用时为 None）。"""
        return None if self._summary is None else self._summary.error

    @property
    def summary_dropped(self) -> int:
        """因背压丢弃的摘要条数。"""
        return 0 if self._summary is None else self._summary.dropped

    @property
    def summary_alive(self) -> bool:
        """摘要消费线程是否仍在运行（用于进程级名额判定）。"""
        return self._summary is not None and self._summary.alive

    @property
    def encode_error(self) -> str | None:
        """最近一次编码失败原因。"""
        return self._encode_error

    @property
    def encode_error_count(self) -> int:
        """累计编码失败条数（含本地记录与摘要）。"""
        return self._encode_error_count

    def emit(
        self,
        event: Mapping[str, Any],
        *,
        summary_extra: Mapping[str, Any] | None = None,
        should_continue: Callable[[], bool] | None = None,
    ) -> bool:
        """尽力写出一行诊断记录，任何失败都不抛给调用方。

        Args:
            event: 事件字典。
            summary_extra: 非 None 时才把该条事件按白名单裁剪后投递到 Pod 摘要；
                为 None 表示只写本地证据（状态统计、周期窗口等不占摘要）。
            should_continue: 写出过程中的停止检查。

        Returns:
            True 表示本地证据已接受该记录；False 表示两路都不再可用或未写出。
        """
        if self._closed:
            return False
        written = False
        payload: bytes | None
        try:
            payload = encode_jsonl(event, max_bytes=self._max_record_bytes)
        except Exception as exc:  # noqa: BLE001 - 编码失败只降级，不打断看门狗
            self._encode_error = f"{type(exc).__name__}: {exc}"
            self._encode_error_count += 1
            payload = None
        if payload is not None:
            written = self._evidence.write(payload, should_continue=should_continue)

        summary = self._summary
        if summary is not None and summary_extra is not None and not summary.broken:
            try:
                line = _encode_summary(
                    event,
                    summary_extra,
                    max_bytes=MAX_SUMMARY_BYTES,
                    evidence_name=self.evidence_name,
                )
            except Exception as exc:  # noqa: BLE001 - 摘要编码失败只丢弃该条
                self._encode_error = f"{type(exc).__name__}: {exc}"
                self._encode_error_count += 1
            else:
                summary.submit(line)
        return written

    def close(self) -> None:
        """关闭本地证据并请求摘要线程退出；不等待线程或队列。"""
        if self._closed:
            return
        self._closed = True
        try:
            self._evidence.close()
        finally:
            if self._summary is not None:
                self._summary.request_stop()


def iter_stack_locations(
    locations: Iterable[Any],
) -> list[dict[str, Any]]:
    """把栈位置对象转换为可编码的白名单字段列表。

    Args:
        locations: 任何带 ``file`` / ``function`` / ``line`` 属性的对象序列。

    Returns:
        仅含文件、函数与行号的字典列表（自内向外）。
    """
    frames: list[dict[str, Any]] = []
    for location in locations:
        frames.append(
            {
                "file": str(getattr(location, "file", ""))[:MAX_FRAME_PATH_CHARS],
                "function": str(getattr(location, "function", ""))[:MAX_FRAME_NAME_CHARS],
                "line": int(getattr(location, "line", 0) or 0),
            }
        )
    return frames


__all__ = [
    "CORE_EVENT_FIELDS",
    "EVIDENCE_DIRECTORY_NAME",
    "FILE_BYTES_FLOOR",
    "MAX_FILE_COUNT_LIMIT",
    "MAX_FRAME_NAME_CHARS",
    "MAX_FRAME_PATH_CHARS",
    "MAX_IDENTITY_CHARS",
    "MAX_RECORD_BYTES_CEILING",
    "MAX_RECORD_BYTES_FLOOR",
    "MAX_SUMMARY_BYTES",
    "SCHEMA_VERSION",
    "SUMMARY_LINE_PREFIX",
    "DiagnosticsAborted",
    "DiagnosticsChannels",
    "DiagnosticsContext",
    "DiagnosticsPathError",
    "LocalEvidenceFile",
    "ProcessIdentity",
    "SummaryChannel",
    "build_event",
    "build_process_identity",
    "encode_jsonl",
    "format_timestamp",
    "iter_stack_locations",
]
