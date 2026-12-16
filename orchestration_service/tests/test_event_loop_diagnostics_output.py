# coding=utf-8
"""独立本地证据与 Pod 摘要输出的单元测试。

覆盖目录自动创建、工作目录无关性、权限/只读与路径逃逸降级、轮转不误删他人
文件、隐私（只采集代码位置）、单条记录字节上限、摘要背压不阻塞生产者、
描述符复制与 ``os.write`` 写出、短写与失败熔断、停止检查。
"""

from __future__ import annotations

import dataclasses
import json
import os
import subprocess
import sys
import threading
import time

import pytest
from event_loop_watchdog_testkit import (
    BASE_UTC,
    cleanup_case_root,
    make_case_root,
    make_context,
    read_events,
)

import diagnostics.event_loop_diagnostics as diagnostics_module
from diagnostics.event_loop_diagnostics import (
    MAX_SUMMARY_BYTES,
    SUMMARY_LINE_PREFIX,
    DiagnosticsAborted,
    DiagnosticsChannels,
    DiagnosticsPathError,
    LocalEvidenceFile,
    SummaryChannel,
    build_event,
    format_timestamp,
    iter_stack_locations,
)
from diagnostics.event_loop_stall_detector import capture_event_loop_stack


def _event(detail: str = "") -> dict:
    return build_event(
        make_context(),
        "event_loop_watchdog_status",
        timestamp=format_timestamp(BASE_UTC),
        monotonic_offset=1.0,
        extra={"status": "enabled", "reason": detail or "periodic"},
    )


def _open_channels(
    root,
    *,
    instance_id: str = "inst01",
    max_record_bytes: int = 4096,
    max_file_bytes: int = 64 * 1024,
    file_count: int = 2,
    summary_write_fd: int | None = None,
) -> DiagnosticsChannels:
    return DiagnosticsChannels.open(
        project_root=root,
        instance_id=instance_id,
        max_record_bytes=max_record_bytes,
        max_file_bytes=max_file_bytes,
        file_count=file_count,
        summary_enabled=summary_write_fd is not None,
        summary_write_fd=summary_write_fd,
    )


# ── 目录与文件 ──


def test_evidence_directory_is_created_next_to_src():
    """证据目录不存在时自动创建，位置与 ``src`` 同级。"""
    root = make_case_root("create")
    try:
        assert not (root / "diagnostics").exists()
        channels = _open_channels(root)
        try:
            assert (root / "diagnostics").is_dir()
            assert channels.emit(_event()) is True
        finally:
            channels.close()
        files = sorted((root / "diagnostics").glob("event-loop-*.jsonl"))
        assert len(files) == 1
        assert files[0].name.startswith("event-loop-inst01-")
        events = read_events(files[0])
        assert events[0]["event"] == "event_loop_watchdog_status"
        assert events[0]["process_instance_id"] == "test01"
    finally:
        cleanup_case_root(root)


def test_default_root_is_independent_of_working_directory(monkeypatch):
    """默认项目根由模块位置解析，切换工作目录不改变证据目录位置。"""
    repo_root = diagnostics_module._default_project_root()
    before = repo_root
    monkeypatch.chdir(repo_root / "src")
    assert diagnostics_module._default_project_root() == before
    assert not str(before).endswith("src")


def test_evidence_path_that_is_a_regular_file_is_rejected():
    """同名路径是普通文件时拒绝写入，不静默改用其他目录。"""
    root = make_case_root("path-is-file")
    try:
        (root / "diagnostics").write_text("not a directory", encoding="utf-8")
        with pytest.raises(DiagnosticsPathError):
            _open_channels(root)
    finally:
        cleanup_case_root(root)


def test_unwritable_directory_is_rejected(monkeypatch):
    """目录创建/写入被拒绝时抛出路径错误，由看门狗按失败规则降级。"""
    root = make_case_root("unwritable")
    real_open = os.open

    def _denied(path, flags, mode=0o777, *args, **kwargs):
        if "diagnostics" in str(path):
            raise PermissionError(13, "access denied", str(path))
        return real_open(path, flags, mode, *args, **kwargs)

    try:
        monkeypatch.setattr(diagnostics_module.os, "open", _denied)
        with pytest.raises(DiagnosticsPathError):
            _open_channels(root)
    finally:
        cleanup_case_root(root)


def test_symlink_escape_is_rejected():
    """证据目录经符号链接/目录联接逃逸预期根路径时拒绝写入。"""
    root = make_case_root("escape")
    outside = make_case_root("escape-target")
    try:
        link = root / "diagnostics"
        created = _try_create_directory_link(outside, link)
        if not created:
            pytest.skip("当前环境不允许创建目录符号链接或联接")
        with pytest.raises(DiagnosticsPathError):
            _open_channels(root)
    finally:
        cleanup_case_root(root)
        cleanup_case_root(outside)


def _try_create_directory_link(target, link) -> bool:
    """创建目录符号链接；Windows 无权限时退化为目录联接（junction）。"""
    try:
        os.symlink(target, link, target_is_directory=True)
        return True
    except (OSError, NotImplementedError):
        pass
    if os.name != "nt":
        return False
    completed = subprocess.run(
        ["cmd", "/c", "mklink", "/J", str(link), str(target)],
        capture_output=True,
        text=True,
        check=False,
    )
    return completed.returncode == 0


# ── 轮转 ──


def test_rotation_only_touches_own_instance_files():
    """按实例命名并轮转，槽位循环复用，且不删除其他实例文件。"""
    root = make_case_root("rotation")
    try:
        directory = root / "diagnostics"
        directory.mkdir(parents=True)
        foreign = directory / "event-loop-other-999-0.jsonl"
        foreign.write_text('{"event":"foreign"}\n', encoding="utf-8")

        # 每个事件约 200B，1KiB 文件预算保证必然轮转多次
        channels = _open_channels(root, max_file_bytes=1024, file_count=2)
        try:
            for index in range(30):
                assert channels.emit(_event(detail=f"record-{index}")) is True
        finally:
            channels.close()

        own_files = sorted(directory.glob("event-loop-inst01-*.jsonl"))
        assert len(own_files) == 2, "应生成两个本实例文件（循环复用槽位）"
        assert foreign.exists()
        assert foreign.read_text(encoding="utf-8") == '{"event":"foreign"}\n'
        events = []
        for path in own_files:
            assert path.stat().st_size <= 1024 + 4096
            events.extend(read_events(path))
        assert events, "轮转后仍应保留证据记录"
        assert len(events) < 30, "旧槽位应被复用覆盖，而不是无限增长"
    finally:
        cleanup_case_root(root)


def test_rotation_failure_circuits_local_channel(monkeypatch):
    """轮转时打不开下一个槽位即熔断本地通道，不抛异常。"""
    root = make_case_root("rotation-failure")
    real_open = diagnostics_module.os.open

    def _fail_second_slot(path, flags, mode=0o777, *args, **kwargs):
        if str(path).endswith("-1.jsonl"):
            raise OSError(13, "permission denied", str(path))
        return real_open(path, flags, mode, *args, **kwargs)

    try:
        channels = _open_channels(root, max_file_bytes=1024, file_count=2)
        try:
            monkeypatch.setattr(diagnostics_module.os, "open", _fail_second_slot)
            for index in range(10):
                channels.emit(_event(detail=f"record-{index}"))
            assert channels.evidence_broken is True
            assert "无法打开证据文件" in (channels.evidence_error or "")
            assert channels.emit(_event()) is False
        finally:
            monkeypatch.setattr(diagnostics_module.os, "open", real_open)
            channels.close()
    finally:
        cleanup_case_root(root)


def test_revoked_permit_aborts_before_starting_summary_thread(monkeypatch):
    """初始化许可已撤销时关闭证据句柄，且不启动摘要线程。"""
    root = make_case_root("permit-revoked")
    starts = {"count": 0}
    real_start = SummaryChannel.start

    def _counting_start(self):
        starts["count"] += 1
        return real_start(self)

    monkeypatch.setattr(SummaryChannel, "start", _counting_start)
    try:
        with pytest.raises(DiagnosticsAborted):
            DiagnosticsChannels.open(
                project_root=root,
                instance_id="abort01",
                max_record_bytes=4096,
                max_file_bytes=64 * 1024,
                file_count=2,
                summary_enabled=True,
                should_continue=lambda: False,
            )
        assert starts["count"] == 0, "迟到实例不得启动摘要线程"
        assert not [
            thread
            for thread in threading.enumerate()
            if thread.name == "event-loop-watchdog-summary"
        ]
        evidence = list((root / "diagnostics").glob("event-loop-abort01-*.jsonl"))
        assert evidence and all(path.stat().st_size == 0 for path in evidence)
    finally:
        cleanup_case_root(root)


def test_instance_id_cannot_escape_evidence_directory():
    """注入含路径分隔符的实例标识被收敛，证据文件仍位于目录内。"""
    root = make_case_root("instance-id")
    try:
        evidence = LocalEvidenceFile(
            project_root=root,
            instance_id="../../evil",
            pid=1,
            max_file_bytes=64 * 1024,
            file_count=1,
        )
        evidence.open()
        try:
            assert evidence.path is not None
            assert evidence.path.parent == (root / "diagnostics").resolve()
            assert "/" not in evidence.path.name
            assert "\\" not in evidence.path.name
        finally:
            evidence.close()
        assert not (root / "evil-1-0.jsonl").exists()
    finally:
        cleanup_case_root(root)


def test_evidence_file_symlink_is_rejected(monkeypatch):
    """证据文件本身是符号链接时拒绝跟随写入（不依赖系统符号链接权限）。"""
    from pathlib import Path

    root = make_case_root("file-symlink")
    try:
        directory = root / "diagnostics"
        directory.mkdir(parents=True)
        link = directory / f"event-loop-inst01-{os.getpid()}-0.jsonl"
        link.write_text("existing", encoding="utf-8")
        real_is_symlink = Path.is_symlink

        def _fake_is_symlink(self):
            if self == link:
                return True
            return real_is_symlink(self)

        monkeypatch.setattr(Path, "is_symlink", _fake_is_symlink)
        evidence = LocalEvidenceFile(
            project_root=root,
            instance_id="inst01",
            pid=os.getpid(),
            max_file_bytes=64 * 1024,
            file_count=1,
        )
        with pytest.raises(DiagnosticsPathError):
            evidence.open()
        assert evidence.broken is True
        assert "符号链接" in (evidence.error or "")
        # 没有跟随链接写入，原文件内容未被覆盖
        assert link.read_text(encoding="utf-8") == "existing"
    finally:
        cleanup_case_root(root)


def test_encode_failure_is_counted_and_degrades_output(monkeypatch):
    """编码失败时丢弃该条并计数，不向调用方抛异常。"""

    def _broken_encode(event, *, max_bytes):
        raise ValueError("cannot encode")

    root = make_case_root("encode-failure")
    read_fd, write_fd = os.pipe()
    try:
        channels = _open_channels(root, summary_write_fd=write_fd)
        try:
            monkeypatch.setattr(diagnostics_module, "encode_jsonl", _broken_encode)
            assert channels.emit(_event(), summary_extra={"status": "enabled"}) is False
            assert channels.encode_error_count == 2  # 本地记录 + 摘要各一次
            assert "cannot encode" in (channels.encode_error or "")
        finally:
            monkeypatch.undo()
            channels.close()
        paths = list((root / "diagnostics").glob("event-loop-*.jsonl"))
        assert paths and all(path.stat().st_size == 0 for path in paths)
    finally:
        os.close(read_fd)
        os.close(write_fd)
        cleanup_case_root(root)


def test_record_byte_limit_is_enforced_on_disk():
    """单条记录超过上限时裁剪栈后落盘，文件行仍是可解析 JSON。"""
    root = make_case_root("record-limit")
    try:
        channels = _open_channels(root, max_record_bytes=2048)
        try:
            stack = [
                {"file": "/app/src/x" + "y" * 300 + f"_{index}.py", "function": "f" * 60, "line": index}
                for index in range(64)
            ]
            event = build_event(
                make_context(),
                "event_loop_stall_sample",
                timestamp=format_timestamp(BASE_UTC),
                monotonic_offset=1.0,
                stall_id="inst-s000001",
                detection_mode="observed",
                extra={"stack": stack, "stack_frame_count": 64},
            )
            assert channels.emit(event) is True
        finally:
            channels.close()
        path = next((root / "diagnostics").glob("event-loop-*.jsonl"))
        lines = path.read_bytes().splitlines()
        assert len(lines) == 1
        assert len(lines[0]) + 1 <= 2048
        decoded = json.loads(lines[0])
        assert decoded["output_truncated"] is True
        assert decoded["event"] == "event_loop_stall_sample"
        assert len(decoded["stack"]) < 64
    finally:
        cleanup_case_root(root)


# ── 描述符写出、短写与失败 ──


def test_records_written_through_exclusive_descriptor_with_short_writes(monkeypatch):
    """通过线程独占描述符写出，短写时继续写完剩余字节。"""
    root = make_case_root("short-write")
    real_write = os.write
    calls = {"count": 0}

    def _short_write(fd, data):
        calls["count"] += 1
        view = memoryview(data)
        return real_write(fd, view[:1])

    try:
        monkeypatch.setattr(diagnostics_module.os, "write", _short_write)
        channels = _open_channels(root)
        try:
            assert channels.emit(_event()) is True
        finally:
            channels.close()
        assert calls["count"] > 1
        path = next((root / "diagnostics").glob("event-loop-*.jsonl"))
        events = read_events(path)
        assert len(events) == 1
        assert events[0]["event"] == "event_loop_watchdog_status"
    finally:
        cleanup_case_root(root)


def test_write_failure_marks_channel_broken_without_raising(monkeypatch):
    """写出失败时熔断本地通道，后续记录直接丢弃，不向调用方抛异常。"""
    root = make_case_root("write-failure")
    real_open = os.open

    def _failing_write(fd, data):
        raise OSError(28, "no space left on device")

    try:
        channels = _open_channels(root)
        try:
            monkeypatch.setattr(diagnostics_module.os, "write", _failing_write)
            assert channels.emit(_event()) is False
            assert channels.evidence_broken is True
            assert "no space left" in (channels.evidence_error or "")
            assert channels.emit(_event()) is False
        finally:
            monkeypatch.setattr(diagnostics_module.os, "write", os.write)
            monkeypatch.setattr(diagnostics_module.os, "open", real_open)
            channels.close()
        assert os.open is real_open
    finally:
        cleanup_case_root(root)


def test_no_fsync_is_issued(monkeypatch):
    """写出不默认执行 fsync（退出与业务不被落盘同步拖住）。"""
    root = make_case_root("no-fsync")
    calls = {"fsync": 0}

    def _forbidden_fsync(fd):
        calls["fsync"] += 1
        raise AssertionError("诊断写入不得默认 fsync")

    try:
        monkeypatch.setattr(diagnostics_module.os, "fsync", _forbidden_fsync)
        channels = _open_channels(root)
        try:
            for _ in range(5):
                assert channels.emit(_event()) is True
        finally:
            channels.close()
        assert calls["fsync"] == 0
    finally:
        cleanup_case_root(root)


def test_stop_check_aborts_record_write():
    """停止检查为假时放弃本条记录，不留下完整行。"""
    root = make_case_root("stop-check")
    try:
        evidence = LocalEvidenceFile(
            project_root=root,
            instance_id="inst02",
            pid=os.getpid(),
            max_file_bytes=64 * 1024,
            file_count=1,
        )
        evidence.open()
        try:
            assert evidence.write(b'{"event":"x"}\n', should_continue=lambda: False) is False
            assert evidence.path is not None
            assert evidence.path.stat().st_size == 0
        finally:
            evidence.close()
        evidence.close()  # 幂等
        assert evidence.write(b'{"event":"x"}\n') is False
    finally:
        cleanup_case_root(root)


# ── 隐私 ──


def test_capture_collects_only_code_locations():
    """抓栈只保留文件/函数/行号，不采集局部变量与敏感内容。"""
    captured: dict[str, object] = {}

    def target() -> None:
        secret = "TOKEN-SHOULD-NOT-LEAK"  # noqa: F841 - 只用于证明不会被采集
        captured["capture"] = capture_event_loop_stack(threading.get_ident())

    worker = threading.Thread(target=target, name="privacy-target")
    worker.start()
    worker.join(timeout=5)

    capture = captured["capture"]
    assert capture.frame_available is True
    assert capture.locations
    locations = [dataclasses.asdict(location) for location in capture.locations]
    assert set(locations[0]) == {"file", "function", "line"}
    assert any(location["function"] == "target" for location in locations)
    serialized = json.dumps(locations)
    assert "TOKEN-SHOULD-NOT-LEAK" not in serialized
    assert "secret" not in serialized


def test_iter_stack_locations_clips_long_paths_and_names():
    """栈位置字段超长时截断，保留可读前缀。"""

    class _Location:
        file = "/app/src/" + "p" * 2000
        function = "f" * 500
        line = 7

    frames = iter_stack_locations([_Location()])
    assert len(frames[0]["file"]) <= diagnostics_module.MAX_FRAME_PATH_CHARS
    assert len(frames[0]["function"]) <= diagnostics_module.MAX_FRAME_NAME_CHARS
    assert frames[0]["line"] == 7


# ── 摘要通道 ──


def test_summary_uses_duplicated_stdout_descriptor(monkeypatch):
    """摘要经线程自行复制的描述符用 os.write 写出，不触碰共享标准流对象。"""
    read_fd, write_fd = os.pipe()
    channel = SummaryChannel(write_fd=write_fd, max_bytes=1024)
    try:
        monkeypatch.setattr(sys, "stdout", _ExplodingStdout())
        channel.start()
        channel.submit(SUMMARY_LINE_PREFIX + b'{"event":"x"}\n')
        deadline = time.monotonic() + 5.0
        received = b""
        os.set_blocking(read_fd, False)
        while time.monotonic() < deadline and b"\n" not in received:
            try:
                chunk = os.read(read_fd, 4096)
            except BlockingIOError:
                time.sleep(0.01)
                continue
            if chunk:
                received += chunk
        assert received.startswith(SUMMARY_LINE_PREFIX)
        assert json.loads(received[len(SUMMARY_LINE_PREFIX):])["event"] == "x"
    finally:
        channel.request_stop()
        time.sleep(0.05)
        os.close(read_fd)
        os.close(write_fd)


class _ExplodingStdout:
    """任何共享标准流写入都应视为违规。"""

    def write(self, text):  # pragma: no cover - 触发即失败
        raise AssertionError("摘要不得写共享标准流")

    def flush(self):  # pragma: no cover - 触发即失败
        raise AssertionError("摘要不得 flush 共享标准流")


def test_summary_backpressure_drops_without_blocking_producer(monkeypatch):
    """消费者阻塞时生产者不等待：队列满即丢弃，本地证据仍可写入。"""
    root = make_case_root("summary-backpressure")
    gate = threading.Event()
    real_write_all = SummaryChannel._write_all

    def _blocked_write_all(self, fd, payload):
        gate.wait(10.0)
        return True

    try:
        monkeypatch.setattr(SummaryChannel, "_write_all", _blocked_write_all)
        read_fd, write_fd = os.pipe()
        try:
            channels = _open_channels(root, summary_write_fd=write_fd)
            try:
                started = time.monotonic()
                for index in range(400):
                    assert (
                        channels.emit(
                            _event(detail=f"record-{index}"),
                            summary_extra={"status": "enabled"},
                        )
                        is True
                    )
                elapsed = time.monotonic() - started
                assert elapsed < 10.0
                assert channels.summary_dropped > 0
                assert channels.summary_broken is False
            finally:
                gate.set()
                channels.close()
        finally:
            time.sleep(0.1)
            os.close(read_fd)
            os.close(write_fd)
        events = list((root / "diagnostics").glob("event-loop-*.jsonl"))
        assert events and read_events(events[0])
    finally:
        monkeypatch.setattr(SummaryChannel, "_write_all", real_write_all)
        gate.set()
        cleanup_case_root(root)


def test_summary_payload_is_bounded_and_whitelisted():
    """摘要条目不超过 2KiB，只包含白名单身份/时间/关联字段。"""
    read_fd, write_fd = os.pipe()
    channel = SummaryChannel(write_fd=write_fd, max_bytes=MAX_SUMMARY_BYTES)
    try:
        channel.start()
        event = build_event(
            make_context(),
            "event_loop_stall_detected",
            timestamp=format_timestamp(BASE_UTC),
            monotonic_offset=1.0,
            stall_id="inst-s000001",
            detection_mode="observed",
            extra={"detail": "d" * 10000, "secret": "must-not-appear"},
        )
        payload = diagnostics_module._encode_summary(
            event,
            {"heartbeat_age_seconds": 2.5},
            max_bytes=MAX_SUMMARY_BYTES,
            evidence_name="event-loop-inst01-1-0.jsonl",
        )
        assert len(payload) <= MAX_SUMMARY_BYTES
        channel.submit(payload)
        received = b""
        os.set_blocking(read_fd, False)
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and b"\n" not in received:
            try:
                chunk = os.read(read_fd, 4096)
            except BlockingIOError:
                time.sleep(0.01)
                continue
            if chunk:
                received += chunk
        decoded = json.loads(received[len(SUMMARY_LINE_PREFIX):])
        assert decoded["event"] == "event_loop_stall_detected"
        assert decoded["stall_id"] == "inst-s000001"
        assert decoded["evidence_file"] == "event-loop-inst01-1-0.jsonl"
        assert decoded["heartbeat_age_seconds"] == 2.5
        assert "detail" not in decoded
        assert "secret" not in decoded
        assert len(received) <= MAX_SUMMARY_BYTES
    finally:
        channel.request_stop()
        time.sleep(0.05)
        os.close(read_fd)
        os.close(write_fd)


def test_events_without_summary_extra_do_not_reach_stdout():
    """未显式请求摘要的事件（如窗口统计）只写本地证据，不进 Pod 摘要。"""
    root = make_case_root("no-summary")
    read_fd, write_fd = os.pipe()
    try:
        channels = _open_channels(root, summary_write_fd=write_fd)
        received = b""
        try:
            assert channels.emit(_event()) is True
            assert (
                channels.emit(_event(), summary_extra={"status": "enabled"}) is True
            )
            os.set_blocking(read_fd, False)
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline and b"\n" not in received:
                try:
                    chunk = os.read(read_fd, 65536)
                except BlockingIOError:
                    time.sleep(0.01)
                    continue
                if chunk:
                    received += chunk
        finally:
            channels.close()
        time.sleep(0.1)
        try:
            while True:
                chunk = os.read(read_fd, 65536)
                if not chunk:
                    break
                received += chunk
        except BlockingIOError:
            pass
        lines = [line for line in received.splitlines() if line.strip()]
        assert len(lines) == 1, "只有显式请求摘要的事件才写 stdout"
        assert json.loads(lines[0][len(SUMMARY_LINE_PREFIX):])["event"] == (
            "event_loop_watchdog_status"
        )
    finally:
        try:
            os.close(read_fd)
            os.close(write_fd)
        except OSError:
            pass
        cleanup_case_root(root)


def test_summary_disabled_when_stdout_descriptor_unavailable(monkeypatch):
    """无法复制标准输出时仅禁用摘要，本地证据照常写入。"""

    def _denied_dup(fd):
        raise OSError(9, "bad file descriptor")

    root = make_case_root("summary-unavailable")
    monkeypatch.setattr(diagnostics_module.os, "dup", _denied_dup)
    try:
        channels = _open_channels(root, summary_write_fd=None)
        # 手动启用摘要，但描述符复制由线程执行
        summary = SummaryChannel()
        summary.start()
        try:
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline and not summary.broken:
                time.sleep(0.01)
            assert summary.broken is True
            assert "标准输出" in (summary.error or "")
            assert channels.emit(_event()) is True
        finally:
            summary.request_stop()
            channels.close()
        assert (root / "diagnostics").is_dir()
    finally:
        cleanup_case_root(root)
