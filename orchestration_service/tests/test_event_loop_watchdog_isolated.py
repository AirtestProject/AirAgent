# coding=utf-8
"""隔离进程验收：真实同步阻塞、日志锁/标准输出背压、GIL 长占用与挂起矩阵。

所有子进程都受父进程硬超时约束，且必须经正常解释器收尾自行退出；硬超时
强杀只用于失败清理，一旦发生即验收失败（不允许用 ``os._exit`` 或强杀通过）。
目标环境为 Linux/Python 3.12，当前平台的实测结果补充记录在结果文件里。
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest
from event_loop_watchdog_testkit import (
    SRC_ROOT,
    cleanup_case_root,
    make_case_root,
)

CHILD_SCRIPT = Path(__file__).resolve().parent / "event_loop_watchdog_child.py"
HARD_TIMEOUT_SECONDS = 90.0


def _run_probe(mode: str) -> tuple[Path, dict]:
    """启动隔离子进程并返回其证据目录与结果。

    Raises:
        AssertionError: 子进程超时被杀或退出码非 0（含正常收尾失败）。
    """
    root = make_case_root(f"probe-{mode}")
    environment = os.environ.copy()
    environment["PYTHONPATH"] = str(SRC_ROOT)
    environment["PYTHONDONTWRITEBYTECODE"] = "1"
    try:
        completed = subprocess.run(
            [
                sys.executable,
                str(CHILD_SCRIPT),
                "--mode",
                mode,
                "--root",
                str(root),
            ],
            capture_output=True,
            text=True,
            timeout=HARD_TIMEOUT_SECONDS,
            env=environment,
            check=False,
        )
    except subprocess.TimeoutExpired:
        pytest.fail(
            f"子进程 {mode} 在 {HARD_TIMEOUT_SECONDS}s 硬超时内未自行退出；"
            "强杀不视为通过验收"
        )

    result_path = root / "result.json"
    result = (
        json.loads(result_path.read_text(encoding="utf-8"))
        if result_path.exists()
        else {}
    )
    assert completed.returncode == 0, (
        f"子进程 {mode} 未正常退出: rc={completed.returncode}\n"
        f"stdout={completed.stdout[-2000:]}\nstderr={completed.stderr[-4000:]}\n"
        f"result={result}"
    )
    assert result.get("ok") is True, f"子进程 {mode} 失败: {result.get('error')}"
    return root, result


def _names(events: list[dict]) -> list[str]:
    return [event["event"] for event in events]


def _stalls(events: list[dict]) -> list[dict]:
    return [event for event in events if event["event"] == "event_loop_stall_detected"]


def _samples(events: list[dict]) -> list[dict]:
    return [event for event in events if event["event"] == "event_loop_stall_sample"]


# ── 6.1 真实同步阻塞 ──


def test_sync_blocking_builds_evidence_before_recovery():
    """恢复前已保存现场栈，栈指向阻塞函数，并有匹配的恢复记录。"""
    root, result = _run_probe("sync-block")
    try:
        assert result["ready"] is True
        events = result["events"]
        detected = _stalls(events)
        samples = _samples(events)
        assert len(detected) == 1, events
        assert detected[0]["detection_mode"] == "observed"

        names = _names(events)
        assert names.index("event_loop_stall_detected") < names.index(
            "event_loop_stall_sample"
        ), "现场栈必须在恢复前写出"
        assert names.index("event_loop_stall_sample") < names.index(
            "event_loop_stall_recovered"
        )

        assert samples and samples[0]["capture_valid"] is True
        assert "_blocking_work" in samples[0]["stack_functions"], samples[0]
        recovered = [
            event for event in events if event["event"] == "event_loop_stall_recovered"
        ]
        assert len(recovered) == 1
        assert recovered[0]["stall_id"] == detected[0]["stall_id"]
        assert recovered[0]["heartbeat_gap_seconds"] >= 0.35

        # 正常异步等待（0.3s）不得被误报为停顿：全场只应有一次停顿
        assert len(samples) <= 3
        assert len(detected) == 1
    finally:
        cleanup_case_root(root)


# ── 6.2 日志锁 + 摘要标准输出背压 ──


def test_stdout_backpressure_keeps_local_capture_and_bounded_buffers():
    """业务日志锁被持有、摘要 stdout 阻塞时，本地抓栈仍有效且缓冲有界。"""
    root, result = _run_probe("stdout-backpressure")
    try:
        events = result["events"]
        detected = _stalls(events)
        samples = _samples(events)
        assert len(detected) >= 2, events
        assert any(
            sample["capture_valid"] is True
            and "_blocking_work" in sample["stack_functions"]
            for sample in samples
        ), samples
        assert result["summary_dropped"] and result["summary_dropped"] > 0
        assert result["summary_broken"] is False
        assert result["responsive_checks"] > 0
        assert result["watchdog_threads"] <= 2
    finally:
        cleanup_case_root(root)


# ── 6.3 GIL 长占用 ──


def test_gil_hold_reports_recovered_only_without_fake_stack():
    """真实 GIL 长占用只保证恢复补报边界：无伪现场、无原生 API 调用。"""
    root, result = _run_probe("gil-hold")
    try:
        events = result["events"]
        assert result["ready"] is True, result.get("startup_detail")
        assert result["native_calls"] == []
        detected = _stalls(events)
        assert detected, events

        # 不得把忙循环线程的位置当作事件循环现场
        for sample in _samples(events):
            assert "_busy_python" not in sample["stack_functions"], sample

        recovered_only = [
            event
            for event in detected
            if event["detection_mode"] == "recovered_only"
        ]
        assert recovered_only, "GIL 长占用应至少出现一次恢复后补报"
        assert all(
            event["event"] != "event_loop_stall_sample"
            or event["stall_id"]
            not in {item["stall_id"] for item in recovered_only}
            for event in events
        ), "补报的停顿不得带现场样本"
    finally:
        cleanup_case_root(root)


# ── 6.6 挂起矩阵 ──


def test_initialization_hang_times_out_and_late_resources_do_not_revive():
    """初始化迟到返回：撤销许可后业务继续，迟到线程只清理自身资源。"""
    root, result = _run_probe("init-hang")
    try:
        assert result["ready"] is False
        assert result["startup_detail"] == "startup_timeout"
        assert result["responsive_checks"] > 0, "初始化等待期间业务应可推进"
        assert result["threads_after_late_return"] == 0, "迟到线程应自行退出"
        assert result["summary_starts"] == 0, "迟到实例不得启动摘要线程"
        assert result["detector"] is False, "迟到实例不得恢复监测"
        assert result["watchdog_threads"] == 0
        assert result["events"] == [], "迟到实例不得写入记录"
    finally:
        cleanup_case_root(root)


def test_initialization_hang_forever_does_not_block_process_exit():
    """初始化永久挂起：业务启动不等待，进程仍经正常收尾退出。"""
    root, result = _run_probe("init-hang-forever")
    try:
        assert result["ready"] is False
        assert result["startup_detail"] == "startup_timeout"
        assert result["responsive_checks"] > 0
        assert result["events"] == []
    finally:
        cleanup_case_root(root)


def test_runtime_write_hang_does_not_block_stop_or_exit():
    """运行期写入永久挂起：业务继续，停止不等待写入，进程自行退出。"""
    root, result = _run_probe("write-hang-forever")
    try:
        assert result["write_calls"] >= 2, "应已进入挂起的写入调用"
        assert result["responsive_checks"] > 0
        assert result["stop_elapsed"] < 1.5, result["stop_elapsed"]
        events = result["events"]
        assert _stalls(events), "挂起前应已写出停顿发现记录"
    finally:
        cleanup_case_root(root)


def test_all_outputs_fail_keeps_business_running_and_thread_count_stable():
    """全部输出不可用：业务照常启动运行，不新建替代线程。"""
    root, result = _run_probe("all-outputs-fail")
    try:
        assert result["ready"] is False
        assert "evidence_unavailable" in (result["startup_detail"] or "")
        assert result["responsive_checks"] > 0
        assert result["watchdog_threads"] == 0
        assert result["events"] == []
    finally:
        cleanup_case_root(root)


def test_partial_thread_start_failure_is_degraded():
    """部分诊断线程启动失败：初始化降级，业务继续且线程数不增长。"""
    root, result = _run_probe("partial-thread-failure")
    try:
        assert result["ready"] is False
        assert "open_failed" in (result["startup_detail"] or "")
        assert result["responsive_checks"] > 0
        assert result["watchdog_threads"] == 0
    finally:
        cleanup_case_root(root)


# ── 6.5 空闲与并发负载开销 ──


def test_idle_and_load_overhead_are_bounded():
    """对比启用/禁用诊断的空闲与并发负载开销，核对线程、队列与输出预算。"""
    enabled_root, enabled = _run_probe("overhead-enabled")
    disabled_root, disabled = _run_probe("overhead-disabled")
    try:
        report = {
            "enabled": {
                key: enabled.get(key)
                for key in (
                    "idle_seconds",
                    "idle_cpu_seconds",
                    "load_seconds",
                    "load_cpu_seconds",
                    "checks",
                    "heartbeat_sequence",
                    "check_interval_median",
                    "check_interval_max",
                    "heartbeat_publish_us",
                    "evidence_files",
                    "evidence_bytes",
                    "threads",
                )
            },
            "disabled": {
                key: disabled.get(key)
                for key in (
                    "idle_seconds",
                    "idle_cpu_seconds",
                    "load_seconds",
                    "load_cpu_seconds",
                    "threads",
                )
            },
        }
        report_path = (
            Path(__file__).resolve().parents[1]
            / "src"
            / "tmp"
            / "event-loop-watchdog"
            / "overhead-report.json"
        )
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text(
            json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8"
        )

        # 线程预算：启用时仅一个看门狗线程 + 一个摘要线程，禁用时为零
        enabled_threads = [
            name for name in enabled["threads"] if "event-loop-watchdog" in name
        ]
        disabled_threads = [
            name for name in disabled["threads"] if "event-loop-watchdog" in name
        ]
        assert sorted(enabled_threads) == [
            "event-loop-watchdog",
            "event-loop-watchdog-summary",
        ]
        assert disabled_threads == []

        # 空闲 CPU 增量上界：不超过空闲墙钟的 5%（实测通常在 1% 以下）
        idle_delta = enabled["idle_cpu_seconds"] - disabled["idle_cpu_seconds"]
        assert idle_delta <= enabled["idle_seconds"] * 0.05, report
        assert idle_delta >= -0.02, report

        # 并发负载 CPU 增量上界：不超过负载墙钟的 15%
        load_delta = enabled["load_cpu_seconds"] - disabled["load_cpu_seconds"]
        assert load_delta <= enabled["load_seconds"] * 0.15, report

        # 看门狗唤醒周期：中位数接近检查周期，抖动有界且不增加唤醒频率
        assert enabled["checks"] >= 40, report
        assert 0.03 <= enabled["check_interval_median"] <= 0.12, report
        assert enabled["check_interval_max"] <= 0.3, report
        # 心跳推进频率符合配置（0.05s），不因诊断而变慢
        assert enabled["heartbeat_sequence"] >= 60, report

        # 文件与输出预算：无停顿时证据很小且不超过保留文件数
        assert enabled["evidence_files"] <= 3, report
        assert enabled["evidence_bytes"] <= 16 * 1024, report

        # 事件循环路径的固定开销：发布一次心跳应在 20µs 以内
        assert enabled["heartbeat_publish_us"] <= 20.0, report
    finally:
        cleanup_case_root(enabled_root)
        cleanup_case_root(disabled_root)
