# coding=utf-8
"""事件循环停顿检测状态机的单元测试。

全部用例通过注入单调时钟、墙钟、抓栈器与输出端驱动 :class:`StallDetector`，
不启动线程、不写文件，覆盖阈值边界、持续停顿、晚调度、恢复竞态、补报去重、
缓冲溢出、频率预算、失败降级与“不读取性能指标”约束。
"""

from __future__ import annotations

import builtins

import pytest
from event_loop_watchdog_testkit import (
    DetectorHarness,
    FakeClock,
    RecordingSink,
    make_config,
    make_stack,
    wall_clock,
)

import diagnostics.event_loop_stall_detector as detector_module
from diagnostics.event_loop_stall_detector import (
    DETECTION_MODE_OBSERVED,
    DETECTION_MODE_RECOVERED_ONLY,
    EVENT_STALL_DETECTED,
    EVENT_STALL_RECOVERED,
    EVENT_STALL_SAMPLE,
    EVENT_WATCHDOG_STATUS,
    REASON_DIAGNOSTICS_FAILURE,
    REASON_NATIVE_DEFERRED,
    REASON_OUTPUT_FAILED,
    REASON_PERIODIC,
    STATUS_DEGRADED,
    STATUS_OUTPUT_FAILED,
    HeartbeatChannel,
    HeartbeatSnapshot,
    StackCapture,
)


def _detected(harness: DetectorHarness) -> list[dict]:
    return harness.sink.by_name(EVENT_STALL_DETECTED)


def _samples(harness: DetectorHarness) -> list[dict]:
    return harness.sink.by_name(EVENT_STALL_SAMPLE)


def _recovered(harness: DetectorHarness) -> list[dict]:
    return harness.sink.by_name(EVENT_STALL_RECOVERED)


def _status(harness: DetectorHarness, reason: str | None = None) -> list[dict]:
    events = harness.sink.by_name(EVENT_WATCHDOG_STATUS)
    if reason is None:
        return events
    return [event for event in events if event.get("reason") == reason]


# ── 阈值与正常路径 ──


def test_threshold_boundary_only_reports_at_or_above_stall_seconds():
    """心跳年龄未达阈值不告警，达到阈值立即发现并抓一次现场。"""
    harness = DetectorHarness()
    harness.start()

    harness.clock.advance(1.9)
    harness.tick()
    assert harness.sink.events == []
    assert harness.sample_calls == []

    harness.clock.advance(0.2)
    harness.tick()
    assert harness.sink.names() == [EVENT_STALL_DETECTED, EVENT_STALL_SAMPLE]
    assert _samples(harness)[0]["capture_valid"] is True


def test_normal_async_wait_does_not_report_stall():
    """业务协程长时间等待异步 I/O、心跳持续更新时不记录停顿。"""
    harness = DetectorHarness()
    harness.start()
    for _ in range(40):
        harness.beat(interval=0.4)
        harness.tick()
    assert harness.sink.events == []
    assert harness.detector.check_count == 40


def test_short_delay_below_threshold_is_not_reported():
    """短暂调度抖动（低于阈值）不报停顿。"""
    harness = DetectorHarness()
    harness.start()
    harness.clock.advance(1.5)
    harness.tick()
    harness.beat(interval=0.1)
    harness.tick()
    assert harness.sink.events == []


@pytest.mark.parametrize("output_fails", [False, True])
def test_first_sample_is_captured_before_detected_output(monkeypatch, output_fails):
    """发现事件输出期间恢复或写出失败，都保留此前已校验的首次现场。"""
    harness = DetectorHarness()
    original_emit = harness.sink.emit
    sample_counts_at_output: list[int] = []

    def slow_detected_output(event, **kwargs):
        """模拟发现事件写出耗时较长，其间事件循环恢复心跳。"""
        if event["event"] == EVENT_STALL_DETECTED:
            sample_counts_at_output.append(len(harness.sample_calls))
            harness.beat(interval=3.0)
            if output_fails:
                raise OSError("detected output failed")
        return original_emit(event, **kwargs)

    monkeypatch.setattr(harness.sink, "emit", slow_detected_output)
    harness.start()
    harness.clock.advance(2.1)
    harness.tick()
    harness.tick()

    assert sample_counts_at_output == [1]
    samples = _samples(harness)
    assert len(samples) == 1
    sample = samples[0]
    assert sample["capture_valid"] is True
    assert sample["capture_invalid_reason"] is None
    assert sample["heartbeat_sequence"] == 1
    assert sample["heartbeat_age_seconds"] == pytest.approx(2.1)
    assert sample["sampled_at"] == "2026-01-01T00:00:02.100+00:00"
    assert sample["stack"][0]["function"] == "blocking_write"
    recovered = _recovered(harness)
    assert len(recovered) == 1
    assert recovered[0]["stall_id"] == sample["stall_id"]
    assert recovered[0]["sample_count"] == 1
    assert recovered[0]["valid_sample_count"] == 1
    if not output_fails:
        assert harness.sink.names() == [
            EVENT_STALL_DETECTED,
            EVENT_STALL_SAMPLE,
            EVENT_STALL_RECOVERED,
        ]
        assert _detected(harness)[0]["stall_id"] == sample["stall_id"]


def test_first_capture_failure_still_reports_detected_event():
    """首次抓栈失败仍报告发现事件，并通过既有降级路径披露失败。"""

    def failed_capture(harness: DetectorHarness) -> None:
        """模拟抓栈异常，验证提前采样不会丢失发现事件。"""
        raise RuntimeError("capture unavailable")

    harness = DetectorHarness(on_sample=failed_capture)
    harness.start()
    harness.clock.advance(2.1)
    harness.tick()

    assert len(_detected(harness)) == 1
    assert _samples(harness) == []
    failures = _status(harness, REASON_DIAGNOSTICS_FAILURE)
    assert len(failures) == 1
    assert "capture unavailable" in failures[0]["detail"]


# ── 持续停顿与采样上限 ──


def test_sustained_stall_samples_at_offsets_and_recovers():
    """持续停顿按 2s/5s/10s 采样三次，恢复后输出同一 stall_id 的摘要。"""
    harness = DetectorHarness()
    harness.start()
    harness.run_for(10.5)

    samples = _samples(harness)
    assert [sample["sample_index"] for sample in samples] == [1, 2, 3]
    assert all(sample["capture_valid"] for sample in samples)
    assert all(
        sample["stack"][0]["function"] == "blocking_write" for sample in samples
    )
    assert len(harness.sample_calls) == 3

    harness.beat(interval=0.5)
    harness.tick()

    recovered = _recovered(harness)
    assert len(recovered) == 1
    assert recovered[0]["sample_count"] == 3
    assert recovered[0]["heartbeat_gap_seconds"] == pytest.approx(11.0, abs=0.01)
    assert harness.detector.stall_open is False

    detected = _detected(harness)
    assert len(detected) == 1
    assert detected[0]["stall_id"] == recovered[0]["stall_id"]
    assert all(sample["stall_id"] == detected[0]["stall_id"] for sample in samples)


def test_sample_cap_stops_after_max_samples():
    """达到采样上限后不再输出栈，避免长停顿无限抓栈。"""
    harness = DetectorHarness(config=make_config(max_samples=1))
    harness.start()
    harness.run_for(12.0)
    assert len(_samples(harness)) == 1
    harness.beat(interval=0.5)
    harness.tick()
    assert _recovered(harness)[0]["sample_count"] == 1


def test_late_schedule_does_not_fabricate_historical_samples():
    """看门狗越过多个采样点时只抓一次当下栈。"""
    harness = DetectorHarness()
    harness.start()
    harness.clock.advance(11.0)
    harness.tick()
    assert len(_samples(harness)) == 1
    assert _samples(harness)[0]["sample_index"] == 1
    assert _samples(harness)[0]["heartbeat_age_seconds"] == pytest.approx(
        11.0, abs=0.01
    )

    harness.clock.advance(0.5)
    harness.tick()
    assert len(_samples(harness)) == 1, "已越过的目标不得补采"


def test_watchdog_wakeups_counts_checks_during_stall():
    """``watchdog_wakeups`` 记录停顿期间看门狗实际执行的循环次数。"""
    harness = DetectorHarness()
    harness.start()
    harness.run_for(6.0)
    detected = _detected(harness)[0]
    samples = _samples(harness)
    assert detected["watchdog_wakeups"] == 1
    assert samples[-1]["watchdog_wakeups"] > samples[0]["watchdog_wakeups"]


# ── 采样有效性与恢复竞态 ──


def test_recovery_race_marks_capture_invalid():
    """采样时心跳已推进：样本标记为无效，不作为可信现场。"""

    def advance_heartbeat(harness: DetectorHarness) -> None:
        harness.beat(interval=0.5)

    harness = DetectorHarness(on_sample=advance_heartbeat)
    harness.start()
    harness.clock.advance(2.1)
    harness.tick()

    sample = _samples(harness)[0]
    assert sample["capture_valid"] is False
    assert sample["capture_invalid_reason"] == "heartbeat_advanced_during_capture"


def test_unavailable_thread_frame_is_reported():
    """目标线程帧不可得时明确给出原因，不伪造栈。"""
    harness = DetectorHarness(stack=StackCapture())
    harness.start()
    harness.clock.advance(2.1)
    harness.tick()
    sample = _samples(harness)[0]
    assert sample["capture_valid"] is False
    assert sample["capture_invalid_reason"] == "event_loop_thread_frame_unavailable"
    assert sample["stack"] == []


def test_stop_requested_discards_sampling():
    """停止中的检查不再采样、不再写记录。"""
    flags = {"running": True}
    harness = DetectorHarness(should_continue=lambda: flags["running"])
    harness.start()
    flags["running"] = False
    harness.clock.advance(3.0)
    harness.tick()
    assert harness.sink.events == []
    assert harness.sample_calls == []


# ── 恢复后发现与补报 ──


def test_recovered_only_reports_without_stack():
    """看门狗未在停顿期间获得调度：心跳恢复后补报且无现场栈。"""
    harness = DetectorHarness()
    harness.start()
    harness.beat(interval=3.0)
    harness.tick()

    detected = _detected(harness)
    assert len(detected) == 1
    assert detected[0]["detection_mode"] == DETECTION_MODE_RECOVERED_ONLY
    assert detected[0]["evidence_available"] is False
    assert "stack" not in detected[0]

    recovered = _recovered(harness)
    assert len(recovered) == 1
    assert recovered[0]["sample_count"] == 0
    assert recovered[0]["valid_sample_count"] == 0
    assert recovered[0]["heartbeat_gap_seconds"] == pytest.approx(3.0, abs=0.01)
    # 看门狗没有观察到该区间，观测到的最大年龄必须为 0（缺口不等于观测值）
    assert recovered[0]["max_observed_age_seconds"] == 0.0
    assert harness.sample_calls == []
    assert harness.detector.stall_open is False


def test_observed_stall_notification_is_deduplicated():
    """已观察停顿收到对应的恢复通知时只输出一条恢复事件。"""
    harness = DetectorHarness()
    harness.start()
    harness.clock.advance(2.2)
    harness.tick()
    assert len(_detected(harness)) == 1

    harness.beat(interval=0.6)
    harness.tick()
    harness.tick()

    assert len(_recovered(harness)) == 1
    assert len(_detected(harness)) == 1, "同一区间不得生成第二个停顿"
    assert _recovered(harness)[0]["detection_mode"] == DETECTION_MODE_OBSERVED


def test_consecutive_distinct_stalls_get_distinct_ids():
    """两次停顿之间心跳已恢复时不合并，分配不同 stall_id。"""
    harness = DetectorHarness()
    harness.start()

    for index in range(2):
        harness.clock.advance(2.1)
        harness.tick()
        harness.beat(interval=0.5)
        harness.tick()

    detected = _detected(harness)
    assert len(detected) == 2
    assert detected[0]["stall_id"] != detected[1]["stall_id"]
    assert len(_recovered(harness)) == 2
    assert [event["stall_id"] for event in detected] == [
        event["stall_id"] for event in _recovered(harness)
    ]


def test_notification_buffer_overflow_is_counted_and_disclosed():
    """恢复通知缓冲溢出时累计丢失计数，并在后续记录中披露。"""
    channel = HeartbeatChannel(capacity=2)
    harness = DetectorHarness(channel=channel)
    harness.start()

    for _ in range(4):
        harness.beat(interval=3.0)
    assert channel.dropped_notifications == 2

    harness.tick()
    assert channel.dropped_notifications == 2
    detected = _detected(harness)
    assert len(detected) == 2
    assert detected[0]["dropped_notification_count"] == 2


# ── 频率预算与抑制 ──


def test_detail_budget_suppresses_extra_episodes_but_keeps_recoveries():
    """每分钟详细预算用尽后抑制新停顿，已接纳停顿的恢复摘要保留。"""
    harness = DetectorHarness(config=make_config(episodes_per_minute=2))
    harness.start()

    for _ in range(3):
        harness.clock.advance(2.1)
        harness.tick()
        harness.beat(interval=0.5)
        harness.tick()

    assert len(_detected(harness)) == 2
    assert len(_recovered(harness)) == 2
    assert harness.detector.suppressed_episode_count == 1


def test_recovered_only_also_consumes_detail_budget():
    """补报停顿同样受每分钟详细预算约束，超出只累计抑制次数。"""
    channel = HeartbeatChannel(capacity=8)
    harness = DetectorHarness(
        config=make_config(episodes_per_minute=1), channel=channel
    )
    harness.start()

    harness.beat(interval=3.0)
    harness.tick()
    harness.beat(interval=3.0)
    harness.tick()

    assert len(_detected(harness)) == 1
    assert harness.detector.suppressed_episode_count == 1


# ── 失败降级 ──


def test_emit_failure_does_not_raise_and_is_reported_throttled():
    """输出端失败时不打断看门狗，并以限频状态事件上报。"""
    harness = DetectorHarness(detector_kwargs={"failure_report_interval_seconds": 0.0})
    harness.start()

    harness.sink.fail_on_emit = True
    harness.clock.advance(2.1)
    harness.tick()  # 发现 + 采样全部失败

    harness.sink.fail_on_emit = False
    harness.clock.advance(0.5)
    harness.tick()

    status = _status(harness, REASON_DIAGNOSTICS_FAILURE)
    assert len(status) == 1
    assert status[0]["status"] == STATUS_DEGRADED
    assert "sink unavailable" in status[0]["detail"]

    harness.clock.advance(0.5)
    harness.tick()
    assert len(_status(harness, REASON_DIAGNOSTICS_FAILURE)) == 1


def test_output_channel_failure_transition_is_reported_once():
    """两路输出全部失效时上报一次 output_failed，随后不再重复。"""
    harness = DetectorHarness(detector_kwargs={"failure_report_interval_seconds": 0.0})
    harness.start()
    harness.tick()  # 建立健康基线

    harness.sink.evidence_broken = True
    harness.sink.evidence_error = "disk full"
    harness.sink.summary_broken = True
    harness.sink.summary_error = "stdout blocked"
    harness.tick()

    status = _status(harness, REASON_OUTPUT_FAILED)
    assert len(status) == 1
    assert status[0]["status"] == STATUS_OUTPUT_FAILED
    assert "disk full" in status[0]["detail"]
    assert "stdout blocked" in status[0]["detail"]

    harness.tick()
    assert len(_status(harness, REASON_OUTPUT_FAILED)) == 1


# ── 每分钟状态统计 ──


def test_periodic_status_reports_window_stats_without_sampling():
    """每分钟一条状态统计，不抓栈、不占预算、不写摘要、不增加唤醒频率。"""
    harness = DetectorHarness()
    harness.start()
    for _ in range(130):
        harness.beat(interval=0.5)
        harness.tick()

    periodic = _status(harness, REASON_PERIODIC)
    assert len(periodic) == 1
    window = periodic[0]["window"]
    assert window["check_count"] > 0
    assert 0.0 <= window["max_heartbeat_age_seconds"] <= 0.6
    assert 0.0 <= window["mean_heartbeat_age_seconds"] <= 0.6
    # 统计窗口在满 60s 时输出，此时累计唤醒次数等于窗口内检查次数
    assert window["watchdog_wakeups"] == window["check_count"]
    assert window["watchdog_wakeups"] <= harness.detector.check_count

    assert harness.sample_calls == []
    assert _detected(harness) == []
    assert harness.sink.summaries == []
    # 状态统计不占用详细预算：紧随其后的停顿仍能被接纳
    harness.clock.advance(2.1)
    harness.tick()
    assert len(_detected(harness)) == 1


# ── 墙钟调整 ──


def test_wall_clock_jump_does_not_create_or_cancel_stalls():
    """墙钟前跳/回拨不制造停顿，持续时间仍按单调时钟计算。"""
    harness = DetectorHarness()
    harness.start()

    harness.wall_jump(3600.0)
    harness.clock.advance(0.5)
    harness.tick()
    harness.wall_jump(-7200.0)
    harness.clock.advance(0.5)
    harness.tick()
    assert harness.sink.events == []

    harness.clock.advance(2.1)
    harness.tick()
    detected = _detected(harness)[0]
    assert detected["heartbeat_age_seconds"] == pytest.approx(3.1, abs=0.01)

    harness.wall_jump(3600.0)
    harness.beat(interval=0.5)
    harness.tick()
    recovered = _recovered(harness)[0]
    assert recovered["heartbeat_gap_seconds"] == pytest.approx(3.6, abs=0.01)


# ── 事件字段与原生兜底标记 ──


def test_stall_events_carry_full_identity_and_timeline():
    """发现/采样/恢复事件携带身份、时间线、检测模式与计数。"""
    harness = DetectorHarness()
    harness.start()
    harness.clock.advance(2.5)
    harness.tick()
    harness.beat(interval=0.5)
    harness.tick()

    for event in harness.sink.events:
        assert event["schema_version"] == 1
        assert event["process_instance_id"] == "test01"
        assert event["pid"] == 4242
        assert event["run_mode"] == "test"
        assert event["pod_name"] == "pod-a"
        assert event["pod_namespace"] == "ns-a"
        assert event["build_id"] == "build-a"
        assert event["event_loop_thread_ident"] == 12345
        assert event["detection_mode"] in {
            DETECTION_MODE_OBSERVED,
            DETECTION_MODE_RECOVERED_ONLY,
        }
        assert event["timestamp"].endswith("+00:00")
        assert isinstance(event["monotonic_offset_seconds"], float)

    detected = _detected(harness)[0]
    for field in (
        "detected_at",
        "last_heartbeat_at",
        "last_heartbeat_sequence",
        "heartbeat_age_seconds",
        "scheduling_lag_estimate_seconds",
        "threshold_seconds",
        "watchdog_wakeups",
        "suppressed_episode_count",
        "dropped_notification_count",
        "age_semantics",
    ):
        assert field in detected

    recovered = _recovered(harness)[0]
    for field in (
        "recovered_at",
        "heartbeat_gap_seconds",
        "observed_stall_seconds",
        "max_observed_age_seconds",
        "sample_count",
        "valid_sample_count",
    ):
        assert field in recovered


def test_native_fallback_request_reports_unsupported_without_timer():
    """请求原生兜底只报告一次未支持，实际启用状态始终为 false。"""
    harness = DetectorHarness(config=make_config(fault_handler_requested=True))
    harness.detector.report_started()

    status = _status(harness, REASON_NATIVE_DEFERRED)
    assert len(status) == 1
    assert status[0]["native_fault_handler_enabled"] is False
    assert status[0]["status"] == STATUS_DEGRADED

    harness.detector.report_started()
    assert len(_status(harness, REASON_NATIVE_DEFERRED)) == 1


# ── 不读取进程/系统性能指标 ──


def test_full_stall_cycle_never_reads_process_metrics(monkeypatch):
    """把性能计数器替换为抛错实现后仍能跑通完整停顿周期。"""
    calls: list[str] = []

    def _forbidden_process_time() -> float:
        calls.append("process_time")
        raise AssertionError("诊断不得调用 time.process_time")

    def _forbidden_clock_gettime(clock_id, *args):
        calls.append("clock_gettime")
        raise AssertionError("诊断不得调用时钟性能计数器")

    real_open = builtins.open
    opened_paths: list[str] = []

    def _guarded_open(file, *args, **kwargs):
        path = str(file)
        opened_paths.append(path)
        if "/proc" in path or "/sys" in path or "\\proc" in path:
            raise AssertionError("诊断不得读取性能指标文件")
        return real_open(file, *args, **kwargs)

    monkeypatch.setattr(detector_module.time, "process_time", _forbidden_process_time)
    if hasattr(detector_module.time, "process_time_ns"):
        monkeypatch.setattr(
            detector_module.time, "process_time_ns", _forbidden_process_time
        )
    if hasattr(detector_module.time, "clock_gettime"):
        monkeypatch.setattr(
            detector_module.time, "clock_gettime", _forbidden_clock_gettime
        )
    monkeypatch.setattr(builtins, "open", _guarded_open)

    harness = DetectorHarness()
    harness.start()
    harness.run_for(6.0)
    harness.beat(interval=0.5)
    harness.tick()

    assert calls == []
    assert [path for path in opened_paths if "/proc" in path or "/sys" in path] == []
    assert len(_detected(harness)) == 1
    assert len(_recovered(harness)) == 1


# ── 心跳通道本身的约束 ──


def test_heartbeat_channel_only_notifies_threshold_gaps():
    """只有达到阈值的心跳间隔才进入恢复通知缓冲。"""
    channel = HeartbeatChannel()
    clock = FakeClock()
    channel.publish(
        HeartbeatSnapshot(1, clock.now, wall_clock(0.0)),
        None,
        stall_threshold_seconds=2.0,
    )
    clock.advance(0.5)
    channel.publish(
        HeartbeatSnapshot(2, clock.now, wall_clock(0.5)),
        channel.read(),
        stall_threshold_seconds=2.0,
    )
    assert channel.drain_notifications() == []

    clock.advance(3.0)
    channel.publish(
        HeartbeatSnapshot(3, clock.now, wall_clock(3.5)),
        channel.read(),
        stall_threshold_seconds=2.0,
    )
    notifications = channel.drain_notifications()
    assert len(notifications) == 1
    assert notifications[0].previous_sequence == 2
    assert notifications[0].gap_seconds == pytest.approx(3.0, abs=0.01)


def test_sampler_is_not_called_without_due_target():
    """未到首个采样目标时不抓栈。"""
    sink = RecordingSink()
    harness = DetectorHarness(sink=sink)
    harness.start()
    harness.clock.advance(1.0)
    harness.tick()
    assert harness.sample_calls == []
    assert sink.events == []


def test_sampling_releases_frames_and_keeps_only_locations():
    """采样结果只保留代码位置字段，不携带帧或局部变量。"""
    harness = DetectorHarness(
        stack=make_stack(("/app/src/x.py", "inner", 10), ("/app/src/x.py", "outer", 20))
    )
    harness.start()
    harness.clock.advance(2.1)
    harness.tick()
    stack = _samples(harness)[0]["stack"]
    assert stack == [
        {"file": "/app/src/x.py", "function": "inner", "line": 10},
        {"file": "/app/src/x.py", "function": "outer", "line": 20},
    ]


class _StaleReadChannel(HeartbeatChannel):
    """首次读取返回旧快照，模拟心跳发布与看门狗检查并发。"""

    def __init__(self) -> None:
        super().__init__()
        self._stale: HeartbeatSnapshot | None = None

    def arm_stale(self, snapshot: HeartbeatSnapshot) -> None:
        """安排下一次读取返回指定（旧）快照。"""
        self._stale = snapshot

    def read(self):  # type: ignore[override]
        if self._stale is not None:
            stale, self._stale = self._stale, None
            return stale
        return super().read()


def test_notifications_and_snapshot_race_do_not_create_duplicate_stall():
    """排空通知期间心跳已推进时，不得用旧快照再造一个假停顿。"""
    channel = _StaleReadChannel()
    harness = DetectorHarness(channel=channel)
    harness.start()
    stale = channel.read()  # 旧快照：序号 1、t=1000

    # 心跳在 t=1003 发布（序号 2），同时产生一条恢复通知
    harness.beat(interval=3.0)
    channel.arm_stale(stale)  # 让本次 tick 的首次读取看到旧快照

    harness.tick()

    detected = _detected(harness)
    assert len(detected) == 1
    assert detected[0]["detection_mode"] == DETECTION_MODE_RECOVERED_ONLY
    assert _samples(harness) == [], "同一区间不得再生成 observed 停顿与无效现场"
    assert harness.detector.stall_open is False


def test_first_detection_samples_immediately_even_if_first_offset_exceeds_threshold():
    """首次发现停顿立即抓栈，即使采样偏移首值大于阈值。"""
    harness = DetectorHarness(
        config=make_config(stall_seconds=1.0, sample_offsets_seconds=(5.0, 8.0))
    )
    harness.start()
    harness.clock.advance(1.05)
    harness.tick()

    samples = _samples(harness)
    assert len(samples) == 1
    assert samples[0]["sample_index"] == 1
    assert samples[0]["heartbeat_age_seconds"] == pytest.approx(1.05, abs=0.01)

    harness.clock.advance(4.0)  # 约 5.05s，到达第一个偏移目标
    harness.tick()
    assert [sample["sample_index"] for sample in _samples(harness)] == [1, 2]


def test_periodic_window_discloses_summary_and_encode_counters():
    """窗口统计披露摘要丢弃数、编码失败数与累计唤醒次数。"""
    harness = DetectorHarness()
    harness.start()
    harness.sink.summary_dropped = 3
    for _ in range(130):
        harness.beat(interval=0.5)
        harness.tick()

    window = _status(harness, REASON_PERIODIC)[0]["window"]
    assert window["summary_dropped_count"] == 3
    assert window["encode_error_count"] == 0
    assert window["watchdog_wakeups_total"] >= window["check_count"]


def test_encode_error_degrades_output_and_reports_once():
    """编码失败按输出失败限频上报一次，状态里带原因。"""
    harness = DetectorHarness(detector_kwargs={"failure_report_interval_seconds": 0.0})
    harness.start()
    harness.tick()  # 健康基线

    harness.sink.encode_error = "cannot encode"
    harness.sink.encode_error_count = 1
    harness.tick()

    status = _status(harness, REASON_OUTPUT_FAILED)
    assert len(status) == 1
    assert status[0]["status"] == STATUS_DEGRADED
    assert "encode=cannot encode" in status[0]["detail"]

    harness.tick()
    assert len(_status(harness, REASON_OUTPUT_FAILED)) == 1


def test_failed_one_shot_status_is_retried():
    """一次性状态首次写出失败后，后续检查会限频重试。"""
    harness = DetectorHarness(detector_kwargs={"failure_report_interval_seconds": 0.0})
    harness.start()
    harness.sink.fail_on_emit = True
    harness.detector.report_started()
    assert harness.sink.events == []

    harness.sink.fail_on_emit = False
    harness.clock.advance(0.5)
    harness.tick()

    reasons = [event["reason"] for event in harness.sink.by_name(EVENT_WATCHDOG_STATUS)]
    assert "installed" in reasons


def test_report_degraded_writes_status_event():
    """非正常停止原因（如心跳失败）以降级状态事件落地。"""
    harness = DetectorHarness()
    harness.detector.report_degraded("heartbeat_failed", "boom")

    statuses = [
        event
        for event in harness.sink.by_name(EVENT_WATCHDOG_STATUS)
        if event["reason"] == "heartbeat_failed"
    ]
    assert len(statuses) == 1
    assert statuses[0]["status"] == STATUS_DEGRADED
    assert statuses[0]["detail"] == "boom"
