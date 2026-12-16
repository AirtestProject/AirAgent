# coding=utf-8
"""诊断配置与事件契约的单元测试。

覆盖 ``EVENT_LOOP_WATCHDOG_`` 缺省值/合法输入/非法输入与回退、阈值与采样顺序
约束、``Configuration`` 入口、导入无副作用、身份字段裁剪与事件编码裁剪。
"""

from __future__ import annotations

import json
import threading

import pytest
from event_loop_watchdog_testkit import BASE_UTC, COMMON_EVENT_FIELDS, make_context

from configuration import Configuration
from diagnostics.event_loop_diagnostics import (
    MAX_IDENTITY_CHARS,
    MAX_RECORD_BYTES_FLOOR,
    DiagnosticsContext,
    ProcessIdentity,
    build_event,
    build_process_identity,
    encode_jsonl,
    format_timestamp,
)
from diagnostics.event_loop_watchdog import (
    DEFAULT_WATCHDOG_CONFIG,
    EventLoopWatchdogConfig,
    install_event_loop_watchdog,
    parse_event_loop_watchdog_config,
    validate_event_loop_watchdog_config,
)


def _base_env(**overrides: str) -> dict[str, str]:
    env = {
        "EVENT_LOOP_WATCHDOG_HEARTBEAT_SECONDS": "0.25",
        "EVENT_LOOP_WATCHDOG_CHECK_SECONDS": "0.25",
        "EVENT_LOOP_WATCHDOG_STALL_SECONDS": "1.0",
        "EVENT_LOOP_WATCHDOG_SAMPLE_OFFSETS_SECONDS": "1.0,2.0,4.0",
        "EVENT_LOOP_WATCHDOG_MAX_SAMPLES": "2",
        "EVENT_LOOP_WATCHDOG_MAX_RECORD_BYTES": "8192",
        "EVENT_LOOP_WATCHDOG_FILE_BYTES": "131072",
        "EVENT_LOOP_WATCHDOG_FILE_COUNT": "2",
        "EVENT_LOOP_WATCHDOG_EPISODES_PER_MINUTE": "3",
        "EVENT_LOOP_WATCHDOG_STARTUP_WAIT_SECONDS": "0.5",
        "EVENT_LOOP_WATCHDOG_STOP_WAIT_SECONDS": "0.5",
        "EVENT_LOOP_WATCHDOG_FAULT_HANDLER_ENABLED": "true",
    }
    env.update(overrides)
    return env


# ── 配置解析 ──


def test_defaults_without_environment():
    """缺省配置符合设计默认值。"""
    config = parse_event_loop_watchdog_config({})
    assert config == DEFAULT_WATCHDOG_CONFIG
    assert config.valid is True
    assert config.enabled is True
    assert config.heartbeat_seconds == 0.5
    assert config.check_seconds == 0.5
    assert config.stall_seconds == 2.0
    assert config.sample_offsets_seconds == (2.0, 5.0, 10.0)
    assert config.max_samples == 3
    assert config.max_record_bytes == 32 * 1024
    assert config.file_bytes == 5 * 1024 * 1024
    assert config.file_count == 3
    assert config.episodes_per_minute == 6
    assert config.startup_wait_seconds == 1.0
    assert config.stop_wait_seconds == 1.0
    assert config.fault_handler_requested is False
    assert config.config_error is None


def test_environment_overrides_are_parsed():
    """合法环境变量覆盖默认值，且不影响其他字段。"""
    config = parse_event_loop_watchdog_config(_base_env())
    assert config.valid is True
    assert config.heartbeat_seconds == 0.25
    assert config.check_seconds == 0.25
    assert config.stall_seconds == 1.0
    assert config.sample_offsets_seconds == (1.0, 2.0, 4.0)
    assert config.max_samples == 2
    assert config.max_record_bytes == 8192
    assert config.file_bytes == 131072
    assert config.file_count == 2
    assert config.episodes_per_minute == 3
    assert config.startup_wait_seconds == 0.5
    assert config.stop_wait_seconds == 0.5
    assert config.fault_handler_requested is True


@pytest.mark.parametrize(
    "value,expected",
    [
        ("1", True),
        ("TRUE", True),
        ("yes", True),
        ("on", True),
        ("0", False),
        ("false", False),
        ("No", False),
        ("off", False),
    ],
)
def test_boolean_parsing_accepts_documented_spellings(value, expected):
    """布尔配置只接受文档化的写法。"""
    config = parse_event_loop_watchdog_config(
        {"EVENT_LOOP_WATCHDOG_FAULT_HANDLER_ENABLED": value}
    )
    assert config.valid is True
    assert config.fault_handler_requested is expected


@pytest.mark.parametrize(
    "override",
    [
        {"EVENT_LOOP_WATCHDOG_ENABLED": "maybe"},
        {"EVENT_LOOP_WATCHDOG_HEARTBEAT_SECONDS": "abc"},
        {"EVENT_LOOP_WATCHDOG_HEARTBEAT_SECONDS": "nan"},
        {"EVENT_LOOP_WATCHDOG_HEARTBEAT_SECONDS": "inf"},
        {"EVENT_LOOP_WATCHDOG_STALL_SECONDS": "0"},
        {"EVENT_LOOP_WATCHDOG_MAX_SAMPLES": "3.5"},
        {"EVENT_LOOP_WATCHDOG_FILE_COUNT": "two"},
        {"EVENT_LOOP_WATCHDOG_SAMPLE_OFFSETS_SECONDS": "1,2,,4"},
        {"EVENT_LOOP_WATCHDOG_SAMPLE_OFFSETS_SECONDS": "1,abc"},
        {"EVENT_LOOP_WATCHDOG_STARTUP_WAIT_SECONDS": "0"},
        {"EVENT_LOOP_WATCHDOG_STOP_WAIT_SECONDS": "6"},
        {"EVENT_LOOP_WATCHDOG_MAX_RECORD_BYTES": "1"},
        {"EVENT_LOOP_WATCHDOG_FILE_BYTES": "1024"},
        {"EVENT_LOOP_WATCHDOG_FILE_COUNT": "0"},
        {"EVENT_LOOP_WATCHDOG_EPISODES_PER_MINUTE": "0"},
    ],
)
def test_invalid_values_fall_back_to_safe_defaults(override):
    """非法取值整体回退安全默认值并记录原因，不抛异常。"""
    config = parse_event_loop_watchdog_config(_base_env(**override))
    assert config.valid is False
    assert config.config_error
    assert config.heartbeat_seconds == DEFAULT_WATCHDOG_CONFIG.heartbeat_seconds
    assert config.stall_seconds == DEFAULT_WATCHDOG_CONFIG.stall_seconds
    assert config.file_count == DEFAULT_WATCHDOG_CONFIG.file_count
    assert config.startup_wait_seconds == 1.0


def test_disabled_stays_disabled_when_other_values_are_invalid():
    """显式禁用是回滚开关：其他配置非法时也不得被重新打开。"""
    parse_error = parse_event_loop_watchdog_config(
        {
            "EVENT_LOOP_WATCHDOG_ENABLED": "false",
            "EVENT_LOOP_WATCHDOG_STALL_SECONDS": "abc",
        }
    )
    assert parse_error.enabled is False
    assert parse_error.valid is False
    assert parse_error.config_error

    validation_error = parse_event_loop_watchdog_config(
        {
            "EVENT_LOOP_WATCHDOG_ENABLED": "0",
            "EVENT_LOOP_WATCHDOG_STALL_SECONDS": "0.9",
        }
    )
    assert validation_error.enabled is False
    assert validation_error.valid is False
    assert validation_error.stall_seconds == 2.0


@pytest.mark.parametrize(
    "overrides",
    [
        # 阈值低于心跳/检查周期最大值的两倍
        {"heartbeat_seconds": 0.5, "stall_seconds": 0.9},
        # 采样偏移非严格递增
        {"sample_offsets_seconds": (2.0, 2.0, 5.0)},
        # 采样首值小于阈值
        {"stall_seconds": 3.0, "sample_offsets_seconds": (2.0, 5.0)},
        # 空采样偏移
        {"sample_offsets_seconds": ()},
        # 启动/停止等待越界
        {"startup_wait_seconds": 0.05},
        {"stop_wait_seconds": 5.5},
        # 记录/文件预算越界
        {"max_record_bytes": MAX_RECORD_BYTES_FLOOR - 1},
        {"file_count": 0},
    ],
)
def test_cross_field_constraints_are_enforced(overrides):
    """阈值、采样顺序与等待预算的跨字段约束被拒绝并说明原因。"""
    config = EventLoopWatchdogConfig(**overrides)
    problem = validate_event_loop_watchdog_config(config)
    assert problem is not None
    assert problem != ""


def test_valid_configuration_passes_validation():
    """默认与合法覆盖都通过校验。"""
    assert validate_event_loop_watchdog_config(DEFAULT_WATCHDOG_CONFIG) is None
    assert validate_event_loop_watchdog_config(
        parse_event_loop_watchdog_config(_base_env())
    ) is None


# ── Configuration 入口 ──


def test_configuration_exposes_diagnostic_config(monkeypatch):
    """Configuration 持有诊断配置，默认工厂在实例化时读取环境变量。"""
    from configuration import default_config

    instance = Configuration(models=default_config.models)
    assert isinstance(instance.event_loop_watchdog, EventLoopWatchdogConfig)
    assert instance.event_loop_watchdog.valid is True

    monkeypatch.setenv("EVENT_LOOP_WATCHDOG_STALL_SECONDS", "abc")
    invalid = Configuration(models=default_config.models)
    assert invalid.event_loop_watchdog.valid is False
    assert invalid.event_loop_watchdog.config_error


def test_config_parsing_creates_no_diagnostic_resources(monkeypatch):
    """解析配置不创建诊断线程、通道或证据文件（与运行中服务隔离）。"""
    import diagnostics.event_loop_diagnostics as diagnostics_module

    calls: list[str] = []

    def _record_open(self):
        calls.append("open")

    def _record_start(self):
        calls.append("start")

    monkeypatch.setattr(
        diagnostics_module.LocalEvidenceFile, "open", _record_open
    )
    monkeypatch.setattr(diagnostics_module.SummaryChannel, "start", _record_start)

    config = parse_event_loop_watchdog_config(_base_env())
    assert config.valid is True
    assert calls == []
    thread_names = [thread.name for thread in threading.enumerate()]
    assert "event-loop-watchdog" not in thread_names
    assert "event-loop-watchdog-summary" not in thread_names


def test_disabled_config_installs_no_lifecycle():
    """禁用配置不包装 lifespan、不创建运行时。"""
    from fastapi import FastAPI

    app = FastAPI()
    original = app.router.lifespan_context
    installed = install_event_loop_watchdog(
        app,
        EventLoopWatchdogConfig(enabled=False, fault_handler_requested=True),
        run_mode="test",
    )
    assert installed is False
    assert app.router.lifespan_context is original
    assert getattr(app.state, "event_loop_watchdog_installed", False) is True
    assert getattr(app.state, "event_loop_watchdog_runtime", None) is None


# ── 身份与事件契约 ──


def test_identity_uses_whitelisted_environment_only():
    """身份只读取白名单变量，缺失字段为 None。"""
    identity = build_process_identity(
        "full",
        environ={
            "HOSTNAME": "pod-7f9c",
            "POD_NAMESPACE": "qa",
            "BUILD_ID": "build-2026-10-28",
            "SECRET_TOKEN": "must-not-appear",
        },
        pid=123,
        instance_id="inst-1",
    )
    assert identity.process_instance_id == "inst-1"
    assert identity.pid == 123
    assert identity.run_mode == "full"
    assert identity.pod_name == "pod-7f9c"
    assert identity.pod_namespace == "qa"
    assert identity.build_id == "build-2026-10-28"
    assert "must-not-appear" not in repr(identity)


def test_identity_strings_are_truncated():
    """身份字符串超过上限时截断，缺失/空白视为 None。"""
    identity = build_process_identity(
        "full",
        environ={"HOSTNAME": "h" * 600, "POD_NAMESPACE": "   "},
        pid=1,
        instance_id="i" * 600,
    )
    assert len(identity.process_instance_id) == MAX_IDENTITY_CHARS
    assert identity.pod_name == "h" * MAX_IDENTITY_CHARS
    assert identity.pod_namespace is None
    assert identity.build_id is None


def test_identity_instance_id_is_unique_per_call():
    """缺省进程实例标识每次生成都不同，避免 Pod 重建后碰撞。"""
    first = build_process_identity("full", environ={})
    second = build_process_identity("full", environ={})
    assert first.process_instance_id != second.process_instance_id


def test_event_contains_all_common_fields():
    """事件公共字段完整，缺失身份输出 null。"""
    context = make_context()
    event = build_event(
        context,
        "event_loop_stall_detected",
        timestamp=format_timestamp(BASE_UTC),
        monotonic_offset=12.3456,
        stall_id="inst-s000001",
        detection_mode="observed",
        extra={"heartbeat_age_seconds": 2.5},
    )
    for field in COMMON_EVENT_FIELDS:
        assert field in event
    assert event["schema_version"] == 1
    assert event["timestamp"] == "2026-01-01T00:00:00.000+00:00"
    assert event["monotonic_offset_seconds"] == 12.346
    assert event["output_truncated"] is False
    assert event["heartbeat_age_seconds"] == 2.5

    minimal = build_event(
        DiagnosticsContext(
            identity=ProcessIdentity(process_instance_id="i", pid=1, run_mode="full"),
            event_loop_thread_ident=1,
        ),
        "event_loop_watchdog_status",
        timestamp=format_timestamp(BASE_UTC),
        monotonic_offset=0.0,
    )
    assert minimal["pod_name"] is None
    assert minimal["stall_id"] is None
    assert minimal["detection_mode"] is None


# ── 记录编码与裁剪 ──


def _large_stack(count: int) -> list[dict[str, object]]:
    return [
        {"file": "/app/src/module/" + "x" * 200 + f"_{index}.py", "function": "f" * 80, "line": index}
        for index in range(count)
    ]


def test_encode_keeps_small_records_untouched():
    """未超限记录原样编码为单行。"""
    event = build_event(
        make_context(),
        "event_loop_watchdog_status",
        timestamp=format_timestamp(BASE_UTC),
        monotonic_offset=1.0,
    )
    payload = encode_jsonl(event, max_bytes=4096)
    assert payload.endswith(b"\n")
    assert payload.count(b"\n") == 1
    decoded = json.loads(payload)
    assert decoded["event"] == "event_loop_watchdog_status"
    assert decoded["output_truncated"] is False


def test_encode_truncates_oversized_stack_but_keeps_core_fields():
    """超限记录先丢外围栈帧，保留事件类型、时间、身份与截断标记。"""
    context = make_context()
    event = build_event(
        context,
        "event_loop_stall_sample",
        timestamp=format_timestamp(BASE_UTC),
        monotonic_offset=2.0,
        stall_id="inst-s000001",
        detection_mode="observed",
        extra={
            "stack": _large_stack(64),
            "stack_frame_count": 64,
            "stack_truncated_frames": 0,
            "detail": "d" * 5000,
        },
    )
    payload = encode_jsonl(event, max_bytes=2048)
    assert len(payload) <= 2048
    decoded = json.loads(payload)
    assert decoded["output_truncated"] is True
    assert decoded["event"] == "event_loop_stall_sample"
    assert decoded["stall_id"] == "inst-s000001"
    assert decoded["process_instance_id"] == "test01"
    assert decoded["timestamp"] == "2026-01-01T00:00:00.000+00:00"
    assert len(decoded["stack"]) < 64
    assert decoded["stack_truncated_frames"] > 0


def test_encode_falls_back_to_core_record_when_text_still_too_large():
    """文本裁剪后仍超限时退化为核心记录，仍为可解析 JSON。"""
    context = make_context()
    extra = {f"field_{index}": "x" * 2000 for index in range(20)}
    event = build_event(
        context,
        "event_loop_watchdog_status",
        timestamp=format_timestamp(BASE_UTC),
        monotonic_offset=1.0,
        extra=extra,
    )
    payload = encode_jsonl(event, max_bytes=2048)
    assert len(payload) <= 2048
    decoded = json.loads(payload)
    assert decoded["output_truncated"] is True
    assert decoded["event"] == "event_loop_watchdog_status"
    assert set(decoded).issubset(set(COMMON_EVENT_FIELDS))


def test_encode_truncates_oversized_text_fields():
    """单条超长的非核心文本被截短，记录仍可解析。"""
    event = build_event(
        make_context(),
        "event_loop_watchdog_status",
        timestamp=format_timestamp(BASE_UTC),
        monotonic_offset=1.0,
        extra={"detail": "x" * 100000},
    )
    payload = encode_jsonl(event, max_bytes=2048)
    assert len(payload) <= 2048
    decoded = json.loads(payload)
    assert decoded["output_truncated"] is True
    assert decoded["event"] == "event_loop_watchdog_status"
    assert len(decoded["detail"]) < 100000
    assert decoded["process_instance_id"] == "test01"
