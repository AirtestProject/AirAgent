"""现有环境变量的字段映射与兼容解析策略。"""

from __future__ import annotations

import math
from typing import Any

from .loader import EnvOverride, env_bool


def finite_float(raw: str) -> float:
    """只接受有限数值，避免 NaN 绕过预算比较。"""
    value = float(raw)
    if not math.isfinite(value):
        raise ValueError("必须为有限数值")
    return value


def positive_int(raw: str) -> int:
    """只接受正整数。"""
    value = int(raw)
    if value <= 0:
        raise ValueError("必须为正整数")
    return value


def non_negative_int(raw: str) -> int:
    """接受 0，拒绝负数；0 的语义由各字段自行定义。"""
    value = int(raw)
    if value < 0:
        raise ValueError("必须为非负整数")
    return value


def positive_float(raw: str) -> float:
    """只接受正的有限浮点数。"""
    value = finite_float(raw)
    if value <= 0:
        raise ValueError("必须为正数")
    return value


def non_negative_float(raw: str) -> float:
    """接受 0，拒绝负数与非有限值。"""
    value = finite_float(raw)
    if value < 0:
        raise ValueError("必须为非负数")
    return value


def retry_attempts(raw: str) -> int:
    """重试次数兼容整数与浮点写法，允许 0 表示关闭重试。"""
    value = int(finite_float(raw))
    if value < 0:
        raise ValueError("必须为非负整数")
    return value


def overrides() -> dict[tuple[str, ...], EnvOverride]:
    """返回普通字段映射；动态沙箱及看门狗有专用适配。"""
    result = {}
    groups: dict[str, list[tuple[str, str, Any, str]]] = {
        "hitl": [
            ("max_wait_seconds", "HITL_MAX_WAIT_SECONDS", positive_int, "raise"),
            (
                "reaper_interval_seconds", "HITL_REAPER_INTERVAL_SECONDS",
                positive_int, "raise",
            ),
            (
                "reaper_lock_ttl_seconds", "HITL_REAPER_LOCK_TTL_SECONDS",
                lambda raw: max(30, int(raw)), "fallback",
            ),
        ],
        "agent_mailbox": [
            (field, f"AGENT_MAILBOX_{field.upper()}", parser, policy)
            for field, parser, policy in [
                ("max_content_bytes", positive_int, "fallback"),
                ("session_quota", non_negative_int, "fallback"),
                ("drain_timeout_seconds", positive_float, "fallback"),
                ("claim_stage_timeout_seconds", positive_float, "fallback"),
                ("finalize_stage_timeout_seconds", positive_float, "fallback"),
                ("lease_seconds", non_negative_int, "fallback"),
                ("drain_max_messages", positive_int, "fallback"),
                ("drain_max_chars", positive_int, "fallback"),
                ("stale_claim_seconds", positive_int, "fallback"),
                ("wait_poll_seconds", positive_float, "fallback"),
                ("session_active_ttl_seconds", positive_int, "raise"),
                ("session_paused_ttl_seconds", positive_int, "raise"),
                ("session_touch_interval_seconds", positive_int, "raise"),
            ]
        ],
        "http.platform": [
            ("timeout", "HTTP_TIMEOUT", positive_float, "raise"),
            ("connect_timeout", "HTTP_CONNECT_TIMEOUT", positive_float, "raise"),
            (
                "retry_max_attempts", "HTTP_RETRY_MAX_ATTEMPTS",
                retry_attempts, "fallback",
            ),
            ("retry_backoff", "HTTP_RETRY_BACKOFF", non_negative_float, "fallback"),
        ],
        "http.digital_worker": [
            (
                "read_timeout", "DIGITAL_WORKER_HTTPX_READ_TIMEOUT",
                positive_float, "raise",
            ),
        ],
        "event_storage": [
            (
                "max_event_bytes", "EVENT_BUFFER_MAX_EVENT_BYTES",
                non_negative_int, "raise",
            ),
            (
                "content_max_bytes", "EVENT_CONTENT_MAX_BYTES",
                non_negative_int, "raise",
            ),
            (
                "strip_event_executor_runs", "RUN_STORAGE_STRIP_EVENT_EXECUTOR_RUNS",
                env_bool, "raise",
            ),
            ("dedupe_executor_runs", "RUN_STORAGE_DEDUPE_EXECUTOR_RUNS", env_bool, "raise"),
            ("agent_run_persist_offload", "AGENT_RUN_PERSIST_OFFLOAD", env_bool, "raise"),
            (
                "checkpoint_skip_session_row", "AGENT_CHECKPOINT_SKIP_SESSION_ROW",
                env_bool, "raise",
            ),
        ],
        "live_content_coalesce": [
            ("enabled", "LIVE_CONTENT_COALESCE_ENABLED", env_bool, "raise"),
            ("max_events", "LIVE_CONTENT_COALESCE_MAX_EVENTS", positive_int, "fallback"),
            ("window_ms", "LIVE_CONTENT_COALESCE_WINDOW_MS", positive_int, "fallback"),
        ],
        "graceful_shutdown": [
            ("enabled", "GRACEFUL_SHUTDOWN_ENABLED", env_bool, "raise"),
            ("reject_requests", "GRACEFUL_SHUTDOWN_REJECT_REQUESTS", env_bool, "raise"),
            (
                "timeout_seconds", "GRACEFUL_SHUTDOWN_TIMEOUT_SECONDS",
                positive_float, "raise",
            ),
            (
                "stale_entry_seconds", "GRACEFUL_SHUTDOWN_STALE_ENTRY_SECONDS",
                positive_float, "raise",
            ),
        ],
        "checkpoint": [
            (
                "orphan_grace_seconds", "CHECKPOINT_ORPHAN_GRACE_SECONDS",
                non_negative_int, "raise",
            ),
            (
                "orphan_sweep_interval_seconds", "CHECKPOINT_ORPHAN_SWEEP_INTERVAL_SECONDS",
                positive_int, "raise",
            ),
            ("continue_lock_ttl_seconds", "CONTINUE_LOCK_TTL_SECONDS", positive_int, "raise"),
        ],
        "multimodal": [
            ("max_image_bytes", "MULTIMODAL_MAX_IMAGE_BYTES", positive_int, "raise"),
            (
                "image_fetch_timeout", "MULTIMODAL_IMAGE_FETCH_TIMEOUT",
                positive_float, "raise",
            ),
        ],
        "registry": [(
            "sync_interval_seconds", "AGENT_SYNC_INTERVAL_SECONDS",
            positive_float, "raise",
        )],
        "redis": [
            ("health_check_interval", "REDIS_HEALTH_CHECK_INTERVAL", non_negative_int, "raise"),
        ],
    }
    for section, entries in groups.items():
        for field, name, parser, policy in entries:
            result[(*section.split("."), field)] = EnvOverride(
                name, parser, policy, policy == "fallback",
            )
    result.update({
        ("enable_tracing",): EnvOverride("ENABLE_TRACING", env_bool),
        ("digital_worker_enable_background",): EnvOverride(
            "DIGITAL_WORKER_ENABLE_BACKGROUND", env_bool,
        ),
        ("holiday_calendar_file",): EnvOverride("HOLIDAY_CALENDAR_CONFIG_PATH"),
    })
    return result
