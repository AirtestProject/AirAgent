# coding=utf-8
"""上游 token 字段异常形状的计费容错回归测试。

线上事故背景：远程数字员工下发的 ``ModelRequestCompleted`` 事件把 token 字段写成
脱敏标记 ``'[redacted]'``，采集侧 ``int()`` 抛 ``ValueError`` 后异常从事件流迭代处
一路冒泡，把整轮数字员工调用判成失败。本文件锁定两层防线：
1. 字段级：非数值一律收敛为 0；
2. 采集入口：任何采集异常都不得向业务事件流传播。
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from billing.models import (
    TokenUsageMetrics,
    coerce_token_count,
    normalize_token_usage_record,
)
from billing.usage import agno_adapter, staging


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (None, 0),
        (0, 0),
        (7, 7),
        (-3, -3),
        (1.9, 1),
        (float("nan"), 0),
        (float("inf"), 0),
        ("12", 12),
        (" 1234 ", 1234),
        ("12.0", 12),
        ("", 0),
        ("   ", 0),
        ("[redacted]", 0),
        (True, 1),
        (False, 0),
        ({}, 0),
        ([], 0),
    ],
)
def test_coerce_token_count(value, expected):
    assert coerce_token_count(value) == expected


def _model_request_event(**fields) -> SimpleNamespace:
    defaults = {
        "event": "ModelRequestCompleted",
        "model": "deepseek-flash",
        "input_tokens": 0,
        "output_tokens": 0,
        "total_tokens": 0,
        "cache_read_tokens": 0,
        "cache_write_tokens": 0,
        "reasoning_tokens": 0,
    }
    defaults.update(fields)
    return SimpleNamespace(**defaults)


def test_extract_model_request_tokens_tolerates_redacted_fields():
    event = _model_request_event(
        input_tokens="[redacted]",
        output_tokens=12,
        total_tokens="12",
        cache_read_tokens=None,
        cache_write_tokens=1.5,
        reasoning_tokens="[redacted]",
    )

    fields = agno_adapter.extract_model_request_tokens(event)

    assert fields is not None
    assert fields["input_tokens"] == 0
    assert fields["output_tokens"] == 12
    assert fields["total_tokens"] == 12
    assert fields["cache_read_tokens"] == 0
    assert fields["cache_write_tokens"] == 1
    assert fields["reasoning_tokens"] == 0


def test_token_usage_metrics_tolerates_redacted_metrics():
    metrics = SimpleNamespace(input_tokens="[redacted]", total_tokens="42")
    usage = TokenUsageMetrics.from_agno_metrics(metrics)
    assert usage.input_tokens == 0
    assert usage.total_tokens == 42

    from_dict = TokenUsageMetrics.from_dict({"input_tokens": "[redacted]", "output_tokens": 3})
    assert from_dict.input_tokens == 0
    assert from_dict.output_tokens == 3

    record = normalize_token_usage_record({"input_tokens": "[redacted]", "total_tokens": "9"})
    assert record["input_tokens"] == 0
    assert record["total_tokens"] == 9


def test_extract_run_metrics_tokens_tolerates_redacted_totals():
    metrics = SimpleNamespace(
        total_tokens="[redacted]",
        input_tokens="[redacted]",
        details={},
    )
    event = SimpleNamespace(event="RunCompleted", metrics=metrics)

    # 全零（redacted 收敛为 0）时返回 None，调用方走零用量审计兜底，不得抛错。
    assert agno_adapter.extract_run_metrics_tokens(event) is None


def test_run_usage_collect_swallows_collection_error(monkeypatch):
    state: dict = {}
    usage = staging.begin_run(state, run_id="run-collect", session_id="session-1")

    def _boom(*args, **kwargs):
        raise ValueError("invalid literal for int() with base 10: '[redacted]'")

    monkeypatch.setattr(staging, "collect_request_tokens", _boom)

    # 不抛异常：采集失败只记日志，业务事件流继续。
    usage.collect(_model_request_event(), scope="remote_worker", agent_id="worker-1")


def test_run_usage_complete_remote_swallows_collection_error(monkeypatch):
    state: dict = {}
    usage = staging.begin_run(state, run_id="run-complete", session_id="session-2")

    def _boom(*args, **kwargs):
        raise RuntimeError("boom")

    monkeypatch.setattr(staging, "complete_remote_usage", _boom)

    usage.complete_remote(agent_id="worker-1", remote_run_id="remote-1", is_error=True)
