# coding=utf-8
"""远程流的用量观察者与终态 metrics 捕获测试。

验证：
  - 完成事件中的 ``metrics`` 被累加到 ``DigitalWorkerTerminalState.metrics``；
  - 嵌套 (RunCompleted + WorkflowCompleted) 多事件时按 (provider, model_id) 求和；
  - 远程用量行由 per-request 采集 + 集中结算产生，terminal metrics 不再直写落库。
"""

from __future__ import annotations

import os
import sys
from dataclasses import dataclass, field
from typing import Any

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

import pytest  # noqa: E402
from sqlalchemy import create_engine, text  # noqa: E402
from sqlalchemy.pool import StaticPool  # noqa: E402

from digital_worker.types import DigitalWorkerTerminalState  # noqa: E402


@pytest.fixture(autouse=True)
def setup_db():
    from billing.db import engine as mod
    from billing_testkit import configure_test_engine, reset_test_engine

    # 批量写库在 asyncio.to_thread 的工作线程执行。SQLite 默认连接池按线程
    # 分配连接，`:memory:` 数据库在线程间不共享；StaticPool 复用同一连接，
    # 使工作线程能看到主线程建好的表（测试串行执行，连接不并发使用）。
    engine = create_engine(
        "sqlite:///:memory:",
        poolclass=StaticPool,
        connect_args={"check_same_thread": False},
    )
    configure_test_engine(engine)
    yield engine
    reset_test_engine()


@dataclass
class _ModelMetricsStub:
    """模拟 agno ModelMetrics（含 details 中的项）。"""

    provider: str = ""
    id: str = ""
    input_tokens: int = 0
    output_tokens: int = 0
    total_tokens: int = 0
    cache_read_tokens: int = 0
    cache_write_tokens: int = 0
    reasoning_tokens: int = 0


@dataclass
class _RunMetricsStub:
    input_tokens: int = 0
    output_tokens: int = 0
    total_tokens: int = 0
    cache_read_tokens: int = 0
    cache_write_tokens: int = 0
    reasoning_tokens: int = 0
    details: dict[str, list[_ModelMetricsStub]] = field(default_factory=dict)


def test_accumulator_groups_by_provider_model():
    from billing.service import RemoteMetricsAccumulator

    accumulator = RemoteMetricsAccumulator()

    class _Ev:
        run_id = "ev1"
        metrics = _RunMetricsStub(
            input_tokens=10,
            output_tokens=20,
            total_tokens=30,
            details={
                "chat": [
                    _ModelMetricsStub(
                        provider="openai", id="gpt-4",
                        input_tokens=10, output_tokens=20, total_tokens=30,
                    )
                ]
            },
        )

    class _Ev2:
        run_id = "ev2"
        metrics = _RunMetricsStub(
            input_tokens=5,
            output_tokens=7,
            total_tokens=12,
            details={
                "chat": [
                    _ModelMetricsStub(
                        provider="openai", id="gpt-4",
                        input_tokens=5, output_tokens=7, total_tokens=12,
                    )
                ]
            },
        )

    accumulator.observe_completed(_Ev())
    accumulator.observe_completed(_Ev2())

    payload = accumulator.to_payload()
    assert payload["details"] == [
        {
            "provider": "openai",
            "model_id": "gpt-4",
            "input_tokens": 15,
            "output_tokens": 27,
            "total_tokens": 42,
            "cache_read_tokens": 0,
            "cache_write_tokens": 0,
            "reasoning_tokens": 0,
        }
    ]
    assert payload["input_tokens"] == 15
    assert payload["output_tokens"] == 27
    assert payload["total_tokens"] == 42


def test_accumulator_dedupes_same_event():
    from billing.service import RemoteMetricsAccumulator

    accumulator = RemoteMetricsAccumulator()

    class _Ev:
        run_id = "same-id"
        metrics = _RunMetricsStub(
            input_tokens=10, output_tokens=10, total_tokens=20,
            details={
                "chat": [
                    _ModelMetricsStub(
                        provider="openai", id="gpt-4",
                        input_tokens=10, output_tokens=10, total_tokens=20,
                    )
                ]
            },
        )

    accumulator.observe_completed(_Ev())
    accumulator.observe_completed(_Ev())  # 同 (run_id, provider, id) 不重复

    assert accumulator.to_payload()["total_tokens"] == 20


def test_accumulator_payload_summarizes_total_and_keeps_details():
    from billing.service import RemoteMetricsAccumulator

    accumulator = RemoteMetricsAccumulator()

    class _EvA:
        run_id = "evA"
        metrics = _RunMetricsStub(
            input_tokens=10, output_tokens=10, total_tokens=20,
            details={
                "chat": [
                    _ModelMetricsStub(
                        provider="openai", id="gpt-4",
                        input_tokens=10, output_tokens=10, total_tokens=20,
                    )
                ]
            },
        )

    class _EvB:
        run_id = "evB"
        metrics = _RunMetricsStub(
            input_tokens=5, output_tokens=5, total_tokens=10,
            details={
                "chat": [
                    _ModelMetricsStub(
                        provider="anthropic", id="claude",
                        input_tokens=5, output_tokens=5, total_tokens=10,
                    )
                ]
            },
        )

    accumulator.observe_completed(_EvA())
    accumulator.observe_completed(_EvB())
    payload = accumulator.to_payload()
    assert payload is not None
    assert payload["input_tokens"] == 15
    assert payload["output_tokens"] == 15
    assert payload["total_tokens"] == 30
    assert len(payload["details"]) == 2
    # primary 是 token 数最大的 (openai/gpt-4)
    assert payload["provider"] == "openai"
    assert payload["model_id"] == "gpt-4"


@pytest.mark.asyncio
async def test_remote_request_rows_come_from_collection_and_settlement():
    """远程用量行由 per-request 采集 + 集中结算产生，terminal metrics 不再直写。

    替代已删除的 ``record_remote_worker_usage``：原入口把 terminal metrics 载荷直接
    落库，与 per-request 采集并存会形成第二套记账来源。现在只保留
    ``collect_request_tokens``（采集）+ ``RunUsage.finalize``
    （集中算费落库）这一条路径。
    """
    from unittest.mock import MagicMock

    from billing.db.schema import token_usage_log
    from billing.db.engine import get_engine
    from billing.pricing.strategy import PricingStrategy
    from billing.pricing.strategy import (
        reset_pricing_strategy,
        set_pricing_strategy,
    )
    from billing.usage.staging import USAGE_SESSION_KEY
    from billing.service import begin_run

    class _ZeroPricing(PricingStrategy):
        async def preload(self, model_ids):
            return None

        def calculate_cost(self, model_id, **kwargs):
            return 0.0

    set_pricing_strategy(_ZeroPricing())
    try:
        session_state: dict = {}
        usage = begin_run(session_state, run_id="wf-xyz", session_id="parent-session-1")
        for run_id, model, tokens in (
            ("remote-run-1", "gpt-4", (30, 20, 50)),
            ("remote-run-1", "claude", (10, 5, 15)),
        ):
            event = MagicMock()
            event.event = "ModelRequestCompleted"
            event.run_id = run_id
            event.model = model
            event.model_provider = "openai"
            event.input_tokens, event.output_tokens, event.total_tokens = tokens
            event.cache_read_tokens = 0
            event.cache_write_tokens = 0
            event.reasoning_tokens = 0
            event.created_at = 1_700_000_000
            usage.collect(
                event,
                scope="remote_worker",
                agent_id="bug-detector-workflow",
            )

        result = await usage.finalize()
        summary = result.summary
        assert summary is not None
        # 结算后本轮状态被释放。
        assert session_state.get(USAGE_SESSION_KEY) is None

        with get_engine().begin() as conn:
            rows = conn.execute(text(f"SELECT * FROM {token_usage_log.name}")).fetchall()
        assert len(rows) == 2
        by_model = {r._mapping["model_id"]: r._mapping for r in rows}
        assert set(by_model) == {"gpt-4", "claude"}
        for model_id, row in by_model.items():
            assert row["scope"] == "remote_worker"
            assert row["agent_id"] == "bug-detector-workflow"
            assert row["session_id"] == "parent-session-1"
            # 幂等键保持每请求 ``run_id#seq`` 粒度。
            assert row["run_id"].startswith("remote-run-1#")
        assert by_model["gpt-4"]["input_tokens"] == 30
        assert by_model["claude"]["total_tokens"] == 15
    finally:
        reset_pricing_strategy()


# ---------------------------------------------------------------------------
# 直连数字员工终态兜底审计记录测试
# ---------------------------------------------------------------------------


def _make_audit_event(name: str, run_id: str, content: str = "", metrics=None):
    """构造最小可用的远程事件（仿 agno SSE event），metrics 默认 None。"""
    from unittest.mock import MagicMock

    ev = MagicMock()
    ev.event = name
    ev.run_id = run_id
    ev.content = content
    ev.reasoning_content = ""
    ev.is_paused = False
    ev.metrics = metrics
    ev.model = None
    ev.model_provider = None
    ev.input_tokens = 0
    ev.output_tokens = 0
    ev.total_tokens = 0
    ev.cache_read_tokens = 0
    ev.cache_write_tokens = 0
    ev.reasoning_tokens = 0
    return ev


def _remote_worker_records(session_state: dict) -> list[dict]:
    """取会话态里所有 run 分组中的 remote_worker 记录。"""
    from billing.usage.staging import USAGE_SESSION_KEY

    container = session_state.get(USAGE_SESSION_KEY) or {}
    return [
        record
        for group in container.values()
        if isinstance(group, dict)
        for record in (group.get("records") or [])
        if record.get("scope") == "remote_worker"
    ]


def _model_metrics(model_id: str, provider: str, inp: int, out: int, cache_read: int = 0):
    """构造一条 ModelMetrics 明细。"""
    return _ModelMetricsStub(
        provider=provider,
        id=model_id,
        input_tokens=inp,
        output_tokens=out,
        total_tokens=inp + out,
        cache_read_tokens=cache_read,
    )


async def _drive(stream_factory, *, runnable, agent_info, session_state, workflow_run_id, **kwargs):
    """跑一遍统一消费器，只返回终态列表。"""
    from streaming_helpers import drive_stream

    terminals = []
    async for item in drive_stream(
        stream_factory(),
        step_id="s1",
        agent_info=agent_info,
        runnable=runnable,
        session_state=session_state,
        workflow_run_id=workflow_run_id,
        **kwargs,
    ):
        if isinstance(item, DigitalWorkerTerminalState):
            terminals.append(item)
    return terminals


def _agent_info(agent_id: str):
    from schema.agent_info import AgentInfo

    return AgentInfo(
        agent_id=agent_id,
        name=agent_id,
        version="1",
        endpoint="http://x",
        visible_scope=["public"],
    )


@pytest.mark.asyncio
async def test_iter_runnable_events_appends_audit_record_when_no_model_request_event():
    """数字员工未下发 ModelRequestCompleted 事件时，终态兜底追加一条全零审计记录。

    场景：远程数字员工只发 RunContent + RunCompleted（上游 token 统计缺失，
    无 per-request 事件），collect_request_tokens 收集不到任何 remote_worker
    记录。终态时 _ensure_remote_worker_audit_record 兜底追加一条全零记录到
    本 run 的账本，使 calculate_token_cost 能落库 token=0 的审计行。
    """
    from typing import Any, AsyncIterator

    from agno.agent import RemoteAgent

    from streaming_helpers import drive_stream
    from schema.agent_info import AgentInfo

    remote_run_id = "remote-no-req"
    workflow_run_id = "wf-audit-no-req"
    agent_info = AgentInfo(
        agent_id="mc-requirement-clarify",
        name="MC需求澄清助手",
        version="1",
        endpoint="http://x",
        visible_scope=["public"],
    )
    runnable = RemoteAgent(base_url="https://host", agent_id="mc-requirement-clarify")

    # 事件流：只有 RunContent 和 RunCompleted，没有 ModelRequestCompleted
    async def _stream() -> AsyncIterator[Any]:
        yield _make_audit_event("RunContent", remote_run_id, content="hello")
        yield _make_audit_event("RunCompleted", remote_run_id, content="hello")

    session_state: dict = {"real_user_id": "proj_user@x.com"}
    terminals = []
    async for item in drive_stream(
        step_id="s1",
        agent_info=agent_info,
        runnable=runnable,
        stream=_stream(),
        workflow_run_id=workflow_run_id,
        session_state=session_state,
    ):
        if isinstance(item, DigitalWorkerTerminalState):
            terminals.append(item)

    # 终态为 completed
    assert terminals and terminals[-1].status == "completed"
    # 兜底：本 run 分组里有一条 remote_worker 全零记录
    remote_records = _remote_worker_records(session_state)
    assert len(remote_records) == 1
    r = remote_records[0]
    assert r["agent_id"] == "mc-requirement-clarify"
    assert r["model_id"] == "unknown"
    assert r["run_id"] == remote_run_id
    assert r["input_tokens"] == 0


@pytest.mark.asyncio
async def test_iter_runnable_events_no_audit_record_when_real_request_collected():
    """已有真实 remote_worker 记录时不追加兜底，避免冗余全零行。"""
    from typing import Any, AsyncIterator

    from agno.agent import RemoteAgent

    from streaming_helpers import drive_stream
    from schema.agent_info import AgentInfo

    remote_run_id = "remote-with-req"
    workflow_run_id = "wf-audit-with-req"
    agent_info = AgentInfo(
        agent_id="dw-real",
        name="real",
        version="1",
        endpoint="http://x",
        visible_scope=["public"],
    )
    runnable = RemoteAgent(base_url="https://host", agent_id="dw-real")

    # 事件流含一个带真实 token 的 ModelRequestCompleted
    real_req = _make_audit_event("ModelRequestCompleted", remote_run_id)
    real_req.model = "claude-sonnet-4-6"
    real_req.model_provider = "anthropic"
    real_req.input_tokens = 100
    real_req.output_tokens = 50
    real_req.total_tokens = 150

    async def _stream() -> AsyncIterator[Any]:
        yield real_req
        yield _make_audit_event("RunCompleted", remote_run_id, content="done")

    session_state: dict = {}
    async for _ in drive_stream(
        step_id="s1",
        agent_info=agent_info,
        runnable=runnable,
        stream=_stream(),
        workflow_run_id=workflow_run_id,
        session_state=session_state,
    ):
        pass

    remote_records = _remote_worker_records(session_state)
    # 只有 1 条真实记录，没有额外全零兜底行
    assert len(remote_records) == 1
    assert remote_records[0]["input_tokens"] == 100
    assert remote_records[0]["model_id"] == "claude-sonnet-4-6"


@pytest.mark.asyncio
async def test_no_model_request_event_persists_zero_audit_row_e2e(setup_db):
    """端到端：数字员工未发 ModelRequestCompleted 事件，最终 token_usage_log 落一条 token=0 审计行。

    覆盖 iter_runnable_events（兜底追加）→ RunUsage.finalize
    （集中算费落库）全链路：远程上游 token 统计缺失时仍留一条 remote_worker
    全零审计行用于巡检，且不污染 token 统计。
    """
    from typing import Any, AsyncIterator

    from agno.agent import RemoteAgent

    from billing.db.engine import get_engine
    from streaming_helpers import drive_stream
    from schema.agent_info import AgentInfo
    from billing.pricing.strategy import reset_pricing_strategy
    from billing.service import begin_run

    reset_pricing_strategy()
    remote_run_id = "remote-e2e-zero"
    workflow_run_id = "wf-e2e-zero-audit"
    agent_info = AgentInfo(
        agent_id="dw-e2e",
        name="e2e",
        version="1",
        endpoint="http://x",
        visible_scope=["public"],
    )
    runnable = RemoteAgent(base_url="https://host", agent_id="dw-e2e")

    async def _stream() -> AsyncIterator[Any]:
        yield _make_audit_event("RunContent", remote_run_id, content="hi")
        yield _make_audit_event("RunCompleted", remote_run_id, content="hi")

    session_state: dict = {"real_user_id": "proj_user@x.com"}
    async for _ in drive_stream(
        step_id="s1",
        agent_info=agent_info,
        runnable=runnable,
        stream=_stream(),
        workflow_run_id=workflow_run_id,
        session_state=session_state,
    ):
        pass

    # 兜底记录已追加
    assert _remote_worker_records(session_state)

    usage = begin_run(
        session_state,
        run_id=workflow_run_id,
        session_id="sess-e2e",
        real_user_id="proj_user@x.com",
    )
    result = await usage.finalize()
    assert result.summary is not None
    from billing.usage.staging import USAGE_SESSION_KEY

    assert USAGE_SESSION_KEY not in session_state

    with get_engine().begin() as conn:
        rows = conn.execute(text(
            "SELECT scope, agent_id, model_id, input_tokens, is_error FROM token_usage_log"
        )).fetchall()
    assert len(rows) == 1
    r = rows[0]._mapping
    assert r["scope"] == "remote_worker"
    assert r["agent_id"] == "dw-e2e"
    assert r["model_id"] == "unknown"
    assert r["input_tokens"] == 0
    reset_pricing_strategy()


@pytest.mark.asyncio
async def test_audit_record_not_duplicated_on_continue_reentry():
    """续跑场景：两次 iter_runnable_events（同 agent_id/remote_run_id）只追加一条兜底。

    模拟 HITL 暂停-续跑：第一次 run 无 per-request 事件，终态追加兜底；续跑第二次
    run 仍无事件，终态不应重复追加（_ensure_remote_worker_audit_record 检测到已有
    同 agent_id 的 remote_worker 记录则跳过）。
    """
    from typing import Any, AsyncIterator

    from agno.agent import RemoteAgent

    from streaming_helpers import drive_stream
    from schema.agent_info import AgentInfo

    remote_run_id = "remote-continue"
    workflow_run_id = "wf-audit-continue"
    agent_info = AgentInfo(
        agent_id="dw-cont",
        name="cont",
        version="1",
        endpoint="http://x",
        visible_scope=["public"],
    )
    runnable = RemoteAgent(base_url="https://host", agent_id="dw-cont")

    async def _stream_completed() -> AsyncIterator[Any]:
        yield _make_audit_event("RunContent", remote_run_id, content="hi")
        yield _make_audit_event("RunCompleted", remote_run_id, content="hi")

    session_state: dict = {}
    # 第一次 run（模拟暂停前的部分 + 终态；此处直接 completed 简化）
    async for _ in drive_stream(
        step_id="s1",
        agent_info=agent_info,
        runnable=runnable,
        stream=_stream_completed(),
        workflow_run_id=workflow_run_id,
        session_state=session_state,
    ):
        pass
    # 续跑第二次 run（同 agent_id / remote_run_id）
    async for _ in drive_stream(
        step_id="s1",
        agent_info=agent_info,
        runnable=runnable,
        stream=_stream_completed(),
        initial_remote_run_id=remote_run_id,
        workflow_run_id=workflow_run_id,
        session_state=session_state,
    ):
        pass

    remote_records = _remote_worker_records(session_state)
    # 两次终态只留一条兜底，不重复
    assert len(remote_records) == 1
    assert remote_records[0]["input_tokens"] == 0


# ---------------------------------------------------------------------------
# 终态 metrics 兜底：仅当本次远程流没有 ModelRequest* 事件时才作为用量来源
# ---------------------------------------------------------------------------


def test_extract_run_metrics_tokens_merges_same_model_and_expands_details():
    """同一事件内同 (provider, model) 的多条 detail 相加；无明细时退回顶层汇总。"""
    from billing.usage import agno_adapter

    merged = _make_audit_event(
        "RunCompleted",
        "r1",
        metrics=_RunMetricsStub(
            input_tokens=30,
            output_tokens=9,
            total_tokens=39,
            details={
                "chat": [_model_metrics("deepseek-flash", "anthropic", 10, 3)],
                "model": [_model_metrics("deepseek-flash", "anthropic", 20, 6)],
            },
        ),
    )
    rows = agno_adapter.extract_run_metrics_tokens(merged)
    assert rows == [
        {
            "provider": "anthropic",
            "model_id": "deepseek-flash",
            "input_tokens": 30,
            "output_tokens": 9,
            "total_tokens": 39,
            "cache_read_tokens": 0,
            "cache_write_tokens": 0,
            "reasoning_tokens": 0,
        }
    ]

    totals_only = _make_audit_event(
        "RunCompleted",
        "r2",
        metrics=_RunMetricsStub(input_tokens=7, output_tokens=2, total_tokens=9),
    )
    rows = agno_adapter.extract_run_metrics_tokens(totals_only)
    assert rows == [
        {
            "provider": "",
            "model_id": "",
            "input_tokens": 7,
            "output_tokens": 2,
            "total_tokens": 9,
            "cache_read_tokens": 0,
            "cache_write_tokens": 0,
            "reasoning_tokens": 0,
        }
    ]

    # 明细全零但顶层有值：仍要用顶层汇总，不能把真实用量吞成审计行
    zero_detail_real_totals = _make_audit_event(
        "RunCompleted",
        "r2b",
        metrics=_RunMetricsStub(
            input_tokens=5,
            output_tokens=1,
            total_tokens=6,
            details={"model": [_model_metrics("deepseek-flash", "anthropic", 0, 0)]},
        ),
    )
    assert agno_adapter.extract_run_metrics_tokens(zero_detail_real_totals) == [
        {
            "provider": "",
            "model_id": "",
            "input_tokens": 5,
            "output_tokens": 1,
            "total_tokens": 6,
            "cache_read_tokens": 0,
            "cache_write_tokens": 0,
            "reasoning_tokens": 0,
        }
    ]

    # 明细容器形状异常（非 list）：跳过该分项并退回顶层汇总，不能把真实用量吞成审计行
    bad_shape = _make_audit_event(
        "RunCompleted",
        "r2c",
        metrics=_RunMetricsStub(
            input_tokens=9,
            output_tokens=3,
            total_tokens=12,
            details={"model": 5},  # type: ignore[dict-item]
        ),
    )
    assert agno_adapter.extract_run_metrics_tokens(bad_shape) == [
        {
            "provider": "",
            "model_id": "",
            "input_tokens": 9,
            "output_tokens": 3,
            "total_tokens": 12,
            "cache_read_tokens": 0,
            "cache_write_tokens": 0,
            "reasoning_tokens": 0,
        }
    ]

    # 全零 / 非完成事件 / 无 metrics → None（调用方继续走审计兜底）
    zero = _make_audit_event("RunCompleted", "r3", metrics=_RunMetricsStub())
    assert agno_adapter.extract_run_metrics_tokens(zero) is None
    assert agno_adapter.extract_run_metrics_tokens(_make_audit_event("RunContent", "r4")) is None
    assert agno_adapter.extract_run_metrics_tokens(_make_audit_event("RunCompleted", "r5")) is None


@pytest.mark.asyncio
async def test_terminal_metrics_fallback_when_no_model_request_event():
    """全程无 ModelRequest* 事件：用 RunCompleted.metrics 补记 per-model 真实用量。"""
    from typing import Any, AsyncIterator

    from agno.agent import RemoteAgent

    remote_run_id = "remote-metrics-only"
    workflow_run_id = "wf-metrics-fallback"
    agent_info = _agent_info("dw-cli")
    runnable = RemoteAgent(base_url="https://host", agent_id="dw-cli")
    metrics = _RunMetricsStub(
        input_tokens=11924,
        output_tokens=526,
        total_tokens=12450,
        details={"model": [_model_metrics("deepseek-flash", "anthropic", 11924, 526)]},
    )

    async def _stream() -> AsyncIterator[Any]:
        yield _make_audit_event("RunContent", remote_run_id, content="hi")
        yield _make_audit_event("RunCompleted", remote_run_id, content="hi", metrics=metrics)

    session_state: dict = {"real_user_id": "proj_user@x.com"}
    terminals = await _drive(
        _stream,
        runnable=runnable,
        agent_info=agent_info,
        session_state=session_state,
        workflow_run_id=workflow_run_id,
    )

    assert terminals and terminals[-1].status == "completed"
    records = _remote_worker_records(session_state)
    assert len(records) == 1
    record = records[0]
    assert record["agent_id"] == "dw-cli"
    assert record["model_id"] == "deepseek-flash"
    assert record["provider"] == "anthropic"
    assert record["input_tokens"] == 11924
    assert record["output_tokens"] == 526
    assert record["total_tokens"] == 12450
    # run_id 沿用事件改写后的复合键，与真实 per-request 记录同形
    assert record["run_id"] == f"s1:{remote_run_id}:{workflow_run_id}"
    # 不再追加 model_id=unknown 的全零审计行
    assert all(r["model_id"] != "unknown" for r in records)


@pytest.mark.asyncio
async def test_no_terminal_metrics_fallback_when_model_request_event_seen():
    """出现过 ModelRequestCompleted：只用 per-request 记录，绝不叠加终态汇总值。"""
    from typing import Any, AsyncIterator

    from agno.agent import RemoteAgent

    remote_run_id = "remote-with-events"
    workflow_run_id = "wf-metrics-skip"
    agent_info = _agent_info("dw-std")
    runnable = RemoteAgent(base_url="https://host", agent_id="dw-std")
    real_request = _make_audit_event("ModelRequestCompleted", remote_run_id)
    real_request.model = "claude-sonnet-4-6"
    real_request.model_provider = "anthropic"
    real_request.input_tokens = 100
    real_request.output_tokens = 50
    real_request.total_tokens = 150
    metrics = _RunMetricsStub(
        input_tokens=100,
        output_tokens=50,
        total_tokens=150,
        details={"model": [_model_metrics("claude-sonnet-4-6", "anthropic", 100, 50)]},
    )

    async def _stream() -> AsyncIterator[Any]:
        yield real_request
        yield _make_audit_event("RunCompleted", remote_run_id, content="done", metrics=metrics)

    session_state: dict = {}
    await _drive(
        _stream,
        runnable=runnable,
        agent_info=agent_info,
        session_state=session_state,
        workflow_run_id=workflow_run_id,
    )

    records = _remote_worker_records(session_state)
    # 只有 per-request 那一条，终态 metrics 未被叠加（否则会变成 2 条 / 250 token）
    assert len(records) == 1
    assert records[0]["input_tokens"] == 100
    assert records[0]["model_id"] == "claude-sonnet-4-6"


@pytest.mark.asyncio
async def test_started_event_alone_disables_terminal_metrics_fallback():
    """只有 ModelRequestStarted（无 Completed）也属于"有模型调用事件"：不改用汇总值。"""
    from typing import Any, AsyncIterator

    from agno.agent import RemoteAgent

    remote_run_id = "remote-started-only"
    workflow_run_id = "wf-metrics-started"
    agent_info = _agent_info("dw-started")
    runnable = RemoteAgent(base_url="https://host", agent_id="dw-started")
    started = _make_audit_event("ModelRequestStarted", remote_run_id)
    started.model = "deepseek-flash"
    started.model_provider = "anthropic"
    metrics = _RunMetricsStub(
        input_tokens=500,
        output_tokens=100,
        total_tokens=600,
        details={"model": [_model_metrics("deepseek-flash", "anthropic", 500, 100)]},
    )

    async def _stream() -> AsyncIterator[Any]:
        yield started
        yield _make_audit_event("RunCompleted", remote_run_id, content="hi", metrics=metrics)

    session_state: dict = {}
    await _drive(
        _stream,
        runnable=runnable,
        agent_info=agent_info,
        session_state=session_state,
        workflow_run_id=workflow_run_id,
    )

    records = _remote_worker_records(session_state)
    # 按契约不走终态兜底：只留下零用量审计行（而不是 500/100 的汇总值）
    assert len(records) == 1
    assert records[0]["model_id"] == "unknown"
    assert records[0]["input_tokens"] == 0


@pytest.mark.asyncio
async def test_terminal_metrics_fallback_idempotent_across_terminal_reentry():
    """同一远程 run 两个终态（续跑重入）只补记一次，不重复计费。"""
    from typing import Any, AsyncIterator

    from agno.agent import RemoteAgent

    remote_run_id = "remote-metrics-reentry"
    workflow_run_id = "wf-metrics-reentry"
    agent_info = _agent_info("dw-reentry")
    runnable = RemoteAgent(base_url="https://host", agent_id="dw-reentry")
    metrics = _RunMetricsStub(
        input_tokens=40,
        output_tokens=10,
        total_tokens=50,
        details={"model": [_model_metrics("deepseek-flash", "anthropic", 40, 10)]},
    )

    async def _stream() -> AsyncIterator[Any]:
        yield _make_audit_event("RunCompleted", remote_run_id, content="hi", metrics=metrics)

    session_state: dict = {}
    for _ in range(2):
        await _drive(
            _stream,
            runnable=runnable,
            agent_info=agent_info,
            session_state=session_state,
            workflow_run_id=workflow_run_id,
            initial_remote_run_id=remote_run_id,
        )

    records = _remote_worker_records(session_state)
    assert len(records) == 1
    assert records[0]["input_tokens"] == 40


@pytest.mark.asyncio
async def test_zero_metrics_details_fall_back_to_zero_audit_record():
    """终态 metrics 存在但六维全零：仍走零用量审计行，不产生空记录。"""
    from typing import Any, AsyncIterator

    from agno.agent import RemoteAgent

    remote_run_id = "remote-zero-metrics"
    workflow_run_id = "wf-zero-metrics"
    agent_info = _agent_info("dw-zero")
    runnable = RemoteAgent(base_url="https://host", agent_id="dw-zero")
    metrics = _RunMetricsStub(
        details={"model": [_model_metrics("deepseek-flash", "anthropic", 0, 0)]},
    )

    async def _stream() -> AsyncIterator[Any]:
        yield _make_audit_event("RunCompleted", remote_run_id, content="hi", metrics=metrics)

    session_state: dict = {}
    await _drive(
        _stream,
        runnable=runnable,
        agent_info=agent_info,
        session_state=session_state,
        workflow_run_id=workflow_run_id,
    )

    records = _remote_worker_records(session_state)
    assert len(records) == 1
    assert records[0]["model_id"] == "unknown"
    assert records[0]["input_tokens"] == 0


@pytest.mark.asyncio
async def test_terminal_metrics_fallback_persists_real_tokens_e2e(setup_db):
    """端到端：无 ModelRequest* 事件时，token_usage_log 落的是终态 metrics 的真实用量。"""
    from typing import Any, AsyncIterator

    from agno.agent import RemoteAgent
    from sqlalchemy import text

    from billing.db.engine import get_engine
    from billing.pricing.strategy import PricingStrategy, reset_pricing_strategy, set_pricing_strategy
    from billing.service import begin_run

    class _ZeroPricing(PricingStrategy):
        async def preload(self, model_ids):
            return None

        def calculate_cost(self, model_id, **kwargs):
            return 0.0

    set_pricing_strategy(_ZeroPricing())
    try:
        remote_run_id = "remote-e2e-metrics"
        workflow_run_id = "wf-e2e-metrics"
        agent_info = _agent_info("dw-e2e-metrics")
        runnable = RemoteAgent(base_url="https://host", agent_id="dw-e2e-metrics")
        metrics = _RunMetricsStub(
            input_tokens=11924,
            output_tokens=526,
            total_tokens=12450,
            details={"model": [_model_metrics("deepseek-flash", "anthropic", 11924, 526)]},
        )

        async def _stream() -> AsyncIterator[Any]:
            yield _make_audit_event("RunContent", remote_run_id, content="hi")
            yield _make_audit_event(
                "RunCompleted", remote_run_id, content="hi", metrics=metrics
            )

        session_state: dict = {"real_user_id": "proj_user@x.com"}
        await _drive(
            _stream,
            runnable=runnable,
            agent_info=agent_info,
            session_state=session_state,
            workflow_run_id=workflow_run_id,
        )

        usage = begin_run(
            session_state,
            run_id=workflow_run_id,
            session_id="sess-e2e-metrics",
            real_user_id="proj_user@x.com",
        )
        result = await usage.finalize()
        assert result.summary is not None
        assert result.summary.total.input_tokens == 11924

        with get_engine().begin() as conn:
            rows = conn.execute(
                text(
                    "SELECT scope, agent_id, model_id, input_tokens, output_tokens, "
                    "total_tokens, run_id FROM token_usage_log"
                )
            ).fetchall()
        assert len(rows) == 1
        row = rows[0]._mapping
        assert row["scope"] == "remote_worker"
        assert row["agent_id"] == "dw-e2e-metrics"
        assert row["model_id"] == "deepseek-flash"
        assert row["input_tokens"] == 11924
        assert row["output_tokens"] == 526
        assert row["total_tokens"] == 12450
        # 幂等键仍为 run_id#seq 粒度
        assert row["run_id"] == f"s1:{remote_run_id}:{workflow_run_id}#0"
    finally:
        reset_pricing_strategy()

