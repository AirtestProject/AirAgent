# coding=utf-8
"""直接记账路径（标题 / 决策 Agent）补 preload 的回归测试。

背景：title_agent / webhook_agent 不走 workflow 的 ``calculate_token_cost`` 步骤，
若落库前不预热定价，会走 default 兜底 cost=0 并打"未命中定价缓存" WARNING。
修复后这条通用流程实现在 ``billing.usage.direct.record_run_usage``：先
``await get_pricing_strategy().preload([model_id])``，再在线程中写单行。

因此 preload 与写入的时序断言落在计费包内验证；``session_summary`` /
``decision_agent`` 只负责提供 scope、agent_id 与业务上下文。
"""

from __future__ import annotations

import os
import sys
from unittest.mock import AsyncMock, MagicMock, patch

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

import pytest  # noqa: E402


class _Metrics:
    """最小可用 metrics：details 为空、六维 token 有值。"""

    details: dict = {}

    def __init__(self, total: int = 100) -> None:
        self.input_tokens = total
        self.output_tokens = total
        self.total_tokens = total * 2
        self.cache_read_tokens = 0
        self.cache_write_tokens = 0
        self.reasoning_tokens = 0


class _RunOutput:
    """RunOutput-like 对象：带 run_id / created_at / metrics / model。"""

    def __init__(self, *, model: str = "deepseek-v4-flash", created_at: int = 1234567890) -> None:
        self.run_id = "run-123"
        self.created_at = created_at
        self.metrics = _Metrics()
        self.model = model


def _strategy_stub(*, preload_error: Exception | None = None) -> MagicMock:
    strategy = MagicMock()
    strategy.preload = AsyncMock(side_effect=preload_error)
    strategy.calculate_cost = MagicMock(return_value=0.5)
    return strategy


@pytest.mark.asyncio
async def test_direct_record_preloads_before_write():
    """直接记账在写入前先 preload 模型定价，并以请求时间算费。"""
    from billing.usage import direct

    strategy = _strategy_stub()
    result = _RunOutput(model="deepseek-v4-flash")

@pytest.fixture
def pricing_strategy_stub():
    """注入算费策略替身：preload 记录调用，calculate_cost 返回固定金额。"""
    from billing.pricing.strategy import reset_pricing_strategy, set_pricing_strategy

    strategy = _strategy_stub()
    set_pricing_strategy(strategy)
    yield strategy
    reset_pricing_strategy()


@pytest.mark.asyncio
async def test_direct_record_preloads_before_write(pricing_strategy_stub):
    """直接记账在写入前先 preload 模型定价，并以请求时间算费。"""
    from billing.models import RecordOutcome
    from billing.usage import direct

    result = _RunOutput(model="deepseek-v4-flash")
    with patch.object(direct, "record_usage", return_value=True) as record:
        outcome = await direct.record_run_usage(
            result,
            scope="title_agent",
            agent_id="session_title_agent",
            session_id="sess-1",
            workflow_run_id="wf-1",
            real_user_id="proj_user@a.com",
        )

    assert outcome is RecordOutcome.RECORDED
    pricing_strategy_stub.preload.assert_awaited_once_with(["deepseek-v4-flash"])
    assert record.call_count == 1
    kwargs = record.call_args.kwargs
    assert kwargs["model_id"] == "deepseek-v4-flash"
    assert kwargs["scope"] == "title_agent"
    # 请求时间透传 RunOutput.created_at，供时段化计费按请求时刻选档。
    assert kwargs["request_time"] == 1234567890
    # 费用由服务预计算并传入（存储不再算费），且透传请求时间参与选档。
    assert kwargs["cost"] == 0.5
    assert pricing_strategy_stub.calculate_cost.call_args.kwargs["request_time"] == 1234567890


@pytest.mark.asyncio
async def test_direct_record_preload_failure_does_not_block_write():
    """preload 抛异常不应阻塞落库（未命中仍走兜底 cost=0）。"""
    from billing.models import RecordOutcome
    from billing.pricing.strategy import reset_pricing_strategy, set_pricing_strategy
    from billing.usage import direct

    strategy = _strategy_stub(preload_error=RuntimeError("boom"))
    set_pricing_strategy(strategy)
    try:
        result = _RunOutput()
        with patch.object(direct, "record_usage", return_value=True) as record:
            outcome = await direct.record_run_usage(
                result,
                scope="title_agent",
                agent_id="session_title_agent",
                session_id="sess-1",
                workflow_run_id="wf-1",
            )
    finally:
        reset_pricing_strategy()

    assert outcome is RecordOutcome.RECORDED
    assert record.call_count == 1


@pytest.mark.asyncio
async def test_title_agent_context_is_passed_to_facade():
    """标题 Agent 适配器把 scope / agent_id / 发起人交给计费门面。"""
    from agents import session_summary

    with patch.object(
        session_summary, "record_run_usage", new=AsyncMock(return_value=True)
    ) as record:
        await session_summary.record_title_usage(
            result=_RunOutput(),
            session_id="sess-1",
            workflow_run_id="wf-1",
            real_user_id="proj_user@a.com",
        )

    record.assert_awaited_once()
    assert record.call_args.kwargs["scope"] == "title_agent"
    assert record.call_args.kwargs["agent_id"] == "session_title_agent"
    assert record.call_args.kwargs["real_user_id"] == "proj_user@a.com"
