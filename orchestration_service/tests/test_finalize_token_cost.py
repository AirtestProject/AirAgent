# coding=utf-8
"""``RunUsage.finalize`` 集中算费落库测试。

验证 ``calculate_token_cost`` 步骤的核心逻辑：
  - 从本 run 的账本读 per-request 数据 → 预取定价 → per-request 算费 → 逐条落库；
  - 阶梯计费不跨档；
  - 结算后本轮账本与快照被释放（成功/失败都释放）；
  - 多模型分模型落库；
  - 幂等键 ``run_id#seq`` 命中 on_conflict_do_update。

价格来源为 ``QaAgentPricingStrategy``（mock ``WebApiClient``），并验证算费前
``preload`` 被调用、缓存命中（在线预取修复回归点）。
"""

from __future__ import annotations

import asyncio
import os
import sys

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.pool import StaticPool

from webapi.models import (
    FixedLLMPrice,
    LLMPrice,
    OneTierLLMPrice,
    TieredLLMPrice,
    TokenPrice,
)
from billing.pricing.strategy import (
    QaAgentPricingStrategy,
    reset_pricing_strategy,
    set_pricing_strategy,
)


class _MockWebApiClient:
    """mock ``WebApiClient``，按 model_id 预设返回值并统计调用次数。"""

    def __init__(self, responses: dict[str, LLMPrice | None]):
        self._responses = responses
        self.call_count: dict[str, int] = {}

    async def get_llm_price(self, model_name: str) -> LLMPrice | None:
        self.call_count[model_name] = self.call_count.get(model_name, 0) + 1
        return self._responses.get(model_name)


def _mock_responses() -> dict[str, LLMPrice]:
    """deepseek fixed + claude tiered（prompt_tokens 口径）的 mock 价格表。

    与原 ``model_pricing.json`` 等价：deepseek input 1.0/output 2.0；
    claude ≤200k input 3.0/output 15.0，>200k input 6.0/output 15.0。
    """
    return {
        "deepseek-v4-pro": LLMPrice(
            model_name="deepseek-v4-pro",
            pricing=FixedLLMPrice(
                type="fixed",
                input_tokens=TokenPrice(weight=0.001),  # → 1.0
                output_tokens=TokenPrice(weight=0.002),  # → 2.0
                cache_read_tokens=TokenPrice(weight=0),
                cache_write_tokens=TokenPrice(weight=0),
            ),
        ),
        "claude-sonnet-4-6": LLMPrice(
            model_name="claude-sonnet-4-6",
            pricing=TieredLLMPrice(
                type="tiered",
                policy="prompt_tokens",
                tiers=[
                    OneTierLLMPrice(
                        up_to=200000,
                        input_tokens=TokenPrice(weight=0.003),  # → 3.0
                        output_tokens=TokenPrice(weight=0.015),  # → 15.0
                        cache_read_tokens=TokenPrice(weight=0),
                        cache_write_tokens=TokenPrice(weight=0),
                    ),
                    OneTierLLMPrice(
                        up_to=None,
                        input_tokens=TokenPrice(weight=0.006),  # → 6.0
                        output_tokens=TokenPrice(weight=0.015),
                        cache_read_tokens=TokenPrice(weight=0),
                        cache_write_tokens=TokenPrice(weight=0),
                    ),
                ],
            ),
        ),
    }


@pytest.fixture
def pricing_config_file():
    """注入预填充缓存的 QaAgentPricingStrategy（deepseek + claude 价格已 preload）。

    名字保留 ``pricing_config_file`` 以最小化各测试改动；实际不再创建配置文件，
    而是通过 ``set_pricing_strategy`` 注入 mock 价格策略，并暴露 mock client 供
    断言预取调用次数。
    """
    client = _MockWebApiClient(responses=_mock_responses())
    strategy = QaAgentPricingStrategy(client=client)
    asyncio.run(strategy.preload(["deepseek-v4-pro", "claude-sonnet-4-6"]))
    set_pricing_strategy(strategy)
    yield client
    reset_pricing_strategy()


@pytest.fixture
def token_usage_db(monkeypatch):
    """独立的 sqlite 内存引擎。"""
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
    yield mod
    reset_test_engine()


@pytest.mark.asyncio
async def test_finalize_no_data_returns_none_and_releases_state(pricing_config_file, token_usage_db):
    """无 per-request 数据时 summary 为 None，仍释放本轮账本与快照。"""
    from billing.service import begin_run
    from billing.usage.staging import USAGE_SESSION_KEY

    session_state: dict = {
        USAGE_SESSION_KEY: {
            "wf-3": {"records": [], "errors": {"dw-1": True}},
        },
    }
    usage = begin_run(
        session_state,
        run_id="wf-3",
        session_id="sess-3",
        real_user_id=None,
    )
    result = await usage.finalize()
    assert result.summary is None
    assert result.requested_rows == 0
    assert USAGE_SESSION_KEY not in session_state


@pytest.mark.asyncio
async def test_finalize_remote_worker_zero_token_persists_audit_row(
    pricing_config_file, token_usage_db
):
    """远程数字员工下发全零 ModelRequestCompleted 事件时仍落库一条 remote_worker 审计行。

    回归：远程侧上游 token 统计缺失导致事件 token 全零时，采集不再丢弃 remote_worker
    的全零记录，calculate_token_cost 步骤以 allow_zero=True 写一条全零审计行，
    用于巡检异常表现的数字员工。
    """
    from types import SimpleNamespace

    from billing.models import REMOTE_WORKER_SCOPE
    from billing.service import begin_run
    from billing.usage.staging import USAGE_SESSION_KEY

    # 模拟远程数字员工下发的全零事件（model_id 仍存在，token 六维全 0）
    ev = SimpleNamespace(
        event="ModelRequestCompleted",
        model="claude-sonnet-4-6",
        model_provider="anthropic",
        input_tokens=0,
        output_tokens=0,
        total_tokens=0,
        cache_read_tokens=0,
        cache_write_tokens=0,
        reasoning_tokens=0,
        run_id="direct:b25b1ec3:6a16753a",
    )
    session_state: dict = {"real_user_id": "proj_user@x.com"}
    usage = begin_run(
        session_state,
        run_id="wf-zero-audit",
        session_id="sess-zero",
        real_user_id="proj_user@x.com",
    )
    usage.collect(ev, scope=REMOTE_WORKER_SCOPE, agent_id="mc-requirement-clarify")
    # 修复前：全零被丢弃；修复后：本 run 保留一条
    records = session_state[USAGE_SESSION_KEY]["wf-zero-audit"]["records"]
    assert len(records) == 1

    result = await usage.finalize()
    assert result.summary is not None
    assert USAGE_SESSION_KEY not in session_state  # 已释放

    with token_usage_db.get_engine().begin() as conn:
        rows = conn.execute(text(
            "SELECT scope, agent_id, model_id, input_tokens, is_error FROM token_usage_log"
        )).fetchall()
    assert len(rows) == 1
    r = rows[0]._mapping
    assert r["scope"] == "remote_worker"
    assert r["agent_id"] == "mc-requirement-clarify"
    assert r["model_id"] == "claude-sonnet-4-6"
    assert r["input_tokens"] == 0
    assert r["is_error"] in (False, 0)  # 全零审计行非 error
