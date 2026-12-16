# coding=utf-8
"""``billing.pricing`` 定价与算费单元测试（原 ``utils.token_cost_tools``）。

覆盖：
  - 数据模型：FixedPricing / PricingTier / TieredPricing / ModelPricingRule；
  - ``parse_pricing_rule``：fixed / tiered 解析（policy 透传、tier 边界排序、缺省回退）；
  - 阶梯整段定价算法：``_select_tier_index`` 选档、``_tier_cost_at`` 按档计费、``_calculate_field_cost``；
  - ``get_pricing_strategy`` 工厂：始终返回 ``QaAgentPricingStrategy``、单例行为；
  - ``calculate_run_cost`` 便捷函数：正常计算、异常降级；
  - per-request 算费（``collect_request_tokens`` 采集 + ``calculate_run_cost``）：阶梯不跨档、fixed 线性一致；
  - ``collect_request_tokens``：统一收集、scope 全零丢弃策略。

价格来源统一为 ``QaAgentPricingStrategy``（mock ``WebApiClient``），不再依赖本地
``model_pricing.json`` 缓存。
"""

from __future__ import annotations

import os
import sys

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

import pytest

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


# ---------------------------------------------------------------------------
# mock WebApiClient
# ---------------------------------------------------------------------------


class _MockWebApiClient:
    """mock ``WebApiClient``，按 model_id 预设返回值。"""

    def __init__(self, responses: dict[str, LLMPrice | None] | None = None):
        self._responses = responses or {}

    async def get_llm_price(self, model_name: str) -> LLMPrice | None:
        return self._responses.get(model_name)


def _fixed_price(model: str = "deepseek-v4-pro") -> LLMPrice:
    """fixed 计费 mock 价格：input 1.0、output 2.0、cache_read 0.1、cache_write 1.0、reasoning 4.0。"""
    return LLMPrice(
        model_name=model,
        pricing=FixedLLMPrice(
            type="fixed",
            input_tokens=TokenPrice(weight=0.001),  # → 1.0 元/百万
            output_tokens=TokenPrice(weight=0.002),  # → 2.0
            cache_read_tokens=TokenPrice(weight=0.0001),  # → 0.1
            cache_write_tokens=TokenPrice(weight=0.001),  # → 1.0
            reasoning_tokens=TokenPrice(weight=0.004),  # → 4.0
        ),
    )


def _tiered_price(model: str = "claude-sonnet-4-6") -> LLMPrice:
    """tiered 计费 mock 价格（prompt_tokens 口径，两档）。"""
    return LLMPrice(
        model_name=model,
        pricing=TieredLLMPrice(
            type="tiered",
            policy="prompt_tokens",
            tiers=[
                OneTierLLMPrice(
                    up_to=200000,
                    input_tokens=TokenPrice(weight=0.003),  # → 3.0
                    output_tokens=TokenPrice(weight=0.015),  # → 15.0
                    cache_read_tokens=TokenPrice(weight=0.0003),  # → 0.3
                    cache_write_tokens=TokenPrice(weight=0.00375),  # → 3.75
                ),
                OneTierLLMPrice(
                    up_to=None,
                    input_tokens=TokenPrice(weight=0.006),  # → 6.0
                    output_tokens=TokenPrice(weight=0.015),
                    cache_read_tokens=TokenPrice(weight=0.0003),
                    cache_write_tokens=TokenPrice(weight=0.00375),
                ),
            ],
        ),
    )


def _mock_responses() -> dict[str, LLMPrice]:
    """deepseek fixed + claude tiered 的 mock 价格表。"""
    return {"deepseek-v4-pro": _fixed_price(), "claude-sonnet-4-6": _tiered_price()}


@pytest.fixture
def qa_strategy():
    """注入预填充缓存的 QaAgentPricingStrategy（deepseek + claude 价格已 preload）。"""
    strategy = QaAgentPricingStrategy(client=_MockWebApiClient(responses=_mock_responses()))

    async def _preload():
        await strategy.preload(["deepseek-v4-pro", "claude-sonnet-4-6"])

    import asyncio

    asyncio.run(_preload())
    set_pricing_strategy(strategy)
    yield strategy
    reset_pricing_strategy()


# ---------------------------------------------------------------------------
# 数据模型测试
# ---------------------------------------------------------------------------

class TestPricingConfig:
    """FixedPricing / PricingTier / TieredPricing / ModelPricingRule 数据类测试。"""

    def test_fixed_pricing_default(self):
        from billing.pricing.models import FixedPricing

        p = FixedPricing()
        assert p.price_per_million == 0.0

    def test_fixed_pricing_with_value(self):
        from billing.pricing.models import FixedPricing

        p = FixedPricing(price_per_million=2.5)
        assert p.price_per_million == 2.5

    def test_pricing_tier_default(self):
        from billing.pricing.models import PricingTier

        t = PricingTier()
        assert t.up_to is None
        assert t.price_per_million == 0.0

    def test_pricing_tier_with_values(self):
        from billing.pricing.models import PricingTier

        t = PricingTier(up_to=200000, price_per_million=3.0)
        assert t.up_to == 200000
        assert t.price_per_million == 3.0

    def test_tiered_pricing_empty(self):
        from billing.pricing.models import TieredPricing

        tp = TieredPricing()
        assert tp.tiers == []

    def test_model_pricing_rule_default(self):
        from billing.pricing.models import (
            FixedPricing,
            ModelPricingRule,
        )

        rule = ModelPricingRule()
        assert isinstance(rule.input_tokens, FixedPricing)
        assert isinstance(rule.output_tokens, FixedPricing)
        assert rule.input_tokens.price_per_million == 0.0


# ---------------------------------------------------------------------------
# parse_pricing_rule 测试
# ---------------------------------------------------------------------------

class TestParsePricingRule:
    """``parse_pricing_rule`` 解析 fixed / tiered 定价 dict。"""

    def test_parse_fixed(self):
        from billing.pricing.models import FixedPricing
        from billing.pricing.parser import parse_pricing_rule

        data = {
            "type": "fixed",
            "input_tokens": {"price_per_million": 1.0},
            "output_tokens": {"price_per_million": 2.0},
            "cache_read_tokens": {"price_per_million": 0.1},
            "cache_write_tokens": {"price_per_million": 1.0},
            "reasoning_tokens": {"price_per_million": 0},
        }
        rule = parse_pricing_rule(data)
        assert isinstance(rule.input_tokens, FixedPricing)
        assert rule.input_tokens.price_per_million == 1.0
        assert rule.output_tokens.price_per_million == 2.0
        assert rule.cache_read_tokens.price_per_million == 0.1
        assert rule.cache_write_tokens.price_per_million == 1.0
        assert rule.reasoning_tokens.price_per_million == 0.0

    def test_parse_tiered_policy_passthrough(self):
        from billing.pricing.models import TieredPricing
        from billing.pricing.parser import parse_pricing_rule

        data = {
            "type": "tiered",
            "policy": "prompt_tokens",
            "tiers": [
                {
                    "up_to": 200000,
                    "input_tokens": {"price_per_million": 3.0},
                    "output_tokens": {"price_per_million": 15.0},
                },
                {
                    "up_to": None,
                    "input_tokens": {"price_per_million": 6.0},
                    "output_tokens": {"price_per_million": 15.0},
                },
            ],
        }
        rule = parse_pricing_rule(data)
        assert isinstance(rule.input_tokens, TieredPricing)
        assert rule.input_tokens.policy == "prompt_tokens"
        assert len(rule.input_tokens.tiers) == 2
        assert rule.input_tokens.tiers[0].up_to == 200000
        assert rule.input_tokens.tiers[0].price_per_million == 3.0
        assert rule.input_tokens.tiers[1].up_to is None
        assert rule.input_tokens.tiers[1].price_per_million == 6.0

    def test_parse_tiered_invalid_policy_falls_back(self):
        """非法 policy 回退为 total_tokens。"""
        from billing.pricing.parser import parse_pricing_rule

        data = {"type": "tiered", "policy": "bogus", "tiers": [{"up_to": None}]}
        rule = parse_pricing_rule(data)
        assert rule.input_tokens.policy == "total_tokens"

    def test_parse_default_type_is_fixed(self):
        """缺省 type 视为 fixed。"""
        from billing.pricing.models import FixedPricing
        from billing.pricing.parser import parse_pricing_rule

        rule = parse_pricing_rule({"input_tokens": {"price_per_million": 5.0}})
        assert isinstance(rule.input_tokens, FixedPricing)
        assert rule.input_tokens.price_per_million == 5.0


# ---------------------------------------------------------------------------
# 阶梯计价算法测试
# ---------------------------------------------------------------------------

class TestTieredCostCalculation:
    """阶梯整段定价逻辑测试。

    整段定价口径：按基准 token 量选定唯一阶梯，本次调用所有 token 按该阶梯单价计费
    （非累进分段）。本类测试选档逻辑 ``_select_tier_index`` 与按档计费 ``_tier_cost_at``。
    """

    def test_select_index_below_first_boundary(self):
        """基准量低于第一阶梯上限 → 落第 0 档。"""
        from billing.pricing.models import PricingTier
        from billing.pricing.calculator import _select_tier_index

        tiers = [
            PricingTier(up_to=200000, price_per_million=3.0),
            PricingTier(up_to=None, price_per_million=6.0),
        ]
        assert _select_tier_index(tiers, 100_000) == 0

    def test_select_index_exact_boundary(self):
        """基准量恰好等于阶梯上限 → 落该档（含上限）。"""
        from billing.pricing.models import PricingTier
        from billing.pricing.calculator import _select_tier_index

        tiers = [
            PricingTier(up_to=200000, price_per_million=3.0),
            PricingTier(up_to=None, price_per_million=6.0),
        ]
        assert _select_tier_index(tiers, 200_000) == 0

    def test_select_index_above_boundary(self):
        """基准量超过有限上限 → 落无上限末档。"""
        from billing.pricing.models import PricingTier
        from billing.pricing.calculator import _select_tier_index

        tiers = [
            PricingTier(up_to=200000, price_per_million=3.0),
            PricingTier(up_to=None, price_per_million=6.0),
        ]
        assert _select_tier_index(tiers, 300_000) == 1

    def test_select_index_three_tier_middle(self):
        """三阶梯：基准量落入中间档。"""
        from billing.pricing.models import PricingTier
        from billing.pricing.calculator import _select_tier_index

        tiers = [
            PricingTier(up_to=128000, price_per_million=0.8),
            PricingTier(up_to=256000, price_per_million=2.0),
            PricingTier(up_to=None, price_per_million=4.0),
        ]
        assert _select_tier_index(tiers, 200_000) == 1
        assert _select_tier_index(tiers, 256_000) == 1
        assert _select_tier_index(tiers, 257_000) == 2

    def test_select_index_empty_tiers(self):
        """空 tiers 返回 0（下游按缺失处理，单价 0）。"""
        from billing.pricing.calculator import _select_tier_index

        assert _select_tier_index([], 100_000) == 0

    def test_tier_cost_at_low_tier(self):
        """落低档：全部按低档单价计费。"""
        from billing.pricing.models import (
            PricingTier,
            TieredPricing,
        )
        from billing.pricing.calculator import _tier_cost_at

        pricing = TieredPricing(
            tiers=[
                PricingTier(up_to=200000, price_per_million=3.0),
                PricingTier(up_to=None, price_per_million=6.0),
            ],
        )
        # 200,000 × 3.0 / 1M = 0.6（整段按低档，非累进）
        assert _tier_cost_at(pricing, 0, 200_000) == pytest.approx(0.6)

    def test_tier_cost_at_high_tier(self):
        """落高档：全部 token 按高档单价计费（整段，非分段累加）。"""
        from billing.pricing.models import (
            PricingTier,
            TieredPricing,
        )
        from billing.pricing.calculator import _tier_cost_at

        pricing = TieredPricing(
            tiers=[
                PricingTier(up_to=200000, price_per_million=3.0),
                PricingTier(up_to=None, price_per_million=6.0),
            ],
        )
        # 整段定价：300,000 全部按 6.0 / 1M = 1.8（旧累进式会是 0.6 + 0.6 = 1.2）
        assert _tier_cost_at(pricing, 1, 300_000) == pytest.approx(1.8)

    def test_tier_cost_at_zero_tokens(self):
        """0 token 费用为 0。"""
        from billing.pricing.models import (
            PricingTier,
            TieredPricing,
        )
        from billing.pricing.calculator import _tier_cost_at

        pricing = TieredPricing(tiers=[PricingTier(up_to=None, price_per_million=10.0)])
        assert _tier_cost_at(pricing, 0, 0) == 0.0

    def test_tier_cost_at_fixed_pricing(self):
        """fixed 字段不受阶梯下标影响，按固定单价计费。"""
        from billing.pricing.models import FixedPricing
        from billing.pricing.calculator import _tier_cost_at

        # 500,000 × 2.0 / 1M = 1.0
        assert _tier_cost_at(FixedPricing(price_per_million=2.0), 0, 500_000) == pytest.approx(1.0)

    def test_negative_tokens(self):
        """负 token 数不产生费用。"""
        from billing.pricing.models import FixedPricing
        from billing.pricing.calculator import _calculate_field_cost

        assert _calculate_field_cost(FixedPricing(price_per_million=10.0), -100) == 0.0

    def test_fixed_pricing_calculation(self):
        """固定单价计算。"""
        from billing.pricing.models import FixedPricing
        from billing.pricing.calculator import _calculate_field_cost

        # 500,000 tokens × 2.0 / 1M = 1.0
        cost = _calculate_field_cost(FixedPricing(price_per_million=2.0), 500_000)
        assert cost == pytest.approx(1.0)


# ---------------------------------------------------------------------------
# QaAgentPricingStrategy 算费测试
# ---------------------------------------------------------------------------

class TestQaAgentPricingStrategy:
    """QA Agent 定价策略算费测试（mock WebApiClient 注入价格）。"""

    def test_fixed_pricing_calculation(self, qa_strategy):
        """fixed 定价模型费用计算。

        input_tokens 包含 cache_read_tokens（但不包含 cache_write_tokens），
        计算 input 费用时减去 cache_read_tokens 以避免缓存重复计费；
        cache_write_tokens 独立按 cache_write 单价计费。
        """
        # deepseek-v4-pro: input=1.0, output=2.0, cache_read=0.1, cache_write=1.0
        # 实际 input = 1,000,000 - 200,000 = 800,000（只减 cache_read）
        # input: 800,000 × 1.0 / 1M = 0.8
        # output: 500,000 × 2.0 / 1M = 1.0
        # cache_read: 200,000 × 0.1 / 1M = 0.02
        # cache_write: 100,000 × 1.0 / 1M = 0.1
        # total = 1.92
        cost = qa_strategy.calculate_cost(
            model_id="deepseek-v4-pro",
            input_tokens=1_000_000,
            output_tokens=500_000,
            cache_read_tokens=200_000,
            cache_write_tokens=100_000,
            reasoning_tokens=0,
        )
        assert cost == pytest.approx(1.92)

    def test_tiered_pricing_calculation(self, qa_strategy):
        """阶梯计价模型费用计算（整段定价，policy=prompt_tokens）。

        基准量 = input_tokens = 300,000 > 200,000 → 选第 2 档，全部 token 按该档单价：
          input: 300,000 × 6.0 / 1M = 1.8
          output: 100,000 × 15.0 / 1M = 1.5
          total = 3.3
        """
        cost = qa_strategy.calculate_cost(
            model_id="claude-sonnet-4-6",
            input_tokens=300_000,
            output_tokens=100_000,
        )
        assert cost == pytest.approx(3.3)

    def test_tiered_pricing_below_boundary(self, qa_strategy):
        """基准量低于阶梯上限时落低档（整段按低档单价）。

        policy=prompt_tokens，基准量 = input_tokens = 100,000 ≤ 200,000 → 第 1 档：
          input: 100,000 × 3.0 / 1M = 0.3
          output: 50,000 × 15.0 / 1M = 0.75
          total = 1.05
        """
        cost = qa_strategy.calculate_cost(
            model_id="claude-sonnet-4-6",
            input_tokens=100_000,
            output_tokens=50_000,
        )
        assert cost == pytest.approx(1.05)

    def test_all_zero_tokens(self, qa_strategy):
        """全零 token 不计费。"""
        cost = qa_strategy.calculate_cost(
            model_id="deepseek-v4-pro",
            input_tokens=0,
            output_tokens=0,
        )
        assert cost == 0.0

    def test_none_model_id(self, qa_strategy):
        """model_id 为 None 时返回 0。"""
        cost = qa_strategy.calculate_cost(
            model_id=None,
            input_tokens=100_000,
            output_tokens=50_000,
        )
        assert cost == 0.0

    def test_unknown_model_fallback_to_zero(self, qa_strategy):
        """未预热的模型走 default 兜底（全 0），cost 为 0。"""
        cost = qa_strategy.calculate_cost(
            model_id="unknown-model-xyz",
            input_tokens=1_000_000,
            output_tokens=500_000,
        )
        assert cost == 0.0

    def test_cache_tokens_exceed_input_tokens(self, qa_strategy):
        """cache token 超过 input 时，实际 input 计 0（max(0, ...) 保护）。"""
        # deepseek-v4-pro: input=1.0, cache_read=0.1, cache_write=1.0
        # input 只减 cache_read：actual_input = max(0, 100,000 - 100,000) = 0
        # output: 50,000 × 2.0 / 1M = 0.1
        # cache_read: 100,000 × 0.1 / 1M = 0.01
        # cache_write: 50,000 × 1.0 / 1M = 0.05
        # total = 0.1 + 0.01 + 0.05 = 0.16
        cost = qa_strategy.calculate_cost(
            model_id="deepseek-v4-pro",
            input_tokens=100_000,
            output_tokens=50_000,
            cache_read_tokens=100_000,
            cache_write_tokens=50_000,
        )
        assert cost == pytest.approx(0.16)


# ---------------------------------------------------------------------------
# per-request 计费累加测试
# ---------------------------------------------------------------------------

class TestPerRequestCostAccumulation:
    """按每次模型请求单独算费再累加，解决阶梯计费跨档错算。"""

    @staticmethod
    def _make_request_event(
        *,
        event: str = "ModelRequestCompleted",
        model: str = "claude-sonnet-4-6",
        run_id: str = "run-1",
        created_at: int = 1,
        input_tokens: int = 0,
        output_tokens: int = 0,
        total_tokens: int = 0,
        cache_read_tokens: int = 0,
        cache_write_tokens: int = 0,
        reasoning_tokens: int = 0,
    ):
        """构造一个扁平字段的模型请求完成事件（模拟 agno 事件）。"""
        from types import SimpleNamespace

        return SimpleNamespace(
            event=event,
            model=model,
            run_id=run_id,
            created_at=created_at,
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            total_tokens=total_tokens,
            cache_read_tokens=cache_read_tokens,
            cache_write_tokens=cache_write_tokens,
            reasoning_tokens=reasoning_tokens,
        )

    def test_collect_skips_non_request_event(self, qa_strategy):
        """非模型请求完成事件不采集（原 ``extract_model_request_cost`` 的跳过规则）。"""
        from billing.usage.collector import collect_request_tokens

        records: list = []
        event = self._make_request_event(event="RunCompleted", input_tokens=100_000)
        collect_request_tokens(event, records, scope="loop_agent", agent_id="a")
        assert records == []

    def test_collect_skips_zero_tokens_for_non_remote_scope(self, qa_strategy):
        """loop_agent 全零 token 请求不采集（零用量由结算侧统一判断）。"""
        from billing.usage.collector import collect_request_tokens

        records: list = []
        event = self._make_request_event(input_tokens=0, output_tokens=0)
        collect_request_tokens(event, records, scope="loop_agent", agent_id="a")
        assert records == []

    def test_collect_skips_missing_model(self, qa_strategy):
        """缺少 model 字段的事件不采集（无法归属模型）。"""
        from billing.usage.collector import collect_request_tokens

        records: list = []
        event = self._make_request_event(input_tokens=100_000)
        event.model = None
        collect_request_tokens(event, records, scope="loop_agent", agent_id="a")
        assert records == []

    def test_tiered_per_request_accumulation_avoids_cross_tier(self, qa_strategy):
        """阶梯计费：两次各 12 万 input 按 per-request 算费再累加，不跨档。

        两次请求各 input=120,000（≤200k 落第 1 档），各 cost = 120,000×3.0/M = 0.36，
        累加 = 0.72。
        若错误地先累加 input=240,000 再算费，则落第 2 档（>200k），cost = 240,000×6.0/M
        = 1.44，翻倍——本测试即验证 per-request 累加规避该错误。
        """
        from billing.pricing.strategy import calculate_run_cost
        from billing.usage.collector import collect_request_tokens

        records: list = []
        for created_at in (1, 2):
            event = self._make_request_event(
                run_id="run-1",
                created_at=created_at,
                input_tokens=120_000,
                total_tokens=120_000,
            )
            collect_request_tokens(event, records, scope="loop_agent", agent_id="a")

        per_request_total = sum(
            calculate_run_cost(
                model_id=r["model_id"],
                input_tokens=r["input_tokens"],
                output_tokens=r["output_tokens"],
                total_tokens=r["total_tokens"],
                request_time=r["request_time"],
            )
            for r in records
        )
        assert per_request_total == pytest.approx(0.72)

        # 对照：按累加后 token 一次性算费（错误做法）会得到 1.44。
        accumulated_cost = calculate_run_cost(
            model_id="claude-sonnet-4-6",
            input_tokens=240_000,
            total_tokens=240_000,
        )
        assert accumulated_cost == pytest.approx(1.44)
        assert per_request_total != pytest.approx(accumulated_cost)

    def test_fixed_per_request_accumulation_matches_accumulated(self, qa_strategy):
        """fixed 定价：per-request 算费再累加 == 累加后算费（线性一致）。"""
        from billing.pricing.strategy import calculate_run_cost
        from billing.usage.collector import collect_request_tokens

        records: list = []
        for created_at in (1, 2):
            event = self._make_request_event(
                model="deepseek-v4-pro",
                run_id="run-1",
                created_at=created_at,
                input_tokens=500_000,
                output_tokens=100_000,
                total_tokens=600_000,
            )
            collect_request_tokens(event, records, scope="loop_agent", agent_id="a")

        per_request_total = sum(
            calculate_run_cost(
                model_id=r["model_id"],
                input_tokens=r["input_tokens"],
                output_tokens=r["output_tokens"],
                total_tokens=r["total_tokens"],
                request_time=r["request_time"],
            )
            for r in records
        )
        accumulated_cost = calculate_run_cost(
            model_id="deepseek-v4-pro",
            input_tokens=1_000_000,
            output_tokens=200_000,
            total_tokens=1_200_000,
        )
        assert per_request_total == pytest.approx(accumulated_cost)

    def test_collect_records_each_request_without_dedup(self, qa_strategy):
        """``collect_request_tokens`` 收到事件即记录，不去重——同 run 多次请求分别收集。"""
        from billing.usage.collector import collect_request_tokens

        records: list = []
        evt1 = self._make_request_event(
            run_id="run-1", created_at=1, input_tokens=120_000, total_tokens=120_000
        )
        evt2 = self._make_request_event(
            run_id="run-1", created_at=2, input_tokens=120_000, total_tokens=120_000
        )
        collect_request_tokens(evt1, records, scope="remote_worker")
        collect_request_tokens(evt2, records, scope="remote_worker")
        assert len(records) == 2
        assert all(r["scope"] == "remote_worker" for r in records)
        assert all(r["model_id"] == "claude-sonnet-4-6" for r in records)

    def test_collect_team_event(self, qa_strategy):
        """``TeamModelRequestCompleted`` 事件同样被收集。"""
        from billing.usage.collector import collect_request_tokens

        records: list = []
        evt = self._make_request_event(
            event="TeamModelRequestCompleted",
            run_id="run-1",
            created_at=1,
            input_tokens=120_000,
            total_tokens=120_000,
        )
        collect_request_tokens(evt, records, scope="loop_agent")
        assert len(records) == 1
        assert records[0]["scope"] == "loop_agent"


# ---------------------------------------------------------------------------
# collect_request_tokens 统一收集函数测试
# ---------------------------------------------------------------------------

class TestCollectRequestTokens:
    """``collect_request_tokens`` 统一收集 per-request token 数据到 run 的记录列表。"""

    def test_remote_worker_zero_token_event_kept_for_audit(self):
        """remote_worker 全零 token 事件保留写入，供 calculate_token_cost 审计落库。

        远程数字员工上游 token 统计缺失时事件 token 全零，但本侧仍需写一条
        全零审计行用于巡检异常表现的 agent；全零丢弃只在非 remote_worker scope 生效。
        """
        from billing.usage.collector import collect_request_tokens
        from types import SimpleNamespace

        ev = SimpleNamespace(
            event="ModelRequestCompleted", model="m", model_provider="p",
            input_tokens=0, output_tokens=0, total_tokens=0,
            cache_read_tokens=0, cache_write_tokens=0, reasoning_tokens=0,
            run_id="r",
        )
        records: list = []
        collect_request_tokens(ev, records, scope="remote_worker", agent_id="dw-1")
        assert len(records) == 1
        r = records[0]
        assert r["scope"] == "remote_worker"
        assert r["agent_id"] == "dw-1"
        assert r["input_tokens"] == 0
        assert r["model_id"] == "m"

    def test_skip_zero_token_event_for_non_remote_scope(self):
        """非 remote_worker scope（如 loop_agent）的全零 token 事件跳过，不写入。"""
        from billing.usage.collector import collect_request_tokens
        from types import SimpleNamespace

        ev = SimpleNamespace(
            event="ModelRequestCompleted", model="m", model_provider="p",
            input_tokens=0, output_tokens=0, total_tokens=0,
            cache_read_tokens=0, cache_write_tokens=0, reasoning_tokens=0,
            run_id="r",
        )
        records: list = []
        collect_request_tokens(ev, records, scope="loop_agent")
        assert records == []

    def test_skip_non_target_event(self):
        """非 ModelRequestCompleted/TeamModelRequestCompleted 事件跳过。"""
        from billing.usage.collector import collect_request_tokens
        from types import SimpleNamespace

        ev = SimpleNamespace(event="RunContent", model="m", run_id="r", input_tokens=10)
        records: list = []
        collect_request_tokens(ev, records, scope="loop_agent")
        assert records == []

    def test_none_records_skipped(self):
        """记录列表为 None 时安全跳过，不抛异常。"""
        from billing.usage.collector import collect_request_tokens
        from types import SimpleNamespace

        ev = SimpleNamespace(
            event="ModelRequestCompleted", model="m", model_provider="p",
            input_tokens=10, output_tokens=0, total_tokens=10,
            cache_read_tokens=0, cache_write_tokens=0, reasoning_tokens=0,
            run_id="r",
        )
        collect_request_tokens(ev, None, scope="loop_agent")  # 不应抛异常


# ---------------------------------------------------------------------------
# get_pricing_strategy 工厂函数测试
# ---------------------------------------------------------------------------

class TestGetPricingStrategy:
    """策略工厂函数测试。"""

    @pytest.fixture(autouse=True)
    def _reset_strategy(self):
        """每个测试前后重置策略单例。"""
        from billing.pricing.strategy import reset_pricing_strategy

        reset_pricing_strategy()
        yield
        reset_pricing_strategy()

    def test_default_strategy_is_qa_agent(self):
        """默认返回 QaAgentPricingStrategy（本地策略已下线）。"""
        from billing.pricing.strategy import get_pricing_strategy

        strategy = get_pricing_strategy()
        assert isinstance(strategy, QaAgentPricingStrategy)

    def test_strategy_env_var_ignored(self, monkeypatch):
        """TOKEN_PRICING_STRATEGY 已废弃，任意取值都不再切策略。"""
        from billing.pricing.strategy import get_pricing_strategy

        monkeypatch.setenv("TOKEN_PRICING_STRATEGY", "local")
        assert isinstance(get_pricing_strategy(), QaAgentPricingStrategy)

    def test_singleton_behavior(self):
        """多次调用返回同一实例。"""
        from billing.pricing.strategy import get_pricing_strategy

        s1 = get_pricing_strategy()
        s2 = get_pricing_strategy()
        assert s1 is s2


# ---------------------------------------------------------------------------
# calculate_run_cost 便捷函数测试
# ---------------------------------------------------------------------------

class TestCalculateRunCost:
    """calculate_run_cost 便捷函数测试。"""

    def test_normal_calculation(self, qa_strategy):
        """正常计算费用。"""
        from billing.pricing.strategy import calculate_run_cost

        # deepseek-v4-pro: input=1.0, output=2.0
        # input=1M×1.0 + output=0.5M×2.0 = 1.0 + 1.0 = 2.0
        cost = calculate_run_cost(
            model_id="deepseek-v4-pro",
            input_tokens=1_000_000,
            output_tokens=500_000,
        )
        assert cost == pytest.approx(2.0)

    def test_none_model_id(self, qa_strategy):
        """model_id 为 None 时返回 0。"""
        from billing.pricing.strategy import calculate_run_cost

        cost = calculate_run_cost(model_id=None, input_tokens=100)
        assert cost == 0.0

    def test_exception_fallback_to_zero(self):
        """计算异常时降级返回 0。"""
        from billing.pricing.strategy import PricingStrategy
        from billing.pricing.strategy import (
            calculate_run_cost,
            reset_pricing_strategy,
            set_pricing_strategy,
        )

        # 注入一个会抛异常的策略，验证 calculate_run_cost 捕获异常并返回 0。
        # PricingStrategy 现已声明 async preload 抽象方法，需一并实现以满足抽象。
        class _BoomStrategy(PricingStrategy):
            async def preload(self, model_ids: list[str]) -> None:  # noqa: ARG002
                return None

            def calculate_cost(self, **kwargs):  # noqa: ARG002
                raise RuntimeError("boom")

        reset_pricing_strategy()
        set_pricing_strategy(_BoomStrategy())

        try:
            # calculate_run_cost 内部会捕获异常并返回 0
            cost = calculate_run_cost(model_id="some-model", input_tokens=100)
            assert cost == 0.0
        finally:
            reset_pricing_strategy()
