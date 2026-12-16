# coding=utf-8
"""``QaAgentPricingStrategy`` 测试。

验证：
  - fixed / tiered 计费口径正确（直接断言期望费用，不再与本地策略对账）；
  - 未预热的 model_id ``calculate_cost`` 返回 0（default 兜底）；
  - TTL 过期后缓存失效，再次算费返回 0，重新 ``preload`` 后恢复；
  - ``get_llm_price`` 返回 None / 抛异常时记入 ``_failed``，再次 ``preload``
    不再发请求（mock 计数断言）；
  - ``set_pricing_strategy`` 注入后 ``get_pricing_strategy`` 返回注入实例，
    ``reset_pricing_strategy`` 后恢复为默认 ``QaAgentPricingStrategy`` 单例；
  - ``get_pricing_strategy`` 始终返回 ``QaAgentPricingStrategy``（本地策略已下线）。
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
    get_pricing_strategy,
    reset_pricing_strategy,
    set_pricing_strategy,
)


# ---------------------------------------------------------------------------
# mock WebApiClient
# ---------------------------------------------------------------------------


class _MockWebApiClient:
    """mock ``WebApiClient``，按 model_id 预设返回值并统计调用次数。

    - ``responses``: model_id -> LLMPrice | None（None 表示未匹配到模型）；
    - ``raises``: model_id -> Exception（抛异常模拟网络错误）；
    - ``call_count``: 各 model_id 的 ``get_llm_price`` 调用次数。
    """

    def __init__(
        self,
        responses: dict[str, LLMPrice | None] | None = None,
        raises: dict[str, Exception] | None = None,
    ):
        self._responses = responses or {}
        self._raises = raises or {}
        self.call_count: dict[str, int] = {}

    async def get_llm_price(self, model_name: str) -> LLMPrice | None:
        self.call_count[model_name] = self.call_count.get(model_name, 0) + 1
        if model_name in self._raises:
            raise self._raises[model_name]
        return self._responses.get(model_name)


def _fixed_llm_price() -> LLMPrice:
    """fixed 计费 mock 价格：input 1.0、output 2.0 元/百万 token。"""
    return LLMPrice(
        model_name="m-fixed",
        pricing=FixedLLMPrice(
            type="fixed",
            input_tokens=TokenPrice(weight=0.001),  # 千 token 0.001 → 1.0 元/百万
            output_tokens=TokenPrice(weight=0.002),  # → 2.0 元/百万
            cache_read_tokens=TokenPrice(weight=0.0001),
            cache_write_tokens=TokenPrice(weight=0.0002),
        ),
    )


def _tiered_llm_price() -> LLMPrice:
    """tiered 计费 mock 价格（prompt_tokens 口径，两档）。"""
    return LLMPrice(
        model_name="m-tiered",
        pricing=TieredLLMPrice(
            type="tiered",
            policy="prompt_tokens",
            tiers=[
                OneTierLLMPrice(
                    up_to=200000,
                    input_tokens=TokenPrice(weight=0.003),  # → 3.0
                    output_tokens=TokenPrice(weight=0.015),  # → 15.0
                    cache_read_tokens=TokenPrice(weight=0.0003),
                    cache_write_tokens=TokenPrice(weight=0.0003),
                ),
                OneTierLLMPrice(
                    up_to=None,
                    input_tokens=TokenPrice(weight=0.006),  # → 6.0
                    output_tokens=TokenPrice(weight=0.015),
                    cache_read_tokens=TokenPrice(weight=0.0006),
                    cache_write_tokens=TokenPrice(weight=0.0006),
                ),
            ],
        ),
    )


@pytest.fixture(autouse=True)
def _reset_strategy():
    """每个用例前后重置全局策略单例，避免相互污染。"""
    reset_pricing_strategy()
    yield
    reset_pricing_strategy()


# ---------------------------------------------------------------------------
# 算费正确性
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_fixed_pricing_calculation():
    """fixed 计费：input 减去 cache_read 后按 input 单价，其余各按其单价计费。

    mock 价格：input 1.0、output 2.0、cache_read 0.1、cache_write 0.2 元/百万 token。
    用量 input=1M(含 cache_read 0.1M)、output=0.5M、cache_read=0.1M、cache_write=0.05M：
      actual_input = 1M - 0.1M = 0.9M × 1.0 = 0.9
      output: 0.5M × 2.0 = 1.0
      cache_read: 0.1M × 0.1 = 0.01
      cache_write: 0.05M × 0.2 = 0.01
      total = 1.92
    """
    client = _MockWebApiClient(responses={"m-fixed": _fixed_llm_price()})
    strategy = QaAgentPricingStrategy(client=client)
    await strategy.preload(["m-fixed"])

    kwargs = dict(
        input_tokens=1_000_000,
        output_tokens=500_000,
        cache_read_tokens=100_000,
        cache_write_tokens=50_000,
        total_tokens=1_650_000,
    )
    assert strategy.calculate_cost("m-fixed", **kwargs) == pytest.approx(1.92)


@pytest.mark.asyncio
async def test_tiered_pricing_calculation():
    """tiered 计费（prompt_tokens 口径）：按 input 基准量选档，整段按该档单价计费。

    mock 价格两档：≤200k input 3.0/output 15.0/cache_read 0.3/cache_write 0.3；
    >200k input 6.0/output 15.0/cache_read 0.6/cache_write 0.6。
    """
    client = _MockWebApiClient(responses={"m-tiered": _tiered_llm_price()})
    strategy = QaAgentPricingStrategy(client=client)
    await strategy.preload(["m-tiered"])

    # input=150k 落入第一档（≤200k）
    # actual_input=130k×3.0/M=0.39；output 10k×15.0/M=0.15；cache_read 20k×0.3/M=0.006 → 0.546
    kwargs = dict(
        input_tokens=150_000,
        output_tokens=10_000,
        cache_read_tokens=20_000,
        cache_write_tokens=0,
        total_tokens=180_000,
    )
    assert strategy.calculate_cost("m-tiered", **kwargs) == pytest.approx(0.546)

    # input=300k 超过第一档，落入第二档
    # actual_input=280k×6.0/M=1.68；output 10k×15.0/M=0.15；cache_read 20k×0.6/M=0.012 → 1.842
    kwargs2 = dict(
        input_tokens=300_000,
        output_tokens=10_000,
        cache_read_tokens=20_000,
        cache_write_tokens=0,
        total_tokens=330_000,
    )
    assert strategy.calculate_cost("m-tiered", **kwargs2) == pytest.approx(1.842)


# ---------------------------------------------------------------------------
# 未命中兜底
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_unpreloaded_model_returns_zero():
    """未预热的 model_id 算费返回 0（default 兜底），且不触发网络请求。"""
    client = _MockWebApiClient(responses={"m-fixed": _fixed_llm_price()})
    strategy = QaAgentPricingStrategy(client=client)
    assert strategy.calculate_cost("m-fixed", input_tokens=1_000_000) == 0.0
    assert client.call_count.get("m-fixed", 0) == 0


def test_none_model_id_returns_zero():
    """model_id 为 None 直接返回 0。"""
    strategy = QaAgentPricingStrategy(client=_MockWebApiClient())
    assert strategy.calculate_cost(None, input_tokens=1_000_000) == 0.0


@pytest.mark.parametrize("model_id", ["unknown", "Unknown", "UNKNOWN", " unknown "])
def test_unknown_model_id_returns_zero(model_id):
    """model_id 为 "unknown" 占位值时直接返回 0，不触发拉取也不记 _failed。"""
    client = _MockWebApiClient()
    strategy = QaAgentPricingStrategy(client=client)
    assert strategy.calculate_cost(model_id, input_tokens=1_000_000) == 0.0
    assert model_id not in strategy._failed


@pytest.mark.asyncio
async def test_unknown_model_id_skips_preload():
    """preload 对 "unknown" 占位模型跳过拉取，避免无意义 I/O。"""
    fetched: list[str] = []

    class _RecordingClient(_MockWebApiClient):
        async def get_llm_price(self, model_name):  # type: ignore[override]
            fetched.append(model_name)
            return None

    strategy = QaAgentPricingStrategy(client=_RecordingClient())
    await strategy.preload(["unknown", "Unknown"])
    assert fetched == []


# ---------------------------------------------------------------------------
# TTL 过期
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_cache_expiry_returns_zero(monkeypatch):
    """缓存 TTL 过期后算费返回 0，重新 preload 后恢复。"""
    client = _MockWebApiClient(responses={"m-fixed": _fixed_llm_price()})
    strategy = QaAgentPricingStrategy(client=client)
    await strategy.preload(["m-fixed"])
    cost_before = strategy.calculate_cost("m-fixed", input_tokens=1_000_000, output_tokens=0)
    assert cost_before > 0

    # 模拟时间流逝超过 TTL：把已缓存条目的过期时间戳回拨到过去。
    expire_ts = strategy._cache["m-fixed"][0]
    strategy._cache["m-fixed"] = (expire_ts - 7200, strategy._cache["m-fixed"][1])

    assert strategy.calculate_cost("m-fixed", input_tokens=1_000_000) == 0.0

    # 重新 preload（缓存已过期，会重新拉取）
    await strategy.preload(["m-fixed"])
    assert strategy.calculate_cost("m-fixed", input_tokens=1_000_000) > 0
    assert client.call_count["m-fixed"] == 2


# ---------------------------------------------------------------------------
# 失败去重
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_none_response_marks_failed_and_dedupes():
    """get_llm_price 返回 None → 记 _failed，再次 preload 不再请求。"""
    client = _MockWebApiClient(responses={"m-missing": None})
    strategy = QaAgentPricingStrategy(client=client)
    await strategy.preload(["m-missing"])
    assert "m-missing" in strategy._failed
    assert strategy.calculate_cost("m-missing", input_tokens=1_000_000) == 0.0

    await strategy.preload(["m-missing"])  # 应跳过，不再请求
    assert client.call_count["m-missing"] == 1


@pytest.mark.asyncio
async def test_exception_marks_failed_and_dedupes():
    """get_llm_price 抛异常 → 记 _failed，再次 preload 不再请求。"""
    client = _MockWebApiClient(raises={"m-err": RuntimeError("boom")})
    strategy = QaAgentPricingStrategy(client=client)
    await strategy.preload(["m-err"])
    assert "m-err" in strategy._failed
    assert strategy.calculate_cost("m-err", input_tokens=1_000_000) == 0.0

    await strategy.preload(["m-err"])
    assert client.call_count["m-err"] == 1


@pytest.mark.asyncio
async def test_failed_model_silent_on_calculate(caplog):
    """已记 _failed 的模型算费时不重复打 WARNING。"""
    client = _MockWebApiClient(responses={"m-missing": None})
    strategy = QaAgentPricingStrategy(client=client)
    await strategy.preload(["m-missing"])

    import logging

    # 定价告警统一经 ``agno.utils.log`` 输出，日志名为 ``agno``（见 billing.pricing）。
    with caplog.at_level(logging.WARNING, logger="agno"):
        strategy.calculate_cost("m-missing", input_tokens=1_000_000)
    assert not any(
        "m-missing" in r.message and "未命中定价缓存" in r.message for r in caplog.records
    )


# ---------------------------------------------------------------------------
# 源数据键名归一化（cache_write_tokens_5m → cache_write_tokens）
# ---------------------------------------------------------------------------


def test_fixed_price_normalizes_cache_write_tokens_5m():
    """源数据用 cache_write_tokens_5m 时，FixedLLMPrice 归一化为 cache_write_tokens。"""
    data = {
        "type": "fixed",
        "input_tokens": {"weight": 0.001},
        "output_tokens": {"weight": 0.002},
        "cache_read_tokens": {"weight": 0.0001},
        "cache_write_tokens_5m": {"weight": 0.0002},
    }
    price = FixedLLMPrice.model_validate(data)
    assert price.cache_write_tokens == TokenPrice(weight=0.0002)


def test_tiered_price_normalizes_cache_write_tokens_5m():
    """源数据用 cache_write_tokens_5m 时，每档 OneTierLLMPrice 归一化为 cache_write_tokens。"""
    data = {
        "model_name": "m-tiered",
        "pricing": {
            "type": "tiered",
            "policy": "prompt_tokens",
            "tiers": [
                {
                    "up_to": 200000,
                    "input_tokens": {"weight": 0.003},
                    "output_tokens": {"weight": 0.015},
                    "cache_read_tokens": {"weight": 0.0003},
                    "cache_write_tokens_5m": {"weight": 0.0003},
                },
                {
                    "up_to": None,
                    "input_tokens": {"weight": 0.006},
                    "output_tokens": {"weight": 0.015},
                    "cache_read_tokens": {"weight": 0.0006},
                    "cache_write_tokens_5m": {"weight": 0.0006},
                },
            ],
        },
    }
    price = LLMPrice.model_validate(data)
    tiers = price.pricing.tiers
    assert tiers[0].cache_write_tokens == TokenPrice(weight=0.0003)
    assert tiers[1].cache_write_tokens == TokenPrice(weight=0.0006)


def test_cache_write_tokens_takes_precedence_over_5m():
    """同时存在两个 key 时，cache_write_tokens 优先，不被 5m 覆盖。"""
    data = {
        "type": "fixed",
        "input_tokens": {"weight": 0.001},
        "output_tokens": {"weight": 0.002},
        "cache_read_tokens": {"weight": 0.0001},
        "cache_write_tokens": {"weight": 0.0009},
        "cache_write_tokens_5m": {"weight": 0.0002},
    }
    price = FixedLLMPrice.model_validate(data)
    assert price.cache_write_tokens == TokenPrice(weight=0.0009)


# ---------------------------------------------------------------------------
# 策略工厂
# ---------------------------------------------------------------------------


def test_set_and_reset_pricing_strategy():
    """set_pricing_strategy 注入后 get_pricing_strategy 返回注入实例。"""
    injected = QaAgentPricingStrategy(client=_MockWebApiClient())
    set_pricing_strategy(injected)
    assert get_pricing_strategy() is injected

    reset_pricing_strategy()
    # 重置后回到默认单例，始终为 QaAgentPricingStrategy（本地策略已下线）
    assert isinstance(get_pricing_strategy(), QaAgentPricingStrategy)


def test_default_strategy_is_qa_agent(monkeypatch):
    """未设 TOKEN_PRICING_STRATEGY 时默认 QaAgentPricingStrategy。"""
    monkeypatch.delenv("TOKEN_PRICING_STRATEGY", raising=False)
    reset_pricing_strategy()
    assert isinstance(get_pricing_strategy(), QaAgentPricingStrategy)
    reset_pricing_strategy()


def test_strategy_env_var_ignored(monkeypatch):
    """TOKEN_PRICING_STRATEGY 已废弃，任意取值都不再切策略，统一 QaAgentPricingStrategy。"""
    monkeypatch.setenv("TOKEN_PRICING_STRATEGY", "local")
    reset_pricing_strategy()
    assert isinstance(get_pricing_strategy(), QaAgentPricingStrategy)
    reset_pricing_strategy()
