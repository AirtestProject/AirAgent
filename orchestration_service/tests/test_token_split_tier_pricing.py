# coding=utf-8
"""上游「按 token 类型 × 时段拆档」价格报文的解析与计费测试。

背景（真实线上报文，2026-09 抓取）：`/api/model-pricing` 对
`policy="daily_schedule_weekend"`（以及 `daily_schedule_multi_range`）返回的 tiers
**不是"一个档位带全套 token 单价"，而是按 (token 类型 × 星期/时段) 拆成多个档位**——
单个档位通常只定义一种 token 类型：

    stage 1~3  → 只有 input_tokens   （工作日高峰 / 工作日其余 / 周末）
    stage 4~6  → 只有 output_tokens
    stage 7~9  → 只有 cache_read_tokens

因此：
  - DTO 的各 token 字段必须可选（缺失 = 该档位不为该类型定价，而非价格为 0）；
  - 解析时必须**逐 token 类型建档**（只收录定义了该类型的档位），否则未定义的档位会以
    0 价混进候选列表并抢占首位命中，使该类型整体按 0 计费；
  - 计费时必须**逐 token 类型各自选档**（各类型档位列表长度/顺序可不同）。

覆盖：真实报文 DTO 校验、逐类型建档、工作日/周末/低谷三类时刻的算费（含 cache 抵扣）、
显式 0 价与"未定义"的语义区分、all-in-one 档位格式行为不变的回归。
"""

from __future__ import annotations

import asyncio
import os
import sys

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from webapi.models.pricing import LLMPrice
from billing.pricing.parser import parse_pricing_rule
from billing.pricing.calculator import calculate_cost_from_rule
from billing.pricing.strategy import (
    QaAgentPricingStrategy,
    reset_pricing_strategy,
    set_pricing_strategy,
)

_SH = ZoneInfo("Asia/Shanghai")
_MODEL = "deepseek-flash"

# 2026-08：17 日周一(1)、22 日周六(6)。
_MONDAY = 17
_SATURDAY = 22


def _epoch(day: int, hour: int, minute: int = 0) -> int:
    """Asia/Shanghai 钟面时间 → Unix 秒。"""
    return int(datetime(2026, 8, day, hour, minute, tzinfo=_SH).timestamp())


def _real_payload_item() -> dict:
    """线上 `/api/model-pricing` 返回的 daily_schedule_weekend 条目（压缩后的真实结构）。

    权重与线上一致：input 0.002/0.001/0.001、output 0.008/0.004/0.004、
    cache_read 4e-05/2e-05/2e-05（千 token 单价，×1000 后为元/百万 token）。
    """
    weekday_peak = [
        {"end": {"hour": 12, "minute": 0}, "start": {"hour": 9, "minute": 0}},
        {"end": {"hour": 18, "minute": 0}, "start": {"hour": 14, "minute": 0}},
    ]
    weekday_rest = [
        {"end": {"hour": 9, "minute": 0}, "start": {"hour": 0, "minute": 0}},
        {"end": {"hour": 14, "minute": 0}, "start": {"hour": 12, "minute": 0}},
        {"end": {"hour": 24, "minute": 0}, "start": {"hour": 18, "minute": 0}},
    ]
    all_day = [{"end": {"hour": 24, "minute": 0}, "start": {"hour": 0, "minute": 0}}]
    weekdays_1_5 = [1, 2, 3, 4, 5]
    weekend_6_7 = [6, 7]

    def tier(stage: int, ranges: list[dict], weekdays: list[int], field: str, weight: float) -> dict:
        return {
            "stage": stage,
            "ranges": ranges,
            "weekdays": weekdays,
            field: {"weight": weight},
        }

    return {
        "id": 32,
        "model_name": _MODEL,
        "pricing": {
            "type": "tiered",
            "policy": "daily_schedule_weekend",
            "tiers": [
                tier(1, weekday_peak, weekdays_1_5, "input_tokens", 0.002),
                tier(2, weekday_rest, weekdays_1_5, "input_tokens", 0.001),
                tier(3, all_day, weekend_6_7, "input_tokens", 0.001),
                tier(4, weekday_peak, weekdays_1_5, "output_tokens", 0.008),
                tier(5, weekday_rest, weekdays_1_5, "output_tokens", 0.004),
                tier(6, all_day, weekend_6_7, "output_tokens", 0.004),
                tier(7, weekday_peak, weekdays_1_5, "cache_read_tokens", 4e-05),
                tier(8, weekday_rest, weekdays_1_5, "cache_read_tokens", 2e-05),
                tier(9, all_day, weekend_6_7, "cache_read_tokens", 2e-05),
            ],
        },
        "is_active": True,
        "created_at": "2026-09-11T06:35:31.718548Z",
        "updated_at": "2026-09-24T03:28:05.180608Z",
        "deleted": False,
        "created_by": None,
    }


class _MockWebApiClient:
    """mock WebApiClient，按 model_id 预设返回值。"""

    def __init__(self, responses: dict[str, LLMPrice | None] | None = None):
        self._responses = responses or {}

    async def get_llm_price(self, model_name: str) -> LLMPrice | None:
        return self._responses.get(model_name)


@pytest.fixture
def real_payload_strategy():
    """注入由真实报文构建的价格（含 DTO 校验 + preload）。"""
    price = LLMPrice.model_validate(_real_payload_item())
    strategy = QaAgentPricingStrategy(
        client=_MockWebApiClient(responses={_MODEL: price})
    )
    asyncio.run(strategy.preload([_MODEL]))
    set_pricing_strategy(strategy)
    yield strategy
    reset_pricing_strategy()


class TestRealPayloadDtoAndParsing:
    def test_real_payload_passes_dto_validation(self, real_payload_strategy):
        """真实报文必须能通过 DTO 校验（各 token 字段可缺失、多余字段被忽略）。"""
        # fixture 内已完成 model_validate + preload；未抛异常即通过，且不应落入失败集合。
        assert _MODEL not in real_payload_strategy._failed
        assert real_payload_strategy._get_rule(_MODEL) is not None

    def test_tiers_are_built_per_token_type(self):
        """逐 token 类型建档：各类型只收录为它定义了价格的档位。"""
        rule = parse_pricing_rule(LLMPrice.model_validate(_real_payload_item()).to_pricing_entry())
        assert [t.price_per_million for t in rule.input_tokens.tiers] == [2.0, 1.0, 1.0]
        assert [t.price_per_million for t in rule.output_tokens.tiers] == [8.0, 4.0, 4.0]
        assert [t.price_per_million for t in rule.cache_read_tokens.tiers] == [0.04, 0.02, 0.02]
        # 报文未定义 cache_write / reasoning → 不建档（计费 0），而不是 0 价档位
        assert rule.cache_write_tokens.tiers == []
        assert rule.reasoning_tokens.tiers == []

    def test_weekday_and_weekend_schedules_are_preserved(self):
        """各类型的档位保留自己的星期与时间窗条件。"""
        rule = parse_pricing_rule(LLMPrice.model_validate(_real_payload_item()).to_pricing_entry())
        input_tiers = rule.input_tokens.tiers
        assert [t.weekdays for t in input_tiers] == [[1, 2, 3, 4, 5], [1, 2, 3, 4, 5], [6, 7]]
        assert input_tiers[0].ranges[0].to_minutes() == (9 * 60, 12 * 60)
        assert input_tiers[2].ranges[0].to_minutes() == (0, 24 * 60)
        output_tiers = rule.output_tokens.tiers
        assert [t.weekdays for t in output_tiers] == [[1, 2, 3, 4, 5], [1, 2, 3, 4, 5], [6, 7]]


class TestRealPayloadCosting:
    """算费：input 按 input 档、output 按 output 档、cache_read 按 cache 档各自选档。

    统一用量：input_tokens=100k（其中 cache_read 20k）、output_tokens=50k。
    抵扣后计费 input = 100k - 20k = 80k。
    """

    _USAGE = dict(input_tokens=100_000, output_tokens=50_000, cache_read_tokens=20_000, total_tokens=150_000)

    def test_weekday_peak(self, real_payload_strategy):
        """工作日 10:00 高峰档：80k×2.0/M + 50k×8.0/M + 20k×0.04/M = 0.5608。"""
        cost = real_payload_strategy.calculate_cost(
            model_id=_MODEL, **self._USAGE, request_time=_epoch(_MONDAY, 10, 0)
        )
        assert cost == pytest.approx(0.5608)

    def test_weekday_off_peak(self, real_payload_strategy):
        """工作日 13:00 低谷档：80k×1.0/M + 50k×4.0/M + 20k×0.02/M = 0.2804。"""
        cost = real_payload_strategy.calculate_cost(
            model_id=_MODEL, **self._USAGE, request_time=_epoch(_MONDAY, 13, 0)
        )
        assert cost == pytest.approx(0.2804)

    def test_weekend_all_day(self, real_payload_strategy):
        """周六 10:00 周末档：80k×1.0/M + 50k×4.0/M + 20k×0.02/M = 0.2804。"""
        cost = real_payload_strategy.calculate_cost(
            model_id=_MODEL, **self._USAGE, request_time=_epoch(_SATURDAY, 10, 0)
        )
        assert cost == pytest.approx(0.2804)

    def test_output_is_not_billed_at_zero(self, real_payload_strategy):
        """回归：output / cache_read 必须各自取到自己的档位，不得按 0 计费。

        修复前实现用 input 的选档下标去取 output 的档位列表（该列表把未定义 output 的
        stage1~3 也建成 0 价档位），工作日 10:00 会算成 0.16（output 与 cache_read 全为 0）。
        """
        cost = real_payload_strategy.calculate_cost(
            model_id=_MODEL, **self._USAGE, request_time=_epoch(_MONDAY, 10, 0)
        )
        # 仅 output 一项就应计 50k×8.0/M = 0.40
        assert cost > 0.40
        assert cost != pytest.approx(0.16)

    def test_cache_read_is_deducted_from_input(self, real_payload_strategy):
        """cache_read 从 input 中抵扣，只按 cache 单价计一次。"""
        with_cache = real_payload_strategy.calculate_cost(
            model_id=_MODEL,
            input_tokens=100_000,
            output_tokens=0,
            cache_read_tokens=20_000,
            total_tokens=100_000,
            request_time=_epoch(_MONDAY, 10, 0),
        )
        # 80k×2.0/M + 20k×0.04/M = 0.16 + 0.0008
        assert with_cache == pytest.approx(0.1608)

    def test_weekend_input_uses_weekend_tier_not_weekday(self, real_payload_strategy):
        """同一钟面时刻因星期不同取到不同档位（周一 2.0/M vs 周六 1.0/M）。"""
        monday = real_payload_strategy.calculate_cost(
            model_id=_MODEL, input_tokens=100_000, total_tokens=100_000,
            request_time=_epoch(_MONDAY, 10, 0),
        )
        saturday = real_payload_strategy.calculate_cost(
            model_id=_MODEL, input_tokens=100_000, total_tokens=100_000,
            request_time=_epoch(_SATURDAY, 10, 0),
        )
        assert monday == pytest.approx(0.20)
        assert saturday == pytest.approx(0.10)


class TestSplitTierSemantics:
    def test_explicit_zero_price_differs_from_undefined(self):
        """显式 0 价与"未定义该 token 类型"语义不同：显式 0 会命中并计 0。

        上游若真的为某类型在某档位给出 0 价（如免费时段），那是"该档位该类型为 0"，
        会参与选档；而字段缺失表示该档位不为该类型定价，不进入候选列表。
        """
        entry = {
            "type": "tiered",
            "policy": "daily_schedule_weekend",
            "tiers": [
                {
                    "stage": 1,
                    "weekdays": [1],
                    "ranges": [{"start": {"hour": 0, "minute": 0}, "end": {"hour": 24, "minute": 0}}],
                    "input_tokens": {"price_per_million": 5.0},
                    "output_tokens": {"price_per_million": 0.0},  # 显式 0
                },
                {
                    "stage": 2,
                    "weekdays": [6, 7],
                    "ranges": [{"start": {"hour": 0, "minute": 0}, "end": {"hour": 24, "minute": 0}}],
                    "input_tokens": {"price_per_million": 1.0},
                    "output_tokens": {"price_per_million": 2.0},
                },
            ],
        }
        rule = parse_pricing_rule(entry)
        # 显式 0 价 → 该类型有 2 个档位（含 0 价档）
        assert [t.price_per_million for t in rule.output_tokens.tiers] == [0.0, 2.0]
        cost = calculate_cost_from_rule(
            rule,
            input_tokens=100_000,
            output_tokens=100_000,
            total_tokens=200_000,
            request_time=_epoch(_MONDAY, 10, 0),
        )
        assert cost == pytest.approx(0.50)  # input 5.0/M 计 0.5 + output 显式 0 计 0

    def test_multi_range_split_payload_also_selects_per_token_type(self):
        """既有多时段 policy 的拆档报文同样逐类型选档（本修复不限新 policy）。"""
        entry = {
            "type": "tiered",
            "policy": "daily_schedule_multi_range",
            "tiers": [
                {
                    "stage": 1,
                    "ranges": [{"start": {"hour": 9, "minute": 0}, "end": {"hour": 18, "minute": 0}}],
                    "input_tokens": {"price_per_million": 3.0},
                },
                {
                    "stage": 2,
                    "ranges": [{"start": {"hour": 18, "minute": 0}, "end": {"hour": 9, "minute": 0}}],
                    "input_tokens": {"price_per_million": 1.0},
                },
                {
                    "stage": 3,
                    "ranges": [{"start": {"hour": 9, "minute": 0}, "end": {"hour": 18, "minute": 0}}],
                    "output_tokens": {"price_per_million": 9.0},
                },
                {
                    "stage": 4,
                    "ranges": [{"start": {"hour": 18, "minute": 0}, "end": {"hour": 9, "minute": 0}}],
                    "output_tokens": {"price_per_million": 3.0},
                },
            ],
        }
        rule = parse_pricing_rule(entry)
        assert [t.price_per_million for t in rule.input_tokens.tiers] == [3.0, 1.0]
        assert [t.price_per_million for t in rule.output_tokens.tiers] == [9.0, 3.0]
        # 10:00 高峰：input 3.0/M、output 9.0/M
        assert calculate_cost_from_rule(
            rule, input_tokens=100_000, output_tokens=100_000, total_tokens=200_000,
            request_time=_epoch(_MONDAY, 10, 0),
        ) == pytest.approx(1.2)
        # 20:00 低谷：input 1.0/M、output 3.0/M
        assert calculate_cost_from_rule(
            rule, input_tokens=100_000, output_tokens=100_000, total_tokens=200_000,
            request_time=_epoch(_MONDAY, 20, 0),
        ) == pytest.approx(0.4)

    def test_all_in_one_tier_format_behaviour_unchanged(self):
        """all-in-one 档位格式（每档带全套 token 单价）行为与改动前一致。"""
        entry = {
            "type": "tiered",
            "policy": "daily_schedule_weekend",
            "tiers": [
                {
                    "stage": 1,
                    "weekdays": [1, 2, 3, 4, 5],
                    "ranges": [{"start": {"hour": 0, "minute": 0}, "end": {"hour": 24, "minute": 0}}],
                    "input_tokens": {"price_per_million": 3.0},
                    "output_tokens": {"price_per_million": 9.0},
                    "cache_read_tokens": {"price_per_million": 0.1},
                },
                {
                    "stage": 2,
                    "weekdays": [6, 7],
                    "ranges": [{"start": {"hour": 0, "minute": 0}, "end": {"hour": 24, "minute": 0}}],
                    "input_tokens": {"price_per_million": 1.0},
                    "output_tokens": {"price_per_million": 3.0},
                    "cache_read_tokens": {"price_per_million": 0.05},
                },
            ],
        }
        rule = parse_pricing_rule(entry)
        # 各类型档位列表一致（长度/顺序相同），逐类型选档得到相同下标
        assert len(rule.input_tokens.tiers) == len(rule.output_tokens.tiers) == 2
        assert calculate_cost_from_rule(
            rule, input_tokens=100_000, output_tokens=100_000, total_tokens=200_000,
            request_time=_epoch(_MONDAY, 10, 0),
        ) == pytest.approx(1.2)  # 3.0 + 9.0 = 12.0/M × 0.1M
        assert calculate_cost_from_rule(
            rule, input_tokens=100_000, output_tokens=100_000, total_tokens=200_000,
            request_time=_epoch(_SATURDAY, 10, 0),
        ) == pytest.approx(0.4)  # 1.0 + 3.0 = 4.0/M × 0.1M
