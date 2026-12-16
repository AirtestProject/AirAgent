# coding=utf-8
"""星期+时段计费（``daily_schedule_weekend``）测试。

与既有 ``daily_schedule_multi_range``（仅按请求时刻选档）相对，本 policy 的档位由
"星期几 + 每日钟面时间窗"**共同**决定：

  - 解析：policy 透传、上游 stage 顺序保留、``ranges`` → 分钟制、``weekdays`` → ISO 星期；
  - 选档：同一钟面时刻在不同星期几落到不同档位；星期命中但时刻不命中不算命中；
    ``weekdays`` 为空表示不受星期限制；跨午夜时间窗与左闭右开边界；
  - 兜底：请求时间缺失、星期与时刻均未命中任何档位时回退末档；
  - 正交性：``daily_schedule_multi_range`` 与按 token 量选档的既有口径不受影响。

价格来源统一为 ``QaAgentPricingStrategy``（mock ``WebApiClient`` 注入价格）。
"""

from __future__ import annotations

import asyncio
import os
import sys

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import pytest

from webapi.models import (
    LLMPrice,
    OneTierLLMPrice,
    TieredLLMPrice,
    TimePointLLMPrice,
    TimeRangeLLMPrice,
    TokenPrice,
)
from billing.pricing.strategy import (
    QaAgentPricingStrategy,
    reset_pricing_strategy,
    set_pricing_strategy,
)

_SH = ZoneInfo("Asia/Shanghai")
_WEEKEND_MODEL = "weekend-llm-1"

# 测试用日期（2026-08）：17 日周一(1)、19 日周三(3)、22 日周六(6)、23 日周日(7)。
_MONDAY = 17
_WEDNESDAY = 19
_SATURDAY = 22
_SUNDAY = 23


def _epoch(day: int, hour: int, minute: int = 0) -> int:
    """把 2026-08 指定日期的 Asia/Shanghai 钟面时间换算为 Unix 秒。"""
    return int(datetime(2026, 8, day, hour, minute, tzinfo=_SH).timestamp())


def _epoch_utc(year: int, month: int, day: int, hour: int, minute: int = 0) -> int:
    """把 UTC 钟面时间换算为 Unix 秒（用于验证按上海本地时间取星期）。"""
    return int(datetime(year, month, day, hour, minute, tzinfo=timezone.utc).timestamp())


def _spy_warnings(monkeypatch) -> list[str]:
    """把计费模块的 ``log_warning`` 替换为记录器，返回记录列表（断言告警用）。

    计费模块经 agno 的 ``log_warning`` 输出，绕过 monkeypatch 模块属性比依赖日志
    后端的捕获更稳定。
    """
    from billing.pricing import calculator as calc_mod
    from billing.pricing import parser as parser_mod

    messages: list[str] = []
    sink = lambda msg, *args, **kwargs: messages.append(str(msg))  # noqa: E731
    monkeypatch.setattr(calc_mod, "log_warning", sink)
    monkeypatch.setattr(parser_mod, "log_warning", sink)
    return messages



def _full_day() -> list[TimeRangeLLMPrice]:
    """覆盖全天的单个时间窗 ``[00:00, 24:00)``。"""
    return [
        TimeRangeLLMPrice(
            start=TimePointLLMPrice(hour=0, minute=0),
            end=TimePointLLMPrice(hour=24, minute=0),
        )
    ]


def _weekend_price(model: str = _WEEKEND_MODEL) -> LLMPrice:
    """星期+时段化 mock 价格。

    stage1 工作日高峰（1~5 的 09:00-12:00 / 14:00-18:00，input 3.0）；
    stage2 工作日低谷（1~5 的其余时段，input 1.5）；
    stage3 周末全天（6~7，input 0.5）。

    同一天 10:00 在工作日与周末落到不同档位，用于验证星期维度确实参与选档。
    """
    return LLMPrice(
        model_name=model,
        pricing=TieredLLMPrice(
            type="tiered",
            policy="daily_schedule_weekend",
            tiers=[
                OneTierLLMPrice(
                    stage=1,
                    weekdays=[1, 2, 3, 4, 5],
                    ranges=[
                        TimeRangeLLMPrice(
                            start=TimePointLLMPrice(hour=9, minute=0),
                            end=TimePointLLMPrice(hour=12, minute=0),
                        ),
                        TimeRangeLLMPrice(
                            start=TimePointLLMPrice(hour=14, minute=0),
                            end=TimePointLLMPrice(hour=18, minute=0),
                        ),
                    ],
                    input_tokens=TokenPrice(weight=0.003),  # → 3.0
                    output_tokens=TokenPrice(weight=0.009),  # → 9.0
                    cache_read_tokens=TokenPrice(weight=0.0001),  # → 0.1
                ),
                OneTierLLMPrice(
                    stage=2,
                    weekdays=[1, 2, 3, 4, 5],
                    ranges=[
                        TimeRangeLLMPrice(
                            start=TimePointLLMPrice(hour=0, minute=0),
                            end=TimePointLLMPrice(hour=9, minute=0),
                        ),
                        TimeRangeLLMPrice(
                            start=TimePointLLMPrice(hour=12, minute=0),
                            end=TimePointLLMPrice(hour=14, minute=0),
                        ),
                        TimeRangeLLMPrice(
                            start=TimePointLLMPrice(hour=18, minute=0),
                            end=TimePointLLMPrice(hour=24, minute=0),
                        ),
                    ],
                    input_tokens=TokenPrice(weight=0.0015),  # → 1.5
                    output_tokens=TokenPrice(weight=0.0045),  # → 4.5
                    cache_read_tokens=TokenPrice(weight=0.00005),  # → 0.05
                ),
                OneTierLLMPrice(
                    stage=3,
                    weekdays=[6, 7],
                    ranges=_full_day(),
                    input_tokens=TokenPrice(weight=0.0005),  # → 0.5
                    output_tokens=TokenPrice(weight=0.0015),  # → 1.5
                    cache_read_tokens=TokenPrice(weight=0.00002),  # → 0.02
                ),
            ],
        ),
    )


class _MockWebApiClient:
    """mock ``WebApiClient``，按 model_id 预设返回值。"""

    def __init__(self, responses: dict[str, LLMPrice | None] | None = None):
        self._responses = responses or {}

    async def get_llm_price(self, model_name: str) -> LLMPrice | None:
        return self._responses.get(model_name)


@pytest.fixture
def weekend_strategy():
    """注入预填充缓存的 QaAgentPricingStrategy（星期+时段化价格已 preload）。"""
    strategy = QaAgentPricingStrategy(
        client=_MockWebApiClient(responses={_WEEKEND_MODEL: _weekend_price()})
    )
    asyncio.run(strategy.preload([_WEEKEND_MODEL]))
    set_pricing_strategy(strategy)
    yield strategy
    reset_pricing_strategy()


# ---------------------------------------------------------------------------
# 解析：policy / ranges / weekdays
# ---------------------------------------------------------------------------


class TestParseWeekendTieredPricing:
    def test_parse_weekend_entry(self):
        """合法条目：policy 透传、档位顺序保留、ranges 转分钟制、weekdays 解析。"""
        from billing.pricing.models import TieredPricing
        from billing.pricing.parser import parse_pricing_rule

        rule = parse_pricing_rule(_weekend_price().to_pricing_entry())
        assert isinstance(rule.input_tokens, TieredPricing)
        assert rule.input_tokens.policy == "daily_schedule_weekend"
        tiers = rule.input_tokens.tiers
        assert len(tiers) == 3
        assert tiers[0].weekdays == [1, 2, 3, 4, 5]
        assert tiers[0].price_per_million == 3.0
        assert tiers[0].ranges[0].to_minutes() == (9 * 60, 12 * 60)
        assert tiers[1].weekdays == [1, 2, 3, 4, 5]
        assert tiers[1].price_per_million == 1.5
        assert tiers[2].weekdays == [6, 7]
        assert tiers[2].price_per_million == 0.5
        assert tiers[2].ranges[0].to_minutes() == (0, 1440)
        # 各 token 类型共享同一档位结构（含 weekdays）。
        assert rule.output_tokens.tiers[2].weekdays == [6, 7]
        assert rule.output_tokens.tiers[2].price_per_million == 1.5

    def test_parse_weekdays_filters_invalid_and_dedupes(self):
        """非法取值（越界/不可解析/布尔）跳过，重复取值去重且保留顺序。"""
        from billing.pricing.parser import _parse_weekdays

        assert _parse_weekdays([0, 1, 7, 8, "3", "x", None, True, 1, 6]) == [1, 7, 3, 6]
        assert _parse_weekdays("1,2") == []
        assert _parse_weekdays(None) == []

    def test_parse_weekdays_rejects_non_integer_float(self):
        """浮点仅在为整数值时接受：1.0 → 1，1.9 / "3.5" 不可解释为星期，跳过。"""
        from billing.pricing.parser import _parse_weekdays

        assert _parse_weekdays([1.9, 2.0, "3.5", 6.0]) == [2, 6]

    def test_parse_weekdays_missing_means_no_weekday_limit(self):
        """缺失 weekdays → 空列表（不受星期限制）。"""
        from billing.pricing.models import TieredPricing
        from billing.pricing.parser import parse_pricing_rule

        entry = {
            "type": "tiered",
            "policy": "daily_schedule_weekend",
            "tiers": [
                {
                    "stage": 1,
                    "ranges": [
                        {"start": {"hour": 0, "minute": 0}, "end": {"hour": 24, "minute": 0}}
                    ],
                    "input_tokens": {"price_per_million": 2.0},
                    "output_tokens": {"price_per_million": 4.0},
                }
            ],
        }
        rule = parse_pricing_rule(entry)
        assert isinstance(rule.input_tokens, TieredPricing)
        assert rule.input_tokens.tiers[0].weekdays == []

    def test_parse_missing_cache_fields_default_zero(self):
        """档位未定义的 token 类型不建档（无档位），该类型按 0 计价。

        上游按「token 类型 × 星期/时段」拆档：某档位不定义某 token 类型时，若仍为其
        生成一个 0 价档位，会抢占该类型的首位命中并使其整体按 0 计费。
        """
        from billing.pricing.parser import parse_pricing_rule
        from billing.pricing.calculator import calculate_cost_from_rule

        entry = {
            "type": "tiered",
            "policy": "daily_schedule_weekend",
            "tiers": [
                {
                    "stage": 1,
                    "weekdays": [6, 7],
                    "ranges": [
                        {"start": {"hour": 0, "minute": 0}, "end": {"hour": 24, "minute": 0}}
                    ],
                    "input_tokens": {"price_per_million": 2.0},
                    "output_tokens": {"price_per_million": 4.0},
                }
            ],
        }
        rule = parse_pricing_rule(entry)
        assert rule.cache_write_tokens.tiers == []
        assert rule.reasoning_tokens.tiers == []
        base_cost = calculate_cost_from_rule(
            rule, input_tokens=100_000, request_time=_epoch(_SATURDAY, 10, 0)
        )
        with_cost = calculate_cost_from_rule(
            rule,
            input_tokens=100_000,
            cache_write_tokens=100_000,
            reasoning_tokens=100_000,
            request_time=_epoch(_SATURDAY, 10, 0),
        )
        assert with_cost == pytest.approx(base_cost)

    def test_to_pricing_entry_passes_weekdays_through(self):
        """``to_pricing_entry`` 透传 weekdays，round-trip 后仍可解析。"""
        from billing.pricing.parser import parse_pricing_rule

        entry = _weekend_price().to_pricing_entry()
        assert entry["policy"] == "daily_schedule_weekend"
        assert entry["tiers"][0]["weekdays"] == [1, 2, 3, 4, 5]
        assert entry["tiers"][2]["ranges"] == [
            {"start": {"hour": 0, "minute": 0}, "end": {"hour": 24, "minute": 0}}
        ]
        rule = parse_pricing_rule(entry)
        assert rule.input_tokens.tiers[2].weekdays == [6, 7]

    def test_weekdays_ignored_under_multi_range_policy(self):
        """``daily_schedule_multi_range`` 即使条目带 weekdays 也不解析（保持旧口径）。"""
        from billing.pricing.parser import parse_pricing_rule

        entry = _weekend_price().to_pricing_entry()
        entry["policy"] = "daily_schedule_multi_range"
        rule = parse_pricing_rule(entry)
        assert rule.input_tokens.policy == "daily_schedule_multi_range"
        assert all(t.weekdays == [] for t in rule.input_tokens.tiers)

    def test_dto_layer_strictness_on_weekdays_type(self):
        """DTO 层放行越界整数（由解析层丢弃），非数字类型则整体不合法。"""
        from pydantic import ValidationError

        from billing.pricing.parser import parse_pricing_rule

        price = _weekend_price()
        price.pricing.tiers[0].weekdays = [0, 1, 8]
        rule = parse_pricing_rule(price.to_pricing_entry())
        assert rule.input_tokens.tiers[0].weekdays == [1]

        with pytest.raises(ValidationError):
            OneTierLLMPrice(
                stage=1,
                ranges=_full_day(),
                weekdays=["x"],
                input_tokens=TokenPrice(weight=0.001),
                output_tokens=TokenPrice(weight=0.002),
                cache_read_tokens=TokenPrice(weight=0.0001),
            )


# ---------------------------------------------------------------------------
# 按请求时间换算星期与分钟数
# ---------------------------------------------------------------------------


class TestRequestTimeConversion:
    def test_weekday_and_minutes(self):
        """ISO 星期（1=周一 ~ 7=周日）与当日分钟数换算正确。"""
        from billing.time import request_time_weekday_and_minutes

        assert request_time_weekday_and_minutes(_epoch(_MONDAY, 10, 0)) == (1, 600)
        assert request_time_weekday_and_minutes(_epoch(_WEDNESDAY, 0, 0)) == (3, 0)
        assert request_time_weekday_and_minutes(_epoch(_SATURDAY, 23, 59)) == (6, 1439)
        assert request_time_weekday_and_minutes(_epoch(_SUNDAY, 12, 30)) == (7, 750)


# ---------------------------------------------------------------------------
# 选档与计费
# ---------------------------------------------------------------------------


class TestWeekendSelectionAndPricing:
    def test_weekday_peak_cost(self, weekend_strategy):
        """周一 10:00 → 工作日高峰档（input 3.0/M）。"""
        cost = weekend_strategy.calculate_cost(
            model_id=_WEEKEND_MODEL,
            input_tokens=100_000,
            output_tokens=0,
            total_tokens=100_000,
            request_time=_epoch(_MONDAY, 10, 0),
        )
        assert cost == pytest.approx(0.30)

    def test_weekday_off_peak_cost(self, weekend_strategy):
        """周一 13:00 → 工作日低谷档（input 1.5/M）。"""
        cost = weekend_strategy.calculate_cost(
            model_id=_WEEKEND_MODEL,
            input_tokens=100_000,
            output_tokens=0,
            total_tokens=100_000,
            request_time=_epoch(_MONDAY, 13, 0),
        )
        assert cost == pytest.approx(0.15)

    def test_same_clock_time_differs_by_weekday(self, weekend_strategy):
        """同一钟面时刻 10:00：周一走高峰档、周六走周末档（星期维度生效）。"""
        weekday_cost = weekend_strategy.calculate_cost(
            model_id=_WEEKEND_MODEL,
            input_tokens=100_000,
            output_tokens=0,
            total_tokens=100_000,
            request_time=_epoch(_MONDAY, 10, 0),
        )
        saturday_cost = weekend_strategy.calculate_cost(
            model_id=_WEEKEND_MODEL,
            input_tokens=100_000,
            output_tokens=0,
            total_tokens=100_000,
            request_time=_epoch(_SATURDAY, 10, 0),
        )
        sunday_cost = weekend_strategy.calculate_cost(
            model_id=_WEEKEND_MODEL,
            input_tokens=100_000,
            output_tokens=0,
            total_tokens=100_000,
            request_time=_epoch(_SUNDAY, 10, 0),
        )
        assert weekday_cost == pytest.approx(0.30)  # 工作日高峰 3.0/M
        assert saturday_cost == pytest.approx(0.05)  # 周末全天 0.5/M
        assert sunday_cost == pytest.approx(0.05)
        assert weekday_cost != saturday_cost

    def test_output_tokens_use_selected_stage_price(self, weekend_strategy):
        """选中档位后各 token 类型按该档位单价计费（整段定价）。"""
        # 周六：100k input × 0.5/M = 0.05；50k output × 1.5/M = 0.075 → 0.125
        cost = weekend_strategy.calculate_cost(
            model_id=_WEEKEND_MODEL,
            input_tokens=100_000,
            output_tokens=50_000,
            total_tokens=150_000,
            request_time=_epoch(_SATURDAY, 15, 0),
        )
        assert cost == pytest.approx(0.125)

    def test_left_closed_right_open_boundary_on_weekday(self, weekend_strategy):
        """左闭右开：周三恰 12:00 不命中高峰 [09:00,12:00)，落工作日低谷。"""
        cost = weekend_strategy.calculate_cost(
            model_id=_WEEKEND_MODEL,
            input_tokens=100_000,
            output_tokens=0,
            total_tokens=100_000,
            request_time=_epoch(_WEDNESDAY, 12, 0),
        )
        assert cost == pytest.approx(0.15)  # 1.5/M

    def test_weekday_hit_but_time_miss_falls_back(self, weekend_strategy):
        """星期命中但时刻不落在该档位时间窗时不算命中，回退末档（周末档）。"""
        from billing.pricing.parser import parse_pricing_rule
        from billing.pricing.calculator import _select_stage_index_by_weekday_and_time

        # 仅保留"工作日 09:00-12:00"一档：周一 13:00 星期命中、时刻不命中。
        entry = {
            "type": "tiered",
            "policy": "daily_schedule_weekend",
            "tiers": [
                {
                    "stage": 1,
                    "weekdays": [1, 2, 3, 4, 5],
                    "ranges": [
                        {"start": {"hour": 9, "minute": 0}, "end": {"hour": 12, "minute": 0}}
                    ],
                    "input_tokens": {"price_per_million": 3.0},
                    "output_tokens": {"price_per_million": 0},
                },
                {
                    "stage": 2,
                    "weekdays": [6, 7],
                    "ranges": [
                        {"start": {"hour": 0, "minute": 0}, "end": {"hour": 24, "minute": 0}}
                    ],
                    "input_tokens": {"price_per_million": 0.5},
                    "output_tokens": {"price_per_million": 0},
                },
            ],
        }
        tiers = parse_pricing_rule(entry).input_tokens.tiers
        # 周一 10:00：星期与时刻同时命中 stage1
        assert (
            tiers[_select_stage_index_by_weekday_and_time(tiers, _epoch(_MONDAY, 10, 0))]
            .price_per_million
            == 3.0
        )
        # 周一 13:00：星期命中 stage1 但时刻不命中，且 stage2 星期不命中 → 回退末档 stage2
        assert (
            tiers[_select_stage_index_by_weekday_and_time(tiers, _epoch(_MONDAY, 13, 0))]
            .price_per_million
            == 0.5
        )
        # 周六 10:00：stage1 星期不命中 → 命中 stage2
        assert (
            tiers[_select_stage_index_by_weekday_and_time(tiers, _epoch(_SATURDAY, 10, 0))]
            .price_per_million
            == 0.5
        )

    def test_empty_weekdays_matches_any_weekday(self):
        """``weekdays`` 为空的档位不受星期限制，按上游顺序先命中。"""
        from billing.pricing.parser import parse_pricing_rule
        from billing.pricing.calculator import _select_stage_index_by_weekday_and_time

        entry = {
            "type": "tiered",
            "policy": "daily_schedule_weekend",
            "tiers": [
                {
                    "stage": 1,
                    "ranges": [
                        {"start": {"hour": 0, "minute": 0}, "end": {"hour": 24, "minute": 0}}
                    ],
                    "input_tokens": {"price_per_million": 2.0},
                    "output_tokens": {"price_per_million": 0},
                },
                {
                    "stage": 2,
                    "weekdays": [6, 7],
                    "ranges": [
                        {"start": {"hour": 0, "minute": 0}, "end": {"hour": 24, "minute": 0}}
                    ],
                    "input_tokens": {"price_per_million": 0.5},
                    "output_tokens": {"price_per_million": 0},
                },
            ],
        }
        tiers = parse_pricing_rule(entry).input_tokens.tiers
        for day in (_MONDAY, _WEDNESDAY, _SATURDAY, _SUNDAY):
            assert _select_stage_index_by_weekday_and_time(tiers, _epoch(day, 10, 0)) == 0

    def test_cross_midnight_window_with_weekday_condition(self):
        """跨午夜窗口 [22:00, 08:00) + 周末：周六 23:00 与周日 03:00 命中，周一 03:00 不命中。"""
        from billing.pricing.parser import parse_pricing_rule
        from billing.pricing.calculator import _select_stage_index_by_weekday_and_time

        entry = {
            "type": "tiered",
            "policy": "daily_schedule_weekend",
            "tiers": [
                {
                    "stage": 1,
                    "weekdays": [6, 7],
                    "ranges": [
                        {"start": {"hour": 22, "minute": 0}, "end": {"hour": 8, "minute": 0}}
                    ],
                    "input_tokens": {"price_per_million": 0.5},
                    "output_tokens": {"price_per_million": 0},
                },
                {
                    "stage": 2,
                    "ranges": [
                        {"start": {"hour": 0, "minute": 0}, "end": {"hour": 24, "minute": 0}}
                    ],
                    "input_tokens": {"price_per_million": 3.0},
                    "output_tokens": {"price_per_million": 0},
                },
            ],
        }
        tiers = parse_pricing_rule(entry).input_tokens.tiers
        # 周六 23:00（星期 6 命中 + t=1380 >= 1320）
        assert _select_stage_index_by_weekday_and_time(tiers, _epoch(_SATURDAY, 23, 0)) == 0
        # 周日 03:00（星期 7 命中 + t=180 < 480）
        assert _select_stage_index_by_weekday_and_time(tiers, _epoch(_SUNDAY, 3, 0)) == 0
        # 周一 03:00（星期 1 不在 [6,7] → 不命中，回退末档）
        assert _select_stage_index_by_weekday_and_time(tiers, _epoch(_MONDAY, 3, 0)) == 1

    def test_missing_request_time_falls_back_last_stage(self, weekend_strategy):
        """request_time=None → 回退末档（周末档 0.5/M），不抛异常。"""
        cost = weekend_strategy.calculate_cost(
            model_id=_WEEKEND_MODEL,
            input_tokens=100_000,
            output_tokens=0,
            total_tokens=100_000,
            request_time=None,
        )
        assert cost == pytest.approx(0.05)

    def test_datetime_request_time_accepted(self, weekend_strategy):
        """``request_time`` 传 aware datetime 时同样按星期与时刻选档。"""
        cost = weekend_strategy.calculate_cost(
            model_id=_WEEKEND_MODEL,
            input_tokens=100_000,
            output_tokens=0,
            total_tokens=100_000,
            request_time=datetime(2026, 8, _SATURDAY, 10, 0, tzinfo=_SH),
        )
        assert cost == pytest.approx(0.05)

    def test_offline_resolve_row_cost_picks_weekend_stage(self, weekend_strategy):
        """离线回填同样按 ``request_time`` 的星期与时刻选档。"""
        from billing.reporting.daily import _resolve_row_cost

        monday = _resolve_row_cost(
            0.0, _WEEKEND_MODEL, 100_000, 0, 100_000, 0, 0, 0,
            request_time=_epoch(_MONDAY, 10, 0),
        )
        saturday = _resolve_row_cost(
            0.0, _WEEKEND_MODEL, 100_000, 0, 100_000, 0, 0, 0,
            request_time=_epoch(_SATURDAY, 10, 0),
        )
        assert monday == pytest.approx(0.30)  # 工作日高峰 3.0/M
        assert saturday == pytest.approx(0.05)  # 周末全天 0.5/M

    def test_offline_resolve_row_cost_accepts_datetime(self, weekend_strategy):
        """离线回填真实路径传的是 datetime（PG timestamptz / SQLite min() 返回值），需同样选对档。"""
        from billing.reporting.daily import _resolve_row_cost

        saturday = _resolve_row_cost(
            0.0, _WEEKEND_MODEL, 100_000, 0, 100_000, 0, 0, 0,
            request_time=datetime(2026, 8, _SATURDAY, 10, 0, tzinfo=timezone.utc),
        )
        # UTC 周六 10:00 == 上海周六 18:00，仍属周末档
        assert saturday == pytest.approx(0.05)

    def test_utc_to_shanghai_weekday_boundary(self, weekend_strategy):
        """星期按上海本地时间取：UTC 周五 17:00 已是上海周六 01:00 → 周末档。"""
        # 2026-08-21 为周五、08-22 为周六；UTC 周五 17:00 = 上海周六 01:00
        cost = weekend_strategy.calculate_cost(
            model_id=_WEEKEND_MODEL,
            input_tokens=100_000,
            total_tokens=100_000,
            request_time=_epoch_utc(2026, 8, 21, 17, 0),
        )
        assert cost == pytest.approx(0.05)  # 周末全天 0.5/M，而非工作日 3.0/M


# ---------------------------------------------------------------------------
# 告警（spec 要求未命中/缺时间/星期条件缺失时记录告警）
# ---------------------------------------------------------------------------


class TestFallbackWarnings:
    def test_missing_request_time_warns(self, weekend_strategy, monkeypatch):
        """请求时间缺失回退末档时记录告警。"""
        messages = _spy_warnings(monkeypatch)

        cost = weekend_strategy.calculate_cost(
            model_id=_WEEKEND_MODEL, input_tokens=100_000, total_tokens=100_000, request_time=None
        )
        assert cost == pytest.approx(0.05)
        assert any("缺少请求时间" in m for m in messages)

    def test_no_stage_match_warns(self, monkeypatch):
        """星期与时刻均未命中任何档位时记录告警。"""
        from billing.pricing.parser import parse_pricing_rule
        from billing.pricing.calculator import _select_stage_index_by_weekday_and_time

        messages = _spy_warnings(monkeypatch)
        entry = {
            "type": "tiered",
            "policy": "daily_schedule_weekend",
            "tiers": [
                {
                    "stage": 1,
                    "weekdays": [6, 7],
                    "ranges": [
                        {"start": {"hour": 0, "minute": 0}, "end": {"hour": 24, "minute": 0}}
                    ],
                    "input_tokens": {"price_per_million": 0.5},
                    "output_tokens": {"price_per_million": 0.5},
                }
            ],
        }
        tiers = parse_pricing_rule(entry).input_tokens.tiers
        # 周一：星期不在 [6,7] 内 → 未命中 → 回退末档 + 告警
        assert _select_stage_index_by_weekday_and_time(tiers, _epoch(_MONDAY, 10, 0)) == 0
        assert any("未命中任何星期/时段档位" in m for m in messages)

    def test_all_weekdays_missing_warns_at_parse(self, monkeypatch):
        """所有档位都无有效 weekdays 时，解析期告警（policy 静默退化为仅按时刻选档）。"""
        from billing.pricing.parser import parse_pricing_rule

        messages = _spy_warnings(monkeypatch)
        entry = {
            "type": "tiered",
            "policy": "daily_schedule_weekend",
            "tiers": [
                {
                    "stage": 1,
                    "ranges": [
                        {"start": {"hour": 0, "minute": 0}, "end": {"hour": 24, "minute": 0}}
                    ],
                    "input_tokens": {"price_per_million": 2.0},
                    "output_tokens": {"price_per_million": 2.0},
                }
            ],
        }
        parse_pricing_rule(entry)
        assert any("未提供任何有效 weekdays" in m for m in messages)

    def test_weekdays_present_does_not_warn(self, monkeypatch):
        """档位带有效 weekdays 时不应产生该解析告警。"""
        from billing.pricing.parser import parse_pricing_rule

        messages = _spy_warnings(monkeypatch)
        parse_pricing_rule(_weekend_price().to_pricing_entry())
        assert not any("未提供任何有效 weekdays" in m for m in messages)


# ---------------------------------------------------------------------------
# 与既有口径正交（回归）
# ---------------------------------------------------------------------------


class TestExistingPoliciesRegression:
    def test_multi_range_unaffected(self):
        """``daily_schedule_multi_range`` 仍只按时刻选档（weekdays 恒为空）。"""
        from billing.pricing.parser import parse_pricing_rule
        from billing.pricing.calculator import _select_stage_index_by_time

        entry = {
            "type": "tiered",
            "policy": "daily_schedule_multi_range",
            "tiers": [
                {
                    "stage": 1,
                    "ranges": [
                        {"start": {"hour": 9, "minute": 0}, "end": {"hour": 18, "minute": 0}}
                    ],
                    "input_tokens": {"price_per_million": 3.0},
                    "output_tokens": {"price_per_million": 9.0},
                },
                {
                    "stage": 2,
                    "ranges": [
                        {"start": {"hour": 18, "minute": 0}, "end": {"hour": 9, "minute": 0}}
                    ],
                    "input_tokens": {"price_per_million": 1.0},
                    "output_tokens": {"price_per_million": 3.0},
                },
            ],
        }
        rule = parse_pricing_rule(entry)
        tiers = rule.input_tokens.tiers
        assert rule.input_tokens.policy == "daily_schedule_multi_range"
        assert all(t.weekdays == [] for t in tiers)
        # 同一钟面时刻 10:00 在周一与周六都命中 stage1（不含星期条件）。
        assert _select_stage_index_by_time(tiers, _epoch(_MONDAY, 10, 0)) == 0
        assert _select_stage_index_by_time(tiers, _epoch(_SATURDAY, 10, 0)) == 0

    def test_total_tokens_tier_unaffected(self):
        """按 token 量选档（total_tokens）解析与选档口径不变。"""
        from billing.pricing.parser import parse_pricing_rule
        from billing.pricing.calculator import _select_tier_index

        rule = parse_pricing_rule(
            {
                "type": "tiered",
                "policy": "total_tokens",
                "tiers": [
                    {"up_to": 200_000, "input_tokens": {"price_per_million": 3.0}},
                    {"up_to": None, "input_tokens": {"price_per_million": 6.0}},
                ],
            }
        )
        assert [t.up_to for t in rule.input_tokens.tiers] == [200_000, None]
        assert all(t.weekdays == [] for t in rule.input_tokens.tiers)
        assert _select_tier_index(rule.input_tokens.tiers, 100_000) == 0
        assert _select_tier_index(rule.input_tokens.tiers, 500_000) == 1
