# coding=utf-8
"""日期类型+时段计费（``daily_schedule_holiday``）测试。

与 ``daily_schedule_weekend``（星期几 + 时刻）相对，本 policy 的档位由**日期类型 + 每日
钟面时间窗**共同决定，日期类型取自 ``days``：

  - 解析：policy 透传、上游 stage 顺序保留、``ranges`` → 分钟制、``days`` → 日期类型列表；
  - 判定：工作日（周一至周五且非放假）、周末（严格按星期几，调休上班日仍为周末）、
    法定节假日（复用 ``utils.holiday_calendar``，可落在周一至周五）；
  - 选档：同一钟面时刻在不同日期类型落到不同档位；日期命中年时刻不命中不算命中；
    ``days`` 为空表示不受日期类型限制；跨午夜时间窗与左闭右开边界；
  - 兜底：请求时间缺失、日期类型与时刻均未命中任何档位时回退末档；
  - 正交性：``daily_schedule_weekend`` / ``daily_schedule_multi_range`` 与按 token 量选档的
    既有口径不受影响。

除 ``TestRealHolidayCalendarWiring``（验证与真实 ``holiday_calendar`` 的接线）外，用例统一
把 ``billing.pricing.day_type.is_holiday`` 固定为一组已知法定节假日，使判定不依赖真实日历
数据与部署方的年度维护。

价格来源统一为 ``QaAgentPricingStrategy``（mock ``WebApiClient`` 注入价格）。
"""

from __future__ import annotations

import asyncio
import os
import sys

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

from datetime import date, datetime, timezone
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
_HOLIDAY_MODEL = "holiday-llm-1"

# 测试用日期（2026-10）：12 日周一、14 日周三、3 日周六、11 日周日；
# 1 日（国庆，周四）与 5 日（国庆，周一）为法定节假日；10 日为调休上班的周六。
_WORKDAY_MON = 12
_WORKDAY_WED = 14
_HOLIDAY_THU = 1
_HOLIDAY_MON = 5
_SATURDAY = 3
_SUNDAY = 11
_MAKEUP_SATURDAY = 10
# 2026-10-09 为周五：与 10 日（周六）配对，用于验证按上海本地时间取日期类型。
_FRIDAY = 9

# 固定为法定节假日的一组日期（国庆 1/2/5/6/7 日 + 中秋 9-25），
# 供不依赖真实日历的用例使用；周末不在此集合内（周末由星期几判定）。
_STATUTORY_DATES = frozenset(
    {
        date(2026, 9, 25),
        date(2026, 10, 1),
        date(2026, 10, 2),
        date(2026, 10, 5),
        date(2026, 10, 6),
        date(2026, 10, 7),
    }
)


def _epoch(day: int, hour: int, minute: int = 0, month: int = 10) -> int:
    """把 2026 年指定日期的 Asia/Shanghai 钟面时间换算为 Unix 秒。"""
    return int(datetime(2026, month, day, hour, minute, tzinfo=_SH).timestamp())


def _epoch_utc(year: int, month: int, day: int, hour: int, minute: int = 0) -> int:
    """把 UTC 钟面时间换算为 Unix 秒（用于验证按上海本地时间取日期类型）。"""
    return int(datetime(year, month, day, hour, minute, tzinfo=timezone.utc).timestamp())


def _spy_warnings(monkeypatch) -> list[str]:
    """把计费模块的 ``log_warning`` 替换为记录器，返回记录列表（断言告警用）。"""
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


def _holiday_price(model: str = _HOLIDAY_MODEL) -> LLMPrice:
    """日期类型+时段化 mock 价格。

    stage1 工作日高峰（09:00-12:00 / 14:00-18:00，input 3.0）；
    stage2 工作日低谷（其余时段，input 1.5）；
    stage3 周末与法定节假日全天（input 0.5）。

    同一天 10:00 在工作日、周末与法定节假日落到不同档位，用于验证日期类型维度确实参与选档。
    """
    return LLMPrice(
        model_name=model,
        pricing=TieredLLMPrice(
            type="tiered",
            policy="daily_schedule_holiday",
            tiers=[
                OneTierLLMPrice(
                    stage=1,
                    days=["workday"],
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
                    days=["workday"],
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
                    days=["weekend", "statutory_holiday"],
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
def statutory_calendar(monkeypatch):
    """把节假日判定固定为 ``_STATUTORY_DATES``，使其不依赖真实日历与网络。"""
    from billing.pricing import day_type as billing_day_type

    monkeypatch.setattr(
        billing_day_type, "is_holiday", lambda day: day in _STATUTORY_DATES
    )


@pytest.fixture
def holiday_strategy(statutory_calendar):
    """注入预填充缓存的 QaAgentPricingStrategy（日期类型+时段化价格已 preload）。"""
    strategy = QaAgentPricingStrategy(
        client=_MockWebApiClient(responses={_HOLIDAY_MODEL: _holiday_price()})
    )
    asyncio.run(strategy.preload([_HOLIDAY_MODEL]))
    set_pricing_strategy(strategy)
    yield strategy
    reset_pricing_strategy()


# ---------------------------------------------------------------------------
# 解析：policy / ranges / days
# ---------------------------------------------------------------------------


class TestParseHolidayTieredPricing:
    def test_parse_holiday_entry(self):
        """合法条目：policy 透传、档位顺序保留、ranges 转分钟制、days 解析。"""
        from billing.pricing.models import TieredPricing
        from billing.pricing.parser import parse_pricing_rule

        rule = parse_pricing_rule(_holiday_price().to_pricing_entry())
        assert isinstance(rule.input_tokens, TieredPricing)
        assert rule.input_tokens.policy == "daily_schedule_holiday"
        tiers = rule.input_tokens.tiers
        assert len(tiers) == 3
        assert tiers[0].days == ["workday"]
        assert tiers[0].price_per_million == 3.0
        assert tiers[0].ranges[0].to_minutes() == (9 * 60, 12 * 60)
        assert tiers[1].days == ["workday"]
        assert tiers[1].price_per_million == 1.5
        assert tiers[2].days == ["weekend", "statutory_holiday"]
        assert tiers[2].price_per_million == 0.5
        assert tiers[2].ranges[0].to_minutes() == (0, 1440)
        # 各 token 类型共享同一档位结构（含 days）。
        assert rule.output_tokens.tiers[2].days == ["weekend", "statutory_holiday"]
        assert rule.output_tokens.tiers[2].price_per_million == 1.5
        assert rule.cache_read_tokens.tiers[0].price_per_million == 0.1

    def test_parse_day_types_filters_unknown_and_dedupes(self):
        """未知取值/非字符串/空串被忽略，取值去空格并忽略大小写，重复取值去重保序。"""
        from billing.pricing.day_type import parse_day_types

        assert parse_day_types(
            ["workday", " WORKDAY ", "holiday", "", None, 1, "weekend", "workday", True]
        ) == ["workday", "weekend"]
        assert parse_day_types("workday") == []
        assert parse_day_types(None) == []
        assert parse_day_types([]) == []

    def test_parse_days_missing_means_no_day_type_limit(self):
        """缺失 days → 空列表（不受日期类型限制）。"""
        from billing.pricing.models import TieredPricing
        from billing.pricing.parser import parse_pricing_rule

        entry = {
            "type": "tiered",
            "policy": "daily_schedule_holiday",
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
        assert rule.input_tokens.tiers[0].days == []

    def test_days_ignored_under_other_policies(self):
        """``daily_schedule_weekend`` / ``daily_schedule_multi_range`` 不解析 days（恒为空）。"""
        from billing.pricing.parser import parse_pricing_rule

        entry = _holiday_price().to_pricing_entry()
        for policy in ("daily_schedule_weekend", "daily_schedule_multi_range"):
            entry["policy"] = policy
            rule = parse_pricing_rule(entry)
            assert rule.input_tokens.policy == policy
            assert all(t.days == [] for t in rule.input_tokens.tiers)

    def test_missing_cache_fields_not_built(self):
        """档位未定义的 token 类型不建档（无档位），该类型按 0 计价。"""
        from billing.pricing.parser import parse_pricing_rule
        from billing.pricing.calculator import calculate_cost_from_rule

        entry = {
            "type": "tiered",
            "policy": "daily_schedule_holiday",
            "tiers": [
                {
                    "stage": 1,
                    "days": ["statutory_holiday"],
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
            rule, input_tokens=100_000, request_time=_epoch(_HOLIDAY_THU, 10, 0)
        )
        with_cost = calculate_cost_from_rule(
            rule,
            input_tokens=100_000,
            cache_write_tokens=100_000,
            reasoning_tokens=100_000,
            request_time=_epoch(_HOLIDAY_THU, 10, 0),
        )
        assert with_cost == pytest.approx(base_cost)

    def test_to_pricing_entry_passes_days_through(self):
        """``to_pricing_entry`` 透传 days，round-trip 后仍可解析。"""
        from billing.pricing.parser import parse_pricing_rule

        entry = _holiday_price().to_pricing_entry()
        assert entry["policy"] == "daily_schedule_holiday"
        assert entry["tiers"][0]["days"] == ["workday"]
        assert entry["tiers"][2]["days"] == ["weekend", "statutory_holiday"]
        assert entry["tiers"][2]["ranges"] == [
            {"start": {"hour": 0, "minute": 0}, "end": {"hour": 24, "minute": 0}}
        ]
        rule = parse_pricing_rule(entry)
        assert rule.input_tokens.tiers[2].days == ["weekend", "statutory_holiday"]

    def test_dto_policy_literal_accepts_holiday_and_rejects_unknown(self):
        """DTO 层只放行已知 policy 取值：新 policy 合法，未知取值使条目整体不合法。"""
        from pydantic import ValidationError

        assert _holiday_price().pricing.policy == "daily_schedule_holiday"
        with pytest.raises(ValidationError):
            TieredLLMPrice(
                type="tiered",
                policy="daily_schedule_holiday_v2",
                tiers=[OneTierLLMPrice(stage=1, days=["workday"], ranges=_full_day())],
            )


# ---------------------------------------------------------------------------
# 日期类型判定
# ---------------------------------------------------------------------------


class TestDayTypeClassification:
    def test_workday_and_statutory_holiday_within_weekdays(self, statutory_calendar):
        """周一至周五按是否放假区分：非放假 → workday，放假 → statutory_holiday。"""
        from billing.pricing.day_type import (
            DAY_TYPE_STATUTORY_HOLIDAY,
            DAY_TYPE_WORKDAY,
            classify_day,
        )

        assert classify_day(date(2026, 10, _WORKDAY_MON)) == DAY_TYPE_WORKDAY
        assert classify_day(date(2026, 10, _WORKDAY_WED)) == DAY_TYPE_WORKDAY
        assert classify_day(date(2026, 10, _HOLIDAY_THU)) == DAY_TYPE_STATUTORY_HOLIDAY
        assert classify_day(date(2026, 10, _HOLIDAY_MON)) == DAY_TYPE_STATUTORY_HOLIDAY

    def test_weekend_is_decided_by_weekday_only(self, statutory_calendar, monkeypatch):
        """周六/日一律 weekend：既不因"放假"变成法定节假日，也不因调休上班变成工作日。"""
        from billing.pricing import day_type as billing_day_type
        from billing.pricing.day_type import (
            DAY_TYPE_WEEKEND,
            classify_day,
        )

        assert classify_day(date(2026, 10, _SATURDAY)) == DAY_TYPE_WEEKEND
        assert classify_day(date(2026, 10, _SUNDAY)) == DAY_TYPE_WEEKEND
        # 调休上班的周六（is_holiday=False）仍判为 weekend。
        monkeypatch.setattr(billing_day_type, "is_holiday", lambda day: False)
        assert classify_day(date(2026, 10, _MAKEUP_SATURDAY)) == DAY_TYPE_WEEKEND
        # 落在周末的法定节假日（is_holiday=True）同样判为 weekend。
        monkeypatch.setattr(billing_day_type, "is_holiday", lambda day: True)
        assert classify_day(date(2026, 10, _SATURDAY)) == DAY_TYPE_WEEKEND


class TestRealHolidayCalendarWiring:
    """与真实本地日历的接线，数据由测试文件提供而非依赖默认年度安排。"""

    @pytest.fixture(autouse=True)
    def calendar_file(self, tmp_path, monkeypatch):
        """加载测试日历，保留周末计费与实际补班判定的口径差异。"""
        from utils import holiday_calendar
        from utils.holiday_calendar import load_holiday_calendar_config

        path = tmp_path / "calendar.yaml"
        path.write_text(
            'holidays: ["20261001", "20260925"]\n'
            'workdays: ["20260920", "20261010"]\n',
            encoding="utf-8",
        )
        monkeypatch.setattr(
            holiday_calendar, "_CONFIG", load_holiday_calendar_config(path)
        )

    def test_statutory_holiday_from_calendar(self):
        from billing.pricing.day_type import (
            DAY_TYPE_STATUTORY_HOLIDAY,
            DAY_TYPE_WORKDAY,
            classify_day,
        )

        # 2026-10-01（周四，国庆）与 2026-09-25（周五，中秋）为放假日期。
        assert classify_day(date(2026, 10, 1)) == DAY_TYPE_STATUTORY_HOLIDAY
        assert classify_day(date(2026, 9, 25)) == DAY_TYPE_STATUTORY_HOLIDAY
        # 2026-10-15（周四）非放假日期。
        assert classify_day(date(2026, 10, 15)) == DAY_TYPE_WORKDAY

    def test_makeup_workday_weekend_still_weekend(self):
        from billing.pricing.day_type import (
            DAY_TYPE_WEEKEND,
            classify_day,
        )

        # 2026-09-20 为调休上班的周日、2026-10-10 为调休上班的周六：按星期几判为周末。
        assert classify_day(date(2026, 9, 20)) == DAY_TYPE_WEEKEND
        assert classify_day(date(2026, 10, 10)) == DAY_TYPE_WEEKEND

    def test_calendar_judgement_never_raises(self):
        """未配置日期或年份时按周末规则判定。"""
        from billing.pricing.day_type import (
            DAY_TYPE_WEEKEND,
            DAY_TYPE_WORKDAY,
            classify_day,
        )

        assert classify_day(date(2035, 6, 13)) == DAY_TYPE_WORKDAY  # 周三
        assert classify_day(date(2035, 6, 16)) == DAY_TYPE_WEEKEND  # 周六


# ---------------------------------------------------------------------------
# 按请求时间换算日期类型与分钟数
# ---------------------------------------------------------------------------


class TestRequestTimeConversion:
    def test_day_type_and_minutes(self, statutory_calendar):
        from billing.pricing.calculator import _request_time_day_type_and_minutes

        assert _request_time_day_type_and_minutes(_epoch(_WORKDAY_MON, 10, 0)) == (
            "workday",
            600,
        )
        assert _request_time_day_type_and_minutes(_epoch(_HOLIDAY_THU, 0, 0)) == (
            "statutory_holiday",
            0,
        )
        assert _request_time_day_type_and_minutes(_epoch(_MAKEUP_SATURDAY, 23, 59)) == (
            "weekend",
            1439,
        )


# ---------------------------------------------------------------------------
# 选档与计费
# ---------------------------------------------------------------------------


class TestHolidaySelectionAndPricing:
    def test_workday_peak_cost(self, holiday_strategy):
        """周一 10:00 → 工作日高峰档（input 3.0/M）。"""
        cost = holiday_strategy.calculate_cost(
            model_id=_HOLIDAY_MODEL,
            input_tokens=100_000,
            total_tokens=100_000,
            request_time=_epoch(_WORKDAY_MON, 10, 0),
        )
        assert cost == pytest.approx(0.30)

    def test_workday_off_peak_cost(self, holiday_strategy):
        """周一 13:00 → 工作日低谷档（input 1.5/M）。"""
        cost = holiday_strategy.calculate_cost(
            model_id=_HOLIDAY_MODEL,
            input_tokens=100_000,
            total_tokens=100_000,
            request_time=_epoch(_WORKDAY_MON, 13, 0),
        )
        assert cost == pytest.approx(0.15)

    def test_statutory_holiday_on_weekday_uses_holiday_tier(self, holiday_strategy):
        """落在周一至周五的法定节假日按节假日档计费（而非工作日高峰档）。"""
        thursday = holiday_strategy.calculate_cost(
            model_id=_HOLIDAY_MODEL,
            input_tokens=100_000,
            total_tokens=100_000,
            request_time=_epoch(_HOLIDAY_THU, 10, 0),
        )
        monday = holiday_strategy.calculate_cost(
            model_id=_HOLIDAY_MODEL,
            input_tokens=100_000,
            total_tokens=100_000,
            request_time=_epoch(_HOLIDAY_MON, 10, 0),
        )
        assert thursday == pytest.approx(0.05)  # 0.5/M
        assert monday == pytest.approx(0.05)

    def test_same_clock_time_differs_by_day_type(self, holiday_strategy):
        """同一钟面时刻 10:00：工作日走高峰档、周末/法定节假日走全天档。"""
        costs = {
            "workday": holiday_strategy.calculate_cost(
                model_id=_HOLIDAY_MODEL,
                input_tokens=100_000,
                total_tokens=100_000,
                request_time=_epoch(_WORKDAY_MON, 10, 0),
            ),
            "holiday": holiday_strategy.calculate_cost(
                model_id=_HOLIDAY_MODEL,
                input_tokens=100_000,
                total_tokens=100_000,
                request_time=_epoch(_HOLIDAY_THU, 10, 0),
            ),
            "saturday": holiday_strategy.calculate_cost(
                model_id=_HOLIDAY_MODEL,
                input_tokens=100_000,
                total_tokens=100_000,
                request_time=_epoch(_SATURDAY, 10, 0),
            ),
            "makeup_saturday": holiday_strategy.calculate_cost(
                model_id=_HOLIDAY_MODEL,
                input_tokens=100_000,
                total_tokens=100_000,
                request_time=_epoch(_MAKEUP_SATURDAY, 10, 0),
            ),
        }
        assert costs["workday"] == pytest.approx(0.30)  # 工作日高峰 3.0/M
        assert costs["holiday"] == pytest.approx(0.05)  # 节假日全天 0.5/M
        assert costs["saturday"] == pytest.approx(0.05)
        # 调休上班的周六按周末档（用户确认的字面口径）
        assert costs["makeup_saturday"] == pytest.approx(0.05)

    def test_output_tokens_use_selected_stage_price(self, holiday_strategy):
        """选中档位后各 token 类型按该档位单价计费（整段定价）。"""
        # 周六：100k input × 0.5/M = 0.05；50k output × 1.5/M = 0.075 → 0.125
        cost = holiday_strategy.calculate_cost(
            model_id=_HOLIDAY_MODEL,
            input_tokens=100_000,
            output_tokens=50_000,
            total_tokens=150_000,
            request_time=_epoch(_SATURDAY, 15, 0),
        )
        assert cost == pytest.approx(0.125)

    def test_left_closed_right_open_boundary(self, holiday_strategy):
        """左闭右开：周三恰 12:00 不命中高峰 [09:00,12:00)，落工作日低谷。"""
        cost = holiday_strategy.calculate_cost(
            model_id=_HOLIDAY_MODEL,
            input_tokens=100_000,
            total_tokens=100_000,
            request_time=_epoch(_WORKDAY_WED, 12, 0),
        )
        assert cost == pytest.approx(0.15)  # 1.5/M

    def test_day_type_hit_but_time_miss_falls_back(self, statutory_calendar):
        """日期类型命中但时刻不落在该档位时间窗时不算命中，回退末档（节假日档）。"""
        from billing.pricing.parser import parse_pricing_rule
        from billing.pricing.calculator import _select_stage_index_by_day_type_and_time

        entry = {
            "type": "tiered",
            "policy": "daily_schedule_holiday",
            "tiers": [
                {
                    "stage": 1,
                    "days": ["workday"],
                    "ranges": [
                        {"start": {"hour": 9, "minute": 0}, "end": {"hour": 12, "minute": 0}}
                    ],
                    "input_tokens": {"price_per_million": 3.0},
                    "output_tokens": {"price_per_million": 0},
                },
                {
                    "stage": 2,
                    "days": ["weekend", "statutory_holiday"],
                    "ranges": [
                        {"start": {"hour": 0, "minute": 0}, "end": {"hour": 24, "minute": 0}}
                    ],
                    "input_tokens": {"price_per_million": 0.5},
                    "output_tokens": {"price_per_million": 0},
                },
            ],
        }
        tiers = parse_pricing_rule(entry).input_tokens.tiers
        # 周一 10:00：日期类型与时刻同时命中 stage1
        assert (
            tiers[
                _select_stage_index_by_day_type_and_time(tiers, _epoch(_WORKDAY_MON, 10, 0))
            ].price_per_million
            == 3.0
        )
        # 周一 13:00：日期类型命中 stage1 但时刻不命中，且 stage2 的日期类型不命中 → 回退末档
        assert (
            tiers[
                _select_stage_index_by_day_type_and_time(tiers, _epoch(_WORKDAY_MON, 13, 0))
            ].price_per_million
            == 0.5
        )
        # 周六 10:00：stage1 日期类型不命中 → 命中 stage2
        assert (
            tiers[
                _select_stage_index_by_day_type_and_time(tiers, _epoch(_SATURDAY, 10, 0))
            ].price_per_million
            == 0.5
        )

    def test_empty_days_matches_any_day_type(self, statutory_calendar):
        """``days`` 为空的档位不受日期类型限制，按上游顺序先命中。"""
        from billing.pricing.parser import parse_pricing_rule
        from billing.pricing.calculator import _select_stage_index_by_day_type_and_time

        entry = {
            "type": "tiered",
            "policy": "daily_schedule_holiday",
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
                    "days": ["weekend"],
                    "ranges": [
                        {"start": {"hour": 0, "minute": 0}, "end": {"hour": 24, "minute": 0}}
                    ],
                    "input_tokens": {"price_per_million": 0.5},
                    "output_tokens": {"price_per_million": 0},
                },
            ],
        }
        tiers = parse_pricing_rule(entry).input_tokens.tiers
        for ts in (
            _epoch(_WORKDAY_MON, 10, 0),
            _epoch(_HOLIDAY_THU, 10, 0),
            _epoch(_SATURDAY, 10, 0),
            _epoch(_SUNDAY, 10, 0),
        ):
            assert _select_stage_index_by_day_type_and_time(tiers, ts) == 0

    def test_cross_midnight_window_with_day_type(self, statutory_calendar):
        """跨午夜窗口 [22:00, 08:00) + 周末：周六 23:00 与周日 03:00 命中，周一 03:00 不命中。"""
        from billing.pricing.parser import parse_pricing_rule
        from billing.pricing.calculator import _select_stage_index_by_day_type_and_time

        entry = {
            "type": "tiered",
            "policy": "daily_schedule_holiday",
            "tiers": [
                {
                    "stage": 1,
                    "days": ["weekend"],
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
        assert _select_stage_index_by_day_type_and_time(tiers, _epoch(_SATURDAY, 23, 0)) == 0
        assert _select_stage_index_by_day_type_and_time(tiers, _epoch(_SUNDAY, 3, 0)) == 0
        # 周一 03:00：日期类型为 workday，不命中 stage1 → 回退末档 stage2
        assert _select_stage_index_by_day_type_and_time(tiers, _epoch(_WORKDAY_MON, 3, 0)) == 1

    def test_missing_request_time_falls_back_last_stage(self, holiday_strategy):
        """request_time=None → 回退末档（节假日档 0.5/M），不抛异常。"""
        cost = holiday_strategy.calculate_cost(
            model_id=_HOLIDAY_MODEL,
            input_tokens=100_000,
            total_tokens=100_000,
            request_time=None,
        )
        assert cost == pytest.approx(0.05)

    def test_datetime_request_time_accepted(self, holiday_strategy):
        """``request_time`` 传 aware datetime 时同样按日期类型与时刻选档。"""
        cost = holiday_strategy.calculate_cost(
            model_id=_HOLIDAY_MODEL,
            input_tokens=100_000,
            total_tokens=100_000,
            request_time=datetime(2026, 10, _HOLIDAY_THU, 10, 0, tzinfo=_SH),
        )
        assert cost == pytest.approx(0.05)

    def test_utc_to_shanghai_day_type_boundary(self, holiday_strategy):
        """日期类型按上海本地时间取：UTC 周五 17:00 已是上海周六 01:00 → 周末档。"""
        cost = holiday_strategy.calculate_cost(
            model_id=_HOLIDAY_MODEL,
            input_tokens=100_000,
            total_tokens=100_000,
            request_time=_epoch_utc(2026, 10, _FRIDAY, 17, 0),
        )
        assert cost == pytest.approx(0.05)  # 周末全天 0.5/M，而非工作日 3.0/M

    def test_offline_resolve_row_cost_picks_holiday_stage(self, holiday_strategy):
        """离线回填同样按 ``request_time`` 的日期类型与时刻选档。"""
        from billing.reporting.daily import _resolve_row_cost

        workday = _resolve_row_cost(
            0.0, _HOLIDAY_MODEL, 100_000, 0, 100_000, 0, 0, 0,
            request_time=_epoch(_WORKDAY_MON, 10, 0),
        )
        holiday = _resolve_row_cost(
            0.0, _HOLIDAY_MODEL, 100_000, 0, 100_000, 0, 0, 0,
            request_time=_epoch(_HOLIDAY_THU, 10, 0),
        )
        assert workday == pytest.approx(0.30)  # 工作日高峰 3.0/M
        assert holiday == pytest.approx(0.05)  # 节假日全天 0.5/M

    def test_offline_resolve_row_cost_accepts_datetime(self, holiday_strategy):
        """离线回填真实路径传的是 datetime（PG timestamptz / SQLite min() 返回值）。"""
        from billing.reporting.daily import _resolve_row_cost

        holiday = _resolve_row_cost(
            0.0, _HOLIDAY_MODEL, 100_000, 0, 100_000, 0, 0, 0,
            request_time=datetime(2026, 10, _HOLIDAY_THU, 2, 0, tzinfo=timezone.utc),
        )
        # UTC 周四 02:00 == 上海周四 10:00，属法定节假日档
        assert holiday == pytest.approx(0.05)


# ---------------------------------------------------------------------------
# 告警（未命中/缺时间/日期类型条件缺失时记录告警）
# ---------------------------------------------------------------------------


class TestFallbackWarnings:
    def test_missing_request_time_warns(self, holiday_strategy, monkeypatch):
        """请求时间缺失回退末档时记录告警。"""
        messages = _spy_warnings(monkeypatch)

        cost = holiday_strategy.calculate_cost(
            model_id=_HOLIDAY_MODEL, input_tokens=100_000, total_tokens=100_000, request_time=None
        )
        assert cost == pytest.approx(0.05)
        assert any("缺少请求时间" in m for m in messages)

    def test_no_stage_match_warns(self, statutory_calendar, monkeypatch):
        """日期类型与时刻均未命中任何档位时记录告警。"""
        from billing.pricing.parser import parse_pricing_rule
        from billing.pricing.calculator import _select_stage_index_by_day_type_and_time

        messages = _spy_warnings(monkeypatch)
        entry = {
            "type": "tiered",
            "policy": "daily_schedule_holiday",
            "tiers": [
                {
                    "stage": 1,
                    "days": ["weekend"],
                    "ranges": [
                        {"start": {"hour": 0, "minute": 0}, "end": {"hour": 24, "minute": 0}}
                    ],
                    "input_tokens": {"price_per_million": 0.5},
                    "output_tokens": {"price_per_million": 0.5},
                }
            ],
        }
        tiers = parse_pricing_rule(entry).input_tokens.tiers
        # 周一：日期类型不在 ["weekend"] 内 → 未命中 → 回退末档 + 告警
        assert _select_stage_index_by_day_type_and_time(tiers, _epoch(_WORKDAY_MON, 10, 0)) == 0
        assert any("未命中任何日期类型/时段档位" in m for m in messages)

    def test_all_days_missing_warns_at_parse(self, monkeypatch):
        """所有档位都无有效 days 时，解析期告警（policy 静默退化为仅按时刻选档）。"""
        from billing.pricing.parser import parse_pricing_rule

        messages = _spy_warnings(monkeypatch)
        entry = {
            "type": "tiered",
            "policy": "daily_schedule_holiday",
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
        assert any("未提供任何有效 days" in m for m in messages)

    def test_days_present_does_not_warn(self, monkeypatch):
        """档位带有效 days 时不应产生该解析告警。"""
        from billing.pricing.parser import parse_pricing_rule

        messages = _spy_warnings(monkeypatch)
        parse_pricing_rule(_holiday_price().to_pricing_entry())
        assert not any("未提供任何有效 days" in m for m in messages)


# ---------------------------------------------------------------------------
# 与既有口径正交（回归）
# ---------------------------------------------------------------------------


class TestExistingPoliciesRegression:
    def test_weekend_policy_unaffected(self, statutory_calendar):
        """``daily_schedule_weekend`` 仍按星期几选档（days 恒为空，不受日期类型影响）。"""
        from billing.pricing.parser import parse_pricing_rule
        from billing.pricing.calculator import _select_stage_index_by_weekday_and_time

        entry = {
            "type": "tiered",
            "policy": "daily_schedule_weekend",
            "tiers": [
                {
                    "stage": 1,
                    "weekdays": [1, 2, 3, 4, 5],
                    "ranges": [
                        {"start": {"hour": 0, "minute": 0}, "end": {"hour": 24, "minute": 0}}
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
        rule = parse_pricing_rule(entry)
        tiers = rule.input_tokens.tiers
        assert rule.input_tokens.policy == "daily_schedule_weekend"
        assert all(t.days == [] for t in tiers)
        # 国庆（周四）仍按工作日档：星期维度不含节假日语义。
        assert _select_stage_index_by_weekday_and_time(tiers, _epoch(_HOLIDAY_THU, 10, 0)) == 0
        assert _select_stage_index_by_weekday_and_time(tiers, _epoch(_SATURDAY, 10, 0)) == 1

    def test_multi_range_unaffected(self, statutory_calendar):
        """``daily_schedule_multi_range`` 仍只按时刻选档（days 恒为空）。"""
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
        assert all(t.days == [] for t in tiers)
        # 同一钟面时刻 10:00 在工作日、节假日与周六都命中 stage1（不含日期类型条件）。
        assert _select_stage_index_by_time(tiers, _epoch(_WORKDAY_MON, 10, 0)) == 0
        assert _select_stage_index_by_time(tiers, _epoch(_HOLIDAY_THU, 10, 0)) == 0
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
        assert all(t.days == [] for t in rule.input_tokens.tiers)
        assert _select_tier_index(rule.input_tokens.tiers, 100_000) == 0
        assert _select_tier_index(rule.input_tokens.tiers, 500_000) == 1

    def test_invalid_policy_falls_back_to_total_tokens(self):
        """未知 policy 条目回退为 total_tokens（既有兜底口径不变）。"""
        from billing.pricing.parser import parse_pricing_rule

        rule = parse_pricing_rule(
            {"type": "tiered", "policy": "daily_schedule_holiday_v2", "tiers": [{"up_to": None}]}
        )
        assert rule.input_tokens.policy == "total_tokens"
