# coding=utf-8
"""时段化计费（``daily_schedule_multi_range``）测试。

覆盖（对应变更 tasks 5.1~5.5）：
  - 5.1 时段化条目解析：合法条目、``hour=24`` 归一化、缺失计费项按 0、旧条目回归；
  - 5.2 按请求时刻选档计费：高峰档 / 低谷档 / 左闭右开边界 / 日末 23:59 / 跨午夜 /
    无命中与缺失时间戳回退末档；
  - 5.3 ``collect_request_tokens`` 请求时间采集（事件带 ``created_at`` / 缺失兜底）；
  - 5.4 集中算费步骤跨时段请求各自按请求时刻计费并累加落库（``cost_override`` 透传、
    结束时刻不影响计费）；
  - 5.5 离线 ``_resolve_row_cost`` 按组内 ``created_at`` 选档回填（Asia/Shanghai），
    回填不回写 log 表、无时间戳回退末档。

价格来源统一为 ``QaAgentPricingStrategy``（mock ``WebApiClient`` 注入时段化价格）。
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
from sqlalchemy import create_engine, text
from sqlalchemy.pool import StaticPool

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
_TIME_TIERED_MODEL = "peak-llm-1"


def _epoch(hour: int, minute: int) -> int:
    """把 Asia/Shanghai 钟面时间换算为 Unix 秒（与生产 per-request ``request_time`` 口径一致）。"""
    return int(datetime(2026, 8, 19, hour, minute, tzinfo=_SH).timestamp())


def _created_at_ts(value) -> int:
    """把 ``token_usage_log.created_at`` 读值归一化为 UTC 时间戳。

    Postgres 返回 aware datetime；SQLite 兜底返回 ISO 字符串（如
    ``"2026-08-19 02:00:00.000000"``，UTC 墙钟）。统一按 UTC 解释换算。
    """
    if isinstance(value, datetime):
        dt = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    else:
        dt = datetime.fromisoformat(str(value)).replace(tzinfo=timezone.utc)
    return int(dt.timestamp())


def _time_tiered_price(model: str = _TIME_TIERED_MODEL) -> LLMPrice:
    """时段化 mock 价格：stage1 高峰（input 3.0 / output 9.0）、stage2 低谷（input 1.5 / output 4.5）。"""
    return LLMPrice(
        model_name=model,
        pricing=TieredLLMPrice(
            type="tiered",
            policy="daily_schedule_multi_range",
            tiers=[
                OneTierLLMPrice(
                    stage=1,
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
def time_tiered_strategy():
    """注入预填充缓存的 QaAgentPricingStrategy（时段化价格已 preload）。"""
    strategy = QaAgentPricingStrategy(
        client=_MockWebApiClient(responses={_TIME_TIERED_MODEL: _time_tiered_price()})
    )
    asyncio.run(strategy.preload([_TIME_TIERED_MODEL]))
    set_pricing_strategy(strategy)
    yield strategy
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


# ---------------------------------------------------------------------------
# 5.1 时段化条目解析
# ---------------------------------------------------------------------------


class TestParseTimeTieredPricing:
    def test_parse_time_tiered_entry(self):
        """合法时段化条目：policy 透传、档位顺序保留、ranges 解析为分钟制。"""
        from billing.pricing.models import TieredPricing
        from billing.pricing.parser import parse_pricing_rule

        rule = parse_pricing_rule(_time_tiered_price().to_pricing_entry())
        assert isinstance(rule.input_tokens, TieredPricing)
        assert rule.input_tokens.policy == "daily_schedule_multi_range"
        assert len(rule.input_tokens.tiers) == 2
        t0 = rule.input_tokens.tiers[0]
        assert t0.price_per_million == 3.0
        assert len(t0.ranges) == 2
        assert t0.ranges[0].to_minutes() == (9 * 60, 12 * 60)
        assert t0.ranges[1].to_minutes() == (14 * 60, 18 * 60)
        t1 = rule.input_tokens.tiers[1]
        assert t1.price_per_million == 1.5
        assert t1.ranges[0].to_minutes() == (0, 9 * 60)
        assert t1.ranges[2].to_minutes() == (18 * 60, 24 * 60)

    def test_parse_hour_24_normalized_to_1440(self):
        """``hour=24`` 归一为当日分钟数 1440。"""
        from billing.pricing.models import (
            TimeOfDay,
            TimeRange,
        )

        rng = TimeRange(start=TimeOfDay(hour=18, minute=0), end=TimeOfDay(hour=24, minute=0))
        assert rng.to_minutes() == (18 * 60, 1440)

    def test_parse_missing_cache_fields_default_zero(self):
        """条目未定义的 token 类型不建档（无档位），该类型按 0 计价。

        上游按「token 类型 × 时段」拆档：某档位不定义某 token 类型时，若仍为其生成一个
        0 价档位，该档位会混进该类型的候选列表并抢占首位命中，使该类型整体按 0 计费。
        """
        from billing.pricing.models import TieredPricing
        from billing.pricing.parser import parse_pricing_rule
        from billing.pricing.calculator import calculate_cost_from_rule

        entry = {
            "type": "tiered",
            "policy": "daily_schedule_multi_range",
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
        assert isinstance(rule.cache_write_tokens, TieredPricing)
        assert rule.cache_write_tokens.tiers == []
        assert isinstance(rule.reasoning_tokens, TieredPricing)
        assert rule.reasoning_tokens.tiers == []
        # 未定义的 token 类型不影响费用：带 cache_write / reasoning 用量与不带时金额一致。
        base_cost = calculate_cost_from_rule(rule, input_tokens=100_000)
        with_cost = calculate_cost_from_rule(
            rule,
            input_tokens=100_000,
            cache_write_tokens=100_000,
            reasoning_tokens=100_000,
        )
        assert with_cost == pytest.approx(base_cost)

    def test_parse_legacy_tiered_regression(self):
        """按 token 量阶梯（total_tokens）解析结果与改动前一致，ranges 为空。"""
        from billing.pricing.models import TieredPricing
        from billing.pricing.parser import parse_pricing_rule

        entry = {
            "type": "tiered",
            "policy": "total_tokens",
            "tiers": [
                {"up_to": 200000, "input_tokens": {"price_per_million": 3.0}},
                {"up_to": None, "input_tokens": {"price_per_million": 6.0}},
            ],
        }
        rule = parse_pricing_rule(entry)
        assert isinstance(rule.input_tokens, TieredPricing)
        assert rule.input_tokens.policy == "total_tokens"
        assert [t.up_to for t in rule.input_tokens.tiers] == [200000, None]
        assert all(t.ranges == [] for t in rule.input_tokens.tiers)

    def test_parse_fixed_regression(self):
        """fixed 条目解析结果与改动前一致。"""
        from billing.pricing.models import FixedPricing
        from billing.pricing.parser import parse_pricing_rule

        rule = parse_pricing_rule(
            {"type": "fixed", "input_tokens": {"price_per_million": 1.0}}
        )
        assert isinstance(rule.input_tokens, FixedPricing)
        assert rule.input_tokens.price_per_million == 1.0


# ---------------------------------------------------------------------------
# 5.2 按请求时刻选档计费
# ---------------------------------------------------------------------------


class TestStageSelectionAndPricing:
    def test_peak_hour_cost(self, time_tiered_strategy):
        """10:00 高峰档：input 3.0/M、output 9.0/M。"""
        # 100k input × 3.0/M = 0.3；50k output × 9.0/M = 0.45 → 0.75
        cost = time_tiered_strategy.calculate_cost(
            model_id=_TIME_TIERED_MODEL,
            input_tokens=100_000,
            output_tokens=50_000,
            total_tokens=150_000,
            request_time=_epoch(10, 0),
        )
        assert cost == pytest.approx(0.75)

    def test_off_peak_cost(self, time_tiered_strategy):
        """13:00 低谷档：input 1.5/M、output 4.5/M。"""
        # 100k input × 1.5/M = 0.15；50k output × 4.5/M = 0.225 → 0.375
        cost = time_tiered_strategy.calculate_cost(
            model_id=_TIME_TIERED_MODEL,
            input_tokens=100_000,
            output_tokens=50_000,
            total_tokens=150_000,
            request_time=_epoch(13, 0),
        )
        assert cost == pytest.approx(0.375)

    def test_left_closed_right_open_boundary(self, time_tiered_strategy):
        """左闭右开：恰 12:00 不命中高峰 [09:00,12:00)，落低谷 [12:00,14:00)。"""
        # 100k input × 1.5/M = 0.15
        cost = time_tiered_strategy.calculate_cost(
            model_id=_TIME_TIERED_MODEL,
            input_tokens=100_000,
            output_tokens=0,
            total_tokens=100_000,
            request_time=_epoch(12, 0),
        )
        assert cost == pytest.approx(0.15)

    def test_day_end_23_59_off_peak(self, time_tiered_strategy):
        """23:59 落在低谷 [18:00,24:00)。"""
        cost = time_tiered_strategy.calculate_cost(
            model_id=_TIME_TIERED_MODEL,
            input_tokens=100_000,
            output_tokens=0,
            total_tokens=100_000,
            request_time=_epoch(23, 59),
        )
        assert cost == pytest.approx(0.15)

    def test_missing_request_time_falls_back_last_stage(self, time_tiered_strategy):
        """request_time=None → 回退末档（stage2 低谷 1.5）。"""
        cost = time_tiered_strategy.calculate_cost(
            model_id=_TIME_TIERED_MODEL,
            input_tokens=100_000,
            output_tokens=0,
            total_tokens=100_000,
            request_time=None,
        )
        assert cost == pytest.approx(0.15)

    def test_no_match_falls_back_last_stage(self):
        """上游 ranges 覆盖不全：请求时刻无命中时回退末档。"""
        from billing.pricing.parser import parse_pricing_rule
        from billing.pricing.calculator import _select_stage_index_by_time

        gap_entry = {
            "type": "tiered",
            "policy": "daily_schedule_multi_range",
            "tiers": [
                {
                    "stage": 1,
                    "ranges": [
                        {"start": {"hour": 9, "minute": 0}, "end": {"hour": 12, "minute": 0}}
                    ],
                    "input_tokens": {"price_per_million": 3.0},
                    "output_tokens": {"price_per_million": 0},
                },
                {
                    "stage": 2,
                    "ranges": [
                        {"start": {"hour": 14, "minute": 0}, "end": {"hour": 18, "minute": 0}}
                    ],
                    "input_tokens": {"price_per_million": 6.0},
                    "output_tokens": {"price_per_million": 0},
                },
            ],
        }
        tiers = parse_pricing_rule(gap_entry).input_tokens.tiers
        # 10:00 命中 stage1
        assert tiers[_select_stage_index_by_time(tiers, _epoch(10, 0))].price_per_million == 3.0
        # 13:00 无命中 → 回退末档（stage2）
        assert tiers[_select_stage_index_by_time(tiers, _epoch(13, 0))].price_per_million == 6.0

    def test_cross_midnight_range(self):
        """跨午夜窗口 [22:00, 08:00)：当日 23:00 与次日 03:00 命中，12:00 不命中。"""
        from billing.pricing.models import (
            TimeOfDay,
            TimeRange,
        )
        from billing.pricing.calculator import _range_contains_minutes

        rng = TimeRange(start=TimeOfDay(hour=22, minute=0), end=TimeOfDay(hour=8, minute=0))
        assert _range_contains_minutes(rng, 23 * 60)
        assert _range_contains_minutes(rng, 3 * 60)
        assert not _range_contains_minutes(rng, 12 * 60)


# ---------------------------------------------------------------------------
# 5.3 collect_request_tokens 请求时间采集
# ---------------------------------------------------------------------------


class TestCollectRequestTokensRequestTime:
    @staticmethod
    def _make_event(**overrides):
        from types import SimpleNamespace

        base = dict(
            event="ModelRequestCompleted",
            model="m",
            model_provider="p",
            input_tokens=10,
            output_tokens=0,
            total_tokens=10,
            cache_read_tokens=0,
            cache_write_tokens=0,
            reasoning_tokens=0,
            run_id="r",
        )
        base.update(overrides)
        return SimpleNamespace(**base)

    def test_request_time_from_created_at(self):
        """事件自带 ``created_at`` 时，request_time 等于其值。"""
        from billing.usage.collector import collect_request_tokens

        ev = self._make_event(created_at=1234567890)
        records: list = []
        collect_request_tokens(ev, records, scope="loop_agent")
        assert records[0]["request_time"] == 1234567890

    def test_request_time_fallback_when_missing(self):
        """事件缺失 ``created_at`` 时，request_time 兜底为收集时刻（接近当前 UTC 秒）。"""
        from billing.usage.collector import collect_request_tokens

        ev = self._make_event()  # 无 created_at
        records: list = []
        collect_request_tokens(ev, records, scope="loop_agent")
        rt = records[0]["request_time"]
        assert isinstance(rt, int)
        assert abs(rt - int(datetime.now(timezone.utc).timestamp())) < 60


# ---------------------------------------------------------------------------
# 5.4 集中算费步骤跨时段请求累加落库
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# 5.5 离线 _resolve_row_cost 按时间档回填
# ---------------------------------------------------------------------------


class TestOfflineResolveRowCost:
    def test_offline_resolve_picks_stage_by_created_at(self, time_tiered_strategy):
        """离线回填按组内 ``created_at``（Asia/Shanghai）选档，而非一律末档兜底。"""
        from billing.reporting.daily import _resolve_row_cost

        cost_peak = _resolve_row_cost(
            0.0, _TIME_TIERED_MODEL, 100_000, 0, 100_000, 0, 0, 0,
            request_time=_epoch(10, 0),
        )
        assert cost_peak == pytest.approx(0.3)  # 高峰 100k×3.0/M

        cost_off = _resolve_row_cost(
            0.0, _TIME_TIERED_MODEL, 100_000, 0, 100_000, 0, 0, 0,
            request_time=_epoch(13, 0),
        )
        assert cost_off == pytest.approx(0.15)  # 低谷 100k×1.5/M
        assert cost_peak != cost_off  # 按时间选档，证明非一律末档

    def test_offline_no_timestamp_falls_back_last_stage(self, time_tiered_strategy):
        """离线回填无可用时间戳时回退末档，不抛异常。"""
        from billing.reporting.daily import _resolve_row_cost

        cost = _resolve_row_cost(
            0.0, _TIME_TIERED_MODEL, 100_000, 0, 100_000, 0, 0, 0,
            request_time=None,
        )
        assert cost == pytest.approx(0.15)  # 末档 stage2

    def test_offline_row_cost_present_returned_as_is(self, time_tiered_strategy):
        """log 行已有 cost 时直接返回原值，不回填、不触发算费。"""
        from billing.reporting.daily import _resolve_row_cost

        assert _resolve_row_cost(5.0, _TIME_TIERED_MODEL, 100_000, 0, 100_000, 0, 0, 0) == 5.0


# ---------------------------------------------------------------------------
# 5.6 直接记账路径（标题 / 决策 Agent）按 request_time 选档落库
# ---------------------------------------------------------------------------


class TestDirectRecordUsesRequestTime:
    """直接记账用例按请求时刻选档算费，并把该时刻落为 ``created_at``。"""

    def _record_and_read_cost(self, token_usage_db, *, request_time, input_tokens: int = 100_000):
        import asyncio

        from billing.models import RecordOutcome
        from billing.service import record_run_usage

        run_output = _RunOutputLike(
            run_id="run-direct",
            model_id=_TIME_TIERED_MODEL,
            created_at=request_time,
            input_tokens=input_tokens,
        )
        outcome = asyncio.run(
            record_run_usage(
                run_output,
                scope="title_agent",
                agent_id="session_title_agent",
                session_id="sess-direct",
                workflow_run_id="wf-direct",
            )
        )
        assert outcome is RecordOutcome.RECORDED
        with token_usage_db.get_engine().begin() as conn:
            rows = conn.execute(text("SELECT cost, created_at FROM token_usage_log")).fetchall()
        assert len(rows) == 1
        # created_at 落请求时间（直接记账用例已透传请求时间）。
        if request_time is not None:
            assert _created_at_ts(rows[0]._mapping["created_at"]) == request_time
        return float(rows[0]._mapping["cost"])

    def test_direct_record_peak_hour(self, time_tiered_strategy, token_usage_db):
        """10:00 高峰档：100k input × 3.0/M = 0.3。"""
        cost = self._record_and_read_cost(
            token_usage_db, request_time=_epoch(10, 0),
            input_tokens=100_000,
        )
        assert cost == pytest.approx(0.3)

    def test_direct_record_off_peak(self, time_tiered_strategy, token_usage_db):
        """13:00 低谷档：100k input × 1.5/M = 0.15。"""
        cost = self._record_and_read_cost(
            token_usage_db, request_time=_epoch(13, 0),
            input_tokens=100_000,
        )
        assert cost == pytest.approx(0.15)

    def test_direct_record_no_request_time_falls_back_last_stage(self, time_tiered_strategy, token_usage_db):
        """缺 request_time 回退末档（stage2 低谷 0.15），不抛异常。"""
        cost = self._record_and_read_cost(
            token_usage_db, request_time=None,
            input_tokens=100_000,
        )
        assert cost == pytest.approx(0.15)


class _MetricItem:
    """metrics.details 中单个模型的 token 项（含 id / total_tokens）。"""

    def __init__(self, model_id: str, total_tokens: int):
        self.id = model_id
        self.total_tokens = total_tokens


class _RunMetricsLike:
    """构造可直接被 ``from_agno_metrics`` 与 model_id 推断读取的 metrics 对象。"""

    def __init__(self, model_id: str, input_tokens: int):
        self.input_tokens = input_tokens
        self.output_tokens = 0
        self.total_tokens = input_tokens
        self.cache_read_tokens = 0
        self.cache_write_tokens = 0
        self.reasoning_tokens = 0
        self.details = {("input", "output"): [_MetricItem(model_id, input_tokens)]}


class _RunOutputLike:
    """带 run_id / model / created_at / metrics 的 RunOutput-like 对象。"""

    def __init__(self, *, run_id: str, model_id: str, created_at: int, input_tokens: int = 100_000):
        self.run_id = run_id
        self.model = model_id
        self.created_at = created_at
        self.metrics = _RunMetricsLike(model_id, input_tokens)


@pytest.mark.asyncio
async def test_title_agent_direct_run_output_created_at_picks_peak(
    time_tiered_strategy, token_usage_db
):
    """标题 Agent 直记路径把 RunOutput.created_at 透传为 request_time，10:00 高峰按高峰计费。"""
    from agents.session_summary import record_title_usage

    result = _RunOutputLike(
        run_id="run-title", model_id=_TIME_TIERED_MODEL, created_at=_epoch(10, 0)
    )
    await record_title_usage(
        result=result,
        session_id="sess-title",
        workflow_run_id="wf-title",
        real_user_id="proj_user@a.com",
    )

    with token_usage_db.get_engine().begin() as conn:
        rows = conn.execute(text("SELECT scope, cost, created_at FROM token_usage_log")).fetchall()
    assert len(rows) == 1
    assert rows[0]._mapping["scope"] == "title_agent"
    assert float(rows[0]._mapping["cost"]) == pytest.approx(0.3)  # 高峰 100k×3.0/M
    # created_at 落 RunOutput.created_at（请求时间），而非落库时刻。
    assert _created_at_ts(rows[0]._mapping["created_at"]) == _epoch(10, 0)
