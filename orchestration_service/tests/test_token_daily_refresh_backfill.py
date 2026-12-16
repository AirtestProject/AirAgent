# coding=utf-8
"""``write_daily`` 离线日聚合与 cost 回填的端到端测试。

覆盖（对应变更 tasks 4.x）：
  - 回填粒度 = 单次模型请求：同一会话跨时段窗（高峰/低谷）的 cost=0 行各按其自身
    ``created_at`` 计价，而不是整组按组内最早时间计价；
  - 跨星期：同一 UTC 日内跨工作日/周末的请求各按其自身星期选档（SQLite 兜底分桶下
    两者会落进同一个日分组，旧口径会整组按最早那条计价）；
  - cost>0 的行不触发回填，原值累加；log 表 cost 不被回写（审计口径不变）；
  - daily 行粒度与 ``session_count``（去重会话数）不受逐请求回填改造影响。

``write_daily`` 内部会自行构造并注入 ``QaAgentPricingStrategy`` 并预热价格，测试用
monkeypatch 替换为该类的无参子类（注入 mock 客户端），避免真实网络请求。
"""

from __future__ import annotations

import os
import sys

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo

import pytest
from sqlalchemy import create_engine, text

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
)

_SH = ZoneInfo("Asia/Shanghai")
_MODEL = "weekend-daily-model"

# 2026-08-21 为周五(5)、08-22 为周六(6)。
_FRIDAY = 21
_SATURDAY = 22


def _epoch(day: int, hour: int, minute: int = 0) -> int:
    """Asia/Shanghai 钟面时间 → Unix 秒。"""
    return int(datetime(2026, 8, day, hour, minute, tzinfo=_SH).timestamp())


def _price() -> LLMPrice:
    """工作日高峰 09:00-12:00（3.0/M）、工作日其余时段（1.5/M）、周末全天（0.5/M）。"""
    return LLMPrice(
        model_name=_MODEL,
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
                        )
                    ],
                    input_tokens=TokenPrice(weight=0.003),
                    output_tokens=TokenPrice(weight=0.009),
                    cache_read_tokens=TokenPrice(weight=0.0001),
                ),
                OneTierLLMPrice(
                    stage=2,
                    weekdays=[1, 2, 3, 4, 5],
                    ranges=[
                        TimeRangeLLMPrice(
                            start=TimePointLLMPrice(hour=12, minute=0),
                            end=TimePointLLMPrice(hour=9, minute=0),
                        )
                    ],
                    input_tokens=TokenPrice(weight=0.0015),
                    output_tokens=TokenPrice(weight=0.0045),
                    cache_read_tokens=TokenPrice(weight=0.00005),
                ),
                OneTierLLMPrice(
                    stage=3,
                    weekdays=[6, 7],
                    ranges=[
                        TimeRangeLLMPrice(
                            start=TimePointLLMPrice(hour=0, minute=0),
                            end=TimePointLLMPrice(hour=24, minute=0),
                        )
                    ],
                    input_tokens=TokenPrice(weight=0.0005),
                    output_tokens=TokenPrice(weight=0.0015),
                    cache_read_tokens=TokenPrice(weight=0.00002),
                ),
            ],
        ),
    )


class _MockClient:
    """mock WebApiClient：只回本测试的模型价格，不发网络请求。"""

    async def get_llm_price(self, model_name: str) -> LLMPrice | None:
        return _price() if model_name == _MODEL else None


class _NoNetworkStrategy(QaAgentPricingStrategy):
    """无参构造的 QaAgentPricingStrategy 子类，注入 mock 客户端（供 write_daily 自建实例用）。"""

    def __init__(self) -> None:
        super().__init__(client=_MockClient())


@pytest.fixture
def refresh_offline(monkeypatch):
    """独立 sqlite 内存引擎，屏蔽 write_daily 内部的网络定价。"""
    from billing.db import engine as mod
    from billing.db.schema import token_usage_log
    from billing_testkit import configure_test_engine, reset_test_engine
    from billing.reporting import daily as refresh_mod

    engine = create_engine("sqlite:///:memory:")
    configure_test_engine(engine)
    monkeypatch.setattr(refresh_mod, "QaAgentPricingStrategy", _NoNetworkStrategy)
    yield mod, refresh_mod
    reset_pricing_strategy()
    reset_test_engine()


def _insert_log(
    mod,
    *,
    run_id: str,
    session_id: str,
    request_time: int,
    input_tokens: int = 100_000,
    cost: float = 0.0,
    scope: str = "loop_agent",
) -> None:
    """直接插入一条 log 行（cost 默认 0，模拟"写入时定价缺失"的历史行）。"""
    from billing.db.schema import token_usage_log

    with mod.get_engine().begin() as conn:
        conn.execute(
            token_usage_log.insert().values(
                run_id=run_id,
                scope=scope,
                agent_id="agent-1",
                session_id=session_id,
                project="proj",
                email="u@x.com",
                workflow_run_id="wf-1",
                model_id=_MODEL,
                input_tokens=input_tokens,
                total_tokens=input_tokens,
                cost=cost,
                # created_at 落请求发生时刻（UTC 墙钟），与生产 record_usage 口径一致
                created_at=datetime.fromtimestamp(request_time, timezone.utc).replace(tzinfo=None),
            )
        )


def _daily_rows(mod) -> list[dict]:
    """读取 token_usage_daily 全部行。"""
    with mod.get_engine().begin() as conn:
        rows = conn.execute(
            text(
                "SELECT date, scope, agent_id, model_id, project, email, session_count, "
                "input_tokens, total_tokens, cost FROM token_usage_daily"
            )
        ).fetchall()
    return [dict(r._mapping) for r in rows]


def _log_costs(mod) -> list[tuple[str, float]]:
    """读取 log 表 (run_id, cost)，用于确认 log 不被回写。"""
    with mod.get_engine().begin() as conn:
        rows = conn.execute(
            text("SELECT run_id, cost FROM token_usage_log ORDER BY run_id")
        ).fetchall()
    return [(r._mapping["run_id"], float(r._mapping["cost"])) for r in rows]


class TestWriteDailyPerRequestBackfill:
    def test_backfills_each_request_by_its_own_time_window(self, refresh_offline):
        """同一会话跨时段窗的两条 cost=0 请求各按其自身时刻计价（非整组按最早时间）。"""
        mod, refresh_mod = refresh_offline
        # 同一会话、同一模型、同一（上海）日：10:00 高峰档 3.0/M、13:00 工作日低谷 1.5/M
        _insert_log(mod, run_id="run#0", session_id="s1", request_time=_epoch(_FRIDAY, 10, 0))
        _insert_log(mod, run_id="run#1", session_id="s1", request_time=_epoch(_FRIDAY, 13, 0))

        written = refresh_mod.refresh_daily_backfilled_cost(date(2026, 8, 21), date(2026, 8, 21))
        assert written == 1  # 同一天/同 agent/同模型/同 project/email → 一行 daily

        rows = _daily_rows(mod)
        assert len(rows) == 1
        # 逐请求精确：100k×3.0/M + 100k×1.5/M = 0.30 + 0.15 = 0.45
        # （旧口径：整组 200k 按最早 10:00 高峰档 = 0.60）
        assert float(rows[0]["cost"]) == pytest.approx(0.45)
        assert int(rows[0]["input_tokens"]) == 200_000
        assert int(rows[0]["session_count"]) == 1

    def test_backfills_across_weekday_and_weekend_boundary(self, refresh_offline):
        """跨工作日/周末的两条 cost=0 请求各按其自身星期选档。

        断言刻意只看**费用汇总**而不看 daily 行数：这两条请求的上海自然日不同
        （周五 / 周六），在 Postgres 上会被分成两行 daily（各 0.15 / 0.05），而在
        SQLite 兜底分桶下同属一个 UTC 日、合成一行（0.20）。逐请求回填后两种后端
        的总额一致，与分桶口径无关。
        """
        mod, refresh_mod = refresh_offline
        # 上海 周五 23:30（工作日低谷 1.5/M）与 周六 00:30（周末全天 0.5/M）：
        # 两者 UTC 日同为 08-21，SQLite 日分桶下会落进同一日分组（旧口径会整组按
        # 最早那条的工作日档计价 = 0.30）。
        _insert_log(mod, run_id="run#0", session_id="s1", request_time=_epoch(_FRIDAY, 23, 30))
        _insert_log(mod, run_id="run#1", session_id="s1", request_time=_epoch(_SATURDAY, 0, 30))

        refresh_mod.refresh_daily_backfilled_cost(date(2026, 8, 21), date(2026, 8, 22))

        rows = _daily_rows(mod)
        # 逐请求精确：100k×1.5/M + 100k×0.5/M = 0.15 + 0.05 = 0.20（旧口径 0.30）
        assert sum(float(r["cost"]) for r in rows) == pytest.approx(0.20)
        assert sum(int(r["input_tokens"]) for r in rows) == 200_000
        assert sum(int(r["session_count"]) for r in rows) == 1  # 同一会话只计一次

    def test_existing_cost_rows_are_summed_not_recomputed(self, refresh_offline):
        """cost>0 的行不触发回填，按原值累加。"""
        mod, refresh_mod = refresh_offline
        _insert_log(
            mod, run_id="run#0", session_id="s1",
            request_time=_epoch(_FRIDAY, 10, 0), cost=7.5,
        )
        _insert_log(
            mod, run_id="run#1", session_id="s1",
            request_time=_epoch(_FRIDAY, 13, 0), cost=1.25,
        )

        refresh_mod.refresh_daily_backfilled_cost(date(2026, 8, 21), date(2026, 8, 21))

        rows = _daily_rows(mod)
        assert len(rows) == 1
        assert float(rows[0]["cost"]) == pytest.approx(8.75)

    def test_log_table_cost_is_not_rewritten(self, refresh_offline):
        """回填只写 daily 表：log 表 cost 保持原始 0（审计口径不变）。"""
        mod, refresh_mod = refresh_offline
        _insert_log(mod, run_id="run#0", session_id="s1", request_time=_epoch(_FRIDAY, 10, 0))
        _insert_log(mod, run_id="run#1", session_id="s1", request_time=_epoch(_FRIDAY, 13, 0))

        refresh_mod.refresh_daily_backfilled_cost(date(2026, 8, 21), date(2026, 8, 21))

        assert _log_costs(mod) == [("run#0", 0.0), ("run#1", 0.0)]
        assert float(_daily_rows(mod)[0]["cost"]) == pytest.approx(0.45)

    def test_session_count_counts_distinct_sessions(self, refresh_offline):
        """session_count 仍为去重后的会话数（逐请求读取不应把它放大成请求数）。"""
        mod, refresh_mod = refresh_offline
        for i, (session_id, ts) in enumerate(
            [
                ("s1", _epoch(_FRIDAY, 10, 0)),
                ("s1", _epoch(_FRIDAY, 11, 0)),
                ("s2", _epoch(_FRIDAY, 13, 0)),
            ]
        ):
            _insert_log(mod, run_id=f"run#{i}", session_id=session_id, request_time=ts)

        refresh_mod.refresh_daily_backfilled_cost(date(2026, 8, 21), date(2026, 8, 21))

        rows = _daily_rows(mod)
        assert len(rows) == 1
        assert int(rows[0]["session_count"]) == 2  # s1 / s2
        # 100k×3.0/M（10:00）+ 100k×3.0/M（11:00）+ 100k×1.5/M（13:00）= 0.30+0.30+0.15
        assert float(rows[0]["cost"]) == pytest.approx(0.75)

    def test_multi_range_policy_also_backfills_per_request(self, refresh_offline, monkeypatch):
        """既有多时段 policy 同样逐请求回填（本改造不限新 policy）。"""
        mod, refresh_mod = refresh_offline
        price = _price()
        # 改成仅有"工作日高峰 / 其余"两档的多时段口径，去掉星期维度
        price.pricing.policy = "daily_schedule_multi_range"
        for tier in price.pricing.tiers:
            tier.weekdays = None

        class _MultiRangeClient:
            async def get_llm_price(self, model_name: str):
                return price if model_name == _MODEL else None

        class _MultiRangeStrategy(QaAgentPricingStrategy):
            def __init__(self) -> None:
                super().__init__(client=_MultiRangeClient())

        monkeypatch.setattr(refresh_mod, "QaAgentPricingStrategy", _MultiRangeStrategy)

        _insert_log(mod, run_id="run#0", session_id="s1", request_time=_epoch(_FRIDAY, 10, 0))
        _insert_log(mod, run_id="run#1", session_id="s1", request_time=_epoch(_FRIDAY, 13, 0))

        refresh_mod.refresh_daily_backfilled_cost(date(2026, 8, 21), date(2026, 8, 21))

        # 10:00 高峰 3.0/M → 0.30；13:00 其余时段 1.5/M → 0.15（档位按 12:00-09:00 的
        # 跨午夜窗口命中，即"工作日 12:00 之后到次日 09:00"）
        assert float(_daily_rows(mod)[0]["cost"]) == pytest.approx(0.45)

    def test_scope_outside_detail_scopes_is_ignored(self, refresh_offline):
        """非明细 scope（如 hitl 等）不进入 daily 表。"""
        mod, refresh_mod = refresh_offline
        _insert_log(
            mod, run_id="run#0", session_id="s1",
            request_time=_epoch(_FRIDAY, 10, 0), scope="other_scope",
        )

        written = refresh_mod.refresh_daily_backfilled_cost(date(2026, 8, 21), date(2026, 8, 21))

        assert written == 0
        assert _daily_rows(mod) == []

    def test_rewrite_is_idempotent_and_covers_range(self, refresh_offline):
        """覆盖式重算：区间内重复执行不会产生重复行，且 token/cost 稳定。"""
        mod, refresh_mod = refresh_offline
        _insert_log(mod, run_id="run#0", session_id="s1", request_time=_epoch(_FRIDAY, 10, 0))
        _insert_log(mod, run_id="run#1", session_id="s1", request_time=_epoch(_FRIDAY, 13, 0))

        refresh_mod.refresh_daily_backfilled_cost(date(2026, 8, 21), date(2026, 8, 21))
        first = _daily_rows(mod)
        refresh_mod.refresh_daily_backfilled_cost(date(2026, 8, 21), date(2026, 8, 21))
        second = _daily_rows(mod)

        assert len(first) == len(second) == 1
        assert float(first[0]["cost"]) == pytest.approx(float(second[0]["cost"]))
        assert int(first[0]["input_tokens"]) == int(second[0]["input_tokens"]) == 200_000

    def test_backfill_uses_local_holiday_calendar(
        self, refresh_offline, tmp_path, monkeypatch
    ):
        """离线回填直接使用本地文件中的放假日，无需日历网络预热。"""
        from utils import holiday_calendar
        from utils.holiday_calendar import load_holiday_calendar_config

        mod, refresh_mod = refresh_offline
        path = tmp_path / "calendar.yaml"
        path.write_text('holidays: ["20260821"]\n', encoding="utf-8")
        monkeypatch.setattr(
            holiday_calendar, "_CONFIG", load_holiday_calendar_config(path)
        )
        price = _price()
        price.pricing.policy = "daily_schedule_holiday"
        for tier in price.pricing.tiers[:2]:
            tier.days = ["workday"]
        price.pricing.tiers[2].days = ["weekend", "statutory_holiday"]

        class HolidayClient:
            async def get_llm_price(self, model_name):
                return price if model_name == _MODEL else None

        monkeypatch.setattr(
            refresh_mod,
            "QaAgentPricingStrategy",
            lambda: QaAgentPricingStrategy(client=HolidayClient()),
        )
        _insert_log(mod, run_id="run#0", session_id="s1", request_time=_epoch(_FRIDAY, 10, 0))

        refresh_mod.refresh_daily_backfilled_cost(date(2026, 8, 21), date(2026, 8, 21))

        assert float(_daily_rows(mod)[0]["cost"]) == pytest.approx(0.05)

    def test_write_failure_rolls_back_whole_range(self, refresh_offline, monkeypatch):
        """写入中途异常时整个区间回滚：不留下"已删未写"的部分区间。

        日刷新把区间删除、明细读取、聚合与 upsert 放在同一事务内；这里让最后一步写入
        抛错，断言刷新前的 daily 数据仍在。
        """
        mod, refresh_mod = refresh_offline
        _insert_log(mod, run_id="run#0", session_id="s1", request_time=_epoch(_FRIDAY, 10, 0))
        refresh_mod.refresh_daily_backfilled_cost(date(2026, 8, 21), date(2026, 8, 21))
        before = _daily_rows(mod)
        assert len(before) == 1

        # 新增一条明细并让下一次刷新在写入阶段失败。
        _insert_log(mod, run_id="run#1", session_id="s1", request_time=_epoch(_FRIDAY, 13, 0))

        def _boom(*args, **kwargs):
            raise RuntimeError("boom")

        monkeypatch.setattr(refresh_mod, "upsert_daily_row", _boom)
        with pytest.raises(RuntimeError):
            refresh_mod.refresh_daily_backfilled_cost(date(2026, 8, 21), date(2026, 8, 21))

        after = _daily_rows(mod)
        # 删除也在同一事务里被回滚：区间内原有行保持原样。
        assert len(after) == 1
        assert int(after[0]["input_tokens"]) == int(before[0]["input_tokens"]) == 100_000
