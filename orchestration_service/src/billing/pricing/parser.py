# coding=utf-8
"""定价规则解析：把上游价目条目解析为 ``ModelPricingRule``。

上游按「token 类型 × 星期/日期类型 × 时段」拆档，解析阶段只为定义了该 token 类型的
档位建档，避免零价档位抢占首位命中。本模块不做 I/O。

公共入口为 ``parse_pricing_rule``，字段解析辅助函数只供模块内部使用。
"""

from __future__ import annotations

from typing import Any

from agno.utils.log import log_warning

from billing.pricing.day_type import parse_day_types
from billing.pricing.models import (
    HOLIDAY_TIERED_POLICY,
    TIME_TIERED_POLICY,
    WEEKEND_TIERED_POLICY,
    FixedPricing,
    ModelPricingRule,
    PricingTier,
    TieredPricing,
    TimeOfDay,
    TimeRange,
)

_TIME_BASED_POLICIES = frozenset(
    {TIME_TIERED_POLICY, WEEKEND_TIERED_POLICY, HOLIDAY_TIERED_POLICY}
)


def _parse_time_ranges(ranges_data: Any) -> list[TimeRange]:
    """解析时段条目的 ``ranges`` 字段为 ``TimeRange`` 列表。

    ranges 形如 ``[{start: {hour, minute}, end: {hour, minute}}, ...]``，
    ``hour`` 可为 24（日末，换算分钟数为 1440）。非法条目跳过。

    Args:
        ranges_data: 上游条目中的 ranges 字段。

    Returns:
        list[TimeRange]：解析后的时间窗列表；非法输入返回空列表。
    """
    if not isinstance(ranges_data, list):
        return []
    result: list[TimeRange] = []
    for item in ranges_data:
        if not isinstance(item, dict):
            continue
        start_data = item.get("start") or {}
        end_data = item.get("end") or {}
        start = TimeOfDay(
            hour=int(start_data.get("hour", 0) or 0),
            minute=int(start_data.get("minute", 0) or 0),
        )
        end = TimeOfDay(
            hour=int(end_data.get("hour", 0) or 0),
            minute=int(end_data.get("minute", 0) or 0),
        )
        result.append(TimeRange(start=start, end=end))
    return result


def _parse_weekdays(weekdays_data: Any) -> list[int]:
    """解析条目中的 ``weekdays`` 字段为 ISO 星期列表（1=周一 ~ 7=周日）。

    weekdays 形如 ``[1, 2, 3, 4, 5]``。为兼容上游可能给出的字符串数字
    （如 ``"1"``），统一按整数解析；无法解析、布尔值以及不在 1~7 范围内的取值
    一律跳过，重复取值去重并保留上游顺序。

    Args:
        weekdays_data: 上游条目中的 weekdays 字段。

    Returns:
        list[int]：去重后的 ISO 星期列表；非法输入返回空列表
            （语义为"不受星期限制"）。
    """
    if not isinstance(weekdays_data, list):
        return []
    result: list[int] = []
    for item in weekdays_data:
        # 布尔值是 int 的子类，但它不是有意义的星期取值，显式排除。
        if isinstance(item, bool):
            continue
        # 浮点仅在其为整数值时接受（1.0 → 1）；1.9 这类取值不可解释为星期，跳过。
        if isinstance(item, float) and not item.is_integer():
            continue
        try:
            day = int(item)
        except (TypeError, ValueError):
            continue
        if 1 <= day <= 7 and day not in result:
            result.append(day)
    return result


def parse_pricing_rule(data: dict) -> ModelPricingRule:
    """从单个模型的 JSON dict 解析为 ``ModelPricingRule``。

    支持模型级固定计费（``type="fixed"``）和模型级阶梯计费（``type="tiered"``）。
    阶梯计费为整段定价：按 ``policy`` 基准量选定唯一阶梯，所有 token 类型共享
    同一 tier 边界、各 tier 内单价可不同；选定阶梯后全部 token 按该阶梯单价计费。
    ``policy="daily_schedule_multi_range"`` 时按请求时刻（Asia/Shanghai 钟面时间窗）
    选档，请求时刻不落入任何档位时间窗或请求时间缺失时回退最后一个档位。
    ``policy="daily_schedule_weekend"`` 时按请求发生日的星期几（``weekdays``，
    1=周一 ~ 7=周日）与请求时刻（``ranges``）共同选档，未命中任何档位或请求时间
    缺失时同样回退最后一个档位。
    ``policy="daily_schedule_holiday"`` 时按请求发生日的日期类型（``days``：
    ``workday`` / ``weekend`` / ``statutory_holiday``）与请求时刻（``ranges``）共同
    选档，兜底规则同上。

    Args:
        data: 一个模型条目或 default 段的 dict。

    Returns:
        ModelPricingRule: 解析后的定价规则对象。
    """
    token_fields = (
        "input_tokens",
        "output_tokens",
        "cache_read_tokens",
        "cache_write_tokens",
        "reasoning_tokens",
    )
    pricing_type = data.get("type", "fixed")

    kwargs: dict[str, FixedPricing | TieredPricing] = {}

    if pricing_type == "tiered":
        tiers_data = data.get("tiers", [])
        if not isinstance(tiers_data, list):
            tiers_data = []

        # policy 决定选定阶梯所依据的基准量；非法/缺失值回退为 total_tokens
        policy = str(data.get("policy", "total_tokens")).strip().lower()
        if policy not in (
            "total_tokens",
            "prompt_tokens",
            TIME_TIERED_POLICY,
            WEEKEND_TIERED_POLICY,
            HOLIDAY_TIERED_POLICY,
        ):
            policy = "total_tokens"

        if policy in _TIME_BASED_POLICIES:
            # 按请求时间选档：tiers 带 stage + ranges（每日钟面时间窗，星期+时段化
            # 还带 weekdays、日期类型+时段化还带 days），不按 up_to 排序，保持上游
            # tiers 数组顺序（即上游给出的 stage 顺序——stage 本身只作标识，不参与
            # 排序，见 _select_stage_index_by_time）；各 token 类型共享同一档位结构，
            # 各档位单价可不同。
            #
            # 上游按「token 类型 × 星期/日期类型 × 时段」拆档（单个档位通常只定义一种
            # token 类型的价格），因此**只为定义了该 token 类型的档位建档**：否则那些
            # "未定义该类型"的档位会以 0 价混进该类型的候选列表并抢占首位命中，
            # 导致该类型按 0 计费。
            weekday_condition_seen = False
            day_type_condition_seen = False
            for field_name in token_fields:
                field_tiers: list[PricingTier] = []
                for tier_data in tiers_data:
                    if not isinstance(tier_data, dict):
                        continue
                    field_data = tier_data.get(field_name)
                    if not isinstance(field_data, dict):
                        continue
                    price = float(field_data.get("price_per_million", 0))
                    ranges = _parse_time_ranges(tier_data.get("ranges"))
                    # weekdays 仅星期+时段化口径使用，days 仅日期类型+时段化口径使用；
                    # 其余口径保持空列表，使其选档完全不受该维度影响。
                    weekdays = (
                        _parse_weekdays(tier_data.get("weekdays"))
                        if policy == WEEKEND_TIERED_POLICY
                        else []
                    )
                    days = (
                        parse_day_types(tier_data.get("days"))
                        if policy == HOLIDAY_TIERED_POLICY
                        else []
                    )
                    if weekdays:
                        weekday_condition_seen = True
                    if days:
                        day_type_condition_seen = True
                    field_tiers.append(
                        PricingTier(
                            price_per_million=price,
                            ranges=ranges,
                            weekdays=weekdays,
                            days=days,
                        )
                    )
                kwargs[field_name] = TieredPricing(tiers=field_tiers, policy=policy)
            # 条件全部缺失时，空 weekdays / days 会让每个档位"不受该维度限制"，policy
            # 静默退化为纯时段选档（费用按错误档位计算且不触发选档告警）。此处显式告警，
            # 便于发现上游漏配或同步链路丢字段。
            if policy == WEEKEND_TIERED_POLICY and not weekday_condition_seen:
                log_warning(
                    "daily_schedule_weekend 价格条目未提供任何有效 weekdays，"
                    "该模型将退化为仅按时刻选档"
                )
            if policy == HOLIDAY_TIERED_POLICY and not day_type_condition_seen:
                log_warning(
                    "daily_schedule_holiday 价格条目未提供任何有效 days，"
                    "该模型将退化为仅按时刻选档"
                )
        else:
            # 解析 tier 边界并排序；None（无上限）放最后
            parsed_tiers: list[tuple[int | None, dict]] = []
            for tier in tiers_data:
                if not isinstance(tier, dict):
                    continue
                up_to = tier.get("up_to")
                up_to = int(up_to) if up_to is not None else None
                parsed_tiers.append((up_to, tier))
            parsed_tiers.sort(key=lambda x: (x[0] is None, x[0] or 0))

            # 为每个 token 类型构建相同的 tier 结构（各 tier 单价可不同），共享同一 policy
            for field_name in token_fields:
                field_tiers = []
                for up_to, tier_data in parsed_tiers:
                    field_data = tier_data.get(field_name, {})
                    if not isinstance(field_data, dict):
                        field_data = {}
                    price = float(field_data.get("price_per_million", 0))
                    field_tiers.append(PricingTier(up_to=up_to, price_per_million=price))
                kwargs[field_name] = TieredPricing(tiers=field_tiers, policy=policy)
    else:
        # 固定计费：每个 token 类型直接读取 price_per_million
        for field_name in token_fields:
            field_data = data.get(field_name, {})
            if not isinstance(field_data, dict):
                field_data = {}
            price = float(field_data.get("price_per_million", 0))
            kwargs[field_name] = FixedPricing(price_per_million=price)

    return ModelPricingRule(**kwargs)


__all__ = ["parse_pricing_rule"]
