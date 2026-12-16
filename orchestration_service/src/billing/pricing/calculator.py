# coding=utf-8
"""算费内核：按定价规则与 token 用量计算费用，并承担按时间/星期/日期类型的选档。

纯计算模块：不发起网络或数据库 I/O，不依赖 Agno 的模型/事件类型，只读共享日历缓存
（``classify_day``）。所有金额单位为元。

公共入口为 ``calculate_cost_from_rule``，选档辅助函数只供模块内部使用。
"""

from __future__ import annotations

from datetime import datetime

from agno.utils.log import log_warning

from billing.pricing.day_type import classify_day
from billing.pricing.models import (
    HOLIDAY_TIERED_POLICY,
    TIME_TIERED_POLICY,
    WEEKEND_TIERED_POLICY,
    FixedPricing,
    ModelPricingRule,
    PricingTier,
    TieredPricing,
    TimeRange,
)
from billing.time import (
    request_time_minutes,
    request_time_weekday_and_minutes,
    to_billing_local,
)


def calculate_cost_from_rule(
    rule: ModelPricingRule,
    input_tokens: int = 0,
    output_tokens: int = 0,
    cache_read_tokens: int = 0,
    cache_write_tokens: int = 0,
    reasoning_tokens: int = 0,
    total_tokens: int = 0,
    request_time: int | float | datetime | None = None,
) -> float:
    """根据定价规则与 token 用量计算费用（算费主体，供各 PricingStrategy 复用）。

    将定价规则到费用的换算逻辑抽离为独立函数，使不同价格源（如 MultiAgentWeb）
    的策略能复用同一套 fixed / tiered 计费口径，避免算费逻辑重复。

    Args:
        rule: 已解析的模型定价规则。
        input_tokens / output_tokens / cache_read_tokens / cache_write_tokens
            / reasoning_tokens: 各维度 token 数量。
        total_tokens: 总计 token 数量，用于 ``policy=total_tokens`` 的阶梯选档。
        request_time: 请求时间（Unix 秒或 datetime）。按请求时间选档的 policy
            （``daily_schedule_multi_range`` / ``daily_schedule_weekend`` /
            ``daily_schedule_holiday``）时按请求时刻选档；缺失或未命中任何档位时
            回退最后一个档位。

    Returns:
        float: 费用金额（元）。
    """
    # input_tokens 中已经包含了 cache_read_tokens，
    # 需要减去以避免按 input 单价重复计费（缓存 token 只应按 cache 单价计费）
    actual_input_tokens = max(0, input_tokens - cache_read_tokens)

    # 整段定价：**每个 token 类型各自选档**——上游按「token 类型 × 星期/时段」拆档，
    # 单个档位通常只定义一种 token 类型，因此各类型的档位列表互不相同，必须按各自
    # 列表与同一 policy/请求时间选档（选定后该类型的全部 token 按该档单价计费）。
    # all-in-one 档位格式（每个档位都定义全部 token 类型）下各类型列表一致，
    # 选出的下标相同，与既有"单一档位下标作用于所有类型"的行为完全一致。
    # fixed 字段不参与选档，按其固定单价计费。
    field_counts: tuple[tuple[FixedPricing | TieredPricing, int], ...] = (
        (rule.input_tokens, actual_input_tokens),
        (rule.output_tokens, output_tokens),
        (rule.cache_read_tokens, cache_read_tokens),
        (rule.cache_write_tokens, cache_write_tokens),
        (rule.reasoning_tokens, reasoning_tokens),
    )

    # 选档告警只在其中一个字段上报一次：各字段共享同一 request_time，
    # "未命中/缺时间"通常是整体性的，逐字段重复告警只会产生噪声。
    warn_target = next(
        (p for p, _ in field_counts if isinstance(p, TieredPricing) and p.tiers),
        None,
    )

    total = 0.0
    for pricing, token_count in field_counts:
        if not isinstance(pricing, TieredPricing):
            # fixed 计费字段不受阶梯影响。
            total += _calculate_field_cost(pricing, token_count)
            continue
        idx = _select_tier_index_for_field(
            pricing,
            input_tokens=input_tokens,
            total_tokens=total_tokens,
            request_time=request_time,
            warn=pricing is warn_target,
        )
        total += _tier_cost_at(pricing, idx, token_count)
    return total


def _select_tier_index_for_field(
    pricing: TieredPricing,
    *,
    input_tokens: int,
    total_tokens: int,
    request_time: int | float | datetime | None,
    warn: bool = True,
) -> int:
    """按该 token 类型自己的档位列表与 policy 选定档位下标。

    Args:
        pricing: 该 token 类型的阶梯定价（含其专属档位列表与 policy）。
        input_tokens: 输入 token 数（``policy=prompt_tokens`` 的选档基准）。
        total_tokens: 总计 token 数（``policy=total_tokens`` 的选档基准）。
        request_time: 请求时间（Unix 秒或 datetime）。
        warn: 是否记录回退告警（同一请求的多个 token 类型共用一次告警）。

    Returns:
        int: 选定档位在该 token 类型档位列表中的下标。
    """
    if pricing.policy == HOLIDAY_TIERED_POLICY:
        return _select_stage_index_by_day_type_and_time(
            pricing.tiers, request_time, warn=warn
        )
    if pricing.policy == WEEKEND_TIERED_POLICY:
        return _select_stage_index_by_weekday_and_time(
            pricing.tiers, request_time, warn=warn
        )
    if pricing.policy == TIME_TIERED_POLICY:
        return _select_stage_index_by_time(pricing.tiers, request_time, warn=warn)
    base = input_tokens if pricing.policy == "prompt_tokens" else total_tokens
    return _select_tier_index(pricing.tiers, base)


def _calculate_field_cost(
    pricing: FixedPricing | TieredPricing,
    token_count: int,
) -> float:
    """根据定价规则和 token 数量计算单个字段的费用（仅用于 fixed 计费）。

    tiered 计费走整段定价路径（``_tier_cost_at``），不经过本函数。

    Args:
        pricing: 该 token 类型的定价规则。
        token_count: token 数量。

    Returns:
        float: 该字段的费用（单位：元）。
    """
    if token_count <= 0:
        return 0.0

    if isinstance(pricing, FixedPricing):
        return (token_count / 1_000_000.0) * pricing.price_per_million

    return 0.0


def _select_tier_index(tiers: list[PricingTier], base: int) -> int:
    """按基准 token 量选定唯一阶梯的下标（整段定价核心）。

    tiers 已按 ``up_to`` 升序排列（``None`` 表示无上限，放最后）。规则：
      - base 落入第一个 ``up_to is not None and base <= up_to`` 的阶梯；
      - 若超过所有有限上限，落入最后一个阶梯（应为无上限末档）；
      - tiers 为空时返回 0（下游按缺失处理，单价为 0）。

    Args:
        tiers: 阶梯列表（已按 up_to 升序）。
        base: 选定阶梯所依据的基准 token 量。

    Returns:
        int: 选定阶梯在 tiers 中的下标。
    """
    if not tiers:
        return 0
    for idx, tier in enumerate(tiers):
        if tier.up_to is not None and base <= tier.up_to:
            return idx
    # 超过所有有限上限：落入最后一个阶梯（应为无上限末档）
    return len(tiers) - 1


def _tier_cost_at(
    pricing: FixedPricing | TieredPricing,
    idx: int,
    token_count: int,
) -> float:
    """整段定价：按已选定的阶梯下标取单价，对该字段 token 量计费。

    fixed 字段不受阶梯影响，直接按其固定单价计费；tiered 字段取 ``tiers[idx]``
    的单价（下标越界或 tiers 为空时按 0 单价处理）。

    Args:
        pricing: 该 token 类型的定价规则。
        idx: 已选定的阶梯下标（由 ``_select_tier_index`` 给出）。
        token_count: 该字段的 token 数量。

    Returns:
        float: 该字段的费用（单位：元）。
    """
    if token_count <= 0:
        return 0.0

    if isinstance(pricing, FixedPricing):
        return (token_count / 1_000_000.0) * pricing.price_per_million

    if isinstance(pricing, TieredPricing) and 0 <= idx < len(pricing.tiers):
        price = pricing.tiers[idx].price_per_million
        return (token_count / 1_000_000.0) * price

    return 0.0


# ---------------------------------------------------------------------------
# 按请求时间选档：daily_schedule_multi_range（仅时刻）/
# daily_schedule_weekend（星期几 + 时刻）/
# daily_schedule_holiday（日期类型 + 时刻）
# ---------------------------------------------------------------------------


def _request_time_day_type_and_minutes(
    request_time: int | float | datetime,
) -> tuple[str, int]:
    """把请求时间换算为 Asia/Shanghai 时区的 ``(计费日期类型, 当日分钟数)``。

    日期类型+时段计费需要同时用到两者，合并为一次时区换算，避免重复转换。

    Args:
        request_time: 请求时间。Unix 秒（int/float，UTC）或 datetime（无时区视为 UTC）。

    Returns:
        tuple[str, int]: ``("workday" / "weekend" / "statutory_holiday"，当日分钟数 0~1439)``。
    """
    local = to_billing_local(request_time)
    return classify_day(local.date()), local.hour * 60 + local.minute


def _range_contains_minutes(rng: TimeRange, t: int) -> bool:
    """判断当日分钟数 ``t`` 是否落在时间窗内（左闭右开 ``[start, end)``）。

    跨午夜窗口（end 分钟数 < start）命中条件为 ``t >= start or t < end``。

    Args:
        rng: 时间窗。
        t: 当日分钟数。

    Returns:
        bool：是否命中。
    """
    start, end = rng.to_minutes()
    if start <= end:
        return start <= t < end
    return t >= start or t < end


def _select_stage_index_by_time(
    tiers: list[PricingTier],
    request_time: int | float | datetime | None,
    *,
    warn: bool = True,
) -> int:
    """按时段选档：返回第一个其时间窗覆盖请求时刻的档位下标（整段定价核心）。

    规则：
      - 请求时间换算到 Asia/Shanghai 取当日分钟数，与各档位 ``ranges`` 做左闭右开
        匹配（跨午夜档位按 ``t >= start or t < end``）；
      - 首个命中即选中（保持上游 stage 顺序）；
      - 请求时间缺失或请求时刻不落入任何档位时间窗（上游 ranges 未覆盖全天）时，
        回退**最后一个档位**（末档）并记告警，避免偶发算费为 0。

    Args:
        tiers: 时段化档位列表（``ranges`` 非空）。
        request_time: 请求时间（Unix 秒或 datetime）；为 None 时回退末档。
        warn: 是否记录回退告警（同一请求的多个 token 类型共用一次告警时为 False）。

    Returns:
        int: 选中的档位下标。
    """
    if not tiers:
        return 0
    if request_time is None:
        if warn:
            log_warning("时段化计费缺少请求时间（request_time=None），回退末档")
        return len(tiers) - 1
    t = request_time_minutes(request_time)
    for idx, tier in enumerate(tiers):
        if any(_range_contains_minutes(rng, t) for rng in tier.ranges):
            return idx
    if warn:
        log_warning("请求时刻未命中任何时段档位（上游 ranges 未覆盖全天），回退末档")
    return len(tiers) - 1


def _select_stage_index_by_weekday_and_time(
    tiers: list[PricingTier],
    request_time: int | float | datetime | None,
    *,
    warn: bool = True,
) -> int:
    """按"星期几 + 时段"联合选档：返回第一个两个条件同时命中的档位下标。

    规则（与 ``_select_stage_index_by_time`` 同一套整段定价口径，只是多一个星期条件）：
      - 请求时间换算到 Asia/Shanghai，取 ISO 星期（1=周一 ~ 7=周日）与当日分钟数；
      - 档位命中需**同时**满足：档位 ``weekdays`` 为空或包含请求星期，且请求时刻落入
        该档位某个 ``ranges`` 时间窗（左闭右开，跨午夜窗口按 ``t >= start or t < end``）；
      - 首个命中即选中（保持上游 stage 顺序）；
      - 请求时间缺失、请求星期不在任何档位的 ``weekdays`` 内、或请求时刻不落入任何
        档位时间窗时，回退**最后一个档位**（末档）并记告警，避免偶发算费为 0。

    Args:
        tiers: 星期+时段化档位列表（``ranges`` 非空；``weekdays`` 可为空表示不限星期）。
        request_time: 请求时间（Unix 秒或 datetime）；为 None 时回退末档。
        warn: 是否记录回退告警（同一请求的多个 token 类型共用一次告警时为 False）。

    Returns:
        int: 选中的档位下标。
    """
    if not tiers:
        return 0
    if request_time is None:
        if warn:
            log_warning("星期+时段计费缺少请求时间（request_time=None），回退末档")
        return len(tiers) - 1
    weekday, t = request_time_weekday_and_minutes(request_time)
    for idx, tier in enumerate(tiers):
        # 空 weekdays 视为不受星期限制（该档位对任意星期都可能命中）。
        if tier.weekdays and weekday not in tier.weekdays:
            continue
        if any(_range_contains_minutes(rng, t) for rng in tier.ranges):
            return idx
    if warn:
        log_warning("请求未命中任何星期/时段档位（上游 weekdays 或 ranges 未覆盖），回退末档")
    return len(tiers) - 1


def _select_stage_index_by_day_type_and_time(
    tiers: list[PricingTier],
    request_time: int | float | datetime | None,
    *,
    warn: bool = True,
) -> int:
    """按"日期类型 + 时段"联合选档：返回第一个两个条件同时命中的档位下标。

    规则（与 ``_select_stage_index_by_weekday_and_time`` 同一套整段定价口径，只是把星期
    条件换成日期类型条件）：
      - 请求时间换算到 Asia/Shanghai，取日历日期判定日期类型（``workday`` 工作日 /
        ``weekend`` 周末 / ``statutory_holiday`` 法定节假日，见
        ``billing.pricing.day_type.classify_day``）与当日分钟数；
      - 档位命中需**同时**满足：档位 ``days`` 为空或包含请求日期类型，且请求时刻落入
        该档位某个 ``ranges`` 时间窗（左闭右开，跨午夜窗口按 ``t >= start or t < end``）；
      - 首个命中即选中（保持上游 stage 顺序）；
      - 请求时间缺失、请求日期类型不在任何档位的 ``days`` 内、或请求时刻不落入任何
        档位时间窗时，回退**最后一个档位**（末档）并记告警，避免偶发算费为 0。

    Args:
        tiers: 日期类型+时段化档位列表（``ranges`` 非空；``days`` 可为空表示不限日期类型）。
        request_time: 请求时间（Unix 秒或 datetime）；为 None 时回退末档。
        warn: 是否记录回退告警（同一请求的多个 token 类型共用一次告警时为 False）。

    Returns:
        int: 选中的档位下标。
    """
    if not tiers:
        return 0
    if request_time is None:
        if warn:
            log_warning("日期类型+时段计费缺少请求时间（request_time=None），回退末档")
        return len(tiers) - 1
    day_type, t = _request_time_day_type_and_minutes(request_time)
    for idx, tier in enumerate(tiers):
        # 空 days 视为不受日期类型限制（该档位对任意日期都可能命中）。
        if tier.days and day_type not in tier.days:
            continue
        if any(_range_contains_minutes(rng, t) for rng in tier.ranges):
            return idx
    if warn:
        log_warning("请求未命中任何日期类型/时段档位（上游 days 或 ranges 未覆盖），回退末档")
    return len(tiers) - 1


__all__ = ["calculate_cost_from_rule"]
