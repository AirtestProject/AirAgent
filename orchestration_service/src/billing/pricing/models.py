# coding=utf-8
"""定价数据模型与 policy 常量。

只放纯数据结构：固定/阶梯定价、时段、档位与模型定价规则；不含解析、选档、算费、
I/O 或数据库依赖，可被解析器、算费内核与策略自由导入。
"""

from __future__ import annotations

from dataclasses import dataclass, field



@dataclass
class FixedPricing:
    """固定单价定价：每百万 token 统一价格。

    Attributes:
        price_per_million: 每百万 token 的价格（单位：元）。
    """

    price_per_million: float = 0.0


# 时段化计费 policy 值：按请求发生时刻（每日钟面时间窗）选定档位。
TIME_TIERED_POLICY = "daily_schedule_multi_range"

# 星期+时段计费 policy 值：在每日钟面时间窗之上叠加星期条件，按请求发生日的星期几
# 与时刻共同选定档位（weekdays 取 1~7，1=周一 ~ 7=周日）。
WEEKEND_TIERED_POLICY = "daily_schedule_weekend"

# 日期类型+时段计费 policy 值：在每日钟面时间窗之上叠加日期类型条件，按请求发生日的
# 日期类型（days：workday 工作日 / weekend 周末 / statutory_holiday 法定节假日）与
# 时刻共同选定档位。日期类型判定见 ``billing.pricing.day_type``（法定节假日复用节假日日历）。
HOLIDAY_TIERED_POLICY = "daily_schedule_holiday"


@dataclass
class TimeOfDay:
    """每日钟面时间点（``hour`` 可为 24 表示日末，换算分钟数为 1440）。

    Attributes:
        hour: 小时（0~24）。
        minute: 分钟（0~59）。
    """

    hour: int = 0
    minute: int = 0

    def to_minutes(self) -> int:
        """换算为当日分钟数（0~1440，``hour=24`` 归一为 1440）。"""
        return self.hour * 60 + self.minute


@dataclass
class TimeRange:
    """每日钟面时间窗（左闭右开 ``[start, end)``）。

    ``end`` 的当日分钟数小于 ``start`` 时表示跨午夜（覆盖当日 ``start→24:00``
    与次日 ``00:00→end`` 两段）。

    Attributes:
        start: 窗口起点（含）。
        end: 窗口终点（不含）。
    """

    start: TimeOfDay = field(default_factory=TimeOfDay)
    end: TimeOfDay = field(default_factory=TimeOfDay)

    def to_minutes(self) -> tuple[int, int]:
        """返回 ``(start, end)`` 的当日分钟数。"""
        return self.start.to_minutes(), self.end.to_minutes()


@dataclass
class PricingTier:
    """阶梯计价中单层阶梯（整段定价口径下，选定该阶梯后全部 token 按其单价计费）。

    Attributes:
        up_to: 该阶梯的 token 上限（含）。为 None 时表示无上限，吸收所有剩余 token。
            按请求时间选档的 policy（``daily_schedule_multi_range`` /
            ``daily_schedule_weekend`` / ``daily_schedule_holiday``）下不使用，恒为 None。
        price_per_million: 该阶梯内每百万 token 的价格（单位：元）。
        ranges: 按请求时间选档时该档位的每日钟面时间窗列表。为空列表表示按
            ``up_to``（token 量）选档的旧语义；在时间选档 policy 下为空则该档位
            不可能命中任何时刻（需显式给出覆盖目标时段的时间窗）。
        weekdays: 星期+时段计费（``daily_schedule_weekend``）下该档位生效的星期列表，
            取值 1~7（1=周一 ~ 7=周日，ISO 口径）。空列表表示不受星期限制
            （任意星期都可命中，此时退化为纯时段化选档）；该字段仅
            ``daily_schedule_weekend`` 口径下由上游配置填充。
        days: 日期类型+时段计费（``daily_schedule_holiday``）下该档位生效的日期类型
            列表，取值为 ``workday``（工作日）/ ``weekend``（周末）/
            ``statutory_holiday``（法定节假日）。空列表表示不受日期类型限制
            （任意日期都可命中，此时退化为纯时段化选档）；该字段仅
            ``daily_schedule_holiday`` 口径下由上游配置填充。
    """

    up_to: int | None = None
    price_per_million: float = 0.0
    ranges: list[TimeRange] = field(default_factory=list)
    weekdays: list[int] = field(default_factory=list)
    days: list[str] = field(default_factory=list)


@dataclass
class TieredPricing:
    """阶梯计价定价：按 policy 基准量选定唯一阶梯，整段按该阶梯单价计费。

    Attributes:
        tiers: 阶梯列表。按 ``up_to`` 升序排列（token 量口径）或保留上游 stage
            顺序（按请求时间选档口径）。
        policy: 选定阶梯所依据的基准量口径。
            - ``total_tokens``：按总计 token 量选档
            - ``prompt_tokens``：按输入 token 量选档
            - ``daily_schedule_multi_range``：按请求发生时刻（Asia/Shanghai）选档，
              请求时刻不落入任何档位时间窗或请求时间缺失时回退最后一个档位
            - ``daily_schedule_weekend``：按请求发生日的星期几与请求发生时刻
              （Asia/Shanghai）共同选档，星期或时刻未命中任何档位、请求时间缺失时
              回退最后一个档位
            - ``daily_schedule_holiday``：按请求发生日的日期类型（``days``：工作日 /
              周末 / 法定节假日）与请求发生时刻（Asia/Shanghai）共同选档，日期类型或
              时刻未命中任何档位、请求时间缺失时回退最后一个档位
            缺省为 ``total_tokens``。
    """

    tiers: list[PricingTier] = field(default_factory=list)
    policy: str = "total_tokens"


@dataclass
class ModelPricingRule:
    """单个模型的定价规则，包含 5 种 token 类型的定价。

    Attributes:
        input_tokens: 输入 token 定价规则。
        output_tokens: 输出 token 定价规则。
        cache_read_tokens: 缓存读取 token 定价规则。
        cache_write_tokens: 缓存写入 token 定价规则。
        reasoning_tokens: 推理 token 定价规则。
    """

    input_tokens: FixedPricing | TieredPricing = field(default_factory=FixedPricing)
    output_tokens: FixedPricing | TieredPricing = field(default_factory=FixedPricing)
    cache_read_tokens: FixedPricing | TieredPricing = field(default_factory=FixedPricing)
    cache_write_tokens: FixedPricing | TieredPricing = field(default_factory=FixedPricing)
    reasoning_tokens: FixedPricing | TieredPricing = field(default_factory=FixedPricing)


__all__ = [
    "TIME_TIERED_POLICY",
    "WEEKEND_TIERED_POLICY",
    "HOLIDAY_TIERED_POLICY",
    "FixedPricing",
    "TimeOfDay",
    "TimeRange",
    "PricingTier",
    "TieredPricing",
    "ModelPricingRule",
]
