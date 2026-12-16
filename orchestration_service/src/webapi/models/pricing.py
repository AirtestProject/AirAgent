# coding=utf-8
"""LLM 定价 DTO（按约定暂放本包；后续重构定价/计费模块时随消费方一起迁移）。"""

from __future__ import annotations

from typing import Annotated, Literal

from pydantic import BaseModel, Field, model_validator


class TokenPrice(BaseModel):
    weight: float


def _normalize_cache_write_tokens(data: dict) -> dict:
    """归一化源数据中的 cache_write_tokens 键名。

    上游接口源数据可能使用 ``cache_write_tokens_5m`` 而非 ``cache_write_tokens``
    作为缓存写入计价的 key。当源数据缺少 ``cache_write_tokens`` 但存在
    ``cache_write_tokens_5m`` 时，将后者作为前者的值，使后续字段解析一致。

    Args:
        data: 待校验的原始源数据（dict 形式）。

    Returns:
        dict: 归一化后的源数据；非 dict 输入原样返回，交由 pydantic 按原逻辑校验。
    """
    if not isinstance(data, dict):
        return data
    if "cache_write_tokens" not in data and "cache_write_tokens_5m" in data:
        data["cache_write_tokens"] = data["cache_write_tokens_5m"]
    return data


class FixedLLMPrice(BaseModel):
    type: Literal["fixed"]
    input_tokens: TokenPrice
    output_tokens: TokenPrice
    cache_read_tokens: TokenPrice
    cache_write_tokens: TokenPrice | None = None

    @model_validator(mode="before")
    @classmethod
    def _normalize_cache_write_key(cls, data):
        """源数据可能用 cache_write_tokens_5m，归一化为 cache_write_tokens。"""
        return _normalize_cache_write_tokens(data)


class TimePointLLMPrice(BaseModel):
    """钟面时间点（``hour`` 可为 24 表示日末，与上游 ``ranges`` 结构一致）。"""

    hour: int
    minute: int


class TimeRangeLLMPrice(BaseModel):
    """每日钟面时间窗（左闭右开 ``[start, end)``），上游 ``ranges`` 单项结构。"""

    start: TimePointLLMPrice
    end: TimePointLLMPrice


class OneTierLLMPrice(BaseModel):
    up_to: int | None = None
    # 时段化计费（policy="daily_schedule_multi_range"）：档位用 stage 标识 + ranges
    # （每日钟面时间窗）定义生效时段，不使用 up_to（token 量边界）。
    # 星期+时段计费（policy="daily_schedule_weekend"）在此之上再叠加 weekdays 条件。
    # 日期类型+时段计费（policy="daily_schedule_holiday"）改为叠加 days 条件。
    stage: int | None = None
    ranges: list[TimeRangeLLMPrice] | None = None
    # 该档位生效的星期列表，取值 [1..7]（1=周一 ~ 7=周日，ISO 口径，与平台
    # automated-tasks 的 weekdays 口径一致）；缺省或空表示不受星期限制。
    weekdays: list[int] | None = None
    # 该档位生效的日期类型列表，取值 "workday" / "weekend" / "statutory_holiday"
    # （工作日=周一至周五排除法定节假日、周末=周六周日、法定节假日=法定放假日）；
    # 缺省或空表示不受日期类型限制。仅 policy="daily_schedule_holiday" 使用。
    days: list[str] | None = None
    # 上游按「token 类型 × 星期/时段」拆分成多个档位：单个档位通常**只定义一种**
    # token 类型的价格（例：stage1~3 只有 input_tokens、stage4~6 只有 output_tokens），
    # 因此各 token 字段均可选。缺失表示"该档位不定义该 token 类型的价格"，
    # 与"该 token 类型价格为 0"不是一回事（见 `parse_pricing_rule` 的逐类型建档）。
    input_tokens: TokenPrice | None = None
    output_tokens: TokenPrice | None = None
    cache_read_tokens: TokenPrice | None = None
    cache_write_tokens: TokenPrice | None = None

    @model_validator(mode="before")
    @classmethod
    def _normalize_cache_write_key(cls, data):
        """源数据可能用 cache_write_tokens_5m，归一化为 cache_write_tokens。"""
        return _normalize_cache_write_tokens(data)


class TieredLLMPrice(BaseModel):
    type: Literal["tiered"]
    tiers: list[OneTierLLMPrice] = Field(default_factory=list)
    policy: Literal[
        "prompt_tokens",
        "total_tokens",
        "daily_schedule_multi_range",
        "daily_schedule_weekend",
        "daily_schedule_holiday",
    ]


def _token_price_to_dict(price: TokenPrice | None) -> dict:
    """TokenPrice 转 ``{"price_per_million": x}``。

    API ``weight`` 为千 token 单价，换算为每百万 token 单价需 ×1000
    （``price_per_million`` 口径，元/百万 token）；
    ``price`` 为 None（cache_write_tokens 缺失）时按 0 计。
    """
    if price is None:
        return {"price_per_million": 0}
    return {"price_per_million": price.weight * 1000}


def _time_range_to_dict(rng: TimeRangeLLMPrice) -> dict:
    """TimeRangeLLMPrice 转 ``{"start": {hour, minute}, "end": {hour, minute}}``。

    Args:
        rng: 每日钟面时间窗对象。

    Returns:
        dict: 与上游 ``ranges`` 单项结构一致的字典。
    """
    return {
        "start": {"hour": rng.start.hour, "minute": rng.start.minute},
        "end": {"hour": rng.end.hour, "minute": rng.end.minute},
    }


class LLMPrice(BaseModel):
    model_name: str
    # 使用 discriminated union：按 ``pricing.type`` 判别应解析为
    # ``FixedLLMPrice``（type=="fixed"）还是 ``TieredLLMPrice``（type=="tiered"），
    # 避免 pydantic 对联合类型按序回退校验产生含糊报错；``type`` 缺失/未知时
    # 校验直接失败并抛出明确异常，交由调用方走 default 兜底。
    pricing: Annotated[
        FixedLLMPrice | TieredLLMPrice, Field(discriminator="type")
    ]

    def to_pricing_entry(self) -> dict:
        """转换为定价规则单模型条目格式。

        将结构化定价对象转为与 ``parse_pricing_rule`` 输入同构的字典：
        各 token 类型的 ``weight``（千 token 单价）换算为 ``price_per_million``
        （元/百万 token，×1000）；``cache_write_tokens`` 缺失时按 0 计。

        Returns:
            dict: fixed / tiered 计费格式的价格字典，可直接交由
                ``parse_pricing_rule`` 解析为 ``ModelPricingRule``。
        """
        pricing = self.pricing
        if isinstance(pricing, FixedLLMPrice):
            return {
                "type": "fixed",
                "input_tokens": _token_price_to_dict(pricing.input_tokens),
                "output_tokens": _token_price_to_dict(pricing.output_tokens),
                "cache_read_tokens": _token_price_to_dict(pricing.cache_read_tokens),
                "cache_write_tokens": _token_price_to_dict(pricing.cache_write_tokens),
            }
        # TieredLLMPrice 分支
        return {
            "type": "tiered",
            "policy": pricing.policy,
            "tiers": [
                {
                    # 按量选档（total_tokens / prompt_tokens）输出 up_to；
                    # 时间选档（daily_schedule_multi_range / daily_schedule_weekend /
                    # daily_schedule_holiday）输出 stage + ranges，
                    # 星期+时段选档额外输出 weekdays，日期类型+时段选档额外输出 days。
                    **({"up_to": tier.up_to} if tier.up_to is not None else {}),
                    **({"stage": tier.stage} if tier.stage is not None else {}),
                    **(
                        {"ranges": [_time_range_to_dict(r) for r in tier.ranges]}
                        if tier.ranges
                        else {}
                    ),
                    **({"weekdays": list(tier.weekdays)} if tier.weekdays else {}),
                    **({"days": list(tier.days)} if tier.days else {}),
                    # 只输出该档位实际定义的 token 类型：解析侧以"字段是否存在"判定
                    # 该档位是否为这一 token 类型定价，因此缺失字段不能补成 0 价
                    # （补 0 会让该档位混进其它 token 类型的候选档位并抢占首位命中）。
                    **(
                        {"input_tokens": _token_price_to_dict(tier.input_tokens)}
                        if tier.input_tokens is not None
                        else {}
                    ),
                    **(
                        {"output_tokens": _token_price_to_dict(tier.output_tokens)}
                        if tier.output_tokens is not None
                        else {}
                    ),
                    **(
                        {"cache_read_tokens": _token_price_to_dict(tier.cache_read_tokens)}
                        if tier.cache_read_tokens is not None
                        else {}
                    ),
                    **(
                        {"cache_write_tokens": _token_price_to_dict(tier.cache_write_tokens)}
                        if tier.cache_write_tokens is not None
                        else {}
                    ),
                }
                for tier in pricing.tiers
            ],
        }
