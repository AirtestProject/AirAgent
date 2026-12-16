# coding=utf-8
"""取价策略：从 QA 平台定价资源拉取价格、内存缓存并对外提供算费。

系统唯一生效的定价策略为 ``QaAgentPricingStrategy``（价格缓存 1 小时，不落盘）。
本模块是取价与缓存的单一接缝：未来取价来源演进只需改这里，``service`` / ``usage`` /
``billing.db`` 都不需要感知。
"""

from __future__ import annotations

import time
from abc import ABC, abstractmethod
from datetime import datetime
from typing import Any

from agno.utils.log import log_exception, log_info, log_warning

from billing.pricing.calculator import calculate_cost_from_rule
from billing.pricing.models import ModelPricingRule
from billing.pricing.parser import parse_pricing_rule



class PricingStrategy(ABC):
    """费用计算策略抽象基类。

    子类实现 ``preload``（算费前异步预取价格入缓存）与 ``calculate_cost``（同步算费）。
    """

    @abstractmethod
    async def preload(self, model_ids: list[str]) -> None:
        """算费前批量预取模型价格写入缓存，使后续同步 ``calculate_cost`` 命中缓存、不产生 I/O。

        Args:
            model_ids: 需要确保定价已加载的 model_id 列表。
        """
        ...

    @abstractmethod
    def calculate_cost(
        self,
        model_id: str | None,
        input_tokens: int = 0,
        output_tokens: int = 0,
        cache_read_tokens: int = 0,
        cache_write_tokens: int = 0,
        reasoning_tokens: int = 0,
        total_tokens: int = 0,
        request_time: int | float | datetime | None = None,
    ) -> float:
        """计算单次 run 的费用。

        Args:
            model_id: 模型标识，为 None 时返回 0。
            input_tokens: 输入 token 数。
            output_tokens: 输出 token 数。
            cache_read_tokens: 缓存读取 token 数。
            cache_write_tokens: 缓存写入 token 数。
            reasoning_tokens: 推理 token 数。
            total_tokens: 总计 token 数，用于 ``policy=total_tokens`` 的阶梯选档。
            request_time: 请求时间（Unix 秒或 datetime）。按请求时间选档的 policy
                （``daily_schedule_multi_range`` / ``daily_schedule_weekend`` /
                ``daily_schedule_holiday``）时按请求时刻选档。

        Returns:
            float: 费用金额（单位：元）。
        """
        ...


# QA Agent 定价内存缓存有效期（秒）。价格从 QA 平台定价资源拉取后在此 TTL 内复用，
# 过期后由下次 preload 重新拉取。
_QA_AGENT_PRICE_TTL_SECONDS = 3600

# 无法归属真实模型的占位 model_id。数字员工在无真实模型事件可归属时，
# 会追加一条 model_id="unknown" 的兜底审计记录（见
# billing.usage.remote._ensure_remote_worker_audit_record），其价格为 0 且不应触发拉取。
_UNKNOWN_MODEL_ID = "unknown"


def _is_unknown_model(model_id: str) -> bool:
    """判断 model_id 是否为无法归属真实模型的占位值（大小写不敏感）。

    占位 model_id 无对应真实模型，算费直接返回 0、preload 跳过拉取，
    避免对上游发起无意义请求并污染失败集合。
    """
    return model_id.strip().lower() == _UNKNOWN_MODEL_ID


class QaAgentPricingStrategy(PricingStrategy):
    """QA Agent 平台定价策略：从 QA 平台定价资源拉取模型价格，内存缓存 1 小时。

    价格不落盘，直接调用既有 ``WebApiClient.pricing.get_llm_price``（不复制传输、
    鉴权或超时逻辑）。因该调用为 async，采用**预热式**：调用方先
    ``await preload(model_ids)`` 把价格写入内存缓存，同步 ``calculate_cost`` 命中缓存
    则算费，未命中走 default 兜底（cost=0，不阻塞）。

    缓存与失败集合均为进程内、不持久化。允许并发读写不加锁——短时间内上游返回价格
    一致，多次请求只是冗余 I/O，最终缓存收敛为同一值。
    """

    def __init__(self, client: Any | None = None):
        """初始化策略。

        Args:
            client: 可选的价格来源对象（便于测试注入 mock），只需提供
                ``get_llm_price(model_name)``。为 None 时在首次 ``preload`` 时通过
                ``get_webapi_client()`` 获取默认客户端并只使用其 ``pricing`` 资源。
        """
        self._client = client
        # model_id -> (过期时间戳, 定价规则)。过期时间戳 = 写入时刻 + TTL。
        self._cache: dict[str, tuple[float, ModelPricingRule]] = {}
        # 已尝试拉取但失败（返回 None 或异常）的 model_id 集合，
        # 避免对同一失败模型反复请求。进程内有效，不持久化。
        self._failed: set[str] = set()

    def _get_client(self) -> Any:
        """懒构造默认定价来源，避免 import 时硬依赖网络客户端。"""
        if self._client is None:
            from webapi import get_webapi_client  # noqa: PLC0415

            self._client = get_webapi_client().pricing
        return self._client

    def _is_cached(self, model_id: str, now: float) -> bool:
        """判断 model_id 是否有未过期的缓存规则。"""
        entry = self._cache.get(model_id)
        return entry is not None and entry[0] > now

    def _get_rule(self, model_id: str) -> ModelPricingRule | None:
        """同步获取 model_id 的定价规则：命中且未过期返回规则，否则 None。"""
        now = time.monotonic()
        if self._is_cached(model_id, now):
            return self._cache[model_id][1]
        return None

    async def preload(self, model_ids: list[str]) -> None:
        """批量预取模型价格写入内存缓存。

        对未命中缓存且未失败的 model_id 调用定价资源的 ``get_llm_price``，
        成功则经 ``LLMPrice.to_pricing_entry`` → ``parse_pricing_rule`` 解析为
        ``ModelPricingRule`` 写入缓存（带过期时间戳）；返回 None 或抛异常时记入
        ``_failed``，后续不再重复请求，算费走 default 兜底（cost=0）。

        供算费流程（在线 ``calculate_token_cost`` 与离线回填脚本）在算费前调用，
        使算费阶段的同步 ``calculate_cost`` 能命中缓存、不产生 I/O。

        Args:
            model_ids: 需要确保定价已加载的 model_id 列表。
        """
        client = self._get_client()
        now = time.monotonic()
        for model_id in model_ids:
            if not model_id:
                continue
            # "unknown" 为兜底占位模型
            # （见 billing.usage.remote._ensure_remote_worker_audit_record），
            # 永远拉不到价格，跳过以免记入 _failed 并产生噪声 I/O。
            if _is_unknown_model(model_id):
                continue
            # 已有未过期缓存或曾拉取失败：跳过，避免冗余 I/O。
            if self._is_cached(model_id, now) or model_id in self._failed:
                continue
            try:
                price = await client.get_llm_price(model_id)
            except Exception as exc:  # noqa: BLE001
                log_warning(
                    "QA Agent 定价拉取失败，模型 %s 走 default 兜底: %s",
                    model_id,
                    exc,
                )
                self._failed.add(model_id)
                continue
            # get_llm_price 未匹配到模型时返回 None，视为价格获取失败。
            if price is None:
                log_warning(
                    "QA Agent 未匹配到模型 %s 的价格，走 default 兜底",
                    model_id,
                )
                self._failed.add(model_id)
                continue
            try:
                rule = parse_pricing_rule(price.to_pricing_entry())
            except Exception as exc:  # noqa: BLE001
                log_warning(
                    "QA Agent 返回的定价解析失败，模型 %s 走 default 兜底: %s",
                    model_id,
                    exc,
                )
                self._failed.add(model_id)
                continue
            self._cache[model_id] = (now + _QA_AGENT_PRICE_TTL_SECONDS, rule)
            log_info(f"QA Agent 定价拉取成功: model_id={model_id}")

    def calculate_cost(
        self,
        model_id: str | None,
        input_tokens: int = 0,
        output_tokens: int = 0,
        cache_read_tokens: int = 0,
        cache_write_tokens: int = 0,
        reasoning_tokens: int = 0,
        total_tokens: int = 0,
        request_time: int | float | datetime | None = None,
    ) -> float:
        if model_id is None:
            return 0.0

        # model_id 为 "unknown" 时是数字员工兜底审计记录的占位模型
        # （见 billing.usage.remote._ensure_remote_worker_audit_record），无对应真实模型，
        # 直接返回 0，避免触发上游拉取并污染 _failed / 噪声日志。
        if _is_unknown_model(model_id):
            return 0.0

        rule = self._get_rule(model_id)
        if rule is None:
            # 未命中缓存（未 preload / 已过期 / 曾拉取失败）：走 default 兜底，cost=0。
            # 仅对未尝试拉取过的 model_id 记 WARNING，便于运维发现缺失模型；
            # 已记入 _failed 的模型静默返回 0（拉取失败已在 preload 时记录过）。
            if model_id not in self._failed:
                log_warning(
                    "QA Agent 未命中定价缓存，model_id=%s 使用 default 兜底（cost=0）",
                    model_id,
                )
            return 0.0
        return calculate_cost_from_rule(
            rule,
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            cache_read_tokens=cache_read_tokens,
            cache_write_tokens=cache_write_tokens,
            reasoning_tokens=reasoning_tokens,
            total_tokens=total_tokens,
            request_time=request_time,
        )


# ---------------------------------------------------------------------------
# 策略工厂
# ---------------------------------------------------------------------------

# 全局单例
_pricing_strategy: PricingStrategy | None = None


def get_pricing_strategy() -> PricingStrategy:
    """返回当前激活的费用计算策略实例（单例模式）。

    系统唯一生效的定价策略为 ``QaAgentPricingStrategy``（从 QA 平台定价资源取价后内存缓存，
    不落盘）。已通过 ``set_pricing_strategy`` 注入实例时，直接返回该实例（用于离线脚本
    显式指定策略实例）。

    Returns:
        PricingStrategy：当前激活的策略实例。
    """
    global _pricing_strategy
    if _pricing_strategy is not None:
        return _pricing_strategy

    log_info("使用 QA Agent 定价策略（QaAgentPricingStrategy）")
    _pricing_strategy = QaAgentPricingStrategy()
    return _pricing_strategy


def set_pricing_strategy(strategy: PricingStrategy) -> None:
    """注入定价策略实例，覆盖默认单例（主要用于离线脚本显式指定）。

    注入后 ``get_pricing_strategy`` 直接返回该实例，直至 ``reset_pricing_strategy``
    被调用。``calculate_run_cost`` 等便捷函数随后即按注入策略算费。

    Args:
        strategy: 要激活的 ``PricingStrategy`` 实例。
    """
    global _pricing_strategy
    _pricing_strategy = strategy


def reset_pricing_strategy() -> None:
    """重置策略单例（主要用于单元测试，强制下一调用重新创建）。"""
    global _pricing_strategy
    _pricing_strategy = None


def calculate_run_cost(
    model_id: str | None,
    input_tokens: int = 0,
    output_tokens: int = 0,
    cache_read_tokens: int = 0,
    cache_write_tokens: int = 0,
    reasoning_tokens: int = 0,
    total_tokens: int = 0,
    request_time: int | float | datetime | None = None,
) -> float:
    """计算单次 run 的费用（便捷函数）。

    内部调用当前激活的 ``PricingStrategy``。

    Args:
        model_id: 模型标识。
        input_tokens / output_tokens / cache_read_tokens / cache_write_tokens
            / reasoning_tokens: 各维度 token 数量。
        total_tokens: 总计 token 数量，用于 ``policy=total_tokens`` 的阶梯选档。
        request_time: 请求时间（Unix 秒或 datetime）。按请求时间选档的 policy
            （``daily_schedule_multi_range`` / ``daily_schedule_weekend`` /
            ``daily_schedule_holiday``）时按请求时刻选档。

    Returns:
        float: 费用金额（元）。model_id 为 None 或计算异常时返回 0.0。
    """
    try:
        strategy = get_pricing_strategy()
        return strategy.calculate_cost(
            model_id=model_id,
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            cache_read_tokens=cache_read_tokens,
            cache_write_tokens=cache_write_tokens,
            reasoning_tokens=reasoning_tokens,
            total_tokens=total_tokens,
            request_time=request_time,
        )
    except Exception:
        log_exception("费用计算异常: model_id=%s", model_id)
        return 0.0
