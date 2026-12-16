# coding=utf-8
"""LLM 定价端点资源。"""

from __future__ import annotations

from webapi.models.pricing import LLMPrice
from webapi.response_parsing import parse_model
from webapi.transport import WebPlatformTransport


class PricingResource:
    """模型定价端点（``/api/model-pricing``）。"""

    def __init__(self, transport: WebPlatformTransport) -> None:
        self._transport = transport

    async def get_llm_price(self, model_name: str) -> LLMPrice | None:
        """获取llm的价格"""
        api_url = "/api/model-pricing"
        query = {
            "model_name": model_name,
        }
        async with self._transport.request(api_url, "GET", params=query) as response:
            response.raise_for_status()
            data = response.json()
            if isinstance(data, list):
                for item in data:
                    if item.get("model_name", "") == model_name:
                        return parse_model(item, LLMPrice, endpoint=api_url)

        return None
