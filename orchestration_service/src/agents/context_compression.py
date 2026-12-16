"""为编排 Agent 的上下文压缩判断处理分词器回溯溢出。"""

import asyncio
from typing import Any

from agno.compression.manager import CompressionManager
from agno.models.base import Model
from agno.models.message import Message
from agno.tools.function import Function
from agno.utils.log import log_warning
from pydantic import BaseModel

_CHUNK_SIZE = 2048


def _chunk_messages_for_counting(messages: list[Message]) -> list[Message]:
    """分块处理实际参与计数的长正文，首块保留媒体和工具调用信息。"""
    counting_messages = []
    for message in messages:
        text = message.get_content(use_compressed_content=True)
        if not isinstance(text, str) or len(text) <= _CHUNK_SIZE:
            counting_messages.append(message)
            continue

        counting_messages.append(message.model_copy(update={
            "content": text[:_CHUNK_SIZE], "compressed_content": None,
        }))
        counting_messages.extend(
            Message(role=message.role, content=text[start:start + _CHUNK_SIZE])
            for start in range(_CHUNK_SIZE, len(text), _CHUNK_SIZE)
        )
    return counting_messages


class ContextCompressionManager(CompressionManager):
    """沿用 Agno 的压缩规则，在分词正则回溯溢出时用分块计数估算。"""

    async def ashould_compress(
        self,
        messages: list[Message],
        tools: list[Function | dict[str, Any]] | None = None,
        model: Model | None = None,
        response_format: dict[str, Any] | type[BaseModel] | None = None,
    ) -> bool:
        """用当前模型和阈值判断是否压缩，保留用于实际请求的原消息。"""
        try:
            return await super().ashould_compress(messages, tools, model, response_format)
        except ValueError as error:
            if (
                model is None
                or self.compress_token_limit is None
                or "Max stack size exceeded for backtracking" not in str(error)
            ):
                raise

        counting_messages = _chunk_messages_for_counting(messages)
        estimated_tokens = await asyncio.to_thread(
            model.count_tokens, counting_messages, tools, response_format,
        )
        log_warning(
            f"分词器正则回溯溢出，已分块估算上下文 token 数：{estimated_tokens}，"
            f"压缩阈值：{self.compress_token_limit}"
        )
        if estimated_tokens >= self.compress_token_limit:
            return True
        return await super().ashould_compress(messages)
