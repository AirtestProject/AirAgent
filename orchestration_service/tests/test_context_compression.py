"""验证编排 Agent 在分词正则回溯溢出时仍能完成压缩判断。"""

from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest
from agno.models.message import Message
from agno.models.openai import OpenAIChat

from agents.context_compression import ContextCompressionManager


@pytest.mark.asyncio
async def test_long_tool_message_uses_chunked_token_count(monkeypatch):
    """真实分词器对百万字符长串溢出时，按分块计数决定压缩。"""
    cache_dir = Path(__file__).resolve().parents[1] / "assets" / "tiktoken_cache"
    monkeypatch.setenv("TIKTOKEN_CACHE_DIR", str(cache_dir))
    content = "x" * 1_000_000
    message = Message(role="tool", content=content)
    model = OpenAIChat(id="orchestration-test")
    manager = ContextCompressionManager(compress_token_limit=100_000)

    assert await manager.ashould_compress([message], model=model)
    assert message.content is content
    assert message.compressed_content is None


@pytest.mark.asyncio
async def test_chunking_keeps_tool_count_and_uses_effective_content():
    """按压缩后的正文分块估算，工具条数判断仍用原始消息列表。"""
    message = Message(role="tool", content="原始内容", compressed_content="x" * 5_000)
    model = Mock(spec=OpenAIChat)
    model.acount_tokens = AsyncMock(side_effect=ValueError("Max stack size exceeded for backtracking"))
    model.count_tokens.return_value = 10
    manager = ContextCompressionManager(compress_token_limit=100, compress_tool_results_limit=2)
    schema = {"type": "object"}

    assert not await manager.ashould_compress([message], model=model, response_format=schema)
    chunks, _, forwarded_schema = model.count_tokens.call_args.args
    assert len(chunks) > 1
    assert "".join(chunk.content for chunk in chunks) == message.compressed_content
    assert forwarded_schema is schema
    assert message.content == "原始内容"


@pytest.mark.asyncio
async def test_normal_token_count_and_unrelated_errors_follow_agno():
    """正常输入走 Agno 计数，其他错误保留原异常。"""
    message = Message(role="tool", content="正常工具结果")
    model = Mock(spec=OpenAIChat)
    model.acount_tokens = AsyncMock(return_value=120)
    manager = ContextCompressionManager(compress_token_limit=100)

    assert await manager.ashould_compress([message], model=model)
    model.acount_tokens.side_effect = ValueError("invalid tokenizer configuration")
    with pytest.raises(ValueError, match="invalid tokenizer configuration"):
        await manager.ashould_compress([message], model=model)
    model.count_tokens.assert_not_called()
