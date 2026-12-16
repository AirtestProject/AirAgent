"""通过真实 SDK 的离线传输层验证完整工具循环及思考链回传。"""

import json

import httpx
import pytest
from agno.models.message import Message
from agno.tools.function import Function

from model_provider import ModelProvider, ModelSpec


async def _review_tool() -> str:
    """返回可被下一轮模型请求观察到的工具结果。"""
    return "review-result"


@pytest.mark.asyncio
@pytest.mark.parametrize("streaming", [False, True])
@pytest.mark.parametrize("model_id", ["claude-test", "gemini-test", "glm-5.2"])
async def test_tool_loop_preserves_target_compatibility(
    model_id: str, streaming: bool
) -> None:
    """流式与非流式模型调用均保持工具配对，仅 Gemini 回传完整思考链。"""
    requests = []

    def respond(request: httpx.Request) -> httpx.Response:
        """提供工具调用与最终回答，不访问真实模型服务。"""
        requests.append(json.loads(request.content))
        first_request = len(requests) == 1
        response_message = {"role": "assistant", "content": "done"}
        finish_reason = "stop"
        if first_request:
            response_message = {
                "role": "assistant",
                "content": "",
                "tool_calls": [{
                    "id": "call_review",
                    "type": "function",
                    "function": {"name": "review_tool", "arguments": "{}"},
                }],
            }
            finish_reason = "tool_calls"
            if model_id.startswith("gemini"):
                response_message.update(
                    thinking_signature="review-signature",
                    reasoning_content="review-reasoning",
                )
        payload = {
            "id": "review-response", "created": 1700000000, "model": model_id,
        }
        if not streaming:
            return httpx.Response(200, json={
                **payload,
                "object": "chat.completion",
                "choices": [{
                    "index": 0, "message": response_message,
                    "finish_reason": finish_reason,
                }],
            })
        for index, tool_call in enumerate(response_message.get("tool_calls", [])):
            tool_call["index"] = index
        deltas = [response_message]
        if first_request and model_id.startswith("gemini"):
            response_message["reasoning_content"] = "reasoning"
            deltas.insert(0, {"reasoning_content": "review-"})
        chunks = [
            {
                **payload,
                "object": "chat.completion.chunk",
                "choices": [{
                    "index": 0, "delta": delta, "finish_reason": finish_reason,
                }],
            }
            for delta in deltas
        ]
        body = "".join(f"data: {json.dumps(chunk)}\n\n" for chunk in chunks)
        return httpx.Response(
            200, text=body + "data: [DONE]\n\n",
            headers={"content-type": "text/event-stream"},
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        model = ModelProvider.get_model(
            ModelSpec(id=model_id, max_tokens=128),
            api_key="test-key", base_url="https://review.invalid/v1", http_client=client,
        )
        messages = [
            Message(role="system", content="system"),
            Message(role="user", content="user"),
        ]
        async for _event in model.aresponse_stream(
            messages,
            tools=[Function.from_callable(_review_tool, name="review_tool")],
            stream_model_response=streaming,
        ):
            pass
    assert len(requests) == 2
    assert messages[-1].content == "done"
    assert "cache_control" not in requests[0]["tools"][0]
    outgoing = next(
        item for item in requests[1]["messages"] if item["role"] == "assistant"
    )
    result = next(
        item for item in requests[1]["messages"] if item["role"] == "tool"
    )
    assert outgoing["tool_calls"][0]["id"] == result["tool_call_id"]
    if model_id.startswith("gemini"):
        assert outgoing["thinking_signature"] == "review-signature"
        assert outgoing["reasoning_content"] == "review-reasoning"
        recovered = Message.model_validate(messages[2].to_dict())
        restored = model._format_message(recovered)
        assert restored["thinking_signature"] == "review-signature"
        assert restored["reasoning_content"] == "review-reasoning"
    else:
        assert "thinking_signature" not in outgoing
        assert "reasoning_content" not in outgoing
