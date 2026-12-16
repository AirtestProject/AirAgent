import inspect
import json
import os
import re
import time
from typing import Any, Optional, List, Dict
import logging

from openai import OpenAI

from django.conf import settings




logger = logging.getLogger(__name__)    

class OpenAIClient:
    def __init__(
        self,
        model_name: Optional[str] = None,
        api_key: Optional[str] = None,
        base_url: Optional[str] = None,
        temperature: Optional[float] = None,
        seed: Optional[int] = None,
    ):
        self.model_name = model_name or settings.LLM_MODEL
        self.client = OpenAI(
            api_key=api_key or settings.OPENAI_API_KEY,
            base_url=base_url or settings.OPENAI_BASE_URL,
        )
        self.function_registry = {}
        self.messages = []
        self.last_llm_response_code = ""
        # 噪声治理（judge 噪声治理 task #33）：temperature/seed 可选钉死。
        # None = 不钉（get_response_with_tools 回落其默认 0.3）；显式值则覆盖默认。
        self.temperature = temperature
        self.seed = seed

    def get_response(self, messages: List[Dict[str, str]], return_usage: bool = False):
        """Get a response from the LLM.

        Args:
            messages: A list of message dictionaries.
            return_usage: If True, return a tuple of (content, usage_dict)

        Returns:
            The LLM's response as a string, or (response, usage) if return_usage=True.
        """
        completion = self.client.chat.completions.create(
            model=self.model_name,
            messages=messages,
            temperature=0.7,
        )

        content = completion.choices[0].message.content

        if return_usage:
            usage = {
                'prompt_tokens': completion.usage.prompt_tokens,
                'completion_tokens': completion.usage.completion_tokens,
                'total_tokens': completion.usage.total_tokens
            }
            return content, usage

        return content

    def get_response_with_tools(
        self,
        messages: List[Dict[str, Any]],
        tools: List[Dict[str, Any]],
        tool_choice: str = "auto",
        temperature: Optional[float] = None,
    ):
        """带 function-calling 工具的响应（主持 agentic loop 用）。

        转发 ``tools``/``tool_choice`` 给 stock OpenAI SDK，返回完整 ``message`` 对象
        以暴露 ``tool_calls``（``get_response`` 只读 ``.content`` 会丢弃之）。
        ``temperature`` 采样温度——优先显式入参，其次实例钉死的 ``self.temperature``
        （噪声治理 task #33），最后回落默认 0.3。工具循环对 tool_calls 格式稳定性
        敏感，低温降低解析失败率与抖动。

        Args:
            messages: 消息列表（含历次 assistant tool_calls 与 tool 角色回填）。
            tools: OpenAI tools schema 列表。
            tool_choice: ``"auto"`` / ``"none"`` / 指定工具。
            temperature: 采样温度，None 时回落实例值/默认 0.3。

        Returns:
            ``completion.choices[0].message``（含 ``content`` 与可选 ``tool_calls``）。
            异常向上抛，由 loop 层统一回退（与现有 ``get_response`` 异常处理一致，
            ``get_response`` 由调用方 try/except，本方法同样不在内部吞异常）。
        """
        eff_temperature = temperature
        if eff_temperature is None:
            eff_temperature = self.temperature if self.temperature is not None else 0.3
        create_kwargs = dict(
            model=self.model_name,
            messages=messages,
            tools=tools,
            tool_choice=tool_choice,
            temperature=eff_temperature,
        )
        if self.seed is not None:
            create_kwargs['seed'] = self.seed
        completion = self.client.chat.completions.create(**create_kwargs)
        return completion.choices[0].message

    def get_stream_response(
        self, messages: List[Dict[str, str]], temperature: float = 0.7
    ):
        """Get a streaming response from the LLM.

        Args:
            messages: A list of message dictionaries.
            temperature: Temperature parameter for the model (default: 0.7).

        Yields:
            Chunks of the response as they arrive.
        """
        # print("get_stream_response")
        stream = self.client.chat.completions.create(
            model=self.model_name,
            messages=messages,
            temperature=temperature,
            stream=True,
            tool_choice=None
        )
        try:
            for chunk in stream:
                # 检查 chunk 是否有 choices
                if not chunk.choices or len(chunk.choices) == 0:
                    continue
                content = chunk.choices[0].delta.content
                # 过滤 None 值，OpenAI streaming API 在最后一个 chunk 时 content 可能为 None
                if content is not None and content != '':
                    yield content
        except Exception as e:
            # 返回错误信息
            logger.error(f'流式响应异常: {e}', exc_info=True)
            yield f"[AI异常]: {e}"
        finally:
            # print("close stream")
            # 只要生成器退出（无论 break 还是 close），都会执行          
            try:
                stream.close()
            except:
                pass
