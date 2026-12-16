# coding=utf-8
"""模型预注册表与模型规格。

对外门面：注册/解析模型（:class:`ModelProvider`）、模型规格（:class:`ModelSpec`）、
默认 OpenAI 兼容实现（:class:`OpenAICompatible`）与未知模型异常
（:class:`UnknownModelError`）。
"""

from model_provider.openai_compatible import OpenAICompatible
from model_provider.provider import ModelProvider, UnknownModelError
from model_provider.spec import ModelSpec

__all__ = ["ModelProvider", "ModelSpec", "OpenAICompatible", "UnknownModelError"]
