# coding=utf-8
"""models.py 模型目录与角色实例测试。

``models.py`` 已从"模块级模型实例 + ``MODEL_MAPPING`` 字典"改为经 ``ModelProvider``
预注册/解析，本文件钉住切换后必须保持的行为：网页端 key 的解析结果（实现类、上游
标识、输出上限）、角色的构造参数、配置对象绑定关系，以及所有模型都具备通用响应流
能力（由 ModelProvider 自动混入 ``ResponseStreamMixin``，业务钩子独立装配）。
"""

from __future__ import annotations

import os
import sys

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

import pytest  # noqa: E402
from agno.models.message import Message  # noqa: E402

import models  # noqa: E402
from mixin.response_stream_mixin import ResponseStreamMixin  # noqa: E402
from model_provider import OpenAICompatible  # noqa: E402


@pytest.mark.parametrize(
    ("model_key", "model_class", "upstream_id"),
    [
        ("kimi-k2.6", OpenAICompatible, "kimi-k2.6"),
        # k2.5 已下架，按 k2.6 承接
        ("kimi-k2.5", OpenAICompatible, "kimi-k2.6"),
        ("deepseek-v4-pro", OpenAICompatible, "deepseek-v4-pro"),
        ("claude-opus-4-8", OpenAICompatible, "claude-opus-4-8"),
        ("claude-opus-4-6", OpenAICompatible, "claude-opus-4-6"),
        ("gemini-3.1-pro", OpenAICompatible, "gemini-3.1-pro"),
        ("glm-5.2", OpenAICompatible, "glm-5.2"),
        ("glm-5.1", OpenAICompatible, "glm-5.1"),
    ],
)
def test_web_model_catalog(
    model_key: str, model_class: type, upstream_id: str
) -> None:
    """网页端 model key 解析到改造前对应的实现类与上游标识。"""
    model = models.resolve_model(model_key)

    assert model is not None
    assert isinstance(model, model_class)
    assert model.id == upstream_id
    assert model.max_tokens == 32768
    assert isinstance(model, ResponseStreamMixin)
    assert model.client is None


def test_claude_models_enable_prompt_cache() -> None:
    """claude 系列的显式缓存断点始终开启（无需注册参数）。"""
    for model_key in ("claude-opus-4-8", "claude-opus-4-6"):
        model = models.resolve_model(model_key)
        assert model is not None

        formatted = model._format_all_messages(
            [
                Message(role="system", content="主指令"),
                Message(role="system", content="渠道指引"),
                Message(role="user", content="用户输入"),
            ]
        )
        cached_blocks = [
            block
            for item in formatted
            if isinstance(item.get("content"), list)
            for block in item["content"]
            if isinstance(block, dict) and "cache_control" in block
        ]
        assert len(cached_blocks) == 2


def test_non_claude_models_do_not_add_cache_breakpoints() -> None:
    """非 claude 模型不会打缓存断点（与基类一致）。"""
    for model_key in ("kimi-k2.6", "deepseek-v4-pro", "glm-5.2", "gemini-3.1-pro"):
        model = models.resolve_model(model_key)
        assert model is not None

        formatted = model._format_all_messages(
            [
                Message(role="system", content="主指令"),
                Message(role="user", content="用户输入"),
            ]
        )
        assert all(
            not isinstance(item.get("content"), list) for item in formatted
        )


def test_resolve_model_unknown_and_empty_returns_none() -> None:
    """空值与未注册 key 返回 None（调用方据此回退默认主模型）。"""
    assert models.resolve_model("") is None
    assert models.resolve_model("not-a-registered-model") is None


def test_resolve_model_returns_fresh_instances() -> None:
    """同一 key 每次解析都是全新实例，互不影响。"""
    first = models.resolve_model("kimi-k2.6")
    second = models.resolve_model("kimi-k2.6")

    assert first is not None and second is not None
    assert first is not second
    first.max_tokens = 1
    assert second.max_tokens == 32768


def test_role_models() -> None:
    """主模型 / 兜底 / 轻量 / 视觉角色沿用改造前的构造参数。"""
    for model in (models.llm_model, models.fallback_llm_model):
        assert isinstance(model, OpenAICompatible)
        assert isinstance(model, ResponseStreamMixin)
        assert model.max_tokens == 32768
        assert model.disable_thinking is True
        assert model.retries == 1
        assert model.delay_between_retries == 5

    assert isinstance(models.flash_llm_model, OpenAICompatible)
    assert models.flash_llm_model.max_tokens == 4096
    assert models.flash_llm_model.retries == 0
    assert models.vlm_model.max_tokens == 16384
    assert models.dev_vlm_model is models.vlm_model


def test_title_agent_uses_configured_title_role() -> None:
    """标题 Agent 使用 title 角色的默认模型和输出上限。"""
    from agents.session_summary import build_session_title_agent

    title_model = build_session_title_agent().model

    assert title_model.id == "deepseek-flash"
    assert title_model.max_tokens == 100
    assert title_model.disable_thinking is True
    assert title_model is not models.llm_model


def test_title_agents_use_independent_model_instances() -> None:
    """标题 Agent 之间不共享有状态模型实例。"""
    from agents.session_summary import build_session_title_agent

    first = build_session_title_agent().model
    second = build_session_title_agent().model

    assert first is not second


def test_deepseek_models_disable_native_structured_outputs() -> None:
    """deepseek 系列关闭原生 json_schema 结构化输出。"""
    assert models.flash_llm_model.supports_native_structured_outputs is False

    deepseek_model = models.resolve_model("deepseek-v4-pro")
    assert deepseek_model is not None
    assert deepseek_model.supports_native_structured_outputs is False

    # 非 deepseek 模型保持 agno 默认（支持原生结构化输出），与改造前一致
    assert OpenAICompatible(id="glm-5.2").supports_native_structured_outputs is True


def test_dev_llm_model_reuses_llm_model() -> None:
    """本地联调模型与主模型相同（同一实例，形态与改造前一致）。"""
    assert models.dev_llm_model is models.llm_model
    assert models.dev_vlm_model is models.vlm_model
    assert isinstance(models.dev_llm_model, ResponseStreamMixin)


def test_model_configuration_binds_role_instances() -> None:
    """Configuration 直接绑定 models.py 的角色实例（不额外复制模型对象）。"""
    from configuration import default_config, dev_config, prod_config

    for config in (default_config, dev_config, prod_config):
        assert config.models.vlm_model is models.vlm_model
        assert config.models.flash_llm_model is models.flash_llm_model
    assert default_config.models.llm_model is models.llm_model
    assert prod_config.models.llm_model is models.llm_model
    assert dev_config.models.llm_model is models.dev_llm_model


@pytest.fixture
def application_models() -> list[OpenAICompatible]:
    """提供角色、全部目录和标题模型，统一验证接入配置。"""
    from agents.session_summary import build_session_title_agent

    return [
        models.llm_model,
        models.fallback_llm_model,
        models.flash_llm_model,
        models.vlm_model,
        models.resolve_model("kimi-k2.6"),
        models.resolve_model("kimi-k2.5"),
        models.resolve_model("deepseek-v4-pro"),
        models.resolve_model("claude-opus-4-8"),
        models.resolve_model("claude-opus-4-6"),
        models.resolve_model("gemini-3.1-pro"),
        models.resolve_model("glm-5.2"),
        models.resolve_model("glm-5.1"),
        build_session_title_agent().model,
    ]


def test_application_models_use_standard_defaults(application_models) -> None:
    """模型不绑定旧网关地址或提供方，Claude 工具缓存仍默认关闭。"""
    for model in application_models:
        assert model.provider == "OpenAI"
        assert model.base_url is None
        assert model.cache_tools is False
