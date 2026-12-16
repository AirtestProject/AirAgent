# coding=utf-8
"""ModelProvider 预注册与解析测试。

覆盖：默认 ``OpenAICompatible`` 实现、注册 agno 自带 ``OpenRouter``/``DeepSeek`` 实现、
每次解析返回独立实例、未知 model_id 显式失败、重复注册拒绝，以及规格字段与模型实现类
不匹配时在注册期失败。
"""

from __future__ import annotations

import os
import sys

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

import httpx  # noqa: E402
import pytest  # noqa: E402
from agno.models.openrouter import OpenRouter  # noqa: E402

from mixin.response_stream_mixin import ResponseStreamMixin  # noqa: E402
from model_provider import (  # noqa: E402
    ModelProvider,
    ModelSpec,
    OpenAICompatible,
    UnknownModelError,
)


def test_register_default_openai_compatible() -> None:
    """未指定 model_class 时注册为默认 OpenAICompatible 实现。"""
    ModelProvider.predefine_model(
        ModelSpec(id="test-default-compatible", max_tokens=2048),
        model_id="test-default-compatible",
    )

    model = ModelProvider.get_model("test-default-compatible")

    assert isinstance(model, OpenAICompatible)
    assert isinstance(model, ResponseStreamMixin)
    assert model.id == "test-default-compatible"
    assert model.max_tokens == 2048
    assert model.client is None
    assert model.async_client is None


def test_register_openrouter_implementation() -> None:
    """注册 agno 自带的 OpenRouter 实现，注册 key 与上游模型标识可不同。"""
    ModelProvider.predefine_model(
        ModelSpec(
            id="deepseek/deepseek-v4.1-flash-1017:nitro",
            max_tokens=4096,
            model_class=OpenRouter,
        ),
        model_id="test-openrouter-flash",
    )

    model = ModelProvider.get_model("test-openrouter-flash")

    assert isinstance(model, OpenRouter)
    # 未自己混入通用响应流的实现类在注册时自动补齐。
    assert isinstance(model, ResponseStreamMixin)
    assert not hasattr(model, "_drain_mailbox")
    assert model.id == "deepseek/deepseek-v4.1-flash-1017:nitro"
    assert model.max_tokens == 4096
    # 实现类自己的接入地址与 provider 标识保持不变，不被 OPENAI_* 默认值串用
    assert model.base_url == "https://openrouter.ai/api/v1"
    assert model.provider == "OpenRouter"


def test_get_model_returns_fresh_instances() -> None:
    """连续解析同一 model_id 返回互不共享的实例。"""
    ModelProvider.predefine_model(
        ModelSpec(id="test-fresh-instances", max_tokens=1024),
        model_id="test-fresh-instances",
    )

    first = ModelProvider.get_model("test-fresh-instances")
    second = ModelProvider.get_model("test-fresh-instances")

    assert first is not second
    first.max_tokens = 7
    assert second.max_tokens == 1024


def test_get_model_from_unregistered_spec() -> None:
    """未注册的临时规格可现场构造，但不写入注册表。"""
    model = ModelProvider.get_model(
        ModelSpec(id="test-temp-spec", max_tokens=512, model_class=OpenRouter)
    )

    assert isinstance(model, OpenRouter)
    assert model.id == "test-temp-spec"
    assert model.max_tokens == 512
    with pytest.raises(UnknownModelError):
        ModelProvider.get_model("test-temp-spec")


def test_unknown_model_id_raises() -> None:
    """未注册的 model_id 显式失败，错误信息包含该 key 与已注册 key。"""
    with pytest.raises(UnknownModelError) as excinfo:
        ModelProvider.get_model("test-not-registered")

    assert excinfo.value.model_id == "test-not-registered"
    assert "test-not-registered" in str(excinfo.value)
    assert "已注册的 model id" in str(excinfo.value)


def test_empty_model_id_rejected() -> None:
    """缺少上游标识或注册 key 时注册失败。"""
    with pytest.raises(ValueError, match="非空字符串"):
        ModelSpec(id="")

    with pytest.raises(ValueError, match="缺少模型上游标识"):
        ModelProvider.predefine_model(model_id="test-empty-id")

    with pytest.raises(TypeError, match="model id 必须是字符串"):
        ModelProvider.predefine_model(
            ModelSpec(id="test-non-str-key"), model_id=123
        )


def test_duplicate_registration_rejected() -> None:
    """同一 model_id 不允许重复注册。"""
    spec = ModelSpec(id="test-duplicate")
    ModelProvider.predefine_model(spec, model_id="test-duplicate")

    with pytest.raises(ValueError, match="重复注册"):
        ModelProvider.predefine_model(spec, model_id="test-duplicate")


def test_invalid_model_class_rejected() -> None:
    """model_class 必须是 agno 模型类的子类。"""
    with pytest.raises(TypeError, match="agno.models.base.Model"):
        ModelProvider.predefine_model(
            ModelSpec(id="test-invalid-class"),
            model_id="test-invalid-class",
            model_class=dict,
        )


def test_registration_kwargs_passthrough() -> None:
    """规格之外的构造参数原样传给模型实例。"""
    ModelProvider.predefine_model(
        ModelSpec(id="test-kwargs", model_class=OpenRouter),
        model_id="test-kwargs",
        retries=3,
        delay_between_retries=7,
    )

    model = ModelProvider.get_model("test-kwargs")

    assert model.retries == 3
    assert model.delay_between_retries == 7


def test_register_without_spec() -> None:
    """不带 ModelSpec 时参数全部由关键字参数提供。"""
    ModelProvider.predefine_model(
        model_id="test-kwargs-only",
        id="test-kwargs-only",
        max_tokens=2048,
    )

    model = ModelProvider.get_model("test-kwargs-only")

    assert isinstance(model, OpenAICompatible)
    assert model.max_tokens == 2048


def test_unsupported_spec_field_rejected() -> None:
    """实现类不支持规格声明的开关时注册失败，且不残留注册记录。"""
    with pytest.raises(ValueError, match="disable_thinking"):
        ModelProvider.predefine_model(
            ModelSpec(
                id="test-disable-thinking",
                model_class=OpenRouter,
                disable_thinking=True,
            ),
            model_id="test-disable-thinking",
        )

    with pytest.raises(UnknownModelError):
        ModelProvider.get_model("test-disable-thinking")


def test_spec_field_supported_by_class() -> None:
    """实现类支持规格声明的开关时正常下发。"""
    ModelProvider.predefine_model(
        ModelSpec(
            id="test-disable-thinking-ok",
            model_class=OpenAICompatible,
            disable_thinking=True,
        ),
        model_id="test-disable-thinking-ok",
    )

    model = ModelProvider.get_model("test-disable-thinking-ok")

    assert model.disable_thinking is True


def test_get_model_with_overrides() -> None:
    """已注册 key 支持本次构造参数覆盖，且不改变注册表。"""
    ModelProvider.predefine_model(
        ModelSpec(id="test-overrides", max_tokens=1024),
        model_id="test-overrides",
    )

    overridden = ModelProvider.get_model("test-overrides", max_tokens=64, retries=2)
    registered = ModelProvider.get_model("test-overrides")

    assert overridden.max_tokens == 64
    assert overridden.retries == 2
    assert registered.max_tokens == 1024
    assert registered.retries == 0


def test_get_model_from_spec_with_extra_kwargs() -> None:
    """临时规格可附加规格之外的构造参数（如 retries）。"""
    model = ModelProvider.get_model(
        ModelSpec(id="test-spec-kwargs", max_tokens=512),
        retries=1,
        delay_between_retries=5,
    )

    assert model.max_tokens == 512
    assert model.retries == 1
    assert model.delay_between_retries == 5


def test_registration_snapshots_and_isolates_nested_configuration() -> None:
    """注册快照、各请求及后续解析之间不共享嵌套可变配置。"""
    request_params = {"extra_body": {"custom": {"values": [1]}}}
    ModelProvider.predefine_model(
        ModelSpec(id="test-nested-configuration"), request_params=request_params
    )
    request_params["extra_body"]["custom"]["values"].append(2)
    first = ModelProvider.get_model("test-nested-configuration", disable_thinking=True)
    second = ModelProvider.get_model("test-nested-configuration")
    assert first.get_request_params()["extra_body"]["thinking"] == {"type": "disabled"}
    first.request_params["extra_body"]["custom"]["values"].append(3)
    for model in (second, ModelProvider.get_model("test-nested-configuration")):
        assert model.get_request_params()["extra_body"] == {"custom": {"values": [1]}}


@pytest.mark.parametrize("registered", [False, True])
def test_overrides_are_copied_without_copying_clients(registered: bool) -> None:
    """临时规格和注册入口都复制覆盖配置，但不深拷贝客户端或连接池。"""
    spec = ModelSpec(id=f"test-config-overrides-{registered}")
    if registered:
        ModelProvider.predefine_model(spec)
    lookup = spec.id if registered else spec
    with httpx.Client() as client:
        options = {
            "http_client": client,
            "default_headers": {"custom": "original"},
        }
        first = ModelProvider.get_model(lookup, client_params=options)
        second = ModelProvider.get_model(lookup, client_params=options)
        first.client_params["default_headers"]["custom"] = "changed"
        assert second.client_params["default_headers"]["custom"] == "original"
        assert options["default_headers"]["custom"] == "original"
        assert first.client_params["http_client"] is client
        assert second.client_params["http_client"] is client
