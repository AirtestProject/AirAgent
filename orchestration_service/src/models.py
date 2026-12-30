# coding=utf-8
"""模型角色实例与网页端模型目录：统一经 ModelProvider 预注册/解析。

- 网页端 ``model`` 属性（``SesssionExtraDataResponse.model``）对应的模型按
  ``model_id`` 预注册，运行期由 :func:`resolve_model` 解析成全新实例；
- 主模型 / 兜底 / 轻量 / 标题 / 视觉等角色是模块级实例（形态与改造前一致），
  ``configuration.ModelConfiguration`` 直接引用它们。

模型实现类默认使用 :class:`~model_provider.openai_compatible.OpenAICompatible`：
接入地址与凭据统一使用 ``OPENAI_BASE_URL``/``OPENAI_API_KEY``，由 agno 与 OpenAI
SDK 解析，也可在注册或解析时显式传入 ``base_url``/``api_key``。
Claude / Gemini 的网关差异适配（显式缓存、思考链签名回显）已内置在该实现类中，随模型
标识自动生效。需要其他实现类（如 OpenRouter）时，在 YAML 的 ``model_class`` 中声明
``module.Class`` 点分路径。
所有实例都由 ModelProvider 混入 ``ResponseStreamMixin``，业务钩子在本模块独立装配。
"""

import importlib
import logging

from agno.models.base import Model
from model_provider import ModelProvider, ModelSpec, UnknownModelError
from agent_mailbox.response_stream import register_mailbox_hook
from settings import get_settings
from settings.schema import ModelRole


logger = logging.getLogger("agno.service")


register_mailbox_hook()


def _resolve_model_class(path: str | None, field: str) -> type[Model] | None:
    """按点分路径解析模型实现类；空值表示使用 ModelProvider 的默认实现。"""
    if not path:
        return None
    module_name, separator, attribute = path.rpartition(".")
    if not separator or not module_name or not attribute.isidentifier():
        raise ValueError(f"{field} 必须是 module.Class 形式的点分路径，实际为 {path!r}")
    try:
        module = importlib.import_module(module_name)
    except ImportError as exc:
        raise ValueError(f"{field} 无法导入模块 {module_name}") from exc
    target = getattr(module, attribute, None)
    if not isinstance(target, type) or not issubclass(target, Model):
        raise ValueError(f"{field} 不是 agno.models.base.Model 的子类: {path!r}")
    return target


def _build_role(role: ModelRole, name: str) -> Model:
    """按配置构造角色实例，保留模型提供商的统一适配。"""
    return ModelProvider.get_model(
        ModelSpec(
            id=role.upstream_id, max_tokens=role.max_tokens,
            disable_thinking=role.disable_thinking,
            model_class=_resolve_model_class(
                role.model_class, f"models.roles.{name}.model_class",
            ),
        ),
        retries=role.retries, delay_between_retries=role.delay_between_retries,
    )


_model_settings = get_settings().models
llm_model = _build_role(_model_settings.roles.main, "main")
fallback_llm_model = _build_role(_model_settings.roles.fallback, "fallback")
flash_llm_model = _build_role(_model_settings.roles.flash, "flash")
vlm_model = _build_role(_model_settings.roles.vision, "vision")
try:
    _title_model_role = _model_settings.roles.title
    _title_model_role_name = "title"
    _build_role(_title_model_role, _title_model_role_name)
except Exception as exc:
    logger.warning(
        "会话标题模型构造失败，回退到主模型 llm_model，error_type=%s",
        type(exc).__name__,
    )
    _title_model_role = _model_settings.roles.main
    _title_model_role_name = "main"


def build_title_model() -> Model:
    """按启动期校验后的角色配置创建独立的标题模型实例。"""
    return _build_role(_title_model_role, _title_model_role_name)

dev_llm_model = llm_model
dev_vlm_model = vlm_model


# 网页端 model 属性值 → 预注册模型。
# model_id 是网页端传入的模型标识（可与上游模型标识不同），注册后由 resolve_model 解析。
for _index, _entry in enumerate(_model_settings.catalog):
    _model_class = _resolve_model_class(
        _entry.model_class, f"models.catalog[{_index}].model_class",
    )
    for _identifier in (_entry.id, *_entry.aliases):
        ModelProvider.predefine_model(
            ModelSpec(
                id=_entry.upstream_id, max_tokens=_entry.max_tokens,
                model_class=_model_class,
            ),
            model_id=_identifier,
        )


def resolve_model(model_key: str) -> Model | None:
    """根据网页端传入的 model key 解析模型实例。

    每次调用返回全新实例（client 未创建），调用方可就地覆盖字段，无需 ``deepcopy``。

    Args:
        model_key: SesssionExtraDataResponse.model 的值。

    Returns:
        匹配到的 Model 实例；空值或未注册的 key 返回 None，由调用方回退默认主模型。
        网页端"未指定模型"沿用该 None 语义，因此这里不把 ``UnknownModelError``
        抛给调用方（模型目录的严格解析由 ``ModelProvider.get_model`` 保证）。
    """
    if not model_key:
        return None
    try:
        return ModelProvider.get_model(model_key)
    except UnknownModelError:
        return None
