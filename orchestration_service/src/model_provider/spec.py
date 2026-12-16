# coding=utf-8
"""模型注册规格。"""

from dataclasses import dataclass

from agno.models.base import Model
from openai.types import ReasoningEffort


@dataclass(frozen=True)
class ModelSpec:
    """一个可预注册模型的规格。

    规格只描述"模型的业务参数"与"用哪个模型实现类"，不包含接入地址与凭据：
    两者由模型实现类自己的字段或构造参数提供（例如 ``OpenRouter`` 自带 base_url 并读
    ``OPENROUTER_API_KEY``，``OpenAICompatible`` 读 ``OPENAI_BASE_URL``/``OPENAI_API_KEY``）。

    Attributes:
        id: 模型的上游标识（如 ``deepseek-v4-pro``、``openai/gpt-4o``），必填。
            与注册 key 可以不同：注册 key 是业务侧/前端使用的模型标识，本字段是实际
            发给上游的模型名。
        max_tokens: 模型最大输出 token 数。
        reasoning_effort: 思考强度；None 表示不下发该参数。
        disable_thinking: 是否关闭思考模式；None 表示不下发该参数。仅对声明了该字段的
            模型实现类（如 ``OpenAICompatible``）有效，其他实现类上声明该值会报错，
            避免"以为关掉了思考实际没关"。
        model_class: 模型实现类（``agno.models.base.Model`` 的子类）；None 表示使用
            ``OpenAICompatible``。类不必自己混入 ``ResponseStreamMixin``，
            注册时由 ``ModelProvider`` 自动补齐。
    """

    id: str
    max_tokens: int = 1024
    reasoning_effort: ReasoningEffort | None = None
    disable_thinking: bool | None = None
    model_class: type[Model] | None = None

    def __post_init__(self) -> None:
        # 上游标识决定请求打到哪个模型，空值没有任何合理语义，注册期直接拒绝。
        if not isinstance(self.id, str) or not self.id:
            raise ValueError(f"ModelSpec.id 必须是非空字符串，实际为 {self.id!r}")
