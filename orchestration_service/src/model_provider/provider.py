# coding=utf-8
"""模型预注册表：按 model_id 预注册多种模型实现，解析时现场构造新实例。

设计要点：

- **注册与解析分离**：启动期用 :meth:`_ModelProvider.predefine_model` 登记
  "注册 key → 模型实现类 + 构造参数"，运行期用 :meth:`_ModelProvider.get_model`
  按 key 解析。注册表装配完成后只读，可作为进程级单例被多个 run 并发共享。
- **支持多种模型实现**：注册时用 ``ModelSpec.model_class``（或
  ``predefine_model(..., model_class=...)``）指定实现类，缺省为
  :class:`~model_provider.openai_compatible.OpenAICompatible`；也可以直接注册 agno
  自带的实现，如 ``OpenRouter``、``DeepSeek``。
- **每次解析返回全新实例**：注册表保存的是构造参数而不是模型实例，``get_model``
  每次现场构造并递归复制配置容器，调用方无需 ``deepcopy`` 即可就地做请求级覆盖；
  显式注入的客户端等不透明资源仍复用调用方提供的对象。
- **模型类统一承载通用响应流**：未混入
  :class:`~mixin.response_stream_mixin.ResponseStreamMixin` 的实现类在注册时自动补齐；
  mailbox 和记忆等业务能力由应用独立注册钩子，模型注册表不依赖业务实现。
- **接入地址与凭据不归注册表管理**：由模型实现类自行解析（如 ``OpenRouter`` 读
  ``OPENROUTER_API_KEY``），或注册时用 ``base_url``/``api_key`` 等关键字参数显式传入；
  ``OpenAICompatible`` 未显式传入时沿用 ``OPENAI_API_KEY``/``OPENAI_BASE_URL`` 环境变量。

用法示例::

    from model_provider import ModelProvider, ModelSpec

    # 默认 OpenAICompatible 实现
    ModelProvider.predefine_model(
        ModelSpec(id="deepseek-flash", max_tokens=32768),
    )

    model = ModelProvider.get_model("deepseek-flash")  # 每次都是全新实例
"""

from dataclasses import dataclass, fields, is_dataclass
from typing import Any, Iterable

from agno.models.base import Model

from mixin.response_stream_mixin import ResponseStreamMixin
from model_provider.openai_compatible import OpenAICompatible
from model_provider.spec import ModelSpec


class UnknownModelError(LookupError):
    """解析未预注册的 model_id 时抛出。

    不返回 None、也不回退默认模型：模型选择属业务配置，静默兜底会让配置错误
    （拼错 key、插件未装配）长期隐藏，直到线上用错模型才暴露。
    """

    def __init__(self, model_id: str, registered: Iterable[str] = ()) -> None:
        """记录未解析到的 model_id 与当前已注册的 key。

        Args:
            model_id: 未预注册的模型标识。
            registered: 解析失败时注册表中的全部 key，用于排查拼写错误。
        """
        self.model_id = model_id
        self.registered = tuple(registered)
        super().__init__(
            f"model id {model_id!r} 未在 ModelProvider 中预注册；"
            f"已注册的 model id: {', '.join(self.registered) or '（无）'}"
        )


@dataclass(frozen=True)
class _Registration:
    """一条预注册记录。

    Attributes:
        model_id: 注册 key（业务侧/前端使用的模型标识）。
        model_class: 已混入通用响应流 Mixin 的模型实现类。
        init_kwargs: 注册时保存的配置快照，构造时再次复制容器以隔离请求级改写。
    """

    model_id: str
    model_class: type[Model]
    init_kwargs: dict[str, Any]

    def build(self, **overrides: Any) -> Model:
        """构造一个全新的模型实例（client 仍处于未创建状态）。

        Args:
            **overrides: 本次构造的参数覆盖（优先级最高），未给出的字段沿用注册值。
        """
        init_kwargs = dict(self.init_kwargs)
        init_kwargs.update(overrides)
        return self.model_class(**_copy_configuration(init_kwargs))


class _ModelProvider:
    """模型预注册表。"""

    def __init__(self) -> None:
        # 注册 key → 预注册记录；注册完成后只读。
        self._registrations: dict[str, _Registration] = {}
        # 原始模型类 → 混入通用响应流后的模型类，避免重复创建等价子类。
        self._response_stream_classes: dict[type[Model], type[Model]] = {}

    def predefine_model(
        self,
        spec: ModelSpec | None = None,
        *,
        model_id: str | None = None,
        model_class: type[Model] | None = None,
        **kwargs: Any,
    ) -> None:
        """预注册一个模型，供 :meth:`get_model` 按 ``model_id`` 解析。

        注册期即完成全部校验（模型类合法性、规格字段是否被实现类支持、key 是否重复），
        避免把配置错误推迟到第一次模型调用。

        Args:
            spec: 模型规格（上游标识、输出上限、思考开关、实现类）。为 None 时模型
                参数全部由 ``kwargs`` 提供。
            model_id: 注册 key；缺省依次取 ``spec.id``、``kwargs["id"]``。
            model_class: 模型实现类（``agno.models.base.Model`` 的子类）；缺省依次取
                ``spec.model_class``、``OpenAICompatible``。类不必自己混入
                ``ResponseStreamMixin``，注册时自动补齐。
            **kwargs: 规格之外的构造参数（如 ``retries``、``base_url``）；
                与 ``spec`` 冲突时以 ``spec`` 为准。

        Raises:
            ValueError: 缺少模型上游标识、model_id 重复注册，或规格声明的字段不被所注册
                的模型实现类支持。
            TypeError: model_id 不是字符串，或 model_class 不是模型类。
        """
        if spec is None and not kwargs.get("id"):
            raise ValueError(
                "缺少模型上游标识：请提供 ModelSpec，或通过 id 关键字参数指定"
            )

        resolved_id = model_id or (spec.id if spec is not None else None) or kwargs.get("id")
        if not isinstance(resolved_id, str):
            raise TypeError(
                f"model id 必须是字符串，实际为 {type(resolved_id).__name__}"
            )
        if resolved_id in self._registrations:
            registered = self._registrations[resolved_id]
            raise ValueError(
                f"model id {resolved_id!r} 重复注册：已注册为 "
                f"{registered.model_class.__name__}，不允许覆盖"
            )

        base_class, resolved_class = self._resolve_model_classes(
            model_class
            if model_class is not None
            else (spec.model_class if spec is not None else None)
        )
        self._registrations[resolved_id] = _Registration(
            model_id=resolved_id,
            model_class=resolved_class,
            init_kwargs=_copy_configuration(
                self._build_init_kwargs(spec, base_class, kwargs)
            ),
        )

    def get_model(self, model_id_or_spec: str | ModelSpec, **overrides: Any) -> Model:
        """按预注册的 model_id（或临时规格）解析模型实例。

        每次调用都现场构造全新实例，调用方可直接就地修改字段（例如替换为本次请求
        选定的模型参数、替换 api_key），其他 run 的实例与注册表不受影响。

        Args:
            model_id_or_spec: 预注册的 model_id；或一个未注册的临时
                :class:`~model_provider.spec.ModelSpec`（按规格现场构造，不写入注册表）。
            **overrides: 本次构造的额外参数（优先级最高）。用于下发注册规格之外的
                字段（如 ``retries``、``base_url``）或临时覆盖某个字段，不改变注册表内容。

        Returns:
            Model: 新建的模型实例，``client`` 处于未创建状态。

        Raises:
            UnknownModelError: model_id 未预注册。
            TypeError: 既不是字符串也不是 :class:`ModelSpec`。
            ValueError: 临时规格声明的字段不被其模型实现类支持。
        """
        if isinstance(model_id_or_spec, ModelSpec):
            base_class, model_class = self._resolve_model_classes(
                model_id_or_spec.model_class
            )
            init_kwargs = self._build_init_kwargs(model_id_or_spec, base_class, {})
            init_kwargs.update(overrides)
            return model_class(**_copy_configuration(init_kwargs))

        if not isinstance(model_id_or_spec, str):
            raise TypeError(
                "model_id_or_spec 必须是 str 或 ModelSpec，实际为 "
                f"{type(model_id_or_spec).__name__}"
            )

        registration = self._registrations.get(model_id_or_spec)
        if registration is None:
            raise UnknownModelError(model_id_or_spec, sorted(self._registrations))
        return registration.build(**overrides)

    def _resolve_model_classes(
        self, model_class: type[Model] | None
    ) -> tuple[type[Model], type[Model]]:
        """校验模型实现类并返回（原始实现类, 混入通用响应流后的实现类）。

        字段校验与错误信息使用原始实现类，构造使用混入通用响应流后的实现类；两者
        dataclass 字段一致，组合只是补上 ``aresponse_stream``。

        Args:
            model_class: 待校验的实现类；None 表示使用 ``OpenAICompatible``。

        Returns:
            tuple[type[Model], type[Model]]: 原始实现类与可直接构造的实现类。

        Raises:
            TypeError: 传入对象不是 ``agno.models.base.Model`` 的子类。
        """
        target = OpenAICompatible if model_class is None else model_class
        if not (isinstance(target, type) and issubclass(target, Model)):
            raise TypeError(
                "model_class 必须是 agno.models.base.Model 的子类，实际为 "
                f"{target!r}"
            )
        return target, self._with_response_stream_support(target)

    def _with_response_stream_support(self, model_class: type[Model]) -> type[Model]:
        """返回混入 ``ResponseStreamMixin`` 的模型类。

        已混入的实现类（如 ``OpenAICompatible``、自定义的
        ``class MyModel(ResponseStreamMixin, OpenRouter)``）直接返回；否则按
        ``class <Name>WithResponseStream(ResponseStreamMixin, <Name>)`` 现场组合并缓存。

        之所以自动组合而不要求注册方自己写出组合类：直接注册 agno 自带实现
        （``OpenRouter``/``DeepSeek``）时多写一个空类没有收益，而漏写会让该 provider
        跳过通用响应流和已装配的业务钩子。

        Args:
            model_class: 待补齐的模型实现类。

        Returns:
            混入通用响应流后的模型类；子类未新增 dataclass 字段，直接复用父类
            ``__init__`` 与 ``__post_init__``。
        """
        if issubclass(model_class, ResponseStreamMixin):
            return model_class

        composed = self._response_stream_classes.get(model_class)
        if composed is None:
            composed = type(
                f"{model_class.__name__}WithResponseStream",
                (ResponseStreamMixin, model_class),
                {
                    "__module__": __name__,
                    "__doc__": f"混入 ResponseStreamMixin 的 {model_class.__name__}。",
                },
            )
            self._response_stream_classes[model_class] = composed
        return composed

    def _build_init_kwargs(
        self,
        spec: ModelSpec | None,
        base_class: type[Model],
        kwargs: dict[str, Any],
    ) -> dict[str, Any]:
        """合并模型构造参数。

        优先级：``kwargs`` 打底 → 规格字段覆盖（与 ``spec`` 冲突时以 ``spec`` 为准）。

        Args:
            spec: 模型规格；None 表示没有规格字段需要合并。
            base_class: 注册的原始模型实现类（未混入 mailbox，用于字段校验与错误信息）。
            kwargs: 调用方显式传入的构造参数。

        Returns:
            可展开给模型类构造函数的参数表。
        """
        init_kwargs: dict[str, Any] = dict(kwargs)
        if spec is not None:
            init_kwargs.update(self._spec_kwargs(spec, base_class))
        return init_kwargs

    @staticmethod
    def _spec_kwargs(spec: ModelSpec, base_class: type[Model]) -> dict[str, Any]:
        """把规格翻译成构造参数，并校验实现类确实支持这些字段。

        Args:
            spec: 模型规格。
            base_class: 注册的原始模型实现类。

        Returns:
            规格对应的构造参数。

        Raises:
            ValueError: 实现类不支持 ``max_tokens``/``max_output_tokens``，或规格显式
                声明了实现类不支持的思考开关字段。
        """
        supported = _dataclass_field_names(base_class)
        spec_kwargs: dict[str, Any] = {"id": spec.id}

        # Responses API 系列实现类用 max_output_tokens 表达同一语义。
        if "max_tokens" in supported:
            spec_kwargs["max_tokens"] = spec.max_tokens
        elif "max_output_tokens" in supported:
            spec_kwargs["max_output_tokens"] = spec.max_tokens
        else:
            raise ValueError(
                f"模型类 {base_class.__name__} 不支持 max_tokens/max_output_tokens，"
                "无法应用 ModelSpec.max_tokens"
            )

        # 可选开关只在规格显式声明时下发：实现类不支持就必须报错，静默丢弃会让
        # "已关闭思考"之类的假设落空。
        for name, value in (
            ("reasoning_effort", spec.reasoning_effort),
            ("disable_thinking", spec.disable_thinking),
        ):
            if value is None:
                continue
            if name not in supported:
                raise ValueError(
                    f"模型类 {base_class.__name__} 不支持 {name}；"
                    "请改用支持该字段的模型实现类，或从 ModelSpec 中移除该值"
                )
            spec_kwargs[name] = value
        return spec_kwargs


def _copy_configuration(value: Any) -> Any:
    """递归复制配置容器，保留 SDK 客户端、连接池等不透明资源的引用。"""
    if isinstance(value, dict):
        return {key: _copy_configuration(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_copy_configuration(item) for item in value]
    if isinstance(value, tuple):
        return tuple(_copy_configuration(item) for item in value)
    if isinstance(value, set):
        return {_copy_configuration(item) for item in value}
    return value


def _dataclass_field_names(model_class: type[Model]) -> frozenset[str]:
    """返回模型类声明的 dataclass 字段名（agno 的 ``Model`` 及其子类均为 dataclass）。"""
    if not is_dataclass(model_class):
        return frozenset()
    return frozenset(item.name for item in fields(model_class))


ModelProvider = _ModelProvider()
