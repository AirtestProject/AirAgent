"""IM 渠道适配器契约与注册表。

通用渠道逻辑（入口判定、渠道事实块、意图指引）不认识具体 IM，只读取适配器声明的
专属事实；各 IM 在自己的安装函数中注册适配器，未注册时渠道语义不启用。
"""

from dataclasses import dataclass
from typing import Callable

from extensions.registry import Registry


@dataclass(frozen=True, slots=True)
class ResultTargetTypes:
    """平台定时任务结果推送使用的单聊和群聊目标类型。"""

    user: str
    group: str


@dataclass(frozen=True, slots=True)
class ChannelAdapter:
    """单个 IM 渠道的专属事实。

    Attributes:
        trigger: 会话态 ``trigger`` 取该值时表示由该 IM 触发，同时作为注册键。
        label: 渠道展示名，用于提示词中的默认触达渠道。
        is_group_chat: 按会话ID（会话态 ``trigger_source`` 的文本形式）判定是否群聊。
        result_targets: 定时任务结果目标类型，未声明时不支持结果推送。
    """

    trigger: str
    label: str
    is_group_chat: Callable[[str], bool]
    result_targets: ResultTargetTypes | None = None


_registry: Registry[ChannelAdapter] = Registry({"is_group_chat": False})


def register_adapter(adapter: ChannelAdapter) -> None:
    """按 ``trigger`` 注册适配器；重复注册同一来源在装配时直接报错。"""
    _registry.register(adapter.trigger, adapter)


def get_adapter(trigger: str | None) -> ChannelAdapter | None:
    """按会话来源查找适配器；未注册或来源为空时返回 None。"""
    return _registry.get(trigger) if trigger else None


def resolve_result_target_type(
    trigger: str, target_id: str, *, explicit: bool = False
) -> str | None:
    """按来源渠道解析目标类型；仅显式指定接收人时允许使用唯一可用渠道。"""
    adapter = get_adapter(trigger)
    if adapter is None and explicit:
        candidates = [item for item in _registry.registered() if item.result_targets]
        if len(candidates) == 1:
            adapter = candidates[0]
    if adapter is None or adapter.result_targets is None:
        return None
    targets = adapter.result_targets
    return targets.group if adapter.is_group_chat(target_id) else targets.user


def reset_adapters() -> None:
    """仅供测试或尚未接收请求的装配回滚，清空已注册适配器。"""
    _registry.reset()
