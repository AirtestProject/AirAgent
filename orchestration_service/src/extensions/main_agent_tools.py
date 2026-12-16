"""主 Agent 工具扩展点：只注册工厂，每次构造 Agent 时创建独立工具。"""

from collections.abc import Sequence
from typing import Protocol

from agno.tools.toolkit import Toolkit

from extensions.registry import Registry


class MainAgentToolProvider(Protocol):
    """不持有请求状态的工具提供者。"""

    def build_tools(self) -> Sequence[Toolkit]:
        """返回当前主 Agent 专用的工具实例。"""
        ...


_providers: Registry[MainAgentToolProvider] = Registry({"build_tools": False})
register = _providers.register
unregister = _providers.unregister
registered = _providers.registered
keys = _providers.keys
freeze = _providers.freeze
reset = _providers.reset


def collect_tools() -> list[Toolkit]:
    """按声明顺序构造工具，非法返回值在 Agent 构造时暴露。"""
    tools = [tool for provider in registered() for tool in provider.build_tools()]
    if any(not isinstance(tool, Toolkit) for tool in tools):
        raise TypeError("主 Agent 扩展工具必须是 Toolkit 实例")
    return tools
