"""自定义事件恢复注册；写库前与读库后共用，避免公共内核认识私有事件类型。"""

from copy import deepcopy
from typing import Any, Protocol

from extensions.registry import Registry


class EventRestorer(Protocol):
    """能力负责把原始事件副本转换成可完整序列化的公开框架事件。"""

    def restore(self, event: Any) -> Any:
        """返回保留事件归属及载荷的事件；不得执行 I/O 或产生业务副作用。"""
        ...


_restorers: Registry[EventRestorer] = Registry({"restore": False})
register = _restorers.register
unregister = _restorers.unregister
registered = _restorers.registered
keys = _restorers.keys
freeze = _restorers.freeze
reset = _restorers.reset


def can_restore(name: str) -> bool:
    """查询能力是否注册了该事件，用于历史反序列化入口。"""
    return _restorers.get(name) is not None


def restore_event(name: str, event: Any) -> Any:
    """按 custom_event 名称恢复；未知类型原样返回，失败交给读写边界分别处理。"""
    restorer = _restorers.get(name)
    if restorer is None:
        return event
    return restorer.restore(deepcopy(event))
