"""仅供装配期使用的有序注册表；实例可独立创建，默认门面采用进程级实例。"""

from collections.abc import Mapping
from inspect import isasyncgenfunction, iscoroutinefunction
from typing import Generic, TypeVar

Extension = TypeVar("Extension")


def validate_callbacks(
    extension: object, callbacks: Mapping[str, bool | None], *, partial: bool = False
) -> None:
    """校验钩子是否可调用及同步性质；partial 允许只实现部分已声明钩子。"""
    found = False
    for name, asynchronous in callbacks.items():
        callback = getattr(extension, name, None)
        if callback is None and partial:
            continue
        call_method = getattr(callback, "__call__", None)
        is_async = iscoroutinefunction(callback) or iscoroutinefunction(call_method)
        if (
            not callable(callback)
            or isasyncgenfunction(callback)
            or isasyncgenfunction(call_method)
            or (asynchronous is not None and is_async != asynchronous)
        ):
            raise TypeError(f"扩展钩子的调用性质不符：{name}")
        found = True
    if not found:
        raise TypeError("扩展至少需要实现一个已声明钩子")


class Registry(Generic[Extension]):
    """稳定键去重、注册顺序和启动后冻结；非法声明不改变现有订阅。"""

    def __init__(self, callbacks: Mapping[str, bool | None], *, partial: bool = False):
        """保存钩子声明；True 表示协程方法，False 表示轻量同步方法。"""
        self._callbacks = dict(callbacks)
        self._partial = partial
        self._entries: dict[str, Extension] = {}
        self._frozen = False

    def register(self, key: str, extension: Extension) -> None:
        """按稳定非空键注册；重复键和非法钩子在装配时直接报错。"""
        if self._frozen:
            raise RuntimeError("运行期禁止修改扩展注册表")
        if not isinstance(key, str) or not key or key != key.strip():
            raise ValueError("注册键必须是无首尾空白的非空字符串")
        if key in self._entries:
            raise ValueError(f"扩展注册键重复：{key}")
        validate_callbacks(extension, self._callbacks, partial=self._partial)
        self._entries[key] = extension

    def unregister(self, key: str) -> bool:
        """按稳定键注销；冻结后禁止注销，未注册时返回 False。"""
        if self._frozen:
            raise RuntimeError("运行期禁止修改扩展注册表")
        if key not in self._entries:
            return False
        del self._entries[key]
        return True

    def registered(self) -> tuple[Extension, ...]:
        """返回按注册顺序排列的声明快照，不暴露内部集合。"""
        return tuple(self._entries.values())

    def keys(self) -> tuple[str, ...]:
        """按注册顺序返回注册键，用于启动日志。"""
        return tuple(self._entries)

    def get(self, key: str) -> Extension | None:
        """按稳定键查找声明；未知键返回 None，用于按事件名称选择恢复器。"""
        return self._entries.get(key)

    def freeze(self) -> None:
        """宿主开始接收请求前冻结；重复冻结无副作用。"""
        self._frozen = True

    def reset(self) -> None:
        """仅供测试或尚未接收请求的装配回滚，清空并解除冻结。"""
        self._entries.clear()
        self._frozen = False
