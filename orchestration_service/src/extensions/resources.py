"""私有平台资源的显式工厂注册；公共客户端只持有通用传输层。"""

from extensions.registry import Registry

_factories = Registry({"__call__": False})
freeze = _factories.freeze
reset = _factories.reset


def register(name, factory):
    """安装期注册资源类型；同一类型重复安装无副作用。"""
    if _factories.get(name) is factory:
        return
    _factories.register(name, factory)


def create(name, transport):
    """按公共客户端属性名构造资源；未知属性保持 AttributeError 语义。"""
    factory = _factories.get(name)
    if factory is None:
        raise AttributeError(name)
    return factory(transport)
