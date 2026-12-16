"""平台客户端的默认实例与统一获取入口。"""

from functools import cache

from webapi.client import WebApiClient


@cache
def get_default_webapi_client() -> WebApiClient:
    """返回惰性创建并在进程内复用的默认平台客户端。"""
    return WebApiClient()


def get_webapi_client() -> WebApiClient:
    """返回默认平台客户端；测试可统一替换默认实例的获取函数。"""
    return get_default_webapi_client()
