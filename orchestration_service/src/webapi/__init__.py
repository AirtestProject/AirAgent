# coding=utf-8
"""平台 API 访问层。

按端点域资源化组织：``WebApiClient`` 组装各资源对象，资源对象各自封装一组端点，
DTO 集中在 ``webapi.models``。

业务代码通过 ``get_webapi_client()`` 获取复用的默认客户端。测试可替换
``webapi.provider.get_default_webapi_client``，无需修改业务调用点；
需要自定义传输层时仍可显式构造 ``WebApiClient(transport=...)``。

新增端点的落点：
- 已有域的端点 → 对应 ``webapi.resources.*`` 资源类；
- 新域的端点 → 新增一个资源模块，并在 ``WebApiClient`` 组装处加一行。
"""

from __future__ import annotations

from webapi.client import WebApiClient
from webapi.provider import get_default_webapi_client, get_webapi_client
from webapi.transport import WebPlatformTransport

__all__ = [
    "WebApiClient",
    "WebPlatformTransport",
    "get_default_webapi_client",
    "get_webapi_client",
]
