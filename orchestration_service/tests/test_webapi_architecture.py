# coding=utf-8
"""``webapi`` 包的架构门禁：客户端公开面与传输层可深拷贝。

原 ``tests/test_multiagentweb_compat_surface.py`` 随 ``utils.multiagentweb_client``
兼容层一并删除；其中只针对本包的不变量迁到本文件，避免这些约束随兼容层一起丢失。
"""

from __future__ import annotations

import copy

from webapi import WebApiClient
from webapi.transport import WebPlatformTransport

# WebApiClient 的公开面：只允许"传输层 + 资源"，不得出现扁平端点方法。
# 扩展资源由扩展安装入口注册到 ``extensions.resources``，未安装扩展时不出现，
# 因此不在这里列出。
CLIENT_PUBLIC_MEMBERS = frozenset(
    {
        "transport",
        "skills",
        "skill_installer",
        "knowledge",
        "session",
        "workers",
        "pricing",
        "activity",
        "automated_tasks",
        "async_jobs",
        "context_messages",
        "workspace",
    }
)


def test_api_client_surface_is_only_transport_and_resources() -> None:
    """新客户端不得长出扁平端点方法：新端点只能加在资源类上。

    资源是实例属性、``transport`` 是类级 property，故类级与实例级取并集才完整
    （只看 ``vars(WebApiClient)`` 会漏掉全部资源）。
    """
    public = {
        name
        for name in set(dir(WebApiClient)) | set(dir(WebApiClient()))
        if not name.startswith("_")
    }
    assert public == set(CLIENT_PUBLIC_MEMBERS), (
        f"WebApiClient 公开面变化: 多出 {sorted(public - CLIENT_PUBLIC_MEMBERS)}，"
        f"缺少 {sorted(CLIENT_PUBLIC_MEMBERS - public)}；新增端点请加到资源类上"
    )


def test_transport_is_deepcopy_safe() -> None:
    """传输层必须可深拷贝且副本不共享运行期对象。

    AgentOS 下 ``/runs`` 每请求都会 ``Workflow.deep_copy()``，而 agno 对深拷贝失败的
    字段是**静默回落为共享原对象**；若传输层缓存了 ``httpx.AsyncClient`` / 锁，
    深拷贝会失败并静默退化为跨请求共享连接（症状是跨事件循环报错或状态串用）。
    """
    transport = WebPlatformTransport(base_url="http://example.invalid", token="t")
    clone = copy.deepcopy(transport)
    assert clone is not transport
    assert clone.base_url == transport.base_url
    assert clone.resolve_token() == transport.resolve_token()
    # 副本必须与原对象"同构"：将来若有人缓存 httpx.AsyncClient / 锁等运行期对象，
    # 要么深拷贝失败（agno 会静默回落为共享原对象），要么字段集不再一致——两种都在此报警。
    assert set(vars(clone)) == set(vars(transport))
