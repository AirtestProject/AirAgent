"""投影注册链在同步出站边界上的约束。"""

import pytest

from extensions import projections
from extensions.contracts import RunIdentity


def test_sync_boundary_rejects_async_provider_without_delivering_source():
    """数据投影不能等待异步操作，安装时即拒绝异步实现。"""
    class AsyncProjection(projections.ProjectionProvider):
        async def data(self, value, target, identity):
            """模拟误装配的异步数据清理。"""
            value.clear()

    with pytest.raises(TypeError, match="调用性质不符：data"):
        projections.register("async", AsyncProjection())
    assert projections.registered() == ()
