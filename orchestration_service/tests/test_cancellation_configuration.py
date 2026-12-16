"""取消管理器的独立装配不得改变事件流、并发限制或任务队列。"""

from unittest.mock import AsyncMock, MagicMock

import pytest
from agno.exceptions import RunCancelledException
from agno.os.event_streams.in_memory import InMemoryEventStream
from agno.run.cancellation_management import RedisRunCancellationManager

import agno.os.event_streams as event_streams
import agno.os.job_queue as job_queue
import agno.run.cancel as cancellation
import agno.run.concurrency as concurrency
import utils.redis_client as redis_clients
import utils.workflow_cancellation as coordination
from utils.cancel_registry import ParentChildRunRegistry


@pytest.mark.parametrize("limit", [None, 0, 3])
def test_install_changes_only_cancellation_manager(monkeypatch, limit):
    """启用或禁用的并发限制、现有事件流与队列均保持原样，同步和异步能力同时可用。"""
    sync_client = MagicMock()
    sync_client.get.return_value = b"1"
    async_client = AsyncMock()
    monkeypatch.setattr(redis_clients, "get_sync_redis_client", lambda: sync_client)
    monkeypatch.setattr(redis_clients, "get_async_redis_client", lambda: async_client)
    stream, worker = InMemoryEventStream(), object()
    monkeypatch.setattr(event_streams, "_event_stream", stream)
    monkeypatch.setattr(event_streams, "_event_stream_explicitly_set", True)
    monkeypatch.setattr(job_queue, "_active_queue_worker", worker)
    monkeypatch.setattr(concurrency, "_configured_limit", limit)
    original_limit = concurrency.get_background_max_concurrency()
    set_stream = MagicMock()
    set_limit = MagicMock()
    apply_queue = MagicMock()
    monkeypatch.setattr(event_streams, "set_event_stream", set_stream)
    monkeypatch.setattr(concurrency, "set_background_max_concurrency", set_limit)
    monkeypatch.setattr(job_queue, "apply_queue_config", apply_queue)

    coordination.configure_workflow_cancellation()

    installed = cancellation.get_cancellation_manager()
    assert type(installed) is RedisRunCancellationManager
    assert installed.redis_client is sync_client
    assert installed.async_redis_client is async_client
    with pytest.raises(RunCancelledException):
        installed.raise_if_cancelled("sync-run")
    assert event_streams.get_event_stream() is stream
    assert event_streams.event_stream_explicitly_set()
    assert job_queue.get_active_queue_worker() is worker
    assert concurrency.get_background_max_concurrency() == original_limit
    set_stream.assert_not_called()
    set_limit.assert_not_called()
    apply_queue.assert_not_called()
    coordination.configure_workflow_cancellation()
    assert cancellation.get_cancellation_manager() is installed


@pytest.mark.parametrize("available", [(False, False), (False, True), (True, False)])
def test_incomplete_clients_do_not_replace_manager(monkeypatch, available):
    """未配置或缺少任一客户端时保持原管理器，不使已有同步或异步流程失效。"""
    previous = cancellation.get_cancellation_manager()
    monkeypatch.setattr(
        redis_clients, "get_sync_redis_client",
        lambda: MagicMock() if available[0] else None,
    )
    monkeypatch.setattr(
        redis_clients, "get_async_redis_client",
        lambda: AsyncMock() if available[1] else None,
    )
    coordination.configure_workflow_cancellation()
    assert cancellation.get_cancellation_manager() is previous
    assert not cancellation.cancellation_manager_explicitly_set()


def test_explicit_manager_does_not_construct_clients(monkeypatch):
    """调用方显式选择的管理器优先，不为安装 Redis 而覆盖既有配置。"""
    previous = cancellation.get_cancellation_manager()
    cancellation.set_cancellation_manager(previous)
    sync_client, async_client = MagicMock(), MagicMock()
    monkeypatch.setattr(redis_clients, "get_sync_redis_client", sync_client)
    monkeypatch.setattr(redis_clients, "get_async_redis_client", async_client)
    coordination.configure_workflow_cancellation()
    assert cancellation.get_cancellation_manager() is previous
    sync_client.assert_not_called()
    async_client.assert_not_called()


@pytest.mark.asyncio
async def test_dynamic_child_cleanup_preserves_native_members():
    """动态关系可逐个解除，原生成员不被清空，交错链路仍能找到项目子运行。"""
    registry = ParentChildRunRegistry()
    await cancellation.aregister_member_run("root", "native")
    await registry.register_child("native", "dynamic")
    await registry.register_child("native", "finished")
    await registry.unregister_child("native", "finished")

    assert await registry.cascade_cancel("root") == {"native", "dynamic"}
    assert await cancellation.aget_member_run_ids("root") == {"native"}
    assert await cancellation.ais_cancelled("dynamic")
    assert not await cancellation.ais_cancelled("finished")


@pytest.mark.asyncio
async def test_cascade_keeps_visiting_descendants_after_redis_failure(monkeypatch):
    """单个子运行写取消失败时继续处理其后代，保持既有尽力级联语义并避免循环。"""
    import utils.cancel_registry as registry_module

    registry = ParentChildRunRegistry()
    await registry.register_child("root", "child")
    await registry.register_child("child", "grandchild")
    await registry.register_child("grandchild", "root")
    await cancellation.aregister_member_run("root", "native")
    original = cancellation.acancel_run

    async def cancel(run_id):
        if run_id == "child":
            raise OSError("temporary redis failure")
        return await original(run_id)

    monkeypatch.setattr(registry_module, "acancel_run", cancel)
    assert await registry.cascade_cancel("root") == {"child", "grandchild", "native"}
    assert not await cancellation.ais_cancelled("root")
    assert await cancellation.ais_cancelled("grandchild")
    assert await cancellation.ais_cancelled("native")
