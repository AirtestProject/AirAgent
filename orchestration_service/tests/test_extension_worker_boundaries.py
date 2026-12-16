"""回复尾部与本地通知的交付边界。"""

from types import SimpleNamespace

import pytest

from extensions import workers
from extensions.contracts import RunIdentity
from extensions.worker_runtime import is_notification, notifications, open_execution


@pytest.mark.parametrize(
    "event_name", ("RunStarted", "RunCompleted", "RunError", "RunCancelled", "RunPaused"),
)
def test_local_notification_cannot_forge_lifecycle_event(event_name):
    """插件的本地通知不能冒充宿主生命周期事件。"""
    with pytest.raises(ValueError, match="生命周期事件"):
        notifications((SimpleNamespace(event=event_name),))


@pytest.mark.asyncio
async def test_exception_tail_and_local_notifications_keep_their_sources():
    """异常尾部仍可交付，本地通知不伪装成远端正文。"""
    class Attempt(workers.WorkerAttempt):
        pending = ()

        async def filter_reply(self, item):
            """中断时释放安全正文。"""
            if isinstance(item, workers.ReplyEnd) and item.kind == "exception":
                self.pending = (SimpleNamespace(event="CustomEvent", content="notice"),)
                return workers.ReplyResult(released="tail")
            return await super().filter_reply(item)

        def take_notifications(self):
            """本地通知从单独的入口交付。"""
            events, self.pending = self.pending, ()
            return events

    class Processor(workers.WorkerProcessor):
        async def open_attempt(self, call):
            """构造本次尝试。"""
            return Attempt()

    workers.register("tail", SimpleNamespace(open=lambda context: Processor()))
    runtime = await open_execution(workers.WorkerContext(
        RunIdentity(), "logical", "input", "agent",
    ))
    try:
        await runtime.afinalize_interrupted(RuntimeError("stream failed"))
        [tail] = runtime.take_final_events()
        assert tail.content == "tail" and not is_notification(tail)
        [notice] = runtime.take_events()
        assert notice.content == "notice" and is_notification(notice)
        assert runtime.take_events() == ()
    finally:
        await runtime.close()
