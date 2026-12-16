# coding=utf-8
"""``/continue`` background 续跑能力的 mixin 模块。

agno 原生 ``acontinue_run`` 的 background 分流仅在 ``background and stream and
enable_websocket`` 三者同真时走后台执行器（且仅 WebSocket，workflow.py:7898），
HTTP SSE 路径落到同步 ``_acontinue_execute_stream``（workflow.py:7913），续跑执行体
由 SSE generator 的消费驱动，调用方断开即终止。

本 mixin 在 public ``acontinue_run`` 入口外启动 detached ``asyncio.Task``。task 内
调用宿主类完整的 ``acontinue_run(background=False, stream=True)`` 并持续消费最终
事件流，因此 OrchestrationWorkflow 的用户响应事件注入、Loop 事件适配、任务状态
上报和 token 开销步骤都不依赖原始 HTTP 连接。task 对每个 yield 出来的事件调
``_apublish_stream_event`` 写入事件流（``get_event_stream()``，生产环境为 Redis
事件流适配器），再把带序号的 SSE 推送给原始请求队列——agno 3.x 的执行循环本身
不做传输，与框架后台生产者同一口径。

finally 按状态写终态：所有已知状态（completed/error/cancelled/paused）均调
``acomplete_run(run_id, status)``（状态 + 唤醒所有 tail 的哨兵）；paused 是一等
状态，不写会导致 /resume 永久挂起。

不修改 agno 框架源码，全部通过 mixin 混入 + 复用 agno 公开事件管道实现。
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any, AsyncIterator

from agno.run.base import RunStatus
from agno.exceptions import RunCancelledException
from agno.run.workflow import (
    WorkflowCancelledEvent, WorkflowErrorEvent, WorkflowPausedEvent, WorkflowRunOutput,
)
from agno.utils.log import log_error, log_info, log_warning

from utils.continue_lock import release_continue_lock
from workflow.run_persistence import (
    afinalize_workflow_run, apersist_workflow_session_and_run,
)
from workflow.cancellation_lifecycle import read_workflow_cancel_output
from workflow.cancellation_persistence import persist_cancel_request


class ContinueSSESubscription:
    """原始 ``/continue`` 请求使用的可断开 SSE 订阅。"""

    def __init__(self) -> None:
        self._queue: asyncio.Queue[str | None] = asyncio.Queue()
        self._connected = True

    async def publish(self, sse_data: str) -> None:
        """在原始客户端仍连接时推送 SSE 数据。"""
        if self._connected:
            await self._queue.put(sse_data)

    async def complete(self) -> None:
        """通知原始 SSE 流正常结束。"""
        if self._connected:
            await self._queue.put(None)

    def disconnect(self) -> None:
        """停止为已断开的客户端缓存后续事件。"""
        self._connected = False
        while not self._queue.empty():
            try:
                self._queue.get_nowait()
            except asyncio.QueueEmpty:
                break

    async def iter_sse(self) -> AsyncIterator[str]:
        """迭代实时 SSE 数据；关闭迭代器不会取消后台续跑任务。"""
        try:
            while True:
                sse_data = await self._queue.get()
                if sse_data is None:
                    break
                yield sse_data
        finally:
            self.disconnect()


@dataclass(frozen=True)
class ContinueBackgroundHandle:
    """后台续跑任务及其可选的原始 SSE 订阅。"""

    task: asyncio.Task[None]
    subscription: ContinueSSESubscription | None


class ContinueBackgroundMixin:
    """为 Workflow 提供完整事件管道级别的 background continue 能力。"""

    def start_background_continue(
        self,
        *,
        run_id: str,
        session_id: str | None,
        step_requirements: Any,
        continue_lock_owner: str,
        stream_to_client: bool,
        user_id: str | None = None,
        background_tasks: Any = None,
    ) -> ContinueBackgroundHandle:
        """立即启动 detached task，并返回原始 SSE 请求使用的订阅句柄。"""
        from agno.workflow.workflow import _workflow_background_tasks

        subscription = ContinueSSESubscription() if stream_to_client else None
        task = asyncio.create_task(
            self._drive_background_continue(
                run_id=run_id,
                session_id=session_id,
                step_requirements=step_requirements,
                continue_lock_owner=continue_lock_owner,
                subscription=subscription,
                user_id=user_id,
                background_tasks=background_tasks,
            ),
            name=f"workflow-continue-background-{run_id}",
        )
        _workflow_background_tasks.add(task)
        task.add_done_callback(_workflow_background_tasks.discard)
        return ContinueBackgroundHandle(task=task, subscription=subscription)

    async def _drive_background_continue(
        self,
        *,
        run_id: str,
        session_id: str | None,
        step_requirements: Any,
        continue_lock_owner: str,
        subscription: ContinueSSESubscription | None,
        user_id: str | None,
        background_tasks: Any,
    ) -> None:
        """在 detached task 中执行并消费完整的 ``acontinue_run`` 事件管道。"""
        from agno.os.utils import format_sse_event_with_index
        from utils.event_stream import acomplete_run
        from workflow.continue_context import (
            reset_continue_lock_owner,
            set_continue_lock_owner,
        )

        final_run: WorkflowRunOutput | None = None
        saw_workflow_paused = False
        continue_lock_token = set_continue_lock_owner(continue_lock_owner)

        async def _publish_event(event: Any) -> None:
            """发布一个续跑事件：写事件流（重连订阅者可见）并推送给原始请求连接。

            agno 3.x 的执行循环不做传输，每个 yield 出来的事件都由消费方发布——与
            框架后台生产者、原生 ``workflow_continue_response_streamer`` 同一口径，
            统一走 ``_apublish_stream_event``（宿主类在其上挂了排空兜底）。SSE 帧
            使用发布返回的序号，与事件流中的条目一一对应。
            """
            if isinstance(event, WorkflowRunOutput):
                return
            event_index = await self._apublish_stream_event(event, run_id)
            normalized_index = event_index if event_index is not None else -1
            sse_data = format_sse_event_with_index(
                event,
                event_index=normalized_index,
                run_id=run_id,
            )
            if subscription is not None:
                await subscription.publish(sse_data)

        try:
            # 必须在 detached task 内调用 public acontinue_run。动态分派会进入
            # OrchestrationWorkflow.acontinue_run，因此自定义事件、事件适配、任务状态
            # 上报和 token 开销汇总都在与请求生命周期解耦的 task 中执行。
            event_stream = await self.acontinue_run(
                run_id=run_id,
                session_id=session_id,
                step_requirements=step_requirements,
                stream=True,
                stream_events=True,
                background=False,
                background_tasks=background_tasks,
            )
            async for event in event_stream:
                if getattr(event, "event", None) == "WorkflowPaused":
                    saw_workflow_paused = True
                await _publish_event(event)

            final_run = await self.aget_run_output(
                run_id=run_id,
                session_id=session_id,
                user_id=user_id,
            )
            if final_run is not None and final_run.is_paused and not saw_workflow_paused:
                paused_event = self._build_continue_paused_event(final_run)
                await _publish_event(paused_event)

        except asyncio.CancelledError:
            log_warning(f"Background continue task cancelled for run {run_id}")
            raise
        except RunCancelledException as exc:
            final_run = await read_workflow_cancel_output(self, run_id)
            if final_run is not None and final_run.status in {
                RunStatus.running, RunStatus.pending, RunStatus.paused,
            }:
                event = WorkflowCancelledEvent(
                    run_id=run_id, session_id=session_id,
                    workflow_id=self.id, workflow_name=self.name, reason=str(exc),
                )
                if await persist_cancel_request(self, final_run, event):
                    final_run.status = RunStatus.cancelled
                    await _publish_event(event)
        except Exception as exc:  # noqa: BLE001
            log_error(f"Background continue run {run_id} failed", exc_info=True)
            final_run = await self._handle_background_continue_error(
                run_id=run_id,
                session_id=session_id,
                user_id=user_id,
            )
            if getattr(final_run, "status", None) != RunStatus.cancelled:
                error_event = WorkflowErrorEvent(
                    run_id=run_id,
                    workflow_id=getattr(self, "id", None),
                    workflow_name=getattr(self, "name", None),
                    session_id=session_id,
                    error=str(exc),
                )
                try:
                    await _publish_event(error_event)
                except Exception:  # noqa: BLE001
                    log_error(
                        f"Failed to publish error event for background continue run {run_id}",
                        exc_info=True,
                    )
        finally:
            try:
                if getattr(self, "db", None) is not None:
                    final_run = await read_workflow_cancel_output(self, run_id)
                elif final_run is None:
                    final_run = await self.aget_run_output(
                        run_id=run_id,
                        session_id=session_id,
                        user_id=user_id,
                    )
                final_status = getattr(final_run, "status", None) if final_run else None
                if final_status in (
                    RunStatus.completed,
                    RunStatus.error,
                    RunStatus.cancelled,
                    RunStatus.paused,
                ):
                    # 终态写入需抗取消：本块位于 finally，task 被取消时仍要落状态
                    # 与哨兵，否则 /resume 的订阅者会永久挂起（沿用原先只给哨兵
                    # 写入加 shield 的意图，这里把状态+哨兵一起纳入保护）。
                    await asyncio.shield(acomplete_run(run_id, final_status))
                    log_info(
                        "background continue 终态/暂停写入 run_id=%s status=%s"
                        % (run_id, getattr(final_status, "value", final_status))
                    )
                else:
                    log_warning(
                        "background continue 后状态未知，不写终态哨兵 run_id=%s status=%s",
                        run_id,
                        final_status,
                    )
            except (Exception, asyncio.CancelledError):
                log_warning(
                    f"Failed to finalize event buffer for background continue run {run_id}"
                )
            finally:
                try:
                    if subscription is not None:
                        await subscription.complete()
                finally:
                    try:
                        await asyncio.shield(
                            release_continue_lock(run_id, continue_lock_owner)
                        )
                    except (Exception, asyncio.CancelledError) as lock_exc:
                        log_warning(
                            "释放 continue 锁失败 run_id=%s owner=%s: %s",
                            run_id,
                            continue_lock_owner,
                            lock_exc,
                        )
                    finally:
                        reset_continue_lock_owner(continue_lock_token)

    async def _handle_background_continue_error(
        self,
        *,
        run_id: str,
        session_id: str | None,
        user_id: str | None,
    ) -> WorkflowRunOutput | None:
        """持久化执行期异常；校验期异常保留 paused 状态以允许再次提交。"""
        run_output = await self.aget_run_output(
            run_id=run_id,
            session_id=session_id,
            user_id=user_id,
        )
        if run_output is None or run_output.status != RunStatus.running:
            return run_output
        database = getattr(self, "db", None)
        engine = getattr(database, "db_engine", None)
        if engine is not None and engine.dialect.name in {"postgresql", "sqlite"}:
            await afinalize_workflow_run(
                self, session_id=session_id or run_output.session_id, run_id=run_id,
                user_id=user_id, status=RunStatus.error, reason="", markers={},
                expected_statuses=(RunStatus.running,),
            )
            return await read_workflow_cancel_output(self, run_id)
        run_output.status = RunStatus.error
        session = await self.aget_session(session_id=session_id)
        if session is None:
            return run_output
        session.upsert_run(run=run_output)
        # agno 3.x 起 run 独立成 runs 表，会话保存不再携带 runs：
        # 必须走"会话行 + run 行"双写入口，否则这条 error 终态会丢失。
        await apersist_workflow_session_and_run(self, session, run_output)
        return run_output

    @staticmethod
    def _build_continue_paused_event(run_output: WorkflowRunOutput) -> WorkflowPausedEvent:
        """为再次 HITL 暂停构造包含完整 requirements 的快照事件。"""
        return WorkflowPausedEvent(
            run_id=run_output.run_id or "",
            workflow_id=run_output.workflow_id,
            workflow_name=run_output.workflow_name,
            session_id=run_output.session_id,
            status=(
                run_output.status.value
                if hasattr(run_output.status, "value")
                else run_output.status
            ),
            paused_step_index=run_output.paused_step_index,
            paused_step_name=run_output.paused_step_name,
            pause_kind=run_output.pause_kind,
            step_requirements=run_output.step_requirements,
            step_results=run_output.step_results,
            step_executor_runs=run_output.step_executor_runs,
            content=run_output.content,
            metadata=run_output.metadata,
        )


__all__ = [
    "ContinueBackgroundHandle",
    "ContinueBackgroundMixin",
    "ContinueSSESubscription",
]
