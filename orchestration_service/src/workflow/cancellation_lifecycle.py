"""工作流取消的生命周期适配：状态读取、收口决策与双写安全点。

框架只表达取消意图；项目还需区分等待执行体确认和无执行体的请求侧收口，
并防止旧续跑快照在会话、运行双写前复活取消结果。诊断文案与收口决策共用
同一份可观测状态，但决策只依赖状态和结构化来源，不解析文案或日志。
实际写库与审计属于 cancellation_persistence，本模块不复制框架执行循环。
"""

import asyncio
import inspect
from dataclasses import dataclass
from typing import Any

from agno.db.base import AsyncBaseDb, BaseDb
from agno.exceptions import RunCancelledException
from agno.run.cancel import raise_if_cancelled
from agno.utils.log import log_warning

from digital_worker.hitl.registry import get_hitl_registry
from digital_worker.hitl.signal_protocol import (
    SIGNAL_STATE_CANCEL_QUEUED,
    SIGNAL_STATE_CONSUMED,
    SIGNAL_STATE_RESUME_QUEUED,
    SIGNAL_STATE_TIMEOUT_QUEUED,
    SIGNAL_STATE_WAITING,
)
from utils.cancel_user_context import get_cancel_session_id, get_cancel_source
from utils.workflow_cancellation import araise_if_workflow_cancelled


@dataclass(frozen=True)
class WorkflowCancellationState:
    """取消前的状态与来源快照，同时提供收口决策和对外说明。"""

    observed_status: str
    phase: str
    source: str
    reason: str

    @property
    def should_finalize(self) -> bool:
        """暂停、排队和 reaper 兜底由请求收口；普通运行中取消交还执行体。"""
        return self.observed_status in {"paused", "pending"} or (
            self.observed_status == "running"
            and self.source in {"hitl_timeout", "owner_lost"}
        )


async def describe_workflow_cancellation(
    run_response: Any, run_id: str,
) -> WorkflowCancellationState:
    """读取运行和共享等待索引，返回决策与诊断快照；等待信息不可用时明确降级。"""
    status = getattr(run_response, "status", None)
    status = getattr(status, "value", status)
    observed_status = status.lower() if isinstance(status, str) else "unknown"
    source = get_cancel_source() or "unspecified"
    prefix = {
        "user_cancelled": "Workflow cancelled by user",
        "hitl_timeout": "Workflow cancelled due to HITL timeout",
        "owner_lost": "Workflow cancelled because the owner was lost",
    }.get(source, "Workflow cancelled")
    phase = "unknown"
    suffix = ""
    if observed_status == "running":
        suffix = " during execution"
        phase = "running_wait_unknown"
        try:
            registry = get_hitl_registry()
            pending = await registry.list_pending_by_workflow(run_id)
            snapshots = await asyncio.gather(
                *(registry.load_pending(hitl_id) for hitl_id in pending),
            )
        except Exception as exc:
            log_warning(
                f"acancel_run waiting_state_unavailable run_id={run_id} error={exc}"
            )
        else:
            states = {snapshot.signal_state for snapshot in snapshots if snapshot is not None}
            if states & {
                SIGNAL_STATE_WAITING, SIGNAL_STATE_RESUME_QUEUED,
                SIGNAL_STATE_CANCEL_QUEUED, SIGNAL_STATE_TIMEOUT_QUEUED,
            }:
                phase = "remote_hitl_wait"
                suffix = " while waiting for remote HITL response"
            elif not states - {SIGNAL_STATE_CONSUMED}:
                phase = "running"
    elif observed_status == "paused":
        phase = "workflow_paused"
        suffix = " while paused"
    elif observed_status == "pending":
        phase = "pending"
        suffix = " before execution started"
    return WorkflowCancellationState(
        observed_status=observed_status, phase=phase, source=source,
        reason=prefix + suffix,
    )


async def read_workflow_cancel_output(workflow: Any, run_id: str) -> Any:
    """在原生路由完成归属校验后读取取消对象；省略会话坐标时按运行读取，避免阻塞。"""
    session_id = get_cancel_session_id()
    database = getattr(workflow, "db", None)
    if isinstance(database, (BaseDb, AsyncBaseDb)):
        read = database.get_run
        if inspect.iscoroutinefunction(read):
            run = await read(run_id=run_id)
        else:
            run = await asyncio.to_thread(read, run_id=run_id)
        if run is not None:
            return run if not session_id or run.session_id == session_id else None
    return await workflow.aget_run_output(run_id=run_id, session_id=session_id)


def _needs_cancel_check(run: Any) -> bool:
    """只有仍在推进的快照需要阻止继续写入；框架已形成的终态继续正常保存。"""
    status = getattr(run, "status", None)
    return str(getattr(status, "value", status)).lower() in {
        "running", "pending", "paused",
    }


class WorkflowCancellationMixin:
    """在框架会话与运行双写之前检查取消，阻止旧续跑快照复活已取消运行。"""

    async def _apersist_session_and_run(self, session: Any, run: Any) -> None:
        """先过框架取消安全点，再委托原生双写，避免先覆盖会话再发现取消。"""
        if _needs_cancel_check(run) and getattr(run, "run_id", None):
            await araise_if_workflow_cancelled(run.run_id)
        await super()._apersist_session_and_run(session, run)

    def _persist_session_and_run(self, session: Any, run: Any) -> None:
        """同步双写同样遵守取消检查；同步数据库的异步调用在工作线程执行。"""
        if _needs_cancel_check(run) and getattr(run, "run_id", None):
            from digital_worker.hitl.signal_protocol import KEY_CANCEL
            from utils.redis_client import get_sync_redis_client

            raise_if_cancelled(run.run_id)
            try:
                client = get_sync_redis_client()
                cancelled = client is not None and client.exists(KEY_CANCEL.format(
                    workflow_run_id=run.run_id,
                ))
            except Exception as exc:
                log_warning(f"双写前取消检查失败 run_id={run.run_id}: {exc}")
            else:
                if cancelled:
                    raise RunCancelledException(f"Run {run.run_id} was cancelled")
        super()._persist_session_and_run(session, run)
