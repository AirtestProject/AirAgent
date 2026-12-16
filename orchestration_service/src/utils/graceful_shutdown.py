# coding=utf-8
"""Kubernetes 优雅关闭状态管理。

排空语义由两套进程内注册表共同表达（design D1）：

- ``_runs``：编排 run 注册表。登记时机是 run 执行体开始（首跑 / 续跑），注销时机是执行体
  退出——终态（completed / error / cancelled）与"以 paused 归还执行权"都注销，判据统一为
  "执行体是否仍驻留本 pod"（design D2 / D6）。
- ``_tasks``：数字员工调用注册表（``track_remote_task`` 上下文），覆盖准备、重试、
  自动 HITL 等待与续跑；调用结束并关闭事件流后注销，交付暂停态归还执行权时也注销。

排空等待要求两表**均无待完成条目**（求并条件），任一注销都会唤醒等待者；长期无活动的条目
由周期巡检从等待条件中剔除并告警，避免泄漏条目把排空拖满硬上限（design D7）。同 session
有在途远程任务的 run 不参与剔除：远端长任务只发 SSE 注释心跳、不产出工作流事件，仍属真在途。
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, AsyncIterator

from agno.utils.log import log_error, log_info, log_warning
from fastapi import FastAPI
from fastapi.responses import JSONResponse


class LifecycleState(StrEnum):
    """应用生命周期状态。"""

    RUNNING = "running"
    DRAINING = "draining"


class DrainingError(RuntimeError):
    """应用正在优雅关闭，拒绝启动新任务（历史异常类型）。

    本进程已**不再抛出**它（``register_task`` 去拒绝，见其 docstring）：draining 只拒绝
    新的 run（准入闸门 + readiness 摘流），在途 run 的延续照常执行。保留定义与
    ``digital_worker/recovery.py`` 的分类映射，是为了让异常分类保持完备（未来任何
    引入的抛出点仍有稳定归属），并避免删除公开符号造成外部导入断裂。注意异常对象
    不跨进程传播，故"新旧 pod 混布"并不是保留它的理由。
    """


# 陈旧条目闲置阈值下限（秒）：必须大于"最长合法静默期"，否则会误剔真在途条目。
# 最长合法静默期取以下两者的最大者：
#   - 数字员工远程读超时默认 1800 秒（会话级可配 ``session_timeout``，若把读超时
#     调到超过本下限，必须同步上调 GRACEFUL_SHUTDOWN_STALE_ENTRY_SECONDS）；
#   - 数字员工 HITL 心跳间隔约 60 秒。
MIN_STALE_ENTRY_THRESHOLD_SECONDS = 1800.0
# 陈旧条目闲置阈值默认值（秒）：1 小时（design D7 初定值）。
DEFAULT_STALE_ENTRY_THRESHOLD_SECONDS = 3600.0
# 陈旧条目巡检周期（秒）：draining 期间按该周期巡检并输出状态日志。
DEFAULT_STALE_CHECK_INTERVAL_SECONDS = 60.0
# run 条目活动时间的刷新节流间隔（秒）：事件流可能非常密集，按该间隔节流写入。
_RUN_TOUCH_INTERVAL_SECONDS = 30.0


@dataclass(frozen=True)
class RemoteTaskMetadata:
    """运行中远程任务元数据。

    Attributes:
        task_id: 当前进程内唯一的任务标识。
        session_id: 任务所属会话；必须与 run 条目登记的会话一致（子会话需归一到
            父会话），否则陈旧剔除时的"属主 run"联动不成立。
        agent_id: 远程 Agent ID。
        node_id: Loop 计划步骤 ID。
        source: 调用来源，如 loop-direct、loop-tool。
        started_at: 任务注册时间。
        last_status: 最近一次已知状态。
    """

    task_id: str
    session_id: str | None
    agent_id: str
    node_id: str | None
    source: str
    started_at: datetime
    last_status: str = "running"

    def to_dict(self, *, now: datetime | None = None) -> dict[str, Any]:
        """转换为适合日志和接口返回的字典。

        Args:
            now: 计算 age 的参考时刻，缺省取当前 UTC 时间。

        Returns:
            dict[str, Any]: 含 age_seconds（登记时长）。远程任务条目没有活动信号，
            故这里不给 idle_seconds（其剔除判据也是登记时长，见 ``_evict_stale_entries_locked``）。
        """
        data = asdict(self)
        data["started_at"] = self.started_at.isoformat()
        reference = now or datetime.now(UTC)
        data["age_seconds"] = round((reference - self.started_at).total_seconds(), 1)
        return data


@dataclass
class WorkflowRunEntry:
    """运行中编排 run 元数据（登记判据是"执行体是否仍驻留本 pod"）。

    Attributes:
        run_id: 编排 run 标识。
        session_id: 会话 ID，用于与远程任务条目做归属联动。
        register_reason: 登记原因，``start``（首跑）/ ``resume``（续跑）。
        started_at: 首次登记时间；幂等登记时保留首次值。
        last_active_at: 最近一次活动信号时间（登记、续跑登记、事件流刷新），
            是陈旧条目剔除的判据（design D7）。
    """

    run_id: str
    session_id: str | None
    register_reason: str
    started_at: datetime
    last_active_at: datetime

    def to_dict(
        self, *, now: datetime | None = None, stale: bool = False
    ) -> dict[str, Any]:
        """转换为适合日志和接口返回的字典。

        Args:
            now: 计算 age / idle 的参考时刻，缺省取当前 UTC 时间。
            stale: 该条目是否已被剔除出等待条件。

        Returns:
            dict[str, Any]: 含 age_seconds（登记时长）与 idle_seconds（无活动时长）。
        """
        reference = now or datetime.now(UTC)
        return {
            "run_id": self.run_id,
            "session_id": self.session_id,
            "register_reason": self.register_reason,
            "started_at": self.started_at.isoformat(),
            "last_active_at": self.last_active_at.isoformat(),
            "age_seconds": round((reference - self.started_at).total_seconds(), 1),
            "idle_seconds": round((reference - self.last_active_at).total_seconds(), 1),
            "stale": stale,
        }


class GracefulShutdownManager:
    """维护应用生命周期状态、编排 run 注册表与运行中远程任务注册表。"""

    def __init__(
        self,
        *,
        enabled: bool = True,
        reject_requests_on_draining: bool = True,
        stale_entry_threshold_seconds: float = DEFAULT_STALE_ENTRY_THRESHOLD_SECONDS,
        stale_check_interval_seconds: float = DEFAULT_STALE_CHECK_INTERVAL_SECONDS,
    ) -> None:
        self.enabled = enabled
        self.reject_requests_on_draining = reject_requests_on_draining
        self._stale_entry_threshold_seconds = DEFAULT_STALE_ENTRY_THRESHOLD_SECONDS
        self.stale_entry_threshold_seconds = stale_entry_threshold_seconds
        # 巡检周期下限取 0.01 秒：仅防止"0 或负数"把等待循环变成忙等（生产用默认 60 秒）。
        self.stale_check_interval_seconds = max(
            float(stale_check_interval_seconds), 0.01
        )
        self._state = LifecycleState.RUNNING
        self._tasks: dict[str, RemoteTaskMetadata] = {}
        self._runs: dict[str, WorkflowRunEntry] = {}
        # 已从等待条件中剔除的陈旧条目：条目本身保留在注册表（/health 与日志可见），
        # 只是不再阻塞排空等待（design D7）。
        self._stale_task_ids: set[str] = set()
        self._stale_run_ids: set[str] = set()
        self._condition = asyncio.Condition()
        self._draining_log_task: asyncio.Task | None = None

    @property
    def state(self) -> LifecycleState:
        """返回当前生命周期状态。"""
        return self._state

    @property
    def stale_entry_threshold_seconds(self) -> float:
        """陈旧条目闲置阈值（秒）。"""
        return self._stale_entry_threshold_seconds

    @stale_entry_threshold_seconds.setter
    def stale_entry_threshold_seconds(self, value: float) -> None:
        """设置闲置阈值，并把它夹到"最长合法静默期"以上。

        阈值低于下限会把真在途 run 误剔（例如远程读超时 1800 秒内没有任何事件），
        故这里只做向上收敛，不拒绝配置（配置错误时告警，便于排查）。告警只在阈值
        **首次**被收敛时打印一次：本 setter 会被每个请求的 workflow 副本重新赋值
        （``OrchestrationWorkflow.__init__``），逐次告警会刷满日志。
        """
        resolved = float(value)
        if resolved < MIN_STALE_ENTRY_THRESHOLD_SECONDS:
            if self._stale_entry_threshold_seconds != MIN_STALE_ENTRY_THRESHOLD_SECONDS:
                log_warning(
                    f"graceful_shutdown_stale_entry_threshold_too_small, "
                    f"configured={resolved}, clamped_to={MIN_STALE_ENTRY_THRESHOLD_SECONDS}"
                )
            resolved = MIN_STALE_ENTRY_THRESHOLD_SECONDS
        self._stale_entry_threshold_seconds = resolved

    def begin_running(self) -> None:
        """将应用切换为正常运行状态。"""
        self._state = LifecycleState.RUNNING

    def begin_draining(self) -> None:
        """将应用切换为 draining 状态，后续拒绝新任务。

        进入 draining 时输出当前在途 run 清单与远程任务统计，并启动后台周期巡检任务：
        按巡检周期输出一次状态日志，并剔除长期无活动的条目（design D5 / D7）。
        """
        if self._state != LifecycleState.DRAINING:
            log_info("graceful_shutdown_begin_draining")
            self._state = LifecycleState.DRAINING
            self._log_draining_status()
            self._start_draining_periodic_log()

    def is_draining(self) -> bool:
        """判断应用是否处于 draining 状态。"""
        return self._state == LifecycleState.DRAINING

    def is_accepting_requests(self) -> bool:
        """判断当前是否允许接收新的用户任务。"""
        if not self.enabled or not self.reject_requests_on_draining:
            return True
        return not self.is_draining()

    def is_ready(self) -> bool:
        """返回 Kubernetes readiness 探针语义。"""
        return not self.is_draining()

    def running_task_count(self) -> int:
        """返回当前运行中的远程任务数量（含已被剔除出等待条件的条目）。"""
        return len(self._tasks)

    def running_run_count(self) -> int:
        """返回当前登记的编排 run 数量（含已被剔除出等待条件的条目）。"""
        return len(self._runs)

    def running_tasks_snapshot(self) -> list[dict[str, Any]]:
        """返回运行中远程任务快照（含 age_seconds）。"""
        now = datetime.now(UTC)
        return [task.to_dict(now=now) for task in self._tasks.values()]

    def registered_runs_snapshot(self) -> list[dict[str, Any]]:
        """返回已登记编排 run 快照（含 age / idle / stale）。"""
        now = datetime.now(UTC)
        return [
            entry.to_dict(now=now, stale=run_id in self._stale_run_ids)
            for run_id, entry in self._runs.items()
        ]

    # ── run 注册表门面：登记 / 刷新活动 / 注销 ──

    async def register_workflow_run(
        self,
        *,
        run_id: str | None,
        session_id: str | None,
        register_reason: str,
    ) -> None:
        """登记运行中的编排 run（幂等）。

        条目已存在时保留首次登记时间，并刷新 ``register_reason`` 与 ``last_active_at``
        （续跑登记会覆盖首跑的 start 为 resume）；已被剔除的条目重新登记时恢复等待资格。

        Args:
            run_id: 编排 run 标识；为空时不做任何登记。
            session_id: 会话 ID，用于与远程任务条目做归属联动。
            register_reason: 登记原因，``start`` / ``resume``。
        """
        if not self.enabled or not run_id:
            return
        async with self._condition:
            now = datetime.now(UTC)
            entry = self._runs.get(run_id)
            if entry is None:
                self._runs[run_id] = WorkflowRunEntry(
                    run_id=run_id,
                    session_id=session_id,
                    register_reason=register_reason,
                    started_at=now,
                    last_active_at=now,
                )
            else:
                entry.register_reason = register_reason
                entry.last_active_at = now
                if session_id:
                    entry.session_id = session_id
            self._stale_run_ids.discard(run_id)
            log_info(
                f"graceful_shutdown_run_registered, run_id={run_id}, "
                f"session_id={session_id}, reason={register_reason}"
            )
            self._condition.notify_all()

    def touch_workflow_run(self, run_id: str | None) -> None:
        """按事件流刷新 run 条目的最近活动时间。

        刻意实现为同步方法且不取条件锁：本方法挂在事件流的每个事件上（含内容增量），
        加锁/await 会成为热点开销；事件循环单线程下对字典与字段的读写本身是原子的，
        且此处只是 best-effort 的活动信号，偏差不影响正确性。刷新按
        ``_RUN_TOUCH_INTERVAL_SECONDS`` 节流。

        注意本方法**不会**恢复已被剔除条目的等待资格：剔除是"放弃继续等待"的决定，
        只有重新登记（续跑）才会恢复（见 ``register_workflow_run``）。

        Args:
            run_id: 编排 run 标识；未登记或为空时忽略。
        """
        if not self.enabled or not run_id:
            return
        entry = self._runs.get(run_id)
        if entry is None:
            return
        now = datetime.now(UTC)
        if (now - entry.last_active_at).total_seconds() < _RUN_TOUCH_INTERVAL_SECONDS:
            return
        entry.last_active_at = now

    async def unregister_workflow_run(
        self, run_id: str | None, final_status: str | None = None
    ) -> None:
        """注销编排 run 条目（执行体退出时调用，幂等）。

        Args:
            run_id: 编排 run 标识；为空时直接返回。
            final_status: 执行体退出时的 run 状态，仅用于日志。
        """
        if not self.enabled or not run_id:
            return
        async with self._condition:
            entry = self._runs.pop(run_id, None)
            self._stale_run_ids.discard(run_id)
            if entry is not None:
                log_info(
                    f"graceful_shutdown_run_finished, run_id={run_id}, "
                    f"status={final_status}, session_id={entry.session_id}, "
                    f"reason={entry.register_reason}"
                )
            self._condition.notify_all()

    # ── 远程任务注册表门面 ──

    async def register_task(self, metadata: RemoteTaskMetadata) -> None:
        """注册运行中的远程任务。

        draining 期间同样允许注册：draining 只拒绝**新的 run**（准入闸门 +
        readiness 摘流），在途 run 的延续（HITL 续跑、二次 HITL、后续 step）必须在原
        pod 跑完，否则用户已提交的回答会被旧 pod 的拒绝转成 SERVICE_DRAINING 失败
        （design D3）。

        Args:
            metadata: 远程任务元数据。
        """
        if not self.enabled:
            return
        async with self._condition:
            self._tasks[metadata.task_id] = metadata
            self._stale_task_ids.discard(metadata.task_id)
            self._condition.notify_all()

    async def unregister_task(self, task_id: str, final_status: str = "completed") -> None:
        """注销运行中的远程任务。"""
        if not self.enabled:
            return
        async with self._condition:
            task = self._tasks.pop(task_id, None)
            self._stale_task_ids.discard(task_id)
            if task is not None:
                log_info(
                    f"graceful_shutdown_remote_task_finished, "
                    f"task_id={task_id}, status={final_status}, "
                    f"source={task.source}, agent_id={task.agent_id}"
                )
            self._condition.notify_all()

    @asynccontextmanager
    async def track_remote_task(
        self,
        metadata: RemoteTaskMetadata,
    ) -> AsyncIterator[None]:
        """追踪数字员工完整调用，含自动人工等待；调用结束或归还执行权时注销。"""
        if not self.enabled:
            yield
            return

        await self.register_task(metadata)
        final_status = "completed"
        try:
            yield
        except asyncio.CancelledError:
            final_status = "cancelled"
            raise
        except GeneratorExit:
            # 消费方提前关闭事件流（aclose / 生成器终结）同样属于未跑完就退出，
            # 记成 completed 会误导排障。
            final_status = "cancelled"
            raise
        except Exception:
            final_status = "error"
            raise
        finally:
            await self.unregister_task(metadata.task_id, final_status)

    # ── 排空等待与陈旧条目剔除 ──

    def _has_pending_entries(self) -> bool:
        """判断是否仍有需要等待的条目（已剔除的陈旧条目不计入）。

        纯内存读取、无 ``await``，事件循环单线程下无需持锁即可得到一致快照。
        """
        if any(task_id not in self._stale_task_ids for task_id in self._tasks):
            return True
        return any(run_id not in self._stale_run_ids for run_id in self._runs)

    async def wait_for_no_running_runs(self, timeout: float | None) -> bool:
        """等待 run 注册表与远程任务注册表**均无待完成条目**。

        求并条件的价值是"不依赖任何单侧锚点都完全正确"：run 条目与远程任务条目的
        生命周期相互独立，任一侧提前清空时另一侧仍能兜住，只会多等、不会提前退
        （design D1 / D4）。

        Args:
            timeout: 最大等待秒数，None 表示一直等待。

        Returns:
            bool: True 表示两表均已清空，False 表示等待超时。
        """
        if not self.enabled:
            return True

        if not self._has_pending_entries():
            return True

        try:
            if timeout is None:
                await self._await_no_running_runs()
            else:
                await asyncio.wait_for(self._await_no_running_runs(), timeout=timeout)
            return True
        except TimeoutError:
            log_error(
                f"graceful_shutdown_wait_timeout, "
                f"running_runs={self.registered_runs_snapshot()}, "
                f"running_tasks={self.running_tasks_snapshot()}"
            )
            return False

    async def _await_no_running_runs(self) -> None:
        """在条件锁内等待两表清空，并按巡检周期剔除陈旧条目。

        等待条件本身由 ``notify_all`` 驱动（登记 / 注销）；这里的巡检周期是为了让
        "没有任何活动、也永远不会注销"的泄漏条目能在阈值到期时被剔除，而不是把排空
        拖满硬上限（design D7）。``Condition.wait()`` 在取消时会重新持锁后再抛出
        CancelledError，故外层 ``asyncio.wait_for`` 超时后本方法仍安全持锁可继续巡检。
        """
        async with self._condition:
            while True:
                self._log_evicted_entries(self._evict_stale_entries_locked())
                if not self._has_pending_entries():
                    return
                try:
                    await asyncio.wait_for(
                        self._condition.wait_for(lambda: not self._has_pending_entries()),
                        timeout=self.stale_check_interval_seconds,
                    )
                    return
                except TimeoutError:
                    # 巡检周期到期：回到循环开头重新剔除陈旧条目。
                    continue

    async def evict_stale_entries(self) -> list[dict[str, Any]]:
        """巡检两套注册表并剔除长期无活动的条目。

        Returns:
            list[dict[str, Any]]: 本次被剔除的条目快照（含 kind 字段区分 run / task）。
        """
        if not self.enabled:
            return []
        async with self._condition:
            evicted = self._evict_stale_entries_locked()
            if evicted:
                self._condition.notify_all()
        self._log_evicted_entries(evicted)
        return evicted

    def _evict_stale_entries_locked(self) -> list[dict[str, Any]]:
        """剔除长期无活动的条目，返回被剔除条目快照列表。

        剔除只把条目从**等待条件**中摘除（记入 ``_stale_*_ids``），条目本身仍保留在
        注册表里，``/health`` 与周期日志照常展示，便于事后定位是哪条路径漏注销
        （design D7）。

        判定说明：
        - run 条目按"无活动时长"（``now - last_active_at``）判定：登记、续跑登记与
          事件流都会刷新 ``last_active_at``，故真在途 run 不会因"活得久"被误剔。
        - **同 session 有在途远程任务的 run 不参与剔除**：远端长任务只发 SSE 注释
          心跳，不产生工作流事件（注释在 SSE 解析层被丢弃，心跳只重置 HTTP 读超时），
          故 run 的 idle 会随任务时长无限增长；若据此剔除，draining 会在任务执行途中
          完成等待、进程退出会掐断远端调用。故只要 session 下仍有参与等待的 task 条目，
          该 run 一律保留，由任务注销或 23h 硬超时收口。代价是成对的"run + task 条目
          泄漏"不再由闲置巡检识别，最长等到硬超时。
        - 远程任务条目没有活动信号（``RemoteTaskMetadata`` 只在登记时记
          ``started_at``），故只能按登记时长判定，但**有属主 run**（注册表内存在同
          session 的 run 条目）的任务一律不独立剔除——它由 run 条目代表等待；run 条目
          被剔除时再按 session_id 联动剔除。无属主 run 的残留条目（理论上不存在）才
          按同一阈值独立剔除。
        """
        if not self.enabled:
            return []
        now = datetime.now(UTC)
        threshold = self.stale_entry_threshold_seconds
        evicted: list[dict[str, Any]] = []
        # 参与等待的远程任务所属会话：这些会话下的 run 仍在等远端调用返回，不按闲置
        # 剔除（见判定说明）。已被剔除的 task 不再提供保护。
        active_task_sessions = {
            task.session_id
            for task_id, task in self._tasks.items()
            if task_id not in self._stale_task_ids and task.session_id
        }

        for run_id, entry in self._runs.items():
            if run_id in self._stale_run_ids:
                continue
            if entry.session_id and entry.session_id in active_task_sessions:
                continue
            if (now - entry.last_active_at).total_seconds() < threshold:
                continue
            self._stale_run_ids.add(run_id)
            evicted.append({"kind": "run", **entry.to_dict(now=now, stale=True)})

        # 归属判定必须基于**当前**的已剔除 run 集合（含更早轮次剔除的），而不是"本轮
        # 新剔除的"：只按本轮联动会漏掉"run 在前一轮已被剔除、其后同 session 又有 task
        # 登记"的情形——该 task 既不被联动剔除（session 不在本轮剔除集合），也因
        # "仍有属主 run 条目"而不被独立剔除，于是永久阻塞排空直到硬超时。
        stale_session_ids = {
            entry.session_id
            for run_id, entry in self._runs.items()
            if run_id in self._stale_run_ids and entry.session_id
        }
        # 仍参与等待的 run 才算"属主"：已被剔除的 run 不再为其 session 的 task 背书。
        owned_sessions = {
            entry.session_id
            for run_id, entry in self._runs.items()
            if entry.session_id and run_id not in self._stale_run_ids
        }
        for task_id, task in self._tasks.items():
            if task_id in self._stale_task_ids:
                continue
            ownerless = not task.session_id or task.session_id not in owned_sessions
            # 联动剔除同样要求"无仍在等待的属主 run"：否则同一会话里"已剔除的泄漏 run"
            # 会让活跃 run 名下刚登记的 task 被误剔（活跃 run 条目仍在等待，不代表该 task
            # 是泄漏）。无属主时按登记时长独立判定。
            linked_to_evicted_run = (
                ownerless
                and bool(task.session_id)
                and task.session_id in stale_session_ids
            )
            independently_stale = (
                ownerless
                and (now - task.started_at).total_seconds() >= threshold
            )
            if not linked_to_evicted_run and not independently_stale:
                continue
            self._stale_task_ids.add(task_id)
            evicted.append({"kind": "task", **task.to_dict(now=now)})

        return evicted

    def _log_evicted_entries(self, evicted: list[dict[str, Any]]) -> None:
        """告警并打印全部未完成条目，供事后定位漏注销路径。"""
        if not evicted:
            return
        log_error(
            f"graceful_shutdown_stale_entries_evicted, evicted={evicted}, "
            f"remaining_runs={self.registered_runs_snapshot()}, "
            f"remaining_tasks={self.running_tasks_snapshot()}"
        )

    # ── 可观测性 ──

    def _log_draining_status(self) -> None:
        """输出 draining 状态下的在途 run 清单与远程任务统计。"""
        runs = self.registered_runs_snapshot()
        tasks = self.running_tasks_snapshot()
        log_info(
            f"graceful_shutdown_draining_status: running_tasks={len(tasks)}, "
            f"session_ids={[t.get('session_id') for t in tasks if t.get('session_id')]}, "
            f"running_runs={len(runs)}, runs={self._format_runs(runs)}"
        )

    @staticmethod
    def _format_runs(runs: list[dict[str, Any]]) -> list[str]:
        """把 run 快照压成单行文本，便于日志检索。"""
        return [
            (
                f"{run.get('run_id')}(session={run.get('session_id')}, "
                f"reason={run.get('register_reason')}, age={run.get('age_seconds')}s, "
                f"idle={run.get('idle_seconds')}s, stale={run.get('stale')})"
            )
            for run in runs
        ]

    def _start_draining_periodic_log(self) -> None:
        """启动 draining 期间的周期巡检任务（输出状态并剔除陈旧条目）。"""

        async def _periodic_log() -> None:
            while True:
                try:
                    await asyncio.sleep(self.stale_check_interval_seconds)
                except asyncio.CancelledError:
                    break
                if not self.is_draining():
                    break
                try:
                    await self.evict_stale_entries()
                except Exception:  # noqa: BLE001 - 巡检失败不应中断日志
                    log_error("graceful_shutdown_stale_entry_sweep_failed", exc_info=True)
                self._log_draining_status()

        self._draining_log_task = asyncio.create_task(_periodic_log())

    async def stop_draining_log(self) -> None:
        """停止 draining 期间定期日志后台任务。"""
        if self._draining_log_task is not None and not self._draining_log_task.done():
            self._draining_log_task.cancel()
            try:
                await self._draining_log_task
            except (asyncio.CancelledError, Exception):  # noqa: BLE001
                pass
        self._draining_log_task = None


_default_manager = GracefulShutdownManager()


def get_graceful_shutdown_manager() -> GracefulShutdownManager:
    """获取进程内共享的优雅关闭管理器。"""
    return _default_manager


def build_remote_task_metadata(
    *,
    session_id: str | None,
    agent_id: str,
    node_id: str | None,
    source: str,
) -> RemoteTaskMetadata:
    """构造可定位的远程任务元数据。"""
    task_id = ":".join(
        part for part in (source, session_id, node_id, agent_id) if part
    )
    return RemoteTaskMetadata(
        task_id=task_id,
        session_id=session_id,
        agent_id=agent_id,
        node_id=node_id,
        source=source,
        started_at=datetime.now(UTC),
    )


def register_health_probe_routes(
    app: FastAPI,
    manager: GracefulShutdownManager,
) -> None:
    """注册 Kubernetes liveness/readiness 探针路由。"""

    def _payload() -> dict[str, Any]:
        """探针统一负载：状态 + run / task 两套在途统计。"""
        return {
            "state": manager.state.value,
            "running_runs": manager.running_run_count(),
            "running_tasks": manager.running_task_count(),
        }

    @app.get("/health/live")
    async def health_live():
        """Kubernetes 存活探针，draining 等待期间仍保持成功。"""
        return {"status": "ok", **_payload()}

    @app.get("/health/ready")
    async def health_ready():
        """Kubernetes 就绪探针，draining 状态返回失败以摘除流量。"""
        payload = {
            "status": "ok" if manager.is_ready() else "draining",
            **_payload(),
        }
        if manager.is_ready():
            return payload
        return JSONResponse(status_code=503, content=payload)

    @app.post("/health/drain")
    async def health_drain():
        """供 preStop hook 调用，提前进入 draining 状态。

        K8s 终止流程中 preStop 与 SIGTERM 并发执行：preStop 调本端点让
        readiness 立即返回 503，K8s 摘除流量后再发 SIGTERM 触发 lifespan
        shutdown，避免流量摘除与任务等待之间的竞态窗口。
        """
        manager.begin_draining()
        return {"status": "draining", **_payload()}


__all__ = [
    "DEFAULT_STALE_CHECK_INTERVAL_SECONDS",
    "DEFAULT_STALE_ENTRY_THRESHOLD_SECONDS",
    "MIN_STALE_ENTRY_THRESHOLD_SECONDS",
    "DrainingError",
    "GracefulShutdownManager",
    "LifecycleState",
    "RemoteTaskMetadata",
    "WorkflowRunEntry",
    "build_remote_task_metadata",
    "get_graceful_shutdown_manager",
    "register_health_probe_routes",
]
