# coding=utf-8
"""agno 3.x run 落库门面。

agno 3.x 起 run 不再随 session 行落库：``db.upsert_session`` 内部走
``session.to_dict(include_runs=False)``，session 行只存元数据，run 由
``db.upsert_run`` 写独立的 runs 表。框架自身的入口是 ``Workflow.save_run`` /
``asave_run``（以及会话 + run 双写的 ``_persist_session_and_run`` /
``_apersist_session_and_run``）。

本模块只补框架没有提供门面的两条路径：

- 单个 **Agent** run：``agno.Agent`` 没有公开的 ``save_run`` / ``asave_run``，
  会话级 run 写入由模块级 ``agno.agent._session.asave_run`` 承担；
- 项目自建的**整份会话**（会话 fork 复制出的 WorkflowSession 与 ``{session}:loop``
  的 AgentSession）需要把 ``session.runs`` 逐个补写，否则新会话在 DB 里 runs 为空。

单 run 的 Workflow 增量落库统一走 :func:`asave_workflow_run`（同步 DB 下把
``Workflow.save_run`` 放进工作线程），不再直接 ``await Workflow.asave_run``；见
``utils/run_row``、``workflow/hitl_persistence`` 的调用方。

``EventStorageFilterMixin.asave_run`` 同样委托 :func:`asave_run_offloading`：框架内部的
``_apersist_session_and_run``（astream / pause / cancel / complete 等 20+ 处）走的是
``self.asave_run``，只覆盖项目自己的调用点拦不住它们。同步 DB 下这些写也会落到工作
线程，判据收敛在 :func:`can_offload_sync_write`，避免两处各写一份、日后漂移。

**取消不能把线程写入"半途丢弃"**：``asyncio.to_thread`` 的等待被取消后工作线程仍在
执行，调用方若在收到取消时立刻做收口（典型是 mailbox 唤醒的孤儿行收口），会读到
"行还不存在"而漏掉随后才提交的 ``running`` 行。故同步 DB 的写入用独立 Task + shield
等待，取消时先等写入落地再把取消传出；只有二次取消（进程收尾）才会把写入任务登记为
后台任务并立即上抛。

同一事件循环内，同一会话和 run 的同步写入按提交顺序排队，锁跨 workflow 副本
共用；单 run 写入与整段会话/run 双写使用同一队列。锁由独立写入任务持有直到
线程完成，二次取消不会提前放行后续写入；不同 run 仍并行，空闲锁立即回收。

兜底收口单独走 ``afinalize_workflow_run``：排序不能保护锁外读到的旧状态，
故数据库必须在同一事务内检查活跃状态并条件更新，禁止退回旧快照 upsert。
"""

from __future__ import annotations

import asyncio
import inspect
from collections.abc import Awaitable, Callable
from copy import copy
from dataclasses import dataclass, field
from typing import Any, Mapping

from agno.db.base import AsyncBaseDb, BaseDb
from agno.run.base import RunStatus
from agno.utils.log import log_warning

# 二次取消（进程收尾）后仍在工作线程执行的 run 写入任务：保留强引用避免被 GC，并在
# 完成时回收异常（否则 asyncio 会报 "Task exception was never retrieved"）。
_detached_run_write_tasks: set[asyncio.Task[Any]] = set()


@dataclass
class _RunWriteSlot:
    """同一运行的异步写入锁及持有、等待任务数。"""

    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    users: int = 0


_run_write_slots: dict[
    tuple[asyncio.AbstractEventLoop, str | None, str], _RunWriteSlot
] = {}


async def _serialize_run_write(
    write: Callable[[], Awaitable[Any]],
    *,
    session_id: str | None,
    run_id: str | None,
) -> Any:
    """按会话和运行标识串行执行写入，不占用工作线程等待锁。

    锁由独立写入任务持有，调用方二次取消后也不会提前释放。注册表不依赖
    workflow 实例，因此请求副本共用顺序；事件循环参与键以隔离多次启动，
    最后一个持有或等待任务退出时立即回收。这里只提供当前事件循环内的排序，
    不替代跨进程的数据库版本校验。

    Args:
        write: 获取锁后才启动的异步写入操作。
        session_id: 会话标识。
        run_id: 运行标识；为空时不需要排序。

    Returns:
        写入操作的结果。
    """
    if not run_id:
        return await write()
    key = (asyncio.get_running_loop(), session_id, run_id)
    slot = _run_write_slots.setdefault(key, _RunWriteSlot())
    slot.users += 1
    try:
        async with slot.lock:
            return await write()
    finally:
        slot.users -= 1
        if not slot.users:
            _run_write_slots.pop(key, None)


def _detach_run_write_task(task: asyncio.Task[Any]) -> None:
    """登记一个不再有人 await 的 run 写入任务，并回收其结果/异常。"""

    def _on_done(done: asyncio.Task[Any]) -> None:
        _detached_run_write_tasks.discard(done)
        try:
            done.exception()
        except BaseException:  # noqa: BLE001 - 含 CancelledError，均无需上抛
            pass

    _detached_run_write_tasks.add(task)
    task.add_done_callback(_on_done)


async def _await_run_write(
    write: Callable[[], Awaitable[Any]],
    *,
    session_id: str | None,
    run_id: str | None,
) -> Any:
    """等待串行写入完成；首次取消延迟传播，二次取消只分离等待者。

    Args:
        write: 由独立任务执行的异步写入操作。
        session_id: 会话标识，同时用于排队及取消日志。
        run_id: 运行标识，同时用于排队及取消日志。

    Returns:
        写入操作的结果；取消时等待写入结束再传播取消。
    """
    write_task = asyncio.ensure_future(
        _serialize_run_write(write, session_id=session_id, run_id=run_id)
    )
    try:
        return await asyncio.shield(write_task)
    except asyncio.CancelledError:
        try:
            await asyncio.shield(write_task)
        except asyncio.CancelledError:
            log_warning(
                "run 写库在二次取消后转入后台继续执行 "
                f"session_id={session_id} run_id={run_id}"
            )
            _detach_run_write_task(write_task)
            raise
        except Exception:
            pass
        raise


async def afinalize_workflow_run(
    workflow: Any,
    *,
    session_id: str,
    run_id: str,
    status: RunStatus,
    reason: str,
    markers: Mapping[str, Any],
    user_id: str | None = None,
    expected_statuses: tuple[RunStatus, ...] = (RunStatus.running, RunStatus.pending),
    events: list[dict[str, Any]] | None = None,
) -> bool:
    """原子收口已有活跃行，返回是否更新；同步事务卸载并保留抗取消等待。

    参数为工作流、会话与运行坐标、目标状态、原因、补齐标记及用户归属。
    expected_statuses 为可更新的旧状态；events 追加到事务内的最新历史。
    不支持条件更新的存储明确失败，绝不退回无条件保存旧快照。
    """
    from db.run_finalization import afinalize_run, finalize_run

    db = getattr(workflow, "db", None)
    if db is None:
        return False
    kwargs = dict(
        session_id=session_id,
        run_id=run_id,
        status=status,
        reason=reason,
        markers=markers,
        user_id=user_id,
        expected_statuses=expected_statuses,
        events=events,
    )

    async def write() -> bool:
        """按数据库类型分派整段条件更新事务。"""
        if isinstance(db, AsyncBaseDb):
            return await afinalize_run(db, **kwargs)
        return await asyncio.to_thread(finalize_run, db, **kwargs)

    return bool(
        await _await_run_write(write, session_id=session_id, run_id=run_id)
    )


def can_offload_sync_write(workflow: Any) -> bool:
    """判断 workflow 的单 run 写库能否整体交给工作线程（仅同步 DB 成立）。

    ``Workflow.asave_run`` 在同步 DB 下直接在事件循环线程调 ``db.upsert_run``（只有
    ``asave_session`` 走 ``to_thread``），所以"在事件循环里写 run"的每个入口都必须先
    过这道判据：写库链路里的 ``run.to_dict()``、``sanitize_postgres_strings`` 与 JSONB
    编码都是纯 CPU 工作，长会话一次写就能占住事件循环数百毫秒到数秒。

    判据集中在本函数，供 :func:`asave_workflow_run` 与
    ``EventStorageFilterMixin.asave_run`` 共用。两处各写一份会在后续改动中漂移，出现
    "某个入口以为已经卸载、其实还在事件循环上"的情况。

    以下情形不能卸载，调用方应退回框架 ``asave_run``：

    - 无 DB：框架入口本身是 no-op；
    - 非 agno DB（测试替身 / 自定义存储）：没有 ``Workflow.save_run`` 的写库语义；
    - 异步 DB：框架自身就是异步写，没有可卸载的同步函数；
    - 同步 DB + ``AsyncMediaStorage``：``Workflow.save_run`` 明确拒绝该组合；
    - 实例没有可调用的**同步** ``save_run``（``async def`` 入口交给 ``to_thread`` 只会
      得到没人 await 的协程，表现为静默不写库）。

    Args:
        workflow: 待写 run 的 workflow 实例。

    Returns:
        True 表示可以把 ``workflow.save_run`` 放进 ``asyncio.to_thread``。
    """
    db = getattr(workflow, "db", None)
    if db is None or not isinstance(db, BaseDb) or isinstance(db, AsyncBaseDb):
        return False
    save_run = getattr(workflow, "save_run", None)
    # 必须是**同步**入口：async def 交给 to_thread 只会得到一个没人 await 的协程，
    # 表现为"静默不写库"，比留在事件循环更糟。
    if not callable(save_run) or inspect.iscoroutinefunction(save_run):
        return False
    # 同步 DB + 异步媒体存储是框架明确拒绝交给同步 save_run 的组合：此时只能退回
    # asave_run（异步媒体可正常卸载，但同步 DB 写仍留在事件循环；该组合本身很少见）。
    if getattr(workflow, "store_media", False) and getattr(
        workflow, "media_storage", None
    ) is not None:
        from agno.media.storage.base import AsyncMediaStorage

        if isinstance(workflow.media_storage, AsyncMediaStorage):
            return False
    return True


async def asave_workflow_run(
    workflow: Any,
    run: Any,
    *,
    session_id: str | None,
    user_id: str | None = None,
    run_index: int | None = None,
) -> None:
    """保存单个 Workflow run，并把同步 DB 写入移出事件循环。

    agno 3.1.2 的两个"异步"入口在同步 DB 下行为并不一致：

    - ``Workflow.asave_session`` 对同步 DB 走 ``asyncio.to_thread(self._upsert_session, ...)``；
    - ``Workflow.asave_run`` 对同步 DB 直接在事件循环线程调 ``db.upsert_run``。

    run 行预置（``utils.run_row``）与 HITL 审计事件都只保存单个 run，若直接
    ``await workflow.asave_run(...)``，PostgreSQL 写入或连接池等待会阻塞同进程 SSE。
    本门面按 DB 类型分派（判据见 :func:`can_offload_sync_write`）：

    - async DB：``await workflow.asave_run(...)``（框架自身就是异步写）；
    - sync DB：``await asyncio.to_thread(workflow.save_run, ...)``，把媒体卸载、事件
      过滤与 ``db.upsert_run`` 整体放到工作线程；
    - sync DB + AsyncMediaStorage：``Workflow.save_run`` 会拒绝该组合，退回框架
      ``asave_run``（保持框架语义，仅此配置无法卸载同步 DB 写）；
    - 无 DB：与 ``Workflow.asave_run`` 一致，no-op。

    同步 DB 路径的取消语义：一旦写入任务已提交，调用方被取消时**先等写入落地**再把
    ``CancelledError`` 传出（写入任务用 shield 保护，不会被取消带走）。这样调用方的
    取消收口一定发生在 DB 提交之后——否则会读到"行不存在"，而工作线程随后才把
    ``running`` 行写进去，留下无人收口的孤儿行。二次取消（进程收尾）无法再等，写入
    任务转登记为后台任务继续执行并回收异常。

    Args:
        workflow: agno ``Workflow`` 实例（需具备 ``db`` 与 ``save_run`` / ``asave_run``）。
        run: 待保存的 ``WorkflowRunOutput``。
        session_id: 所属会话 ID。
        user_id: 所属用户 ID。
        run_index: 会话内 run 序号（新行 INSERT 时使用；状态更新可省略）。
    """
    if workflow is None:
        return

    async def _asave_via_framework() -> None:
        """退回框架 ``asave_run``（测试替身 / 无 DB / 异步 DB / 异步媒体等路径）。"""
        asave_run = getattr(workflow, "asave_run", None)
        if not callable(asave_run):
            return
        kwargs: dict[str, Any] = {
            "run": run,
            "session_id": session_id,
            "user_id": user_id,
        }
        # 老调用方/测试替身的 asave_run 不一定接受 run_index；run_row 路径也不传它。
        if run_index is not None:
            kwargs["run_index"] = run_index
        await asave_run(**kwargs)

    if not can_offload_sync_write(workflow):
        await _asave_via_framework()
        return

    await _await_run_write(
        lambda: asyncio.to_thread(
            workflow.save_run,
            run=run,
            session_id=session_id,
            user_id=user_id,
            run_index=run_index,
        ),
        session_id=session_id,
        run_id=getattr(run, "run_id", None),
    )


async def apersist_workflow_session_and_run(
    workflow: Any, session: Any, run: Any
) -> None:
    """保存会话与单个运行，并与同步运行写入共用排序和取消语义。

    同步数据库的整段双写交给工作线程，首次取消时等待两行写入结束，
    避免调用方提前发终态哨兵、释放续跑锁。异步数据库或异步媒体存储
    保留框架异步入口，避免误调用不支持这些配置的同步实现。

    Args:
        workflow: 提供框架会话与运行双写入口的工作流实例。
        session: 待保存的会话。
        run: 待保存的运行。
    """
    if not can_offload_sync_write(workflow):
        await workflow._apersist_session_and_run(session, run)
        return
    await _await_run_write(
        lambda: asyncio.to_thread(workflow._persist_session_and_run, session, run),
        session_id=session.session_id,
        run_id=getattr(run, "run_id", None),
    )


async def asave_run_offloading(
    workflow: Any,
    run: Any,
    *,
    session_id: str | None,
    user_id: str | None = None,
    run_index: int | None = None,
) -> bool:
    """同步 DB 下把单个 run 写库交给工作线程；返回是否已接管（False 走原路径）。

    供 ``EventStorageFilterMixin.asave_run`` 使用：框架内部的
    ``_apersist_session_and_run``（astream / pause / cancel / complete 等 20+ 处）走的是
    ``self.asave_run``，必须在该入口按 DB 类型分流，项目自己的调用点加门面覆盖不到。

    与直接调用 :func:`asave_workflow_run` 的区别是**浅拷贝出一份落库视图**：工作线程
    只改写副本的 ``events`` 属性（过滤 + 截断），绝不替换运行中 run 的 ``events`` 列表。
    否则写窗口内事件循环侧对该列表的追加（例如并发注入的取消通知）会在
    ``finally: run.events = original`` 时被丢弃。副本与原对象共享事件对象，
    ``slim_executor_runs_for_storage`` 对事件字段的临时裁剪仍可能短暂可见，但退出时
    会恢复。

    Args:
        workflow: 待写 run 的 workflow 实例。
        run: 待保存的 run（运行中的共享对象，本函数不改写它的 ``events``）。
        session_id: 所属会话 ID。
        user_id: 所属用户 ID。
        run_index: 会话内 run 序号。

    Returns:
        True 表示已接管（写入在工作线程完成，或二次取消后转入后台继续）；
        False 表示不能卸载，调用方应按原路径在事件循环里完成过滤与框架写入。
    """
    if not can_offload_sync_write(workflow):
        return False
    storage_run = copy(run)
    await asave_workflow_run(
        workflow,
        storage_run,
        session_id=session_id,
        user_id=user_id,
        run_index=run_index,
    )
    return True


async def asave_agent_run(
    agent: Any,
    run: Any,
    *,
    session_id: str | None,
    user_id: str | None = None,
    run_index: int | None = None,
) -> None:
    """把单个 Agent run 写入 runs 表。

    ``agno.agent._session.asave_run`` 在 ``agent.workflow_id`` 非空时会静默跳过
    （框架把 workflow 内 agent 的落库交给 workflow 侧），因此调用方需保证目标是
    独立运行的 Agent（本项目的 ``LoopOrchestrationAgent`` 即属此类）。

    Args:
        agent: agno ``Agent`` 实例（持有 ``db``）。
        run: 待落库的 run。
        session_id: 所属会话 ID；为空时直接返回。
        user_id: 所属用户 ID。
        run_index: 会话内序号；新行缺省由 DB 侧回填单调值。
    """
    if not session_id:
        return
    workflow_id = getattr(agent, "workflow_id", None)
    if workflow_id:
        # agno 的 ``asave_run`` 在 ``agent.workflow_id`` 非空时会静默跳过
        # （框架把 workflow 内 agent 的 run 落库交给 workflow 侧）。本函数用于
        # 独立运行的 Agent 会话（本项目的主 Agent），命中该分支说明调用方把
        # workflow 内的 step executor 传了进来——此时应改由 workflow 侧落库。
        # 显式告警，避免"以为写了但没写"的静默丢失。
        log_warning(
            "asave_agent_run 跳过：agent 已绑定 workflow (workflow_id=%s) session_id=%s",
            workflow_id,
            session_id,
        )
        return
    from agno.agent._session import asave_run as _asave_agent_run

    await _asave_agent_run(
        agent, run=run, session_id=session_id, user_id=user_id, run_index=run_index
    )


async def asave_session_runs(workflow: Any, session: Any) -> None:
    """把 ``session.runs`` 按列表顺序逐个写入 runs 表（WorkflowSession）。

    ``run_index`` 直接用列表下标：这些 run 是随新会话一起复制出来的全新行，尚未落库，
    下标即期望的 ``ORDER BY run_index`` 读取顺序（框架的 ``resolve_run_index`` 在此
    没有可用输入）。

    Args:
        workflow: 具备 ``asave_run`` 的 agno ``Workflow`` 实例。
        session: 待落 runs 的会话；``session_id`` 为空时直接返回。

    单行失败只记 warning：其余行仍应写入，整体结果由调用方的返回值表达。
    """
    session_id = getattr(session, "session_id", None)
    if not session_id:
        return
    user_id = getattr(session, "user_id", None)
    for index, run in enumerate(list(getattr(session, "runs", None) or [])):
        try:
            await workflow.asave_run(
                run=run, session_id=session_id, user_id=user_id, run_index=index
            )
        except Exception as exc:  # noqa: BLE001 - 单行失败不阻断其余行
            log_warning(
                "fork session run 落库失败 session_id=%s run_id=%s index=%s error=%s",
                session_id,
                getattr(run, "run_id", None),
                index,
                exc,
            )


async def asave_agent_session_runs(agent: Any, session: Any) -> None:
    """把 ``session.runs`` 按列表顺序逐个写入 runs 表（AgentSession）。

    单行失败只记 warning，理由同 :func:`asave_session_runs`。
    """
    session_id = getattr(session, "session_id", None)
    if not session_id:
        return
    user_id = getattr(session, "user_id", None)
    for index, run in enumerate(list(getattr(session, "runs", None) or [])):
        try:
            await asave_agent_run(
                agent, run, session_id=session_id, user_id=user_id, run_index=index
            )
        except Exception as exc:  # noqa: BLE001 - 单行失败不阻断其余行
            log_warning(
                "fork agent session run 落库失败 session_id=%s run_id=%s index=%s error=%s",
                session_id,
                getattr(run, "run_id", None),
                index,
                exc,
            )
