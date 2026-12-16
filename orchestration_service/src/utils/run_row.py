# coding=utf-8
"""系统驱动 run 的 run 行预置与终态收口（使用方：会话 post-run、mailbox 空闲会话唤醒）。

会话 post-run 的嵌套 run 与 mailbox 空闲唤醒的 run 都是**非 background** 的
（``OrchestrationWorkflow.arun`` 只强制 ``stream/stream_events``），agno 只会在
**结束/暂停/取消**时保存它们的 run 行；异常失败（框架只置内存状态后 re-raise）与
消费方提前停止（生成器被 close）两种结局甚至**永不落库**。本模块补上两端：

- :func:`precreate_run_row`：在 run 启动前按 ``run_id`` 预置一条 ``status=running`` 的行
  并落库，使该 run 运行期间即可按 run_id 查到（形态与 agno 自己在 background 路径上的预置
  一致：``agno/workflow/workflow.py`` 的 "Persist RUNNING status so the run is visible in
  the DB immediately"）；对 mailbox 唤醒而言这条行还承担"邮件正文已持久化"的证据角色
  （先落库再标记 ``processed``，见 ``agent_mailbox.wakeup``）。因为 ``Workflow.asave_run``
  会吞掉底层写库异常，预置以**写后重读会话**的校验结果为准，而不是"调用未抛异常"。
- :func:`finalize_run_row`：流消费结束后做一次"**仅当该行仍为 running/pending 才改写**"的
  收口写库；正常结束时 run 自己已写入真实终态，收口因此是幂等无操作。

**为什么放在 ``utils`` 而不是某个特性包**：本逻辑无状态——只需要调用方注入
会话读取、单 run 保存与条件收口三个可调用（与 ``workflow/hitl_persistence.py`` 同一
模式），且已有两个互不相关的使用方（会话 post-run、mailbox 唤醒）。放在中性的 ``utils``
下可让两个特性包都只依赖轻量模块，不必为了一个 run 行工具互相 import。

**调用方注入的 ``asave_run`` 必须是非阻塞的**：生产路径注入
``workflow.run_persistence.asave_workflow_run`` 的偏函数——agno 3.1.2 的
``Workflow.asave_run`` 在同步 DB 下会直接在事件循环里写库，而 ``asave_session`` 会
``asyncio.to_thread``；门面负责把同步 DB 的 run 写移到工作线程。测试替身直接注入
内存写入的 async callable 即可。

门面同时保证**取消晚于写入提交**：同步 DB 路径的写入任务被 shield 保护，调用方被
取消时先等 DB 写落地再上抛。因此预置被取消后，调用方的收口读取一定能看到已提交的
``running`` 行（不会出现"读时行还不存在、线程随后才写"的孤儿行）。

agno 3.x 起 run 不再随 session 行落库（``upsert_session`` 内部走
``session.to_dict(include_runs=False)``，session 行只存元数据），run 由框架单独写 runs 表
（``Workflow.save_run`` / ``asave_run`` → ``db.upsert_run``）。因此宿主要注入的是
``asave_run``（单个 run 的写入口）而不是 ``asave_session``；继续只保存 session
会静默丢掉预置行与收口结果。

驱动方身份由 ``markers`` 参数表达（缺省即 post-run 标记）：mailbox 唤醒的 run 是一轮
**常规会话 run**，MUST NOT 被打上 post-run 标记，否则会被 ``_is_post_run_run_output``
跳过标题生成与任务状态上报。

契约：两个函数 MUST NOT 抛异常（失败只记 warning 并返回 False），因为它们的调用点都在
收尾路径上——预置失败不能阻断启动，收口失败不能把外层 run 的收尾（提示事件、结束通知、
取消级联注销）变成异常。
"""

from __future__ import annotations

from time import time as _wall_time
from typing import Any, Awaitable, Callable, Mapping

from agno.run.base import RunStatus
from agno.run.workflow import WorkflowRunOutput
from agno.utils.log import log_warning
from agno.workflow.types import WorkflowMetrics

# 预置行 metadata 里的 post-run 标记键：让消费方在运行期间就能把这条 running 行与普通
# run 区分开。终态行由嵌套 run 自己保存（会覆盖本行），此后身份判据回到既有的
# ``step_results.from_post_run_hook`` 与外层 run 的结束通知事件。
POST_RUN_MARKER_KEY = "post_run"

# 缺省标记集合：保持 post-run 的原有语义，既有调用点无需改动。
# 其它"由系统内联/脱离请求驱动的 run"（例如 mailbox 空闲会话唤醒的 run）传入自己的标记
# 集合即可复用本模块的预置与收口，而不会被误判成 post-run run。
DEFAULT_RUN_MARKERS: Mapping[str, Any] = {POST_RUN_MARKER_KEY: True}

# 收口写入 run 行时的原因文本长度上限：run 行会整行落库，超长异常文本（如远程返回的
# 大段 HTML）没有保留价值，截断后仍足以定位失败类型。
_ERROR_TEXT_LIMIT = 500

# 收口只改写这些状态：它们都表示"这轮 run 没有留下终态记录"。其它终态（completed /
# error / cancelled / paused）一律视为 run 自己已落库，MUST NOT 改写。
_PENDING_STATUSES = (RunStatus.running, RunStatus.pending)


def _find_run(session: Any, run_id: str) -> Any | None:
    """在会话 runs 中按 run_id 定位 run 行。

    不用 ``WorkflowSession.get_run``：本模块只依赖"有 ``runs`` 列表"这一最小契约，
    便于被替身（测试假会话）与其它只读会话形态复用。
    """
    for run in getattr(session, "runs", None) or []:
        if getattr(run, "run_id", None) == run_id:
            return run
    return None


def _truncate(text: str) -> str:
    if len(text) <= _ERROR_TEXT_LIMIT:
        return text
    return f"{text[:_ERROR_TEXT_LIMIT]}…"


async def precreate_run_row(
    *,
    aget_session: Callable[..., Awaitable[Any]],
    asave_run: Callable[..., Awaitable[None]],
    session_id: str | None,
    run_id: str,
    instruction: str = "",
    workflow_id: str | None = None,
    workflow_name: str | None = None,
    user_id: str | None = None,
    created_at: int | None = None,
    markers: Mapping[str, Any] | None = None,
) -> bool:
    """按 run_id 预置一条 ``status=running`` 的 run 行并落库。

    调用时机必须是"启动 run **之前**"：run 首步即以 ``_aload_or_create_session`` 新读一份
    会话副本（agno ``Workflow._aexecute_stream``），晚写的
    预置行对这次加载不可见，且其后的整行保存会把它覆盖掉。写入的 run_id MUST 与随后传给
    run 的 run_id 相同：runs 表按 ``run_id`` 幂等 upsert（``db.upsert_run`` 的
    ``on_conflict_do_update`` 以 ``run_id`` 为冲突键），因此预置行与真实终态行是同一行。

    Args:
        aget_session: 异步读取会话的 callable，签名为 ``(session_id=...)``。
        asave_run: 异步保存单个 run 的 callable，签名为
            ``(run, *, session_id, user_id=None)``；生产路径注入
            ``workflow.run_persistence.asave_workflow_run`` 的偏函数（同步 DB 下写库
            不阻塞事件循环）。
        session_id: 当前 workflow session_id；为空则直接返回 False（无坐标可写）。
        run_id: 待驱动 run 的 run_id。
        instruction: 本轮物化后的执行输入（与 run 实际收到的 ``input`` 一致）。
        workflow_id: 工作流 id。
        workflow_name: 工作流名。
        user_id: 本轮 run 的 user_id；缺省回退到会话自身的 user_id。
        created_at: 创建时间（秒）；缺省取当前时间。
        markers: 写入 run 行 ``metadata`` 的标记集合；缺省为
            :data:`DEFAULT_RUN_MARKERS`（即 post-run 标记）。其它驱动方传入自己的标记，
            以便在运行期间就可按 run_id 识别该行的来源。

    Returns:
        bool: 是否**确认已落库**（写后按 run_id 重读校验；失败只记 warning，不抛异常）。
    """
    if not session_id or not run_id:
        return False
    resolved_markers = dict(markers if markers is not None else DEFAULT_RUN_MARKERS)
    try:
        session = await aget_session(session_id=session_id)
        if session is None:
            return False
        run_row = WorkflowRunOutput(
            run_id=run_id,
            input=instruction,
            session_id=session_id,
            user_id=user_id,
            workflow_id=workflow_id,
            workflow_name=workflow_name,
            created_at=int(created_at if created_at is not None else _wall_time()),
            status=RunStatus.running,
            metadata=resolved_markers,
        )
        # 计时器必须真实启动：按框架语义读取 run 的代码会读 ``metrics.duration``，
        # 未启动的 timer 会让运行期的耗时展示为空。
        run_row.metrics = WorkflowMetrics(steps={})
        run_row.metrics.start_timer()
        await asave_run(
            run_row,
            session_id=session_id,
            user_id=user_id or getattr(session, "user_id", None),
        )
        # agno 3.1.2 的 ``Workflow.asave_run`` 会捕获 ``db.upsert_run`` 的异常并只记
        # warning（见 ``agno/workflow/workflow.py`` 的 "Error upserting run into db"），
        # 所以"这里没有抛异常"不能证明行已落库。mailbox 唤醒把本函数的返回值当作
        # "邮件正文已持久化"的证据（据此才标记 processed），只能写后重读会话校验：
        # 按 run_id 找不到行即视为预置失败，宁可不确认邮件（由后续触发重投），
        # 也不能在正文没有承载行时把它标成已处理。
        persisted = await aget_session(session_id=session_id)
        if persisted is None or _find_run(persisted, run_id) is None:
            log_warning(
                f"预置 RUNNING run 行未落库（写后校验失败）run_id={run_id} "
                f"session_id={session_id}"
            )
            return False
        return True
    except Exception as exc:  # noqa: BLE001 - 预置失败不阻断启动
        log_warning(
            f"预置 RUNNING run 行失败（不阻断启动）run_id={run_id} "
            f"session_id={session_id} error={exc}"
        )
        return False


async def finalize_run_row(
    *,
    aget_session: Callable[..., Awaitable[Any]],
    afinalize_run: Callable[..., Awaitable[bool]],
    session_id: str | None,
    run_id: str,
    status: RunStatus,
    reason: str = "",
    markers: Mapping[str, Any] | None = None,
) -> bool:
    """把仍处于非终态的 run 行改写为给定终态（幂等收口）。

    只有在 run 行仍为 ``running`` / ``pending`` 时才改写并保存；该行已是终态（例如 run
    正常结束、暂停或取消时自己保存的真实终态）时**直接返回且不保存**——用一份新读的会话
    副本做整行保存会覆盖期间发生的其它写入，故"不改写就绝不保存"是硬约束。
    读侧检查只用于提前退出，最终判断由数据库事务内的条件更新完成。
    不修改读到的共享对象，不保存旧快照，也不在条件更新失败后退回 upsert。

    Args:
        aget_session: 异步读取会话的 callable，签名为 ``(session_id=...)``。
        afinalize_run: 原子条件收口入口；生产路径注入
            ``workflow.run_persistence.afinalize_workflow_run`` 的偏函数。
        session_id: 当前 workflow session_id；为空则直接返回 False。
        run_id: 待收口的 run_id。
        status: 目标终态或暂停态。
        reason: 可读原因，写入 run 的 ``content``（截断到可读长度）。
        markers: 补齐到 run 行 ``metadata`` 的标记集合（``setdefault`` 语义）；缺省为
            :data:`DEFAULT_RUN_MARKERS`（即 post-run 标记）。仅在确实需要改写时生效。

    Returns:
        bool: 是否发生了改写（未改写与失败都返回 False，失败另记 warning）。
    """
    if not session_id or not run_id:
        return False
    resolved_markers = dict(markers if markers is not None else DEFAULT_RUN_MARKERS)
    try:
        session = await aget_session(session_id=session_id)
        if session is None:
            return False
        run_row = _find_run(session, run_id)
        if run_row is None:
            return False
        current_status = getattr(run_row, "status", None)
        if current_status is not None and current_status not in _PENDING_STATUSES:
            # run 已留下真实终态（completed / error / cancelled / paused），收口是幂等
            # 无操作。状态缺失（``None``）视为"没有终态"，照常收口。
            return False
        return await afinalize_run(
            run_id=run_id,
            session_id=session_id,
            status=status,
            reason=_truncate(reason),
            markers=resolved_markers,
            user_id=(
                getattr(session, "user_id", None)
                or getattr(run_row, "user_id", None)
            ),
        )
    except Exception as exc:  # noqa: BLE001 - 收口失败不上抛（外层收尾必须继续）
        log_warning(
            f"run 行收口落库失败 run_id={run_id} session_id={session_id} "
            f"status={getattr(status, 'value', status)} error={exc}"
        )
        return False
