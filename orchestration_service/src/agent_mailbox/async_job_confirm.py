# coding=utf-8
"""异步任务通知邮件的"已处理"回报（mailbox → QA 平台）。

背景：``source=async_task_callback`` 的通知邮件由 QA 平台投递，平台侧需要知道这条通知
已被本服务处理，据此收口该通知的投递状态。回报的唯一触发点是 mailbox 的**处理确认**
（``claimed → processed``，见 :func:`agent_mailbox.sources.confirm_delivery`），不是注入点：
注入的邮件可能因崩溃被重新认领重投，只有"确认"才是平台侧可信的"已处理"事实。

三条硬约束（改动前必须读懂）：

1. **只回报 ``source=async_task_callback`` 且 ``payload.job_id`` 非空的邮件**。来源取值是
   投递方的自由标注，绑定它即"只有这一路通知会回报"；``job_id`` 是端点路径的必需段，
   取不到就无从回报。``steer`` 信封的来源恒为保留值 ``steer``，天然被来源条件排除。
2. **fire-and-forget**：回报只是**通知**，不是业务事务的一部分——它在后台任务里发出，
   调用方 MUST NOT await、也 MUST NOT 因回报失败改变确认结论。失败只记告警，不重试：
   邮件此时已 ``processed``，不会再有重投触发回报，"保证送达"由平台侧的补拉/对账承担。
3. **``group_name`` 从会话状态推导**（``session_state["_project"]``，与
   ``get_async_job_result`` 及数字员工注册任务侧同一口径；读取规则统一在
   :func:`utils.session_state.resolve_project`），取不到时**跳过回报并告警**：
   绝不编造项目组，也绝不因此让确认失败。
"""

from __future__ import annotations

import asyncio
from typing import Iterable

from agno.utils.log import log_warning

from agent_mailbox.schema import (
    DEFAULT_MAILBOX_SOURCE,
    MailboxEnvelope,
    envelope_job_id,
)
from webapi import get_webapi_client

# 回报任务集合：持有强引用，避免"事件循环只持弱引用"时任务被提前回收
# （与 ``agent_mailbox.wakeup._wakeup_tasks`` 同一做法）。
_confirm_tasks: set[asyncio.Task[None]] = set()


def _job_ids_to_confirm(envelopes: Iterable[MailboxEnvelope]) -> list[str]:
    """筛出需要回报的异步任务标识（同一批内按首次出现去重）。

    Args:
        envelopes: 本次真正被确认处理的邮件。

    Returns:
        list[str]: 需要回报的 ``job_id``；不满足来源 / 标识条件的邮件被跳过。
    """
    job_ids: list[str] = []
    for envelope in envelopes:
        if envelope.source != DEFAULT_MAILBOX_SOURCE:
            continue
        job_id = envelope_job_id(envelope)
        if job_id and job_id not in job_ids:
            job_ids.append(job_id)
    return job_ids


def confirm_processed_async_jobs(
    envelopes: Iterable[MailboxEnvelope], *, group_name: str
) -> int:
    """把"已确认处理"的异步任务通知回报给平台（fire-and-forget）。

    每封合格的邮件提交一个后台任务，本函数**立即返回、不 await 任何网络调用**，因此
    调用方（``confirm_delivery``）的确认结论与耗时都不受回报影响。

    Args:
        envelopes: 本次真正推进到 ``processed`` 的邮件。
        group_name: 会话所属项目组；为空时跳过全部回报并告警（不编造项目组）。

    Returns:
        int: 本次提交的回报任务数（0 表示没有需要回报的邮件，或项目组不可知）。
    """
    job_ids = _job_ids_to_confirm(envelopes)
    if not job_ids:
        return 0
    if not group_name:
        log_warning(
            "agent mailbox: 跳过异步任务通知处理回报（会话缺少 _project，"
            f"job_ids={job_ids}）"
        )
        return 0

    # 先取事件循环再建协程：非异步上下文（没有运行中的循环）时直接返回，不留下从未被
    # await 的协程对象（否则运行时会报 "coroutine was never awaited" 警告）。
    # 同 ``utils.run_notification.notify_new_run`` 的做法。
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError as exc:
        log_warning(
            f"agent mailbox: 异步任务通知处理回报未提交（无运行中的事件循环）"
            f"job_ids={job_ids}: {exc}"
        )
        return 0

    for job_id in job_ids:
        task = loop.create_task(
            _aconfirm(job_id, group_name), name=f"async-job-confirm-{job_id}"
        )
        # 强引用只在任务存活期间需要：完成后立即从集合移除（同 wakeup 的 _wakeup_tasks）。
        _confirm_tasks.add(task)
        task.add_done_callback(_confirm_tasks.discard)
    return len(job_ids)


async def _aconfirm(job_id: str, group_name: str) -> None:
    """调用平台确认接口回报"该通知已被处理"；任何失败只记告警。

    Args:
        job_id: 任务标识。
        group_name: 任务所属项目组。
    """
    try:
        await get_webapi_client().async_jobs.confirm_async_job(job_id, group_name)
    except Exception as exc:  # noqa: BLE001 - fire-and-forget：回报失败绝不影响确认与 run
        log_warning(
            f"agent mailbox: 异步任务通知处理回报失败 job_id={job_id}: {exc}"
        )
