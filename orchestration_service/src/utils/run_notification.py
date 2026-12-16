# coding=utf-8
"""新一轮 run 的平台通知（fire-and-forget）。

## 为什么需要本能力

请求方（QA 平台后端）只在"**它自己发起** run"时才知道会话有新的一轮在跑：它持有那次
``/runs`` 的 SSE 连接，连接结束即认为该轮结束。非请求方发起的新一轮 run（当前典型是
``agent_mailbox.wakeup`` 的空闲会话唤醒）不在它的视野里，于是它既不会去订阅该 run 的事件
流，也无法判断会话是否又在运行。

本模块提供唯一入口 :func:`notify_new_run`：把"该会话已开始新一轮 run"告诉平台。平台据此
按 ``run_id`` 重连该 run 的事件流（``POST /workflows/{workflow_id}/runs/{run_id}/resume``）
或轮询该 run，从而把这一轮重新纳入自己的请求生命周期。

## 与业务模块解耦

本模块**只接受三个参数**（``session_id`` / ``run_id`` / ``trigger_source``），MUST NOT 依赖
mailbox、异步任务或工作流模块。唤醒只是它的第一个调用方；其它"非请求方发起 run"的路径同样
是它的调用方，故调用方所需的上下文一律由参数传入，本模块不自行推断。

## 平台端点

通知走 ``POST /agent/session/new-run``，请求体只有 ``session_id`` 与 ``run_id``。该端点由
``webapi.resources.session.SessionResource.notify_new_run`` 封装（本模块 MUST NOT 自行
拼 URL 或直连 HTTP）；传输层的瞬时失败重试由那一次调用声明，本模块不再叠加第二层重试。

``trigger_source`` **不进请求体**（平台侧不需要它区分来源），只进日志：通知成功记 info、
失败记 warning，供排障时分辨这一轮 run 的发起原因。

## 失败即降级

调用点位于 run 的驱动路径上，因此门面是**同步、非阻塞、绝不抛出**：通知在脱离请求的后台
任务里执行，任何失败只记日志（与 ``workflow.task_activity.sync_task_activity`` 同一取向）。
通知失败 MUST NOT 影响 run 的驱动、邮件确认与投递响应。
"""

from __future__ import annotations

import asyncio

from agno.utils.log import log_info, log_warning

from webapi import get_webapi_client

# 后台通知任务的强引用集合：避免任务被 GC 提前回收（与既有 fire-and-forget 取向一致）。
_notify_tasks: set[asyncio.Task[None]] = set()


def notify_new_run(
    session_id: str | None,
    run_id: str | None,
    trigger_source: str,
) -> None:
    """通知平台"该会话已开始新一轮 run"（同步提交，fire-and-forget，绝不抛出）。

    只在**该 run 确实已被驱动**之后调用：更早的调用可能产生"通知了却没有 run"的假通知，
    平台会按不存在的 ``run_id`` 去重连。

    Args:
        session_id: 会话标识；为空时不做通知（通知无从归属）。
        run_id: 新一轮 run 的标识；为空时不做通知（平台无法据此重连或查询）。
        trigger_source: 触发来源标注（自由字符串，如 ``async_task``，或投递方声明的来源标注
            原样透传），只用于日志（成功记 info、失败记 warning），不进请求体；MUST NOT 参与
            本函数的判定。
    """
    if not session_id or not run_id:
        return
    # 先取事件循环再建协程：非异步上下文（没有运行中的循环）时直接返回，不留下一个从未被
    # await 的协程对象（否则运行时会报 "coroutine was never awaited" 警告）。
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError as exc:
        _log_not_submitted(session_id, run_id, exc)
        return
    coro = _anotify(session_id, run_id, trigger_source)
    try:
        task = loop.create_task(coro)
    except RuntimeError as exc:
        # 极端情形（如事件循环正在关闭）：同样只告警，且必须关掉协程对象。
        coro.close()
        _log_not_submitted(session_id, run_id, exc)
        return
    _notify_tasks.add(task)
    task.add_done_callback(_notify_tasks.discard)


def _log_not_submitted(session_id: str, run_id: str, exc: BaseException) -> None:
    """记录"通知未提交"（非异步上下文 / 事件循环不可用）；只告警，不影响调用方。"""
    log_warning(
        f"新一轮 run 通知未提交 session_id={session_id} run_id={run_id}: {exc}"
    )


async def _anotify(session_id: str, run_id: str, trigger_source: str) -> None:
    """调用平台端点通知新一轮 run；失败只记日志（脱离请求的后台任务，异常不会外抛）。

    瞬时失败（连接失败 / 超时 / 429 / 5xx）的重试由传输层按资源方法的幂等声明执行，故这里
    只调用一次、不做第二层重试（两层叠加会把最坏耗时放大到分钟级）。
    """
    try:
        client = get_webapi_client()
        await client.session.notify_new_run(session_id, run_id)
    except Exception as exc:  # noqa: BLE001 - 通知失败绝不影响 run 驱动
        log_warning(
            f"新一轮 run 通知失败 session_id={session_id} run_id={run_id} "
            f"trigger_source={trigger_source}: {exc}"
        )
        return
    log_info(
        f"新一轮 run 通知已发送 session_id={session_id} run_id={run_id} "
        f"trigger_source={trigger_source}"
    )


__all__ = ["notify_new_run"]
