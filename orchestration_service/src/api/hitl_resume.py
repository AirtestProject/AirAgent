# coding=utf-8
"""HITL resume 端点模块。

接收用户对远程子智能体 HITL 的响应，唤醒/续跑相应工作流。

通过工厂函数 ``get_hitl_resume_router()`` 构造 ``APIRouter``，
在 ``full_app.py`` 中通过 ``app.include_router()`` 挂载。
"""

from __future__ import annotations

import time
from typing import Optional

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel

from agno.utils.log import log_info
from digital_worker.hitl.registry import HitlStoreUnavailable, get_hitl_registry


class _HitlResumeBody(BaseModel):
    """``POST /api/hitl/resume`` 的请求体。

    ``user_inputs`` 与 ``user_selections`` 与 agno ``RunRequirement`` 的
    schema 字段保持一致，由前端直接根据 ``RemoteAgentHITLRequestEvent``
    中的 ``user_input_schema`` / ``user_feedback_schema`` 填充。

    ``confirmations`` 用于回填 ``confirmation_requests`` 的响应，每条形如
    ``{"id": "<tool_call_id 或 step_id>", "confirmed": true,
       "note": "<可选拒绝原因>"}``；当事件中只有一条确认请求时也允许省略
    ``id``。

    ``output_reviews`` 用于回填 ``output_review_requests`` 的响应，每条
    形如 ``{"id": "<step_id>", "approved": true,
       "edited_output": <可选修改后的输出>, "feedback": "<可选反馈>"}``。

    ``user_id`` 指定本轮响应人，与响应一起原子写入邮箱，不改写快照中的运行发起人。
    该值不再以 ``user_id`` 表单参数透传
    给远端 ``acontinue_run``（会触发远端权限校验，导致非发起人无法响应 HITL），
    而是由 ``stream_remote_continue`` 以 ``X-User-ID`` 请求头透传。操作用户
    优先取请求头 ``X-User-ID``，本字段作为无请求头时的回退；两者均不传则沿用
    snapshot 中原有的 ``user_id``。
    """

    hitl_id: str
    user_inputs: Optional[list[dict]] = None
    user_selections: Optional[list[dict]] = None
    confirmations: Optional[list[dict]] = None
    output_reviews: Optional[list[dict]] = None
    user_id: Optional[str] = None


# ── 核心 resume 逻辑 ──


async def hitl_resume(
    session_id: str,
    body: _HitlResumeBody,
    *,
    orchestrator,
    x_user_id: str | None = None,
):
    """接收用户对数字员工 HITL 的响应，原子投递 resume signal。

    ## 数字员工 Redis signal 快路径（digital-worker-hitl-fast-path）

    无论 snapshot 的 ``route`` 是 direct 还是 orchestrated，本端点都先 ``load_pending``，
    将本轮响应人连同表单响应交给同一个原子 ``enqueue_hitl_signal(resume)``。
    pending 不存在返回 404，且不创建任何 signal/mailbox key。``route`` 仅作调用来源
    元数据，不再决定本地唤醒 / Redis signal 分支。

    流程：
    1. ``load_pending``；不存在 → 404（不写任何 key）；存储不可用 → 503。
    2. 本轮响应人写入 payload，首次成功投递的身份与表单不可被重复响应覆盖。
    3. 原子 ``enqueue_hitl_signal(resume)``：首次 waiting -> resume_queued 时，
       Lua 同时写入带 signal_id 的 mailbox payload 和兼容旧消费者的 signal list；
       重复 resume 不会覆盖首次 payload。
       - ``ok`` → 首次入队，返回 ``accepted`` / ``duplicate=false``。
       - ``dup`` → 重复 resume，返回幂等成功 ``duplicate=true``（不再 RPUSH）。
       - ``noop_cancel``/``noop_timeout`` → 已进入终态，返回 409/410。
       - ``missing`` → 404（pending 在读取后被清理）。
       - ``unavailable`` → 503（未收到存储确认，结果未知、可幂等重试）。

    不调用进程内唤醒、``aget_run_output``、``acontinue_run`` 或 continue lock；
    主 Agent HITL 由调用方请求另一个继续接口，不进入本协议。

    Args:
        session_id: 来自 query 参数，供 ingress ``$arg_session_id``
            粘性路由使用，端点内仅用于日志。
        body: 参见 ``_HitlResumeBody``。
        orchestrator: OrchestrationWorkflow 实例（新路径下仅保留参数兼容性，不再调用
            其 ``acontinue_run`` / ``aget_run_output``）。
        x_user_id: 上游请求头 ``X-User-ID`` 透传来的操作用户（HITL 响应人）。
            非空时作为本轮操作用户，续跑时由
            ``stream_remote_continue`` 以 ``X-User-ID`` 请求头发给远端数字员工。

    Returns:
        200 ``{"status":"accepted", "route":"fast_path", "need_reconnect":false,
        "duplicate":false}``：首次 resume signal 入队成功，原 ``/runs`` SSE 长连接
        仍在本 pod 由原协程续跑，前端无需重连。
        200 ``{... "duplicate":true}``：重复 resume，幂等成功，不再入队。
        404：``hitl_id`` 未找到或已过期。
        409/410：pending 已进入 cancel/timeout 终态。
        503：未收到 HITL 状态存储确认，响应结果未知，可幂等重试。
    """
    payload = {
        "user_inputs": body.user_inputs,
        "user_selections": body.user_selections,
        "confirmations": body.confirmations,
        "output_reviews": body.output_reviews,
    }
    registry = get_hitl_registry()

    # 1. 先 load_pending；不存在返回 404，且不创建任何 signal/mailbox key。
    # 存储不可用不能当成"不存在"：那会把可重试的基础设施故障报成终态 404。
    try:
        snap = await registry.load_pending(body.hitl_id)
    except HitlStoreUnavailable as exc:
        raise HTTPException(
            status_code=503,
            detail=(
                f"HITL 状态存储暂不可用，响应未提交，请稍后重试 "
                f"(session_id={session_id}): {exc}"
            ),
        ) from exc
    if snap is None:
        raise HTTPException(
            status_code=404,
            detail=(
                f"hitl_id {body.hitl_id} not found or expired "
                f"(session_id={session_id})"
            ),
        )

    # 1.5 deadline 校验：超过 deadline_at（绝对墙钟，与 reaper 超时判定同一线性化点）
    # 不再接受响应，直接 410 拒绝。保证 resume_queued 只承载按时响应；否则接口先返回
    # 200 accepted、随后被 reaper 翻案成 timeout，用户输入丢失。
    deadline_at = getattr(snap, "deadline_at", 0.0) or 0.0
    if deadline_at > 0 and time.time() >= deadline_at:
        raise HTTPException(
            status_code=410,
            detail=(
                f"hitl_id {body.hitl_id} 已超过响应截止时间，无法再提交 "
                f"(deadline_at={deadline_at}, session_id={session_id})"
            ),
        )

    # 身份必须随首次成功投递的响应一起领取。另行改写快照既不能唤醒原协程中的变量，
    # 也会让重复响应覆盖首个操作人；因此复用邮箱的原子写入，不新增 Redis 协议。
    effective_user_id = x_user_id or body.user_id
    payload["user_id"] = (
        effective_user_id if effective_user_id is not None else snap.user_id
    )

    # 3. 无论 route 是 direct 还是 orchestrated，统一原子 enqueue resume signal；
    # mailbox 与 signal_state 在同一 Lua 中写入，避免重复请求覆盖首次 payload。
    result = await registry.enqueue_hitl_signal(
        body.hitl_id,
        signal_type="resume",
        payload=payload,
    )

    if result == "ok":
        return {
            "status": "accepted",
            "hitl_id": body.hitl_id,
            "route": "fast_path",
            "need_reconnect": False,
            "duplicate": False,
        }
    if result == "dup":
        # 重复 resume：幂等成功，不再 RPUSH，不增加 list 长度
        return {
            "status": "accepted",
            "hitl_id": body.hitl_id,
            "route": "fast_path",
            "need_reconnect": False,
            "duplicate": True,
        }
    if result in ("noop_cancel", "noop_timeout", "noop_resume"):
        # pending 已进入 cancel/timeout/consumed 终态（resume 因 state 非 waiting 被拒）：
        # 返回 409 并携带明确状态
        raise HTTPException(
            status_code=409,
            detail=(
                f"hitl_id {body.hitl_id} already in terminal state ({result})，"
                f"无法再次 resume (session_id={session_id})"
            ),
        )
    if result == "unavailable":
        # 未收到存储确认（连接失败/超时）：响应可能已入队也可能没有，属可幂等
        # 重试的故障，不能报成 404 让调用方放弃。
        raise HTTPException(
            status_code=503,
            detail=(
                f"HITL 状态存储未确认，响应结果未知，可幂等重试 "
                f"(session_id={session_id})"
            ),
        )
    # result == "missing"：pending 在 load 与 enqueue 之间被清理 → 404
    raise HTTPException(
        status_code=404,
        detail=(
            f"hitl_id {body.hitl_id} not found or expired "
            f"(session_id={session_id})"
        ),
    )


# ── 工厂函数 ──


def get_hitl_resume_router(orchestrator) -> APIRouter:
    """构造 HITL resume 路由。

    采用工厂函数模式，返回已配置路由的
    ``APIRouter``，在 ``full_app.py`` 中通过 ``app.include_router()`` 挂载。

    Args:
        orchestrator: OrchestrationWorkflow 实例，高亮注入到端点逻辑中。

    Returns:
        已配置 ``POST /api/hitl/resume`` 路由的 APIRouter。
    """
    router = APIRouter(tags=["HITL"])

    @router.post(
        "/api/hitl/resume",
        summary="Resume a paused workflow with user HITL response",
        description=(
            "接收用户对远程子智能体 HITL 的响应，原子投递 resume signal 唤醒原执行协程。"
        ),
    )
    async def _hitl_resume_route(
        session_id: str,
        body: _HitlResumeBody,
        request: Request,
    ):
        # 上游在请求头 X-User-ID 中传递进行操作的用户（HITL 响应人）。该值不作为
        # user_id 表单参数转发，而是经 snapshot → x_user_id contextvar 以
        # X-User-ID 请求头透传给远端数字员工，避免远端权限校验阻止非发起人响应。
        x_user_id = request.headers.get("X-User-ID")
        log_info(
            f"HITL resume 请求体 session_id={session_id} "
            f"x_user_id={x_user_id!r} body={body.model_dump_json(indent=2, exclude_none=True)}",
        )
        return await hitl_resume(
            session_id, body, orchestrator=orchestrator, x_user_id=x_user_id
        )

    return router


__all__ = [
    "_HitlResumeBody",
    "hitl_resume",
    "get_hitl_resume_router",
]
