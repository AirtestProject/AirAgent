"""已注册来源的请求适配、幂等检查和后台派单。"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING
from uuid import uuid4

from agno.utils.log import log_exception
from fastapi import APIRouter, Request, Response
from fastapi.responses import JSONResponse

from webhook_dispatch.contracts import WebhookAdapter, WebhookDispatchRequest
from webhook_dispatch.dedup import check_and_mark, release

if TYPE_CHECKING:
    from agno.workflow import Workflow


def get_webhook_router(
    source_id: str, adapter: WebhookAdapter, workflow: Workflow,
) -> APIRouter:
    """为一个受信配置来源创建路由，后台执行引用同一工作流实例。"""
    router = APIRouter(tags=["Webhook"])
    background_tasks: set[asyncio.Task] = set()

    @router.post(f"/api/webhook/{source_id}", name=f"webhook-{source_id}")
    async def receive(request: Request):
        """适配成功后才检查幂等；握手、忽略或验签失败不触发派单。"""
        prepared = await adapter.prepare(request)
        if isinstance(prepared, Response):
            return prepared
        if not isinstance(prepared, WebhookDispatchRequest):
            raise TypeError("Webhook 适配器必须返回 WebhookDispatchRequest 或 Response")
        dedup = await check_and_mark(
            source_id, prepared.group_name, prepared.event.event_key,
        )
        if dedup.is_duplicate:
            return JSONResponse({
                "status": "duplicate", "fingerprint": dedup.fingerprint,
            })
        state = {
            "_webhook_source_id": source_id,
            "_webhook_event": prepared.event.model_dump(),
            "_webhook_group_name": prepared.group_name,
            "_webhook_user_rules": prepared.user_rules,
            "skill_id": prepared.skill_ids,
            "source": "webhook",
        }
        if prepared.request_token:
            state["_webhook_request_token"] = prepared.request_token
        if not dedup.degraded:
            state["_webhook_dedup_fingerprint"] = dedup.fingerprint
        run_id = str(uuid4())

        async def dispatch() -> None:
            """保持工作流与回滚在同一后台任务内，避免请求等待模型或平台 I/O。"""
            try:
                await workflow.arun(input=None, run_id=run_id, session_state=state)
            except Exception:
                log_exception("Webhook 派单失败 source=%s run_id=%s", source_id, run_id)
                if not dedup.degraded:
                    await release(dedup.fingerprint)

        task = asyncio.create_task(dispatch(), name=f"webhook-{source_id}-{run_id}")
        background_tasks.add(task)
        task.add_done_callback(background_tasks.discard)
        return JSONResponse(status_code=202, content={
            **prepared.response_fields,
            "status": "accepted",
            "group_name": prepared.group_name,
            "run_id": run_id,
            "dedup_degraded": dedup.degraded,
        })

    return router
