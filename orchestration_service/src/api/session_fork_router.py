# coding=utf-8
"""``/sessions/{session_id}/fork`` session 级独立分叉路由。

与 run 级 fork（``/continue?fork=true``，同 session 内新建 sibling run）不同，
session 级 fork 把整条对话复制成全新的、独立的 WorkflowSession，分支从最后状态
继续，与源互不影响，且同一源可被多次 fork 产生并行分支。

agno 原生 workflow router 没有 session fork 端点，本路由是新路径，无需 prepend
覆盖。沿用 ``get_continue_background_router`` 的工厂模式 + 路由匹配类（只匹配
当前 orchestrator.id），保持风格一致。

ownership 校验：``get_scoped_user_id`` 取调用方 user_id，传给
``orchestrator.afork_session``；session 不属于该 user 时 ``aget_session`` 返回
None，``afork_session`` 抛 404，天然防越权。
"""

from __future__ import annotations

from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.routing import APIRoute
from pydantic import BaseModel
from starlette.routing import Match

from agno.os.auth import get_authentication_dependency, require_resource_access
from agno.os.middleware.user_scope import get_scoped_user_id


class _SessionForkResponse(BaseModel):
    """session fork 成功响应体。"""

    session_id: str
    forked_from_session_id: str
    workflow_id: str
    runs_copied: int
    checkpoints_copied: int


def get_session_fork_router(orchestrator, settings=None) -> APIRouter:
    """构造 session 级 fork 路由。

    Args:
        orchestrator: OrchestrationWorkflow 实例，提供 ``afork_session``。
        settings: ``AgnoAPISettings`` 实例，用于构造与 agno 原生 workflow router
            一致的认证依赖。None 时用默认 ``AgnoAPISettings()``。

    Returns:
        已配置 ``POST /workflows/{workflow_id}/sessions/{session_id}/fork`` 路由的
        APIRouter。新路径无冲突，普通 ``include_router`` 即可。
    """
    if settings is None:
        from agno.os.settings import AgnoAPISettings

        settings = AgnoAPISettings()

    class _OrchestrationSessionForkRoute(APIRoute):
        """只匹配当前 OrchestrationWorkflow，其他 workflow 不命中本路由。"""

        def matches(self, scope):
            match, child_scope = super().matches(scope)
            if match == Match.FULL:
                workflow_id = child_scope.get("path_params", {}).get("workflow_id")
                if orchestrator.id is not None and workflow_id != orchestrator.id:
                    return Match.NONE, child_scope
            return match, child_scope

    router = APIRouter(
        dependencies=[Depends(get_authentication_dependency(settings))],
        tags=["Workflows"],
        route_class=_OrchestrationSessionForkRoute,
    )

    @router.post(
        "/workflows/{workflow_id}/sessions/{session_id}/fork",
        operation_id="fork_workflow_session",
        dependencies=[Depends(require_resource_access("workflows", "run", "workflow_id"))],
        response_model=_SessionForkResponse,
    )
    async def _fork_workflow_session(
        workflow_id: str,
        session_id: str,
        request: Request,
        user_id: Optional[str] = None,
    ) -> _SessionForkResponse:
        """把源 workflow session 整段对话复制成独立新 session。

        仅允许终态分叉：源会话有未完成 HITL（paused / 数字员工 pending）时返回 409。
        """
        # orchestrator 未注册（id 为 None）时拒绝，避免在 workflow 身份未绑定前分叉。
        if orchestrator.id is None:
            raise HTTPException(status_code=404, detail="workflow not initialized")

        scoped_user_id = get_scoped_user_id(request) or user_id
        # 延迟 import 避免顶层循环依赖。
        from workflow.orchestration_workflow import SessionForkError

        try:
            result = await orchestrator.afork_session(
                session_id, user_id=scoped_user_id
            )
        except SessionForkError as exc:
            raise HTTPException(status_code=exc.status, detail=exc.detail) from exc
        return _SessionForkResponse(
            session_id=result.session_id,
            forked_from_session_id=result.forked_from_session_id,
            workflow_id=result.workflow_id,
            runs_copied=result.runs_copied,
            checkpoints_copied=result.checkpoints_copied,
        )

    return router
