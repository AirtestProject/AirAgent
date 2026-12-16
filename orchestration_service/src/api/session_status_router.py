"""为 AgentOS 的 Sessions 分类增加单个和批量运行状态查询。"""

from agno.os import AgentOS
from agno.os.auth import get_authentication_dependency
from agno.os.middleware.user_scope import resolve_db_and_scope
from fastapi import APIRouter, Depends, FastAPI, HTTPException, Request
from pydantic import BaseModel

from db.session_run_status import query_run_statuses


class _RunKey(BaseModel):
    session_id: str
    run_id: str


class _RunStatus(BaseModel):
    status: str | None


class _RunStatusResult(_RunKey):
    status: str | None


def register_session_status_routes(app: FastAPI, agent_os: AgentOS) -> None:
    """挂载状态查询接口，沿用 AgentOS 的认证和会话归属限制。"""
    router = APIRouter(
        prefix="/sessions",
        tags=["Sessions"],
        dependencies=[Depends(get_authentication_dependency(agent_os.settings))],
    )

    @router.get("/{session_id}/runs/{run_id}/status", operation_id="get_session_run_status")
    async def get_session_run_status(
        request: Request, session_id: str, run_id: str, db_id: str | None = None,
    ) -> _RunStatus:
        """读取单个运行的状态，运行不存在时返回 404。"""
        db, user_id = await resolve_db_and_scope(request, agent_os.dbs, db_id)
        key = (session_id, run_id)
        statuses = await query_run_statuses(db, {key}, user_id)
        if key not in statuses:
            raise HTTPException(status_code=404, detail="Run not found in session")
        return _RunStatus(status=statuses[key])

    @router.post("/query-status", operation_id="query_session_run_statuses")
    async def query_session_run_statuses(
        request: Request, runs: list[_RunKey], db_id: str | None = None,
    ) -> list[_RunStatusResult]:
        """按输入顺序返回每个运行的状态，缺失项的 status 为 null。"""
        db, user_id = await resolve_db_and_scope(request, agent_os.dbs, db_id)
        keys = {(run.session_id, run.run_id) for run in runs}
        statuses = await query_run_statuses(db, keys, user_id)
        return [
            _RunStatusResult(
                session_id=run.session_id,
                run_id=run.run_id,
                status=statuses.get((run.session_id, run.run_id)),
            )
            for run in runs
        ]

    app.include_router(router)
