"""纯内存宿主的原子收口替身，数据库事务行为由真实数据库用例验证。"""

from copy import copy

from agno.run.base import RunStatus


async def finalize_for_session(
    session, save_run, *, run_id, session_id, status, reason, markers, user_id=None
) -> bool:
    """在假会话最新行上执行无挂起点的状态判断，再调用注入的保存入口。"""
    if session is None:
        return False
    row = next((run for run in session.runs if run.run_id == run_id), None)
    if row is None or row.status not in (
        None, RunStatus.running, RunStatus.pending
    ):
        return False
    row = copy(row)
    row.status = status
    if reason:
        row.content = reason
    row.metadata = {**markers, **(row.metadata or {})}
    await save_run(row, session_id=session_id, user_id=user_id)
    return True
