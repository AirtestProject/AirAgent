"""ChatSession 状态兜底：回源主 agent 查询 run 状态。

会话状态依赖主 agent 的 /activity 上报；上报丢失时 review 会永久卡住。
每 30 分钟扫「30 分钟~7 天无更新」的 review 会话，用 ``last_activity.review``
里的 run_id（pause_run_id 或最近一条 step_requirements）批量查询主 agent
状态接口并纠正。Beat 注册见 ``manage.py setup_session_status_periodic_task``。
"""
import logging
from datetime import timedelta

from celery import shared_task
from django.db import close_old_connections
from django.utils import timezone

from agent.models import ChatSession

logger = logging.getLogger(__name__)

_SESSION_STATUS_RECONCILE_LIMIT = 500
_REVIEW_QUIET_MINUTES = 30
_REVIEW_LOOKBACK_DAYS = 7
_QUERY_BATCH_SIZE = 50

_RUN_TO_SESSION_STATUS = {
    'completed': 'completed',
    'error': 'failed',
    'failed': 'failed',
    'cancelled': 'cancelled',   # 非用户主动取消按平台既有口径记 timeout
    'running': 'running',
    'pending': 'running',
    'in_progress': 'running',
    # paused / review 不做处理：仍在等待人工
}


def _session_status_from_run_status(run_status: str) -> str:
    """主 agent run status（小写）→ ChatSession.status；未定态/未知返回 ''（不改）。"""
    return _RUN_TO_SESSION_STATUS.get((run_status or '').strip().lower(), '')


def _review_run_id(session) -> str:
    """从 /activity 落库的 ``last_activity.review`` 取本轮 HITL 的 run_id。

    SSE 暂停链路写 ``pause_run_id``/``run_id``（hil_pause.save_hil_pause_context），
    优先取它（顶层 workflow run）；无 SSE 客户端的会话（celery/workflow 触发，
    review 只有 /activity 聚合的 ``step_requirements``）回退到最新一条 step 的
    ``run_id``，与原 IM 卡片回调的解析口径一致。
    """
    from agent.utils.hitl_resume import _pick_latest_step_requirement

    review = (session.last_activity or {}).get('review') or {}
    run_id = (review.get('pause_run_id') or review.get('run_id') or '').strip()
    if run_id:
        return run_id
    latest = _pick_latest_step_requirement(review.get('step_requirements') or [])
    return str(latest.get('run_id') or '').strip()


@shared_task(bind=True, ignore_result=True,
             name='agent.tasks.reconcile_stale_session_status')
def reconcile_stale_session_status(self) -> str:
    """兜底回源主 agent 的 run 状态，纠正 /activity 上报丢失的 review 会话。

    只查 ``last_activity.review`` 里记录的 run_id：它就是本轮暂停的 run，
    不再从 SessionFunction 猜，避免多轮/多 run 时串状态。
    批量接口失败时整批跳过等下轮。写回复用 update_session_activity，
    保留 WS/通知副作用。
    """
    from agent.utils.agno import query_run_statuses
    from agent.utils.session_view_helper import update_session_activity

    close_old_connections()
    now = timezone.now()
    sessions = list(
        ChatSession.objects.filter(
            status='review', deleted=False,
            updated_at__gte=now - timedelta(days=_REVIEW_LOOKBACK_DAYS),
            updated_at__lte=now - timedelta(minutes=_REVIEW_QUIET_MINUTES),
        ).only('session_id', 'status', 'last_activity').order_by('updated_at')[
            :_SESSION_STATUS_RECONCILE_LIMIT]
    )
    if not sessions:
        return 'scanned=0 updated=0'

    targets = []
    for session in sessions:
        run_id = _review_run_id(session)
        if run_id:
            targets.append((session.session_id, run_id))

    status_map = {}
    for i in range(0, len(targets), _QUERY_BATCH_SIZE):
        chunk = targets[i:i + _QUERY_BATCH_SIZE]
        result = query_run_statuses(chunk)
        if result is None:
            logger.warning('[session-status-reconcile] batch query failed, skip chunk=%d',
                           len(chunk))
            continue
        status_map.update(result)

    updated = 0
    for session in sessions:
        run_id = _review_run_id(session)
        pair = (session.session_id, run_id)
        run_status = status_map.get(pair) if run_id else ''
        new_status = _session_status_from_run_status(run_status)
        if not new_status or new_status == session.status:
            continue
        try:
            # ponytail: ts=None 不做 CAS，迟到的 /activity 回调可能短暂覆盖回 review；
            # 下一轮扫描会再次纠正（自愈），故不引入额外优先级机制。
            code, _ = update_session_activity(
                session.session_id, new_status, None, None,
                reason='stale status fallback')
            if code == 200:
                updated += 1
            logger.info('[session-status-reconcile] session=%s run_id=%s run_status=%s -> %s',
                        session.session_id, run_id, run_status, new_status)
        except Exception as exc:
            logger.warning('[session-status-reconcile] failed session=%s: %s',
                           session.session_id, exc, exc_info=True)

    logger.info('[session-status-reconcile] scanned=%d queried=%d updated=%d',
                len(sessions), len(targets), updated)
    return f'scanned={len(sessions)} queried={len(targets)} updated={updated}'
