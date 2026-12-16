"""HITL ``step_requirements`` 通用补全模块（基础设施层）。

独立于 ``bots.moderator`` 业务层：本模块只负责合并 pause context、判断当前
``step_requirements`` 是否可信、GET Agno run 取权威 ``step_requirements``、调用
:func:`agent.utils.hil_pause.save_hil_pause_context` 写 cache + DB。

背景（bug：HITL 卡片选项缺失）：``41236b0`` 在 ``drive_sse_to_channel_group`` 暂停
分支用 :func:`clear_stale_hitl_questions` 定向清掉上一轮已答问题类字段后，
``StepExecutorPaused`` 事件体通常**不带** ``step_requirements``，``save_hil_pause_context``
是 merge 语义（空值不覆盖），于是出现空窗——旧问题已清、新问题没补，发卡侧拿到只有
路由字段、没有问题字段的中间状态，渲染成 fallback 卡片（``options_labels=[]``）。

本模块把状态转换补完整：``clear stale → save route fields → reload current step_requirements``。
"""
import logging

logger = logging.getLogger(__name__)


def merge_hitl_pause_review(chat_session_or_session_id) -> tuple:
    """按统一口径合并 DB ``last_activity.review`` 与 cache ``hitl_pause_ctx:{sid}``。

    cache 中非空值优先（cache 是权威源，不被 ``/activity`` 覆盖）。

    返回 ``(chat_session | None, merged_review: dict)``。若传入的是 ``session_id``
    字符串则查 ``ChatSession``；查不到返回 ``(None, {})``。该函数只合并，不决定
    ``step_requirements`` 是否可信。
    """
    from django.core.cache import cache
    from agent.models import ChatSession

    cs = chat_session_or_session_id
    if isinstance(cs, str):
        sid = cs
        cs = ChatSession.objects.filter(session_id=sid).first()
    else:
        sid = (getattr(cs, 'session_id', '') or '') if cs is not None else ''

    review_la = {}
    if cs is not None:
        la = getattr(cs, 'last_activity', None) or {}
        review_la = la.get('review') or {}

    hitl_ctx = cache.get(f'hitl_pause_ctx:{sid}') or {} if sid else {}
    merged = dict(review_la)
    merged.update({k: v for k, v in hitl_ctx.items() if v})
    return cs, merged


def ensure_pause_step_requirements_loaded(
    session_id: str,
    *,
    force_refresh: bool = True,
    skip_if_current_answered: bool = True,
) -> bool:
    """按当前 pause context 从 Agno GET run，补全 ``step_requirements`` 到 cache + DB。

    Args:
      session_id: 会话 ID。
      force_refresh: ``True`` 时忽略「已有非空 step_requirements」的普通短路（仍受
        ``skip_if_current_answered`` 已答保护约束）。
      skip_if_current_answered: ``True`` 且合并后当前轮已答完（
        :func:`bots.lifecycle._current_step_answered`）时直接返回 False，避免 Agno
        GET 回来的旧未答快照覆盖本地已答回写、复活旧 HITL。

    Returns:
      ``True`` —— 成功写入了非空 ``step_requirements``；
      ``False`` —— 缺路由字段、当前轮已答无需刷新、GET 失败、GET 为空或写入失败。

    所有异常只 log 不抛，避免阻断 SSE 或发卡任务。权威来源是 Agno GET run，
    ``pause_user_id`` 优先用 pause context，缺失时 fallback 到
    ``ChatSession.agno_user_id``（创建时确定的持久化值，不可重算）。
    """
    if not session_id:
        return False

    import httpx
    from django.conf import settings

    from agent.utils.agno import _build_headers
    from agent.utils.hil_pause import save_hil_pause_context

    chat_session, merged = merge_hitl_pause_review(session_id)

    # 已答保护：force_refresh 也必须保留，否则 Agno GET 旧未答快照会覆盖本地已答状态。
    if skip_if_current_answered:
        try:
            from agent.utils.hitl_resume import _current_step_answered
            if _current_step_answered(merged):
                logger.info(
                    '[hitl_reqs] current step already answered, skip reload '
                    'session=%s', session_id)
                return False
        except Exception as exc:
            logger.warning(
                '[hitl_reqs] answered check failed session=%s: %s',
                session_id, exc)

    # force_refresh=False 且已有未答 step_requirements 时跳过（避免冗余 GET）。
    existing_step_reqs = merged.get('step_requirements')
    if existing_step_reqs and not force_refresh:
        return False

    pause_run_id = (merged.get('pause_run_id') or '').strip()
    if not pause_run_id:
        logger.info(
            '[hitl_reqs] no pause_run_id, skip reload session=%s', session_id)
        return False

    pause_workflow_id = (merged.get('pause_workflow_id') or '').strip()
    pause_base_url = (merged.get('pause_base_url') or '').strip()
    if not pause_base_url:
        pause_base_url = (getattr(settings, 'AGNO_BASE_URL', '') or '').rstrip('/')
    if not pause_workflow_id:
        # 与 bots/handlers/hitl_resume.py、agent/utils/agno.py 同源默认值，
        # 避免 AGNO_WORKFLOW_ID 缺失时本 helper 静默走 missing 早退而其他路径仍能工作。
        pause_workflow_id = getattr(settings, 'AGNO_WORKFLOW_ID', 'orchestrationworkflow')
    if not pause_base_url or not pause_workflow_id:
        logger.warning(
            '[hitl_reqs] missing base_url/workflow_id session=%s', session_id)
        return False

    # pause_user_id 优先用 pause context；缺失时 fallback ChatSession.agno_user_id
    # （持久化值，不可按 group/email 重算——见 CLAUDE.md ChatSession.agno_user_id 约定）。
    pause_user_id = (merged.get('pause_user_id') or '').strip()
    if not pause_user_id and chat_session is not None:
        pause_user_id = (getattr(chat_session, 'agno_user_id', '') or '').strip()

    url = f'{pause_base_url}/workflows/{pause_workflow_id}/runs/{pause_run_id}'
    params = {'session_id': session_id}
    if pause_user_id:
        params['user_id'] = pause_user_id

    try:
        resp = httpx.get(url, params=params, headers=_build_headers(), timeout=5.0)
        resp.raise_for_status()
        run_dict = resp.json()
    except Exception as exc:
        logger.warning(
            '[hitl_reqs] GET failed session=%s run=%s user=%s: %s',
            session_id, pause_run_id, pause_user_id, exc)
        return False

    step_reqs = run_dict.get('step_requirements') or []
    if not step_reqs:
        logger.info(
            '[hitl_reqs] GET returned empty step_reqs session=%s run=%s',
            session_id, pause_run_id)
        return False

    # GET 可能返回旧轮次已答数据（Agno run 记录的最终一致性延迟），如果全部
    # executor_requirements 都是 answered=true，说明是旧数据，跳过写入，
    # 避免覆盖 /activity 已写入的正确未答数据。
    logger.info('[hitl_reqs] GET step_reqs=%s session=%s run=%s',
                step_reqs, session_id, pause_run_id)
    has_unanswered = False
    found_any = False
    for req in step_reqs:
        if not isinstance(req, dict):
            continue
        for er in (req.get('executor_requirements') or []):
            if isinstance(er, dict):
                found_any = True
                te = er.get('tool_execution') or {}
                if not te.get('answered'):
                    has_unanswered = True
                    break
        if has_unanswered:
            break
    if found_any and not has_unanswered:
        logger.info(
            '[hitl_reqs] GET step_reqs all answered, skip stale data session=%s run=%s',
            session_id, pause_run_id)
        return False

    try:
        save_hil_pause_context(session_id, step_requirements=step_reqs)
        logger.info(
            '[hitl_reqs] persisted step_reqs=%d session=%s run=%s user=%s',
            len(step_reqs), session_id, pause_run_id, pause_user_id)
        return True
    except Exception as exc:
        logger.warning(
            '[hitl_reqs] persist failed session=%s: %s', session_id, exc)
        return False
