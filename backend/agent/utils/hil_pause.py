"""HITL 暂停上下文持久化（模块级，供 consumer 与 API trigger view 共用）。

主存：Django cache（Redis）``hitl_pause_ctx:{session_id}``，TTL 7200s——不被
Agno ``/activity`` 回调覆盖。
副存：``ChatSession.last_activity.review`` 合并——仅作可观测性，best-effort。
"""
import logging

logger = logging.getLogger(__name__)


def _is_stale_step_requirements(step_reqs, db_review: dict) -> bool:
    """merged review 中的 ``step_requirements`` 是否为上一轮残留（应丢弃、不写入 DB）。

    ``db_review`` = merge 前 DB ``ChatSession.last_activity.review`` 快照。

    Rule 1（B 分支）：``hitl_id`` 为 None 且所有 executor_requirements 的 answered=True
      → 上一轮 B 分支步骤已全部答完，不可能是当前待答数据。
    Rule 2（A 分支）：``hitl_id`` 不为 None，DB review 已有 ``user_feedback_schema`` /
      ``user_input_schema``、DB ``step_requirements`` 为 None，但 merged step_requirements
      中存在 answered=null 的条目 → A 分支真正问题在 schema 里，step_reqs 是上一轮残留。
    """
    if not step_reqs:
        return False

    hitl_id = db_review.get('hitl_id')

    if hitl_id is None:
        # Rule 1: all answered truthy → stale (previous B-branch fully answered)
        for req in step_reqs:
            if not isinstance(req, dict):
                continue
            for er in (req.get('executor_requirements') or []):
                if isinstance(er, dict) and not (er.get('tool_execution') or {}).get('answered'):
                    return False
        return True

    # Rule 2: hitl_id present, DB has schemas but no step_reqs, merged has unanswered
    if not (db_review.get('user_feedback_schema') or db_review.get('user_input_schema')):
        return False
    # if db_review.get('step_requirements') is not None:
    #     return False
    for req in step_reqs:
        if not isinstance(req, dict):
            continue
        for er in (req.get('executor_requirements') or []):
            if isinstance(er, dict) and (er.get('tool_execution') or {}).get('answered') is None:
                return True
    return False


def save_hil_pause_context(session_id: str, *,
                           hitl_id: str = '',
                           pause_run_id: str = '',
                           pause_workflow_id: str = '',
                           pause_base_url: str = '',
                           pause_user_id: str = '',
                           step_requirements: list = None,
                           confirmation_requests: list = None,
                           output_review_requests: list = None,
                           user_feedback_schema: list = None,
                           user_input_schema: list = None,
                           pause_time: str = '') -> None:
    """Persist HITL pause context so bots 主持循环 (resume_session_with_result) can resume later.

    Sync function—callers wrap with ``database_sync_to_async`` / ``sync_to_async``
    when crossing the async/sync boundary.

    ``confirmation_requests``/``output_review_requests``：Agno 的 ``requires_confirmation``/
    ``requires_output_review`` 两种 HITL 模式数据，与现有 6 字段同机制持久化。仅
    ``RemoteAgentHITLRequest``（远程子 Agent）事件体直接携带这两个字段；
    ``StepExecutorPaused``（主 Agent 本地）事件体不直接带、由 Agno 侧聚合进 ``/activity``
    review 顶层，该场景无 ``hitl_id`` 走退化 spawn、本函数取不到也无需持久化。向后兼容：
    新增可选字段，不改现有 6 字段语义。

    ``user_feedback_schema``/``user_input_schema``：子 agent 远程 HITL（A 分支，
    ``RemoteAgentHITLRequest``）事件体**直接携带顶层** ``user_feedback_schema``（选择题
    options）与 ``user_input_schema``（填空题），而事件体**不带** ``step_requirements``，
    且暂停态 GET 顶层 workflow run 也不返回 ``step_requirements``（实测 session
    7b93b2cc/be4cf448：GET 200 但顶层无 step_requirements 字段，只有 events）。渲染侧
    A 分支（``_resolve_review_branch`` / ``_resolve_wizard_schemas``）读 ``review.
    user_feedback_schema``（P3 顶层）取选项——若不落盘，选项永远缺失发空卡。故事件体到达时
    必须把这两个 schema 直接落盘，不依赖 GET 补全。
    """
    from django.core.cache import cache
    from agent.models import ChatSession

    payload = {}
    if hitl_id:
        payload['hitl_id'] = hitl_id
    if pause_run_id:
        payload['pause_run_id'] = pause_run_id
        payload['run_id'] = pause_run_id
    if pause_workflow_id:
        payload['pause_workflow_id'] = pause_workflow_id
    if pause_base_url:
        payload['pause_base_url'] = pause_base_url
    if pause_user_id:
        payload['pause_user_id'] = pause_user_id
    if step_requirements:
        payload['step_requirements'] = step_requirements
    if confirmation_requests:
        payload['confirmation_requests'] = confirmation_requests
    if output_review_requests:
        payload['output_review_requests'] = output_review_requests
    if user_feedback_schema:
        payload['user_feedback_schema'] = user_feedback_schema
    if user_input_schema:
        payload['user_input_schema'] = user_input_schema
    if pause_time:
        payload['pause_time'] = pause_time

    if not payload:
        return

    # Primary: cache — survives /activity overwrites, TTL matches max HITL session length
    try:
        cache_key = f'hitl_pause_ctx:{session_id}'
        existing = cache.get(cache_key) or {}
        existing.update(payload)
        cache.set(cache_key, existing, timeout=7200)
    except Exception as exc:
        logger.warning("[Agno][HIL] cache write failed session=%s: %s", session_id, exc)

    # Secondary: last_activity.review merge (best-effort, may be overwritten by /activity)
    try:
        # status_ts CAS：读时一并取 status_ts，写时按读到的 status_ts 条件更新。save 是
        # additive（丢一次无害，下次 pause 事件会重放合并），但与 /activity 的
        # StepExecutorPaused 聚合（step_requirements 恰来自 /activity）近似同时写同一行；
        # 若读↔写之间 /activity 已推进 status_ts，放弃本次 DB 合并、让位给更新的权威快照
        # （cache 是主存副本，无损）。clear 不套此 CAS——它是 corrective，终态丢不得。
        cs = ChatSession.objects.filter(session_id=session_id).values(
            'last_activity', 'status_ts').first()
        if cs:
            la = dict(cs['last_activity'] or {})
            review = dict(la.get("review") or {})
            logger.info("[Agno][HIL] merging pause context session=%s, review before merge=%s, payload=%s",
                        session_id, review, payload)
            if _is_stale_step_requirements(payload.get('step_requirements', []), review):
                logger.info("[Agno][HIL] skip stale step_requirements session=%s, payload=%s",
                            session_id, payload)
                payload.pop('step_requirements', None)
            review.update(payload)
            logger.info("[Agno][HIL] merging pause context session=%s, review after merge=%s",
                        session_id, review)
            la["review"] = review
            qs = ChatSession.objects.filter(session_id=session_id)
            if cs['status_ts'] is None:
                qs = qs.filter(status_ts__isnull=True)
            else:
                qs = qs.filter(status_ts=cs['status_ts'])
            qs.update(last_activity=la)
    except Exception as exc:
        logger.warning("[Agno][HIL] last_activity merge failed session=%s: %s", session_id, exc)

    logger.info(
        "[Agno][HIL] saved pause context session=%s hitl_id=%r "
        "pause_run_id=%r step_reqs=%d",
        session_id, hitl_id, pause_run_id,
        len(step_requirements) if step_requirements else 0,
    )


def clear_hil_pause_context(session_id: str) -> None:
    """Clear HITL pause context from cache and ``last_activity.review``.

    ``save_hil_pause_context`` keeps a secondary DB copy for observability and
    cache-loss fallback. Once the moderator run completes, that copy must no
    longer be treated as an active pause; otherwise done→reopen can resurrect
    stale ``pause_run_id`` / ``step_requirements`` from an old completed run.
    """
    from django.core.cache import cache
    from agent.models import ChatSession

    fields = (
        'hitl_id', 'pause_run_id', 'pause_workflow_id', 'pause_base_url',
        'pause_user_id', 'step_requirements',
        'confirmation_requests', 'output_review_requests',
        'user_feedback_schema', 'user_input_schema',
    )

    try:
        cache.delete(f'hitl_pause_ctx:{session_id}')
    except Exception as exc:
        logger.warning("[Agno][HIL] cache delete failed session=%s: %s", session_id, exc)

    try:
        cs = ChatSession.objects.filter(session_id=session_id).first()
        if cs:
            la = dict(cs.last_activity or {})
            review = dict(la.get("review") or {})
            # 守卫：仅当 review 里确有 HITL 字段才写 DB。终态事件每个 flow（web/moderator/
            # IM 接入层 / 知识库 / 回调）都会到，绝大多数会话 review 无 HITL 字段——
            # 无条件 read→update 既浪费 SELECT+UPDATE，又放大与 /activity 终态回调的丢更新
            # 竞态窗口（update 不过滤 status_ts、不比较新旧）。有字段残留才落写，把窗口缩到
            # 「确实存在 HITL 字段」的少数场景。cache delete 保持无条件（幂等且便宜）。
            if any(k in review for k in fields):
                for key in fields:
                    review.pop(key, None)
                la["review"] = review
                ChatSession.objects.filter(session_id=session_id).update(last_activity=la)
    except Exception as exc:
        logger.warning("[Agno][HIL] last_activity clear failed session=%s: %s", session_id, exc)

    logger.info("[Agno][HIL] cleared pause context session=%s", session_id)


def clear_stale_hitl_questions(session_id: str) -> None:
    """定向清除 HITL pause context 里的「问题类字段」，保留 owner/路由字段。

    与 :func:`clear_hil_pause_context` 的区别：后者全量清 10 个字段（含
    ``pause_user_id``/``pause_base_url``/``pause_run_id``/``pause_workflow_id``），
    而本函数只移除五个「问题类字段」——
    ``step_requirements``/``confirmation_requests``/``output_review_requests``/
    ``user_feedback_schema``/``user_input_schema``，**保留** owner/路由字段。

    用途（第二轮 HITL 回归修复）：``save_hil_pause_context`` 是 merge 语义（空值不覆盖），
    第二轮 ``StepExecutorPaused`` 事件体不带 ``step_requirements``，导致第一轮**已答的**
    step_requirements 残留在 cache，使 ``_current_step_answered`` 短路误命中（第二轮
    ``_ensure_step_requirements_loaded`` force_refresh 不 GET、``_extract_hitl_questions``
    返回 []）。在 agno.py 检测到新一轮 pause、save 之前调本函数清掉 stale 问题类字段，
    让 force_refresh 正常 GET Agno 拿第二轮权威 step_reqs。

    为何不全量 ``clear_hil_pause_context``：``drive_sse_to_channel_group`` 的 save 不重写
    ``pause_user_id``/``pause_base_url``，全量清会让 ``_ensure_step_requirements_loaded``
    的 GET run 因缺 user_id（run owner 不匹配）404。定向清除规避此风险。

    失败仅记日志不抛（与 ``clear_hil_pause_context`` 一致）。
    """
    from django.core.cache import cache
    from agent.models import ChatSession

    fields = ('step_requirements', 'confirmation_requests', 'output_review_requests',
              'user_feedback_schema', 'user_input_schema')

    try:
        cache_key = f'hitl_pause_ctx:{session_id}'
        existing = cache.get(cache_key) or {}
        if any(k in existing for k in fields):
            for k in fields:
                existing.pop(k, None)
            cache.set(cache_key, existing, timeout=7200)
    except Exception as exc:
        logger.warning("[Agno][HIL] stale questions cache clear failed session=%s: %s",
                       session_id, exc)

    try:
        cs = ChatSession.objects.filter(session_id=session_id).first()
        if cs:
            la = dict(cs.last_activity or {})
            review = dict(la.get("review") or {})
            if any(k in review for k in fields):
                for k in fields:
                    review.pop(k, None)
                la["review"] = review
                ChatSession.objects.filter(session_id=session_id).update(last_activity=la)
    except Exception as exc:
        logger.warning("[Agno][HIL] stale questions last_activity clear failed session=%s: %s",
                       session_id, exc)

    logger.info("[Agno][HIL] cleared stale hitl questions session=%s", session_id)


def drop_stale_hitl_id(session_id: str, expect: str = '') -> None:
    """定向删除 HITL pause context 里的 ``hitl_id``（cache + last_activity.review 双清）。

    与 :func:`clear_stale_hitl_questions` 同思路的定向清理，但对象是路由字段
    ``hitl_id``——它标识「哪一次暂停」，**作答即消费**：A 分支（``RemoteAgentHITLRequest``）
    的 hitl_id 经 ``POST /api/hitl/resume`` 提交后没有任何作答路径清它（save 是 merge
    语义、空值不覆盖；``clear_hil_pause_context`` 只在超时路径调）。残留后果（2026-09-23
    现场 session 8e666101）：同 run 下轮 B 分支暂停（事件无 hitl_id）发卡时
    ``_resolve_pause_key`` 优先级 1 命中旧值 → ``_try_mark_card_sent`` 对上轮同
    key+scope 占位命中 → 新卡被 ``skip HITL card (dedup hit)`` 静默吞掉；群文本作答亦
    被 ``submit_hitl_answer`` 误路由到已消费的 hitl_id。

    ``expect`` 非空时仅当现有值与它相等才删（作答侧外科手术式用法：作答即消费，目标
    就是被答的那个 id；不相等说明缓存属别的轮次，不越权代清）；为空时无条件删。发卡侧
    以空 expect 调用前，调用点须先过双条件把关（权威 ``pause_data`` 无 hitl_id **且**
    缓存残留 id 的卡已非 pending，见 lifecycle ``_send_hitl_review_card_or_fallback``
    步骤 1.2——「本轮解析无 hitl_id」本身推不出「缓存 id 已被作答」，防误删活跃 A 轮）。
    **保留其余字段**：问题类字段（``user_feedback_schema`` 等）不归本函数管——merge 是
    空值不覆盖，现场实测残留 schema 不会被下轮 save 自动覆盖，发卡侧调用点须配套
    :func:`clear_stale_hitl_questions`；``pause_run_id`` / ``pause_base_url`` /
    ``pause_user_id`` 继续服务 GET run 兜底与 ``_resolve_pause_key`` 的 content_hash 回退。

    失败仅记日志不抛（与 clear 家族同口径）。
    """
    from django.core.cache import cache
    from agent.models import ChatSession

    expect = (expect or '').strip()
    dropped = False

    try:
        cache_key = f'hitl_pause_ctx:{session_id}'
        existing = cache.get(cache_key) or {}
        cached_id = (existing.get('hitl_id') or '').strip()
        if cached_id and (not expect or cached_id == expect):
            existing.pop('hitl_id', None)
            cache.set(cache_key, existing, timeout=7200)
            dropped = True
    except Exception as exc:
        logger.warning("[Agno][HIL] stale hitl_id cache drop failed session=%s: %s",
                       session_id, exc)

    try:
        cs = ChatSession.objects.filter(session_id=session_id).first()
        if cs:
            la = dict(cs.last_activity or {})
            review = dict(la.get("review") or {})
            review_id = (review.get('hitl_id') or '').strip()
            if review_id and (not expect or review_id == expect):
                review.pop('hitl_id', None)
                la["review"] = review
                ChatSession.objects.filter(session_id=session_id).update(last_activity=la)
                dropped = True
    except Exception as exc:
        logger.warning("[Agno][HIL] stale hitl_id last_activity drop failed session=%s: %s",
                       session_id, exc)

    logger.info("[Agno][HIL] dropped stale hitl_id session=%s expect=%r dropped=%s",
                session_id, expect, dropped)


def resolve_pause_key(session) -> str:
    """计算当前 HITL 暂停的去重指纹（跨路径统一口径，openspec hitl-card-cross-path-dedup）。

    三条自动发卡路径（``notify_session_review`` / ``_send_hitl_card_to_group`` /
    IM 接入层 ``_on_pause``）发卡前须用**同一** pause_key 调
    ``_try_mark_card_sent``，否则跨路径去重对不上。算法实现位于 ``bots/lifecycle.py``
    的 ``_resolve_pause_key``（优先级：hitl_id > pause_run_id:content_hash > pause_run_id），
    本函数为公共入口、运行时 lazy import bots 避免顶层循环依赖（spec D1a：抽公共成本高时
    的运行时解析方案，集中调用点于 ``agent.utils.hil_pause``，IM 接入层 / 核心不直接依赖
    bots）。

    Args:
        session: ``ChatSession`` 实例（需有 ``session_id`` / ``last_activity``）。

    Returns:
        pause_key 字符串（空表示无法计算指纹，占位不拦截）。
    """
    try:
        from agent.utils.hitl_resume import _resolve_pause_key
        return _resolve_pause_key(session)
    except Exception as exc:
        logger.warning("[Agno][HIL] resolve_pause_key failed session=%s: %s",
                       getattr(session, 'session_id', ''), exc)
        return ''
