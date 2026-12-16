import asyncio
import copy
import logging
import json
import os
import time
from datetime import timedelta
from celery import shared_task
from django.conf import settings
from django.db import close_old_connections, transaction
from django.db.models import Q
from django.utils import timezone
from agent.models import ChatSession, DailySessionPeak, DeviceSession, DigitalWorker, DigitalWorkerMonitorConfig, HitlTimeoutConfig
from agent.serializers import ChatSessionSerializer
from agent.serializers import ChatSessionSerializer
from agent.services.agno_trigger_service import TriggerParams, trigger_agno_task
from agent.utils import session_commons
from agent.utils import signing
from agent.utils.common import match_hitl_config
from agent.utils.dw_monitor_dispatch import send_offline_alert
from django.test import RequestFactory
from api.models import AdminUser
from django.contrib.auth import get_user_model
import zoneinfo

from api.platforms.internal import InternalIntegrationUnavailable, occupy_devices_on_dk


logger = logging.getLogger(__name__)


@shared_task(bind=True, ignore_result=True,
             name='agent.tasks.handle_hitl_timeout_activity',)
def handle_hitl_timeout_activity(self, session_id: str, old_status, new_status):
    """activity 上报 reason='hitl timeout'：委托 IM 生命周期扩展（E5）。

    卡片状态回写、wizard 缓存清理、主持群复位与超时卡片均属 IM 域；核心只在
    扩展未注册时跳过并记日志，不伪报处理成功。
    """
    close_old_connections()
    if old_status == new_status:
        return
    from agent import extensions
    from agent.extensions import SLOT_HITL_LIFECYCLE
    provider = extensions.get(SLOT_HITL_LIFECYCLE)
    if provider is None:
        logger.info('[handle_hitl_timeout_activity] IM 渠道未启用，跳过 session=%s',
                    session_id)
        return
    try:
        provider.on_hitl_timeout_activity(
            session_id=session_id, old_status=old_status,
            new_status=new_status)
    except Exception as exc:
        logger.warning('[handle_hitl_timeout_activity] failed session_id=%s: %s',
                       session_id, exc)



# ── Redmine 工单 enrichment ────────────────────────────────────────────────────


def _extract_issue_member(person, field_name: str) -> dict | None:
    """从人员节点提取单个 member（``{email, name, field}``）。

    ``field_name`` 为该人员关联的工单字段中文名（如「指派给」「创建者」「策划」），
    作为 ``field`` 写入返回结构，让用户看到该人员来自哪个字段。

    person 可为 dict（含 mail/email + name）或字符串。无邮箱返回 None。
    结构防御式：真实 Redmine 响应路径以 ``mail`` 为主，兼容 ``email``。

    姓名取值顺序：``name`` → ``firstname`` → ``lastname``。Redmine 主字段
    （assigned_to/author）响应带 ``name``；但 user 类型的自定义字段 value 里的人员
    节点**不带 ``name``**，姓名拆成 ``firstname``（中文，如「张三」）与 ``lastname``
    （拼音，如「zhangsan」）。优先取 ``firstname`` 作为展示名，其为空时再回退 ``lastname``。
    """
    if not person:
        return None
    if isinstance(person, dict):
        email = person.get('mail') or person.get('email') or ''
        name = person.get('name') or person.get('firstname') or person.get('lastname') or ''
    else:
        # 字符串形式：视为邮箱
        email = str(person).strip()
        name = ''
    email = (email or '').strip()
    if not email:
        return None
    return {'email': email, 'name': name, 'field': field_name}


# assigned_to / author 两个主字段对应的中文名（Redmine 主字段响应不带字段名元信息，
# 自定义字段则有 cf["name"]）。硬编码通用友好名供前端直接展示。
_PRINCIPAL_FIELD_NAMES = {
    'assigned_to': '指派给',
    'author': '创建者',
}


def _extract_issue_members(issue: dict) -> list:
    """从 issue dict 提取关联人员，结构 ``[{email, name, field}]``。

    提取范围：
    - 主字段 ``assigned_to``（field='指派给'）与 ``author``（field='创建者'）。
    - ``issue.custom_fields`` 中所有 ``field_format == "user"`` 的自定义字段，按其
      ``value`` 列表逐项取 ``item["user"]`` 提取，``field`` 取该字段的 ``name``。

    不去重：同一 email 出现在多个字段时各保留一条（每条带不同 field），让用户看到
    每个字段关联了哪些人；拉群侧在底层 IM 开放平台客户端按 email 去重。

    防御式：custom_fields 非 list、value 非 list、列表项非含 ``user`` 键的 dict、
    人员无邮箱 → 跳过该人员，不抛异常，其它正常人员仍被提取。
    """
    members = []
    issue = issue or {}

    # 主字段
    for field, field_name in _PRINCIPAL_FIELD_NAMES.items():
        person = issue.get(field)
        member = _extract_issue_member(person, field_name)
        if member:
            members.append(member)

    # 自定义字段中 user 类型
    custom_fields = issue.get('custom_fields')
    if isinstance(custom_fields, list):
        for cf in custom_fields:
            if not isinstance(cf, dict):
                continue
            if cf.get('field_format') != 'user':
                continue
            field_name = cf.get('name') or ''
            value = cf.get('value')
            if not isinstance(value, list):
                continue
            for item in value:
                if not isinstance(item, dict):
                    continue
                user = item.get('user')
                if not isinstance(user, dict):
                    continue
                member = _extract_issue_member(user, field_name)
                if member:
                    members.append(member)
    return members


def _fetch_and_parse_issue(host: str, project: str, issue_id: str) -> tuple:
    """调用 RedmineApi 拉取工单并解析为 ``(ok, title, members, error, extra)``。

    将「调 RedmineApi → 解析 issue 层级 → 提取 title → 提取 members」封装为可复用函数，
    供异步 enrichment Celery 任务与同步 refresh 视图共用，避免逻辑双份漂移。

    显式传 ``cache=False`` 绕过 ``RedmineApi.api_request`` 的 24h GET 缓存：
    enrichment 与 refresh 都需要当次最新结果，否则 refresh「强制刷新」会读到旧缓存。

    返回：
    - 成功：``(True, title, members, '', extra)``
      extra = {'root_id': str, 'version': str, 'version_id': str}
    - 业务错误：``(False, '', [], error_msg, {})``（单号不存在/无权限/网络错误经 RedmineApi
      内部 3 次重试仍失败，由调用方决定如何回填 ticket 状态）
    """
    from api.platforms.internal import RedmineApi

    api = RedmineApi(host, project=project)
    success, data = api.api_request('issue', 'get', issue_id=issue_id, cache=False)
    if not success:
        err_msg = str(data)[:500] if data else 'unknown redmine error'
        return False, '', [], err_msg, {}

    # 解析 issue 详情：data 形如 {'success': True, 'data': {'issue': {...}}}
    # 兼容 data.data.issue 与 data.data 两种层级
    issue = {}
    if isinstance(data, dict):
        inner = data.get('data') or {}
        if isinstance(inner, dict):
            issue = inner.get('issue') or inner or {}

    # Redmine 网关对「单号不存在/无权限」等业务错误，外层仍返回 success=True、
    # redmine_code=200，但内层 data.data.res_msg.status 非 200（如 404）且
    # data.data.data 为 None。仅查外层 success 会误判为成功，把 ticket 错误标记为
    # enriched（title 空、members 空、无 error）。此处识别该嵌套业务错误并按失败返回，
    # 让调用方正确置 failed（对齐 spec「同步刷新遇 Redmine 业务错误→failed」「enrichment
    # 失败记录错误」）。
    if isinstance(data, dict):
        inner = data.get('data') or {}
        if isinstance(inner, dict):
            res_msg = inner.get('res_msg') or {}
            res_status = res_msg.get('status') if isinstance(res_msg, dict) else None
            # res_msg.status 非 200 → 业务错误（404 单号不存在 / 403 无权限等）
            # 或 data.data.data 显式为 None（无 issue 内容）且无 issue 字段 → 业务错误
            if (res_status is not None and res_status != 200) or (
                    inner.get('data') is None and 'issue' not in inner and 'subject' not in inner):
                err_msg = str(data)[:500]
                return False, '', [], err_msg, {}

    # subject：兼容 {'value': '...'} 与纯字符串
    subj = issue.get('subject')
    if isinstance(subj, dict):
        title = subj.get('value', '') or ''
    else:
        title = subj or ''
    title = str(title).strip()[:255]

    members = _extract_issue_members(issue)

    # 提取 root_id、fixed_version
    root_id = str(issue.get('root_id', '') or '')
    fixed_version = issue.get('fixed_version') or {}
    version = ''
    version_id = ''
    if isinstance(fixed_version, dict):
        version = str(fixed_version.get('name', '') or '')
        version_id = str(fixed_version.get('id', '') or '')

    extra = {'root_id': root_id, 'version': version, 'version_id': version_id}
    return True, title, members, '', extra


@shared_task(bind=True, ignore_result=True, max_retries=2, default_retry_delay=30,
             name='agent.tasks.enrich_session_redmine_ticket')
def enrich_session_redmine_ticket(self, ticket_id: int) -> None:
    """异步拉取 Redmine 工单详情，回填 ``SessionRedmineTicket`` 的 title 与 members。

    由捕获 helper 在新建 ticket 后 ``.delay(ticket_id)`` 派发。host 解析优先取会话所属
    Group 的 ``Redmine`` 配置，回退 URL 自带 host；两者均经 ``normalize_redmine_host``。
    token 统一 ``settings.REDMINE_TOKEN``，project 取 Group 配置（可空）。

    重试策略（对齐 design D3）：
    - 业务错误（``success=False`` 非 5xx，如单号不存在/无权限）：置 ``failed`` 不重试。
    - 瞬时异常（网络等未捕获异常）：有限 Celery 重试（≤2 次）。
    """
    close_old_connections()
    from agent.models import SessionRedmineTicket
    from agent.utils.redmine_capture import normalize_redmine_host
    from api.models import Redmine

    try:
        ticket = (
            SessionRedmineTicket.objects
            .select_related('session__group__redmine')
            .filter(id=ticket_id)
            .first()
        )
        if ticket is None:
            logger.info('[RedmineEnrich] ticket_id=%s not found, skip', ticket_id)
            return

        # host 解析：优先 Group 配置，回退 URL 自带 host
        group_redmine = None
        try:
            group_redmine = getattr(ticket.session.group, 'redmine', None)
        except Exception:
            group_redmine = None

        host = ''
        project = ''
        if group_redmine and group_redmine.host:
            host = normalize_redmine_host(group_redmine.host)
            project = group_redmine.project or ''
        if not host:
            host = normalize_redmine_host(ticket.host)
        if not host:
            # 无可用 host，无法调用 Redmine
            ticket.enrichment_status = SessionRedmineTicket.ENRICHMENT_FAILED
            ticket.enrichment_error = 'no redmine host available'
            ticket.save(update_fields=['enrichment_status', 'enrichment_error', 'updated_at'])
            logger.warning('[RedmineEnrich] ticket_id=%s no host, skip', ticket_id)
            return

        # 复用解析函数（内部已传 cache=False，绕过 24h 缓存）
        try:
            ok, title, members, err_msg, extra = _fetch_and_parse_issue(host, project, ticket.issue_id)
        except InternalIntegrationUnavailable as exc:
            ok, err_msg = False, str(exc)

        if not ok:
            # 业务错误（RedmineApi 内部已对 5xx/网络错误重试 3 次，此处 success=False
            # 多为单号不存在/无权限等业务错误）：置 failed 不重试
            ticket.enrichment_status = SessionRedmineTicket.ENRICHMENT_FAILED
            ticket.enrichment_error = err_msg
            ticket.save(update_fields=['enrichment_status', 'enrichment_error', 'updated_at'])
            logger.warning(
                '[RedmineEnrich] ticket_id=%s business error: %s', ticket_id, err_msg)
            return

        ticket.title = title
        ticket.members = members
        ticket.root_id = extra.get('root_id', '')
        ticket.version = extra.get('version', '')
        ticket.version_id = extra.get('version_id', '')
        ticket.enrichment_status = SessionRedmineTicket.ENRICHMENT_ENRICHED
        ticket.enrichment_error = ''
        ticket.save(update_fields=['title', 'members', 'root_id', 'version', 'version_id',
                                   'enrichment_status', 'enrichment_error', 'updated_at'])
        logger.info(
            '[RedmineEnrich] ticket_id=%s enriched: title=%r, members=%d',
            ticket_id, title[:40], len(members))

    except Exception as exc:
        # 瞬时异常：有限 Celery 重试（≤2 次），仍失败则置 failed
        retries = self.request.retries if hasattr(self, 'request') else 0
        max_retries = getattr(self, 'max_retries', 2) or 0
        if retries < max_retries:
            logger.warning(
                '[RedmineEnrich] ticket_id=%s transient error (retry %d/%d): %s',
                ticket_id, retries + 1, max_retries, exc)
            raise self.retry(exc=exc)
        logger.error(
            '[RedmineEnrich] ticket_id=%s failed after retries: %s',
            ticket_id, exc, exc_info=True)
        try:
            ticket = SessionRedmineTicket.objects.filter(id=ticket_id).first()
            if ticket:
                ticket.enrichment_status = SessionRedmineTicket.ENRICHMENT_FAILED
                ticket.enrichment_error = str(exc)[:500]
                ticket.save(update_fields=['enrichment_status', 'enrichment_error', 'updated_at'])
        except Exception:
            pass
    finally:
        close_old_connections()


# ── HITL Review IM 通知 ────────────────────────────────────────────────────


def _heal_hitl_cache_if_diverged(chat_session) -> None:
    """hitl_id 分叉治愈：DB review 与缓存 hitl_id 均非空且不等时，用 DB review 治愈缓存。

    与 render 侧 tie-breaker 同口径（落点 1）。分叉说明缓存滞后（新暂停只经 ``/activity``
    写 DB、缓存没跟上）。这里在发卡前用 DB review 的权威字段（hitl_id / step_requirements /
    schema）调 :func:`save_hil_pause_context` 治愈缓存——merge 语义、只更新非空字段，路由字段
    （``pause_run_id``/``pause_user_id``/``pause_base_url``）原样保留，不踩「路由字段被清空」
    的坑。治愈后 reconnect 主动推送（读缓存）不再推旧值。
    """
    if chat_session is None:
        return
    try:
        from django.core.cache import cache
        from agent.utils.hil_pause import save_hil_pause_context

        sid = (getattr(chat_session, 'session_id', '') or '').strip()
        if not sid:
            return
        review_la = ((getattr(chat_session, 'last_activity', None) or {}).get('review') or {})
        db_hitl_id = (review_la.get('hitl_id') or '').strip()
        if not db_hitl_id:
            return
        hitl_ctx = cache.get(f'hitl_pause_ctx:{sid}') or {}
        cache_hitl_id = (hitl_ctx.get('hitl_id') or '').strip()
        if not cache_hitl_id or cache_hitl_id == db_hitl_id:
            return

        # 分叉：用 DB review 治愈缓存。save 是 merge 语义，只写非空字段。
        save_hil_pause_context(
            sid,
            hitl_id=db_hitl_id,
            step_requirements=review_la.get('step_requirements'),
            confirmation_requests=review_la.get('confirmation_requests'),
            output_review_requests=review_la.get('output_review_requests'),
            user_feedback_schema=review_la.get('user_feedback_schema'),
            user_input_schema=review_la.get('user_input_schema'),
        )
        logger.info(
            '[notify_session_review] heal hitl cache divergence session_id=%s '
            'db_hitl_id=%r cache_hitl_id=%r', sid, db_hitl_id, cache_hitl_id)
    except Exception as exc:
        logger.warning(
            '[notify_session_review] heal hitl cache divergence failed session_id=%s: %s',
            getattr(chat_session, 'session_id', ''), exc)


def _ensure_step_requirements_for_card(chat_session) -> None:
    """发 HITL Review 卡片前，若缺当前轮问题或问题疑似 stale，则补一次。

    关键增强：不能把「非空 ``step_requirements``」无条件视为可信——在 review 状态下，
    已答 ``step_requirements`` 大概率是上一轮残留 stale 数据（cache 已清但 DB 被
    ``/activity`` 复活的边界）。已答 stale 必须按当前 ``pause_run_id`` 重新 GET。

    权威来源是 Agno GET run。不做短轮询、不等待前端 fetch。常见路径（写入侧已补全且
    当前轮未答）零额外 GET。失败仅 log 不抛——失败时仍按现状发 fallback 或已有数据
    卡片，不能阻断通知。
    """
    if chat_session is None:
        return
    try:
        from agent.utils.hitl_requirements import (
            ensure_pause_step_requirements_loaded, merge_hitl_pause_review)
        from agent.utils.hitl_resume import _current_step_answered

        # 落点 2：发卡前先治愈 hitl_id 分叉缓存（DB 权威字段回写缓存），使随后渲染/重连
        # 读到的都是新 hitl。merge 语义，失败仅 log 不阻断。
        _heal_hitl_cache_if_diverged(chat_session)

        _, merged = merge_hitl_pause_review(chat_session)
        pause_run_id = (merged.get('pause_run_id') or '').strip()
        if not pause_run_id:
            # 无路由字段，无可补全目标，直接返回。
            return

        step_reqs = merged.get('step_requirements')
        if step_reqs and not _current_step_answered(merged):
            # 已有未答当前轮问题，直接返回，不 GET。
            return

        # 缺 step_requirements，或 step_requirements 已答疑似 stale → 尝试按当前
        # pause_run_id 重新 GET。已答 stale 场景下本地已答状态来自上一轮 DB 残留，当前
        # pause_run_id 已是新轮，故传 skip_if_current_answered=False 允许按当前 run 重取
        # （GET 响应即当前轮权威数据）。仅当 GET 失败/为空时才保留现状降级发卡。
        sid = (getattr(chat_session, 'session_id', '') or '')
        ok = ensure_pause_step_requirements_loaded(
            sid, force_refresh=True, skip_if_current_answered=False)

        if ok:
            # 刷新内存中的 chat_session.last_activity，确保随后
            # send_hitl_review_card(chat_session, receiver) 渲染时读到最新 DB/cache。
            try:
                refreshed = ChatSession.objects.filter(
                    session_id=sid).only('last_activity').first()
                if refreshed is not None:
                    chat_session.last_activity = refreshed.last_activity
            except Exception as exc:
                logger.warning(
                    '[notify_session_review] refresh last_activity failed '
                    'session_id=%s: %s', sid, exc)
    except Exception as exc:
        logger.warning(
            '[notify_session_review] ensure step_reqs for card failed '
            'session_id=%s: %s',
            getattr(chat_session, 'session_id', ''), exc)


def _has_active_moderator_group(session_id: str) -> bool:
    """该 session 是否有 active + moderator_enabled 的主持群（主持群守卫）。

    判定口径镜像 IM 接入层 ``_is_moderator_session``（status=active + moderator_enabled=True）：
    此类群由 moderator 循环 on_new_pause → post_moderator_question → _send_hitl_card_to_group
    独占发群卡，notify_session_review 不应再发 P2P 个人卡（也不占跨路径去重位，防群卡被
    dedup 压掉回退富文本）。moderator_enabled=False 的历史群不命中——moderator 循环不跑、
    群卡无人发，P2P 保留不丢卡。

    lazy import 避免 agent→bots 顶层循环依赖（同文件 handle_hitl_timeout_activity 先例）；
    查询异常按 False 处理（fail-safe：P2P 照发，不丢卡）。
    """
    from agent import extensions
    from agent.extensions import SLOT_HITL_LIFECYCLE
    provider = extensions.get(SLOT_HITL_LIFECYCLE)
    if provider is None:
        return False
    try:
        return provider.has_active_moderator_group(session_id=session_id)
    except Exception as exc:
        logger.warning('[notify_session_review] moderator group lookup failed session=%s: %s',
                       session_id, exc)
        return False


@shared_task(bind=True, ignore_result=True,
             name='agent.tasks.notify_session_review',)
def notify_session_review(self, session_id: str, trigger, group_name: str) -> None:
    """ChatSession 进入 review 状态时，通过 IM Blitz Card 通知发起人。

    由 ``/activity`` view 在 ``new_status == 'review'``（旧状态非 review、非
    ``external_execution``）时投递 ``notify_session_review.delay(...)``。
    任何异常均被吞下，不影响 Celery worker 与主流程。
    """
    
    try:
        chat_session = (ChatSession.objects
                        .select_related('user', 'group')
                        .filter(session_id=session_id)
                        .first())
        if chat_session is None:
            logger.info(
                f'[notify_session_review] ChatSession not found, session_id={session_id}'
            )
            return
        
        # 主持群守卫：session 有 active + moderator_enabled 的主持群时，HITL 卡由
        # 主持群路径独占（on_new_pause → post_moderator_question → _send_hitl_card_to_group
        # 发群卡），本任务不发 P2P 个人卡、也不占跨路径去重位——否则本路径先占位会让主持群
        # 路径 dedup hit 回退富文本，群里收不到卡。webhook 推送与 hitl_timeout 调度在守卫
        # 之外照常执行（本守卫只包住发卡块）。
        from agent import extensions
        from agent.extensions import SLOT_NOTIFICATION
        _notifier = extensions.get(SLOT_NOTIFICATION)
        if (getattr(settings, 'IM_CARD_NOTIFY_ENABLED', True)
                and _notifier is not None
                and not _has_active_moderator_group(session_id)):
            if trigger == 'manual':
                user = chat_session.user
                receiver = [user.username] if user else []
            else:
                receiver = list(chat_session.notifier or [])
                # 始终合并 notify_config.targets 中的 IM 用户/群/related_person/task_creator 目标
                nc = chat_session.notify_config or {}
                if 'on_hitl' in (nc.get('events') or []):
                    for t in (nc.get('targets') or []):
                        tt = t.get('target_type')
                        tid = (t.get('target_id') or '').strip()
                        if tt in ('im_user', 'im_group') and tid:
                            receiver.append(tid)
                        elif tt == 'related_person':
                            receiver.extend(chat_session.notifier or [])
                        elif tt == 'task_creator' and chat_session.user:
                            receiver.append(
                                chat_session.user.email or chat_session.user.username)
                # 去重保序
                seen = set()
                receiver = [r for r in receiver if r and not (r in seen or seen.add(r))]

            if receiver:
                _ensure_step_requirements_for_card(chat_session)
                # 个人路径（P2P）不走 wizard：只有群聊主持路径
                # 启用一题一卡 wizard，个人路径保持现状（单题 / 多填空聚合 / 多题降级网页端）。
                # 群聊 wizard 启动在 bots/lifecycle.py::_send_hitl_card_to_group。
                # 队列延迟期间事项可能已被网页端消费。本地状态已流转时直接跳过，避免为
                # 极端竞态窗口增加慢 runs 查询；跳过不占去重位，也不中断 webhook/timeout 尾部。
                from agent.utils.hil_pause import resolve_pause_key

                pause_key = resolve_pause_key(chat_session)
                if chat_session.status != 'review':
                    logger.info(
                        '[notify_session_review] skip sendCard (consumed guard), '
                        'session_id=%s, reason=not_review_status, pause_key=%s',
                        session_id, pause_key)
                else:
                    # 去重占位 + 发卡 + 失败回滚都在 E3 内完成；None 表示去重命中。
                    source_entry = 'web' if trigger == 'manual' else 'API 触发'
                    outcome = _notifier.send_review(
                        chat_session=chat_session, receiver=receiver,
                        source_entry=source_entry, pause_key=pause_key)
                    if outcome is None:
                        logger.info(
                            f'[notify_session_review] skip sendCard (dedup hit), '
                            f'session_id={session_id}, pause_key={pause_key}'
                        )
                    else:
                        ok, detail = outcome
                        if not ok:
                            logger.error(
                                f'[notify_session_review] sendCard failed, session_id={session_id}, '
                                f'error={detail!r}'
                            )
                        else:
                            logger.info(
                                f'[notify_session_review] ok, session_id={session_id}, '
                                f'receiver={receiver}'
                            )
            else:
                logger.warning(
                    f'[notify_session_review] no receiver, session_id={session_id}'
                )
        elif _notifier is None:
            logger.info('[notify_session_review] IM 渠道未启用，跳过发卡 session=%s',
                        session_id)

    except Exception as exc:  # pragma: no cover - 兜底防御
        logger.error(
            f'[notify_session_review] unexpected error, session_id={session_id}: {exc}',
            exc_info=True,
        )

            
    if trigger != 'manual':
        # 往 webhook 推送数据，供其他系统（如飞书）消费
        try:
            from api.models import Webhook
            webhooks = list(Webhook.objects.filter(
                subscrib='hitl-review', group__name=group_name).values('url', 'token'))
            payload = ChatSessionSerializer(chat_session).data
            if webhooks:
                push_webhook([payload], webhooks)
                logger.info(
                    f'[notify_session_review] triggered webhook, session_id={session_id}, '
                    f'trigger={trigger}, webhook_count={len(webhooks)}'
                )
            else:
                logger.info(
                    f'[notify_session_review] no webhook to trigger, session_id={session_id}, '
                    f'trigger={trigger}'
                )
        except Exception as exc:
            logger.error(
                f'[notify_session_review] webhook trigger failed, session_id={session_id}, '
                f'trigger={trigger}, error={exc}',
                exc_info=True,
            )

    # ── HITL 超时自动处理调度 ──
    try:
        review = (chat_session.last_activity or {}).get('review', {})
        hitl_id = (review.get('hitl_id') or '').strip()
        configs = HitlTimeoutConfig.objects.filter(
            group__name=group_name, enabled=True)
        for config in configs:
            if match_hitl_config(review, config, chat_session.related_person):
                hitl_auto_resume.apply_async(
                    args=[session_id, hitl_id, config.id],
                    countdown=int(config.timeout_hours * 3600),
                )
                logger.info(
                    f'[notify_session_review] hitl_timeout scheduled, '
                    f'session_id={session_id}, config_id={config.id}, '
                    f'timeout={config.timeout_hours}h'
                )
                break
    except Exception as exc:
        logger.warning(
            f'[notify_session_review] hitl_timeout schedule failed, '
            f'session_id={session_id}, error={exc}'
        )


# ---------------------------------------------------------------------------
# 自动化任务执行
# ---------------------------------------------------------------------------

def _task_wants_result_notify(task) -> bool:
    """该定时任务是否配置了「结果推送」且启用。缺行/异常一律视为未启用。"""
    try:
        cfg = task.result_notify_config
    except Exception:  # noqa: BLE001 —— OneToOne 缺行
        return False
    return bool(cfg and cfg.enabled)


def _build_trigger_params(task) -> "TriggerParams":
    """从 AutomatedTask 组装 TriggerParams（fire-and-forget 与全程消费两路共用）。"""
    group_name = task.group.name

    # digital workers：优先 M2M ref 名称，回退旧 JSON 字段提取 name
    refs = list(task.digital_worker_refs.filter(is_active=True))
    if refs:
        digital_worker_names = [w.name for w in refs]
    else:
        digital_worker_names = [
            (w.get('name') if isinstance(w, dict) else w)
            for w in (task.digital_workers or [])
        ]
        digital_worker_names = [n for n in digital_worker_names if n]

    # 解析定时任务生效提醒配置（TASK_TYPE_SCHEDULED 语义，与 API 内联配置区分）
    from agent.models import TASK_TYPE_SCHEDULED
    from agent.utils.task_notify_config import resolve_effective_notify_config
    try:
        notify_config = resolve_effective_notify_config(
            TASK_TYPE_SCHEDULED, task.id, task.group, user=task.user)
    except Exception as exc:
        logger.warning('[AutomatedTask] resolve notify_config failed: %s', exc)
        notify_config = {}

    # skills 文件存储处理需 request；沿用无认证假 request（与 _process_skills_sync 一致）
    class _FakeRequest:
        class user:
            is_authenticated = False
        COOKIES = {}

    # HITL 开关：生效值为禁用时经 session_state_extra 注入 {"_feature": {"hitl": false}}
    # （显式值优先，NULL 按来源派生，真值表见 specs/015-task-hitl-toggle/data-model.md §2）
    effective_disable_hitl = task.get_effective_disable_hitl()
    session_state_extra = {}
    if effective_disable_hitl:
        session_state_extra['_feature'] = {'hitl': False}
    logger.info(
        '[AutomatedTask] hitl toggle resolved, task_id=%s explicit=%s effective=%s',
        task.id, task.disable_hitl, effective_disable_hitl)

    return TriggerParams(
        group_name=group_name,
        message=task.prompt,
        user=task.user,
        skills_id=task.skills or [],
        bm_docsets=task.docsets or [],
        digital_workers=digital_worker_names,
        # 专家团：带 team_id 列表进 TriggerParams，由 service 做与 API 相同的完整校验；
        # 团队失效/成员不可用时本轮失败（run_log 记录原因），不降级为无团队执行。
        expert_team_ids=list(
            task.expert_teams.values_list('team_id', flat=True)),
        task_type='automated-task',
        title=task.name,
        model=task.model or '',
        trigger='celery',
        source='',
        scope=task.scope or ChatSession.SCOPE_PRIVATE,  # 继承定时任务的 scope
        notify_config=notify_config,
        session_state_extra=session_state_extra,
        request=_FakeRequest(),
    )


def _run_agno_and_record(task, run_log) -> str:
    """构建 TriggerParams 并启动 Agno（fire-and-forget，只等 WorkflowStarted），回填 run_log。

    成功返回 'success'，失败返回 'failed: ...'。run_log.result 若已有内容（如版本日的
    version_date/source）会被合并保留。

    **结果投递不在此阻塞消费**：触发成功后按是否配置「结果推送」置 ``notify_status``——
    配了且启用 → ``pending``，等待 activity 事件驱动投递；否则 → ``not_required``。
    worker/broker 导致的事件丢失由每 5 分钟补偿扫描处理。状态持久在 run 上。
    """
    from agent.models import AutomatedTaskRunLog

    wants_notify = _task_wants_result_notify(task)

    try:
        params = _build_trigger_params(task)
        result = asyncio.run(trigger_agno_task(params))

        if result.success:
            try:
                data = json.loads(run_log.result or '{}')
            except (ValueError, TypeError):
                data = {}
            data.update({'session_id': result.session_id, 'run_id': result.run_id})
            run_log.agent_session_id = result.session_id or ''
            run_log.status = AutomatedTaskRunLog.STATUS_SUCCESS
            run_log.result = json.dumps(data, ensure_ascii=False)
            run_log.notify_status = (AutomatedTaskRunLog.NOTIFY_PENDING if wants_notify
                                     else AutomatedTaskRunLog.NOTIFY_NOT_REQUIRED)
            run_log.finished_at = timezone.now()
            run_log.save(update_fields=['status', 'result', 'agent_session_id',
                                        'notify_status', 'finished_at'])
            logger.info('[AutomatedTask] task_id=%s Agno started, session_id=%s run_id=%s',
                        task.id, result.session_id, result.run_id)
        else:
            raise RuntimeError(f'Agno start failed: {result.error}')

    except Exception as exc:
        run_log.status = AutomatedTaskRunLog.STATUS_FAILED
        run_log.error_message = str(exc)
        # 启动即失败：配了投递且已建会话 → pending（扫描器投递「执行失败」说明，FR-011）；
        # 无 session_id 无法反查 → not_required，避免扫描器空转。
        started_session = ''
        try:
            started_session = (json.loads(run_log.result or '{}') or {}).get('session_id') or ''
        except (ValueError, TypeError):
            started_session = ''
        run_log.notify_status = (AutomatedTaskRunLog.NOTIFY_PENDING
                                 if (wants_notify and started_session)
                                 else AutomatedTaskRunLog.NOTIFY_NOT_REQUIRED)
        run_log.finished_at = timezone.now()
        run_log.save(update_fields=['status', 'error_message', 'notify_status', 'finished_at'])
        logger.exception('[AutomatedTask] task_id=%s failed: %s', task.id, exc)
        return f'failed: {exc}'

    return 'success'


@shared_task(bind=True, name='agent.tasks.run_automated_task')
def run_automated_task(self, task_id: int) -> str:
    """
    执行一个自动化任务（同步方式）：
    1. 检查生效日期区间，超出则记录 skipped 并返回
    2. 委托 trigger_agno_task 完成建会话 / SessionFunction / 启动 Agno / 回填 run_id
    3. 记录执行结果，单次任务执行后自动禁用 PeriodicTask
    """
    from agent.models import AutomatedTask, AutomatedTaskRunLog

    close_old_connections()

    try:
        task = AutomatedTask.objects.select_related('periodic_task', 'group', 'user').get(pk=task_id)
    except AutomatedTask.DoesNotExist:
        logger.warning('[AutomatedTask] task_id=%s not found, skipping.', task_id)
        return 'task_not_found'

    # --- 1. 生效日期区间检查 ---
    today = timezone.localdate()
    if task.start_date and today < task.start_date:
        logger.info('[AutomatedTask] task_id=%s skipped: before start_date=%s', task_id, task.start_date)
        return 'skipped'
    if task.end_date and today > task.end_date:

        logger.info('[AutomatedTask] task_id=%s skipped: after end_date=%s', task_id, task.end_date)
        return 'skipped'

    # --- 2. 创建运行日志（running 状态）---
    run_log = AutomatedTaskRunLog.objects.create(task=task, status=AutomatedTaskRunLog.STATUS_RUNNING)

    status = _run_agno_and_record(task, run_log)
    if status != 'success':
        return status

    # --- 8. 单次任务执行后自动禁用 ---
    if task.periodic_task and task.periodic_task.one_off:
        task.periodic_task.enabled = False
        task.periodic_task.save(update_fields=['enabled'])
        logger.info('[AutomatedTask] task_id=%s (one_off) disabled.', task_id)

    # _trim_logs()
    return 'success'


# ---------------------------------------------------------------------------
# 版本日调度（version_day）：Beat 每分钟扫描 + 每 30 分钟后台同步
# 具体编排逻辑在 agent/utils/version_day.py，此处仅薄 Celery 入口。
# ---------------------------------------------------------------------------

@shared_task(bind=True, ignore_result=True, 
             name='agent.tasks.scan_version_day_tasks')
def scan_version_day_tasks(self) -> str:
    """扫描全部版本日任务，触发窗口内到期触发点（幂等）。建议 Beat 每 1 分钟调度。"""
    from agent.models import AutomatedTask
    from agent.utils import version_day as vd

    close_old_connections()
    now = timezone.now()
    qs = AutomatedTask.objects.filter(
        frequency_type=AutomatedTask.FREQ_VERSION_DAY, deleted=False
    ).select_related('group', 'user')
    total = qs.count()
    logger.debug('[VersionDay] scan start now=%s total=%s', now.isoformat(), total)
    for task in qs:
        try:
            vd.process_task(task, now, _run_agno_and_record)
        except Exception:
            logger.exception('[VersionDay] scan task_id=%s failed', task.id)
    logger.debug('[VersionDay] scan done total=%s', total)
    return 'ok'


@shared_task(bind=True, ignore_result=True, 
             name='agent.tasks.sync_version_day_bindings')
def sync_version_day_bindings(self) -> str:
    """后台定期回源刷新各版本日任务绑定状态与缓存值。建议 Beat 每 30 分钟调度。"""
    from agent.models import AutomatedTask
    from agent.utils import version_day as vd

    close_old_connections()
    qs = AutomatedTask.objects.filter(
        frequency_type=AutomatedTask.FREQ_VERSION_DAY, deleted=False
    ).select_related('group')
    for task in qs:
        cfg = task.vd_config or {}
        if not cfg.get('field_key'):
            continue
        prev = cfg.get('binding_status')
        try:
            res = vd.refresh_binding(task, cache=False)
        except Exception:
            logger.exception('[VersionDay] sync task_id=%s failed', task.id)
            continue
        status = res['binding_status']
        if status in ('waiting_value', 'field_missing', 'source_unavailable') and status != prev:
            vd.maybe_alert(task, status)
    return 'ok'


# ---------------------------------------------------------------------------
# 定时任务结果通知：activity 主链 + 每 5 分钟低频补偿。
# ---------------------------------------------------------------------------

_RESULT_NOTIFY_SCAN_LIMIT = 20
_RESULT_NOTIFY_TRACK_MAX_SECONDS = 24 * 60 * 60
_RESULT_NOTIFY_GRACE_SECONDS = 5 * 60


@shared_task(ignore_result=True,
             name='agent.tasks.consume_task_result_activity')
def consume_task_result_activity(session_id: str, status: str):
    """消费已提交的 activity 状态翻转；领域规则只在 result_notify 内。"""
    close_old_connections()
    try:
        from agent.utils.result_notify import ResultNotifyProcessor
        ResultNotifyProcessor(session_id, status).process()
    finally:
        close_old_connections()


def _claim_pending_result_notify():
    """挑出一批「触发已超 5 分钟、结果通知还没发出去」的 run，返回它们的 session_id。

    正常情况 activity 事件会实时触发结果通知；这里只兜底事件丢失的情况
    事件通常几秒内到达，等 5 分钟还没处理的 run 大概率是事件丢了。
    """
    from agent.models import AutomatedTaskRunLog
    now = timezone.now()
    expired_before = now - timedelta(seconds=_RESULT_NOTIFY_TRACK_MAX_SECONDS)  # 24h 前：超时放弃
    due_before = now - timedelta(seconds=_RESULT_NOTIFY_GRACE_SECONDS)          # 5 分钟前：等事件的缓冲时间

    # 触发超过 24h 还没通知出去的，直接标记失败，不再追
    expired = AutomatedTaskRunLog.objects.filter(
        notify_status=AutomatedTaskRunLog.NOTIFY_PENDING,
        triggered_at__lte=expired_before,
    ).update(notify_status=AutomatedTaskRunLog.NOTIFY_FAILED, notify_at=now)
    if expired:
        logger.warning('[ResultNotify] expired count=%s', expired)

    with transaction.atomic():
        # 选出待补偿的 run：仍 pending、触发时间在 (24h前, 5分钟前] 窗口内、
        # 且投递租约已过期（notify_at 为空或早于 due_before，表示当前无 worker 持租约）。
        # skip_locked=True：别的 worker 正在选取的行直接跳过，不等待、不抢。
        # 不在此预写 notify_at——真正的投递租约抢占在 ResultNotifyProcessor._claim 完成
        # （PENDING 不变、仅刷新 notify_at），发送成功才翻终态。这样投递中途 worker 被杀，
        # run 仍停在 PENDING、租约过期后下轮重新捞起重试；防重复发送靠 _claim 租约 CAS。
        rows = list(AutomatedTaskRunLog.objects.select_for_update(skip_locked=True).filter(
            Q(notify_at__isnull=True) | Q(notify_at__lte=due_before),
            notify_status=AutomatedTaskRunLog.NOTIFY_PENDING,
            triggered_at__gt=expired_before,
            triggered_at__lte=due_before,
        ).exclude(agent_session_id='').order_by('triggered_at')[:_RESULT_NOTIFY_SCAN_LIMIT])
    return [row.agent_session_id for row in rows]


def _scan_pending_result_notify() -> None:
    from django.conf import settings as _settings
    from agent.utils.result_notify import ResultNotifyProcessor

    close_old_connections()
    if not bool(getattr(_settings, 'RESULT_NOTIFY_SCAN_ENABLED', True)):
        return
    # 状态反查与分派全部收敛在 ResultNotifyProcessor；scanner 只负责领取到期 run。
    for session_id in _claim_pending_result_notify():
        try:
            ResultNotifyProcessor(session_id).process()
        except Exception:
            logger.exception('[ResultNotify] scanner failed session=%s', session_id)
    close_old_connections()


@shared_task(ignore_result=True,
             name='agent.tasks.scan_pending_result_notify')
def scan_pending_result_notify():
    """Celery Beat 每 5 分钟补偿丢失 activity。"""
    from celery import current_task
    logger.info('[ResultNotify] origin=%s', current_task.request.origin)
    _scan_pending_result_notify()


# ---------------------------------------------------------------------------
# 辅助函数
# ---------------------------------------------------------------------------

@shared_task(bind=True, ignore_result=True, name='agent.tasks.push_webhook')
def push_webhook(self, payload, webhooks: list) -> None:
    """
    Celery 异步任务：向匹配的 webhook 推送 report 数据。
    由 SessionReport post_save signal 触发。
    """
    import requests as http_requests
    
    if isinstance(payload, list):
        item = payload[0] if payload else {}
    else:
        item = payload

    for wh in webhooks:
        try:
            headers = {'Content-Type': 'application/json'}
            if wh.get('token'):
                headers['Authorization'] = f"Bearer {wh['token']}"
            resp = http_requests.post(
                wh['url'],
                json=payload,
                headers=headers,
                timeout=10,
            )
            logger.info(
                f"Webhook 推送完成: url={wh['url']}, status={resp.status_code}, "
                f"session_id={item.get('session_id')}"
            )
        except Exception as e:
            logger.error(
                f"Webhook 推送失败: url={wh['url']}, "
                f"session_id={item.get('session_id')}, error={e}"
            )


@shared_task(bind=True, ignore_result=True,
             name='agent.tasks.register_digital_worker_to_consul')
def register_digital_worker_to_consul(self, group_name: str, worker_name: str, agent_url: str,
                                       old_group_name: str = '', old_worker_name: str = '',
                                       old_agent_url: str = '') -> None:
    """
    Celery 异步任务：将数字员工注册到 Consul。
    由 DigitalWorker post_save signal 触发，注册失败不影响主流程。
    支持传入修改前的旧信息，用于注销旧的 Consul 服务记录。
    """
    import requests as http_requests
    from urllib.parse import urlparse

    def _parse_host_port(raw_url: str):
        """解析 URL 返回 (host, port)"""
        u = raw_url if '://' in raw_url else f'http://{raw_url}'
        p = urlparse(u)
        s = p.scheme or 'http'
        h = p.hostname or ''
        pt = p.port
        if pt is None or (s == 'https' and pt == 80) or (s == 'http' and pt == 443):
            pt = 443 if s == 'https' else 80
        return h, int(pt)

    try:
        consul_host = getattr(settings, 'CONSUL_HOST', '')
        consul_token = getattr(settings, 'CONSUL_TOKEN', '')
        if not consul_host:
            logger.debug('[Consul] CONSUL_HOST 未配置，跳过注册')
            return

        # 兼容 CONSUL_HOST 中带 http:// 前缀的情况
        base_url = consul_host if consul_host.startswith('http') else f'http://{consul_host}'

        # 解析新的 agent_url → (host, port)
        host, port = _parse_host_port(agent_url)

        if not host:
            logger.warning(f'[Consul] 数字员工 {worker_name} 的 agent_url 解析失败，跳过注册')
            return

        consul_id = f'{group_name}_{worker_name}_{host}_{port}'
        # health_scheme = 'https' if port == 443 else 'http'
        # health_url = f'{health_scheme}://{host}:{port}/health'
        url_split = agent_url.rstrip('/').split("/")[0:-2]
        health_url = "/".join(url_split) + "/health"
        
        headers = {'Content-Type': 'application/json'}
        if consul_token:
            headers['X-Consul-Token'] = consul_token

        # 根据旧信息构建旧 consul_id，注销旧服务
        old_consul_id = None
        if old_agent_url and old_worker_name:
            old_host, old_port = _parse_host_port(old_agent_url)
            if old_host:
                old_consul_id = f'{old_group_name}_{old_worker_name}_{old_host}_{old_port}'

        # 注销旧记录：
        # - 若 old_consul_id 与 consul_id 一致，说明服务标识没变，跳过注销，直接重新注册覆盖即可
        # - 否则，注销旧 ID（清理历史）以及当前 ID（避免 check 残留）
        ids_to_deregister = set()
        if old_consul_id and old_consul_id == consul_id:
            logger.info(f'[Consul] old_consul_id 与 consul_id 一致({consul_id})，跳过注销，直接重新注册')
        else:
            if old_consul_id:
                ids_to_deregister.add(old_consul_id)
            ids_to_deregister.add(consul_id)  # 也注销当前 ID，避免 check 残留

        for dereg_id in ids_to_deregister:
            # 1) 尝试 agent 级别注销（本节点）
            try:
                dereg_resp = http_requests.put(
                    f'{base_url}/v1/agent/service/deregister/{dereg_id}',
                    headers=headers, timeout=5,
                )
                logger.info(f'[Consul] Agent 注销: {dereg_id}, HTTP {dereg_resp.status_code}')
            except Exception as e:
                logger.warning(f'[Consul] Agent 注销异常(可忽略): {dereg_id}, {e}')

            # 2) 通过 Catalog 查询并注销（跨节点）
            try:
                cat_resp = http_requests.get(
                    f'{base_url}/v1/catalog/service/ai_agent',
                    headers=headers, timeout=5,
                )
                if cat_resp.status_code == 200:
                    for svc in cat_resp.json():
                        if svc.get('ServiceID') == dereg_id:
                            node = svc.get('Node', '')
                            cat_dereg = http_requests.put(
                                f'{base_url}/v1/catalog/deregister',
                                headers=headers, timeout=5,
                                json={'Node': node, 'ServiceID': dereg_id},
                            )
                            logger.info(
                                f'[Consul] Catalog 注销: {dereg_id}, Node={node}, '
                                f'HTTP {cat_dereg.status_code}'
                            )
            except Exception as e:
                logger.warning(f'[Consul] Catalog 注销异常(可忽略): {dereg_id}, {e}')

        # 注册服务
        data = {
            'Name': 'ai_agent',
            'ID': consul_id,
            'Address': host,
            'Port': port,
            'Tags': ['v1', group_name, worker_name],
            'Check': {
                'HTTP': health_url,
                'Interval': '30s',
                'Timeout': '10s',
            },
        }
        resp = http_requests.put(
            f'{base_url}/v1/agent/service/register',
            headers=headers, json=data, timeout=10,
        )
        if resp.status_code == 200:
            logger.info(f'[Consul] 注册成功: {consul_id}, 健康检查={health_url}')
        else:
            logger.warning(f'[Consul] 注册失败: {consul_id}, HTTP {resp.status_code}: {resp.text}')
    except Exception as e:
        logger.error(f'[Consul] 注册数字员工到 Consul 异常: {e}', exc_info=True)


@shared_task(bind=True, ignore_result=True, name='agent.tasks.refresh_worker_details')
def refresh_worker_details(self, worker_ids: list = None) -> None:
    """并发拉取数字员工 agent_detail。worker_ids 有值=增量，空=全量。"""
    from concurrent.futures import ThreadPoolExecutor, as_completed
    import httpx
    close_old_connections()
    try:
        from agent.models import DigitalWorker
        qs = DigitalWorker.objects.filter(is_active=True).exclude(agent_url='')
        if worker_ids:
            qs = qs.filter(pk__in=worker_ids)
        workers = list(qs)
        if not workers:
            return

        def _fetch(w):
            headers = signing.build_auth_header(w)
            resp = httpx.get(w.agent_url, headers=headers, timeout=10)
            resp.raise_for_status()
            w.agent_detail = resp.json()
            w.save(update_fields=['agent_detail'])

        failed = []
        with ThreadPoolExecutor(max_workers=min(len(workers), 20)) as pool:
            futs = {pool.submit(_fetch, w): w for w in workers}
            for f in as_completed(futs):
                w = futs[f]
                if f.exception():
                    failed.append(w.name)
                    logger.warning('[RefreshWorkerDetails] %s: %s', w.name, f.exception())

        logger.info('[RefreshWorkerDetails] %s完成: %d/%d 成功',
                    '增量' if worker_ids else '全量',
                    len(workers) - len(failed), len(workers))
    except Exception as exc:
        logger.error('[RefreshWorkerDetails] %s', exc, exc_info=True)
    finally:
        close_old_connections()


@shared_task(bind=True, ignore_result=True, 
             name='agent.tasks.generate_suggested_prompts')
def generate_suggested_prompts(self, worker_id) -> None:
    """场景 A：为数字员工生成两条对话开场建议 prompt 并写回缓存字段。

    仅当指纹与已存不一致时生成；成功写回 suggested_prompts + 指纹，
    失败保留旧内容、不写指纹（下次相关变更自然重试）。全程静默不外露。
    """
    from agent.utils.dw_content import (
        compute_suggested_fingerprint, generate_suggested_prompts as gen,
    )
    close_old_connections()
    try:
        worker = DigitalWorker.objects.filter(pk=worker_id).first()
        if not worker:
            return
        fp = compute_suggested_fingerprint(worker)
        if not fp or fp == (worker.suggested_prompts_fingerprint or ''):
            return
        status, main, side, reason = gen(worker)
        if status != 'ok':
            logger.info('[SuggestedPrompts] worker=%s 跳过写入: %s', worker.name, reason)
            return
        DigitalWorker.objects.filter(pk=worker_id).update(
            suggested_prompts=[main, side],
            suggested_prompts_fingerprint=fp,
        )
        logger.info('[SuggestedPrompts] worker=%s 生成成功', worker.name)
    except Exception as exc:
        logger.warning('[SuggestedPrompts] worker=%s 生成失败: %s', worker_id, exc)
    finally:
        close_old_connections()


@shared_task(bind=True, ignore_result=True, name='agent.tasks.push_session_stats')
def push_session_stats(self, group_name: str, department: str) -> None:
    """异步统计 ChatSession 实时数据并推送给三级管理员。

    统计维度：项目组 / 二级部门 / 平台
    推送事件：DashBoradDataUpdate
    data_type 区分：
      - overview: realtime_sessions / today_sessions / month_sessions / today_peak_sessions
      - project_usage: dept_active_agents（各二级部门实时活跃 Agent 数）
    """
    import zoneinfo
    from collections import defaultdict
    from asgiref.sync import async_to_sync
    from channels.layers import get_channel_layer
    from django.core.cache import cache

    from agent.models import ChatSession, ExternalSessionReport
    from agent.all_views.stastics.groups_settings import dep_groups
    from agent.all_views.stastics.stastics_views import _get_dept_realtime_active_agents
    from api.models import Group
    from agent.consumers.base import DATA_GROUP_PREFIX

    close_old_connections()

    RUNNING_STATUSES = ['running', 'review']
    GROUP_PREFIX = "multi_agent"
    PEAK_KEY_PREFIX = "session_stats:peak"

    tz_sh = zoneinfo.ZoneInfo('Asia/Shanghai')
    now_sh = timezone.now().astimezone(tz_sh)
    today_start = now_sh.replace(hour=0, minute=0, second=0, microsecond=0)
    month_start = now_sh.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    today_str = now_sh.date().isoformat()

    def _collect(g_name=None, dept=None):
        base = ChatSession.objects.filter(deleted=False)
        # ext_base = ExternalSessionReport.objects.all()
        if g_name:
            base = base.filter(group__name=g_name)
            # ext_base = ext_base.filter(group_name=g_name)
        elif dept:
            base = base.filter(group__department=dept)
            dept_group_names = list(
                Group.objects.filter(department=dept).values_list('name', flat=True)
            )
            # ext_base = ext_base.filter(group_name__in=dept_group_names)
        today_base = base.filter(created_at__gte=today_start)
        return {
            "realtime_sessions": today_base.filter(status__in=RUNNING_STATUSES).count(),
            # "today_sessions": today_base.count() \
            #     + ext_base.filter(created_at__gte=today_start).count(),
            # "month_sessions": base.filter(created_at__gte=month_start).count() \
            #     + ext_base.filter(created_at__gte=month_start).count(),
        }

    def _peak(scope, running):
        key = f"{PEAK_KEY_PREFIX}:{scope}:{today_str}"
        peak = int(cache.get(key) or 0)
        if running > peak:
            cache.set(key, running, timeout=25 * 3600)
            peak = running

        # 持久化到 DB（并发安全：get_or_create + 条件 update）
        if scope == 'platform':
            scope_type, scope_name = 'platform', 'platform'
        elif scope.startswith('dept_'):
            scope_type, scope_name = 'department', scope[5:]
        else:  # group_xxx
            scope_type, scope_name = 'group', scope[6:]
        obj, created = DailySessionPeak.objects.get_or_create(
            date=now_sh.date(), scope_type=scope_type, scope_name=scope_name,
            defaults={'peak_sessions': peak},
        )
        if not created and obj.peak_sessions < peak:
            DailySessionPeak.objects.filter(
                id=obj.id, peak_sessions__lt=peak,
            ).update(peak_sessions=peak)
        return peak

    def _calc_dept_active_agents():
        """计算每个二级部门当前实时活跃 Agent 数（复用公共函数）。"""
        # 构建 dept_group_ids_map: {dept_name: [group_id, ...]}
        all_group_names = set()
        for codes in dep_groups.values():
            all_group_names.update(codes)
        group_name_to_id = dict(
            Group.objects.filter(name__in=all_group_names).values_list('name', 'id')
        )
        dept_group_ids_map = defaultdict(list)
        for dept_name, codes in dep_groups.items():
            for code in codes:
                gid = group_name_to_id.get(code)
                if gid:
                    dept_group_ids_map[dept_name].append(gid)

        all_gids = set()
        for gids in dept_group_ids_map.values():
            all_gids.update(gids)

        dept_agents = _get_dept_realtime_active_agents(None, all_gids, dept_group_ids_map)
        return {dept: len(names) for dept, names in dept_agents.items()}

    def _push(channel_group, payload):
        try:
            from agent.utils.common import sanitize_channel_group_name
            layer = get_channel_layer()
            safe_group = sanitize_channel_group_name(channel_group)
            async_to_sync(layer.group_send)(safe_group, {
                "type": "send_data",
                "message": payload,
            })
        except Exception as exc:
            logger.warning(f"[SessionStats] 推送失败: group={channel_group}, error={exc}")

    try:
        dept_active_agents = _calc_dept_active_agents()

        # --- 预计算三个维度的 payload ---
        # 项目组维度
        group_stats = _collect(g_name=group_name)
        group_peak = _peak(f"group_{group_name}", group_stats["realtime_sessions"])
        group_payload = {
            "event": "DashBoradDataUpdate",
            "scope": f"group:{group_name}",
            "scope_label": group_name,
            "overview": {
                **group_stats,
                "today_peak_sessions": group_peak,
            },
        }

        # 二级部门维度
        dept_payload = None
        if department:
            dept_stats = _collect(dept=department)
            dept_peak = _peak(f"dept_{department}", dept_stats["realtime_sessions"])
            dept_payload = {
                "event": "DashBoradDataUpdate",
                "scope": f"department:{department}",
                "scope_label": department,
                "overview": {
                    **dept_stats,
                    "today_peak_sessions": dept_peak,
                },
                "project_usage": {
                    "dept_active_agents": {department: dept_active_agents.get(department, 0)},
                },
            }

        # 平台维度
        platform_stats = _collect()
        platform_peak = _peak("platform", platform_stats["realtime_sessions"])
        platform_payload = {
            "event": "DashBoradDataUpdate",
            "scope": "platform",
            "scope_label": "platform",
            "overview": {
                **platform_stats,
                "today_peak_sessions": platform_peak,
            },
            "project_usage": {
                "dept_active_agents": dept_active_agents,
            },
        }

        # --- 推送：每个角色收到自身及下级维度的数据 ---
        # 项目管理员（最小权限）：仅项目
        _push(f"{DATA_GROUP_PREFIX}_group_admin_{group_name}", group_payload)

        # 二级部门管理员：二级部门 + 项目
        if department:
            _push(f"{DATA_GROUP_PREFIX}_dept_admin_{department}", dept_payload)
            _push(f"{DATA_GROUP_PREFIX}_dept_admin_{department}", group_payload)

        # 平台管理员（最大权限）：平台 + 二级部门 + 项目
        _push(f"{DATA_GROUP_PREFIX}_system_admin", platform_payload)
        if dept_payload:
            _push(f"{DATA_GROUP_PREFIX}_system_admin", dept_payload)
        _push(f"{DATA_GROUP_PREFIX}_system_admin", group_payload)
    except Exception as exc:
        logger.error(f"[SessionStats] task 异常: {exc}", exc_info=True)
    finally:
        close_old_connections()


# ---------------------------------------------------------------------------
# 统计看板缓存预热（每 30 分钟）
# ---------------------------------------------------------------------------


@shared_task(bind=True, ignore_result=True, name='agent.tasks.refresh_stats_cache')
def refresh_stats_cache(self) -> None:
    """以一级管理员身份预热 overview / project-usage / agent-usage 缓存。

    通过 RequestFactory 模拟请求，触发各 View 的计算逻辑并写入缓存。
    后续用户请求直接命中缓存，无需等待计算。

    注册方式（django-celery-beat admin 或 shell）：
        IntervalSchedule: every 30 minutes
        PeriodicTask: agent.tasks.refresh_stats_cache
    """
    close_old_connections()

    User = get_user_model()
    admin_username = AdminUser.objects.values_list('username', flat=True).first()
    if not admin_username:
        logger.warning('[RefreshStatsCache] no AdminUser found, skip')
        return

    user = User.objects.filter(username=admin_username).first()
    if not user:
        logger.warning('[RefreshStatsCache] user %s not found, skip', admin_username)
        return

    factory = RequestFactory()
    current_month = timezone.now().astimezone(zoneinfo.ZoneInfo('Asia/Shanghai')).strftime('%Y-%m')

    endpoints = [
        ('/agent/stats/overview', {'trend_range': '1m'}, 'DashboardOverviewView'),
        ('/agent/stats/project-usage', {'month': current_month}, 'ProjectUsageView'),
        ('/agent/stats/agent-usage', {'period': 'month'}, 'AgentUsageView'),
    ]

    from agent.all_views.stastics.stastics_views import DashboardOverviewView, ProjectUsageView
    from agent.all_views.stastics.agent_usage_views import AgentUsageView

    view_map = {
        'DashboardOverviewView': DashboardOverviewView,
        'ProjectUsageView': ProjectUsageView,
        'AgentUsageView': AgentUsageView,
    }

    for path, params, view_name in endpoints:
        try:
            request = factory.get(path, params)
            request.user = user
            view = view_map[view_name].as_view()
            response = view(request)
            logger.info('[RefreshStatsCache] %s done, status=%s', view_name, response.status_code)
        except Exception as exc:
            logger.error('[RefreshStatsCache] %s failed: %s', view_name, exc, exc_info=True)
        finally:
            close_old_connections()


@shared_task(bind=True, ignore_result=True,
             name='agent.tasks.notify_review_digest')
def notify_review_digest(self) -> None:
    """定时汇总所有项目 scope=project & status=review 的 session，发送给主QA。

    遍历 group_deps 中的所有项目，对每个项目：
    1. 将 updated_at 超过 lookback_days+2 个工作日仍处于 running/review 的 session 置为 timeout
    2. 查询 updated_at 处于 [lookback_days+1, lookback_days) 个工作日窗口内、
       scope=project, status=review 的 ChatSession（仅通知此窗口内的）
    3. 从 group_primary 获取该项目的 primary_qa_email，按 related_person 聚类
    4. 通过 IM P2P 富文本消息将 session 链接列表发给主QA

    配置项（settings / 环境变量）：
    - REVIEW_DIGEST_ENABLED: 是否启用（默认 true）
    - REVIEW_DIGEST_HOURS: 通知窗口起点小时数（默认 24），换算为工作日阈值
    """
    close_old_connections()

    try:
        if not getattr(settings, 'REVIEW_DIGEST_ENABLED', True):
            logger.debug('[ReviewDigest] disabled by setting')
            return

        lookback_hours = getattr(settings, 'REVIEW_DIGEST_HOURS', 24)
        if isinstance(lookback_hours, str) and lookback_hours.isdigit():
            lookback_hours = int(lookback_hours)

        from agent.all_views.stastics.groups_settings import group_deps, group_primary
        from agent.utils.common import get_holidays, subtract_working_days
        from agent import extensions
        from agent.extensions import SLOT_NOTIFICATION

        _digest_provider = extensions.get(SLOT_NOTIFICATION)
        if _digest_provider is None:
            logger.info('[ReviewDigest] IM 渠道未启用，跳过汇总推送')
            return

        tz_sh = zoneinfo.ZoneInfo('Asia/Shanghai')

        base_url = _digest_provider.hitl_base_url()
        now = timezone.now().astimezone(tz_sh)

        holiday_dates, workday_overrides = get_holidays()
        # 阈值以工作日为准（跳过周末/节假日）：24h→1、48h→2、72h→3 个工作日。
        lookback_days = max(1, round(lookback_hours / 24))

        # ── 0. 超过 lookback_days+2 个工作日 的 running/review 自动置为 timeout ──
        cancel_cutoff = subtract_working_days(now, lookback_days + 2, holiday_dates, workday_overrides)
        stale_sessions = list(
            ChatSession.objects
            .filter(
                status__in=['running', 'review'],
                deleted=False,
                updated_at__lt=cancel_cutoff,
            )
            .select_related('user')
        )
        # 先做收尾副作用（依赖原 status 判断 review），再统一置 timeout。
        for session in stale_sessions:
            session_commons.timeout_stale_session(session)
        cancelled_count = (
            ChatSession.objects
            .filter(id__in=[s.id for s in stale_sessions])
            .update(status='timeout')
        )
        if cancelled_count:
            logger.info('[ReviewDigest] auto-cancelled %d stale sessions (>%d working days)',
                        cancelled_count, lookback_days + 2)

        # 通知窗口：往回 1~2 个工作日（仅通知超过 1 个工作日但不超过 2 个工作日的）
        cutoff_start = subtract_working_days(now, lookback_days + 1, holiday_dates, workday_overrides)  # 2 个工作日前
        cutoff_end = subtract_working_days(now, lookback_days, holiday_dates, workday_overrides)        # 1 个工作日前

        # 按主QA聚合：{primary_qa_email: [{project_name, group_name, sessions}]}
        digest_map = {}
        # 按个人聚合（notifier 或 session user）：{email: [{project_name, group_name, sessions}]}
        personal_digest_map = {}

        for group_name in group_deps.keys():
            primary_info = group_primary.get(group_name, {})
            primary_qa_email = (primary_info.get('primary_qa_email') or '').strip()
            product_name = primary_info.get('name') or group_name

            # 查询该项目 scope=project, status=review, 24h~48h 窗口（按 updated_at）
            sessions = list(
                ChatSession.objects
                .filter(
                    group__name=group_name,
                    scope=ChatSession.SCOPE_PROJECT,
                    status='review',
                    deleted=False,
                    updated_at__gte=cutoff_start,
                    updated_at__lt=cutoff_end,
                )
                .select_related('user')
                .values('session_id', 'notifier', 'user__username', 'user__last_name', 'related_person')
            )
            if not sessions:
                continue

            # 主 QA 汇总（按 related_person 聚类）
            if primary_qa_email:
                person_urls = {}  # {person: [(url, all_persons), ...]}
                for s in sessions:
                    url = f'{base_url}/?session={s["session_id"]}'
                    persons = s.get('related_person') or []
                    if isinstance(persons, str):
                        persons = [persons]
                    elif not isinstance(persons, list):
                        persons = [str(persons)] if persons else []
                    persons = [(p or '').strip() for p in persons if p and str(p).strip()]
                    if not persons:
                        fallback = (s.get('user__last_name') or '').strip()
                        persons = [fallback] if fallback else ['未指定']
                    for person in persons:
                        person = person or '未指定'
                        person_urls.setdefault(person, []).append((url, persons))
                if primary_qa_email not in digest_map:
                    digest_map[primary_qa_email] = []
                digest_map[primary_qa_email].append({
                    'project_name': product_name,
                    'group_name': group_name,
                    'person_urls': person_urls,
                })

            # 个人通知：有 notifier 发 notifier，否则发 session user
            for s in sessions:
                url = f'{base_url}/?session={s["session_id"]}'
                notifiers = s.get('notifier') or []
                if notifiers:
                    recipients = [n for n in notifiers if n]
                else:
                    username = s.get('user__username') or ''
                    recipients = [username] if username else []
                for recipient in recipients:
                    if recipient == primary_qa_email:
                        continue
                    if recipient not in personal_digest_map:
                        personal_digest_map[recipient] = {}
                    key = (group_name, product_name)
                    if key not in personal_digest_map[recipient]:
                        personal_digest_map[recipient][key] = []
                    personal_digest_map[recipient][key].append(url)

        all_digest = {}
        for email, projects in digest_map.items():
            all_digest[email] = projects
        for email, group_sessions in personal_digest_map.items():
            entries = []
            for (gn, pn), urls in group_sessions.items():
                entries.append({
                    'project_name': pn,
                    'group_name': gn,
                    'sessions': urls,
                })
            if email in all_digest:
                all_digest[email].extend(entries)
            else:
                all_digest[email] = entries

        if not all_digest:
            logger.info('[ReviewDigest] no review sessions found, skipping.')
            return

        # 发送 P2P 富文本消息（E3）

        for receiver_email, projects in all_digest.items():
            _seen_urls = set()
            for p in projects:
                if 'person_urls' in p:
                    for items in p['person_urls'].values():
                        _seen_urls.update(url for url, _ in items)
                else:
                    _seen_urls.update(p['sessions'])
            total_count = len(_seen_urls)
            detail_threshold = 5
            lines = [
                f"【qa-agent】📋 待处理 HITL 会话汇总（已等待超过 {lookback_days} 个工作日）",
                "",
            ]

            if total_count <= detail_threshold:
                # ── 详情模式：逐条列出 URL ──
                for proj in projects:
                    lines.append(f"【{proj['project_name']}】")
                    if 'person_urls' in proj:
                        for person, items in proj['person_urls'].items():
                            lines.append(f"  👤 {person}（{len(items)}个）")
                            for url, _ in items:
                                lines.append(f"    · {url}")
                    else:
                        for url in proj['sessions']:
                            lines.append(f"  · {url}")
                    lines.append("")
            else:
                # ── 摘要模式：只显示人名+数量，不列 URL ──
                for proj in projects:
                    lines.append(f"【{proj['project_name']}】")
                    if 'person_urls' in proj:
                        for person, items in proj['person_urls'].items():
                            lines.append(f"  👤 {person}（{len(items)}个）")
                    else:
                        lines.append(f"  {len(proj['sessions'])} 个待处理")
                    lines.append("")
                lines.append(f"查看全部：{base_url}/task-dashboard")

            content_items = [{"tag": "text", "text": "\n".join(lines).strip()}]
            # print(receiver_email, content_items)  # DEBUG
            ok, payload = _digest_provider.send_p2p_richtext(
                account=receiver_email, content_items=content_items)
            if ok:
                logger.info(
                    '[ReviewDigest] sent to %s, %d projects, %d sessions',
                    receiver_email, len(projects), total_count,
                )
            else:
                logger.error(
                    '[ReviewDigest] send failed to %s: %r',
                    receiver_email, payload,
                )

    except Exception as exc:
        logger.error('[ReviewDigest] task error: %s', exc, exc_info=True)
    finally:
        close_old_connections()


# ---------------------------------------------------------------------------
# HITL 超时自动处理
# ---------------------------------------------------------------------------


@shared_task(bind=True, ignore_result=True, 
             name='agent.tasks.hitl_auto_resume',)
def hitl_auto_resume(self, session_id: str, hitl_id: str, config_id: int):
    """HITL 超时后自动用默认值 resume。

    由 notify_session_review 在 status 进入 review 时调度（countdown=timeout_hours*3600）。
    执行前检查 session 是否仍为 review，若已被手动处理则跳过。

    两条路径（参照 IM 卡片回调）：
      A. hitl_id 非空 → _spawn_detached_hitl_reconnect（HITL resume）
      B. hitl_id 为空 + step_requirements 非空 → _spawn_detached_continue（workflow continue）
    """
    close_old_connections()
    try:
        from agent.utils.hitl_resume import (
            _build_user_inputs_from_schema,
            _build_user_selections_from_schema,
            _spawn_detached_hitl_reconnect,
            _spawn_detached_continue,
            _fill_step_requirement_with_answer,
            _resolve_default_agno_endpoint,
        )
        from agent.utils.hitl_resume import _pick_latest_step_requirement

        session = ChatSession.objects.select_related('user', 'group').filter(
            session_id=session_id, status='review').first()
        if not session:
            logger.info('[HitlAutoResume] session %s no longer in review, skip', session_id)
            return

        config = HitlTimeoutConfig.objects.filter(id=config_id, enabled=True).first()
        if not config:
            logger.info('[HitlAutoResume] config %d not found or disabled, skip', config_id)
            return

        review = (session.last_activity or {}).get('review', {})

        if review.get('hitl_auto_resumed'):
            logger.info('[HitlAutoResume] session %s already auto-resumed, skip', session_id)
            return

        if not match_hitl_config(review, config, session.related_person):
            logger.info('[HitlAutoResume] no match for session %s config %d, skip', session_id, config_id)
            return

        # 标记已尝试，防止 sweep 重复触发
        last_activity = session.last_activity or {}
        last_activity.setdefault('review', {})['hitl_auto_resumed'] = True
        session.last_activity = last_activity
        session.save(update_fields=['last_activity'])

        # ── 任务 3.4/3.5：新协议超时自动 resume 必须先过同一 canonical submission ──
        # legacy（无新协议暂停）完全保持既有行为；旧暂停已结束/被替代或身份歧义
        # 一律停止——迟到的超时不得把默认值提交给下一题。
        from agent import extensions as _ext_e2
        from agent.extensions import SLOT_WEB_SUBMISSION as _SLOT_E2
        _e2 = _ext_e2.get(_SLOT_E2)
        _timeout_run_id = str(
            review.get('pause_run_id') or session.run_id or '').strip()
        if _e2 is None:
            # 核心形态：无 canonical 仲裁，保持 legacy 整包行为。
            class _NoLookup:
                kind = 'none'
                reason = ''
                pause = None
            _timeout_lookup = _NoLookup()
        else:
            _timeout_lookup = _e2.resolve_timeout_pause(
                session_id=session_id, hitl_id=hitl_id or '',
                top_level_run_id=_timeout_run_id)
        if _timeout_lookup.kind == 'stale':
            logger.info(
                '[HitlAutoResume] 新协议暂停已结束/身份歧义（%s），'
                '超时不得作答新题 session=%s hitl_id=%s',
                _timeout_lookup.reason, session_id, hitl_id)
            return
        _timeout_pause = (_timeout_lookup.pause
                          if _timeout_lookup.kind == 'active' else None)

        group_name = session.group.name if session.group_id else ''
        user_id = f"{group_name}_system_timeout"

        # ── 路径 A: HITL resume（hitl_id 非空）──
        if hitl_id:
            user_feedback_schema = review.get('user_feedback_schema') or []
            user_input_schema = review.get('user_input_schema') or []
            user_selections = None
            user_inputs = None

            # 选择题
            if user_feedback_schema and isinstance(user_feedback_schema, list):
                first_feedback = user_feedback_schema[0] if isinstance(user_feedback_schema[0], dict) else {}
                options = first_feedback.get('options') or []
                current_labels = {str(o.get('label', '')) for o in options if isinstance(o, dict)}
                selected_values = [v for v in config.default_option_values if v in current_labels]
                if not selected_values and current_labels:
                    selected_values = [next(iter(current_labels))]
                user_selections = _build_user_selections_from_schema(
                    user_feedback_schema,
                    selected_value=selected_values[0] if selected_values else '',
                    selected_values=selected_values,
                )

            # 填空题
            elif user_input_schema and isinstance(user_input_schema, list):
                multi_user_inputs = []
                for item in user_input_schema:
                    if not isinstance(item, dict):
                        continue
                    name = str(item.get('name') or item.get('id') or '').strip()
                    if name:
                        multi_user_inputs.append({
                            'name': name,
                            'value': config.match_input_defaults.get(name, ''),
                        })
                user_inputs = _build_user_inputs_from_schema(
                    user_input_schema,
                    user_input='',
                    input_field_name='',
                    user_inputs=multi_user_inputs,
                )

            # # 工具确认
            # elif review.get('confirmation_requests'):
            #     confirmation_requests = review.get('confirmation_requests') or []
            #     confirmations = [
            #         {"id": cr.get("id", ""), "confirmed": True}
            #         for cr in confirmation_requests if isinstance(cr, dict)
            #     ]
            #     _spawn_detached_hitl_reconnect(
            #         session_id, hitl_id,
            #         user_inputs=None, user_selections=None,
            #         confirmations=confirmations,
            #         user_id=user_id,
            #     )
            #     logger.info('[HitlAutoResume] auto-confirmed session=%s, hitl_id=%s', session_id, hitl_id)
            #     default_desc = '自动确认工具执行'

            else:
                return

            # 选择题/填空题路径走这里
            if user_selections is not None or user_inputs is not None:
                if _timeout_pause is not None:
                    if _e2 is None or not _e2.pause_is_a_branch(pause=_timeout_pause):
                        logger.info(
                            '[HitlAutoResume] 活动新协议暂停非 A 分支，超时保守停止 '
                            'session=%s pause=%s', session_id, _timeout_pause.pk)
                        return
                    _timeout_claim = _e2.claim_timeout_submission(
                        pause=_timeout_pause,
                        answer_payload={
                            'user_inputs': user_inputs,
                            'user_selections': user_selections,
                        },
                        source_ref=hitl_id or '')
                    if not _timeout_claim.ok:
                        logger.info(
                            '[HitlAutoResume] 提交权已被作答/其他超时占用（%s），'
                            '跳过自动 resume session=%s', _timeout_claim.state,
                            session_id)
                        return
                logger.info(
                    '[HitlAutoResume] hitl_resume session=%s, hitl_id=%s',
                    session_id, hitl_id,
                )
                # E2：超时 resume 的权威结果回写由 IM 扩展承接；未注册时只跳过回写。
                from agent import extensions as _agent_extensions
                _e2_provider = _agent_extensions.get(
                    _agent_extensions.SLOT_WEB_SUBMISSION)
                _spawn_detached_hitl_reconnect(
                    session_id, hitl_id,
                    user_inputs=user_inputs,
                    user_selections=user_selections,
                    user_id=user_id,
                    pause=_timeout_pause,
                    on_pause_result=getattr(_e2_provider, 'record_for_pause', None),
                )
                if user_selections:
                    default_desc = f'选择: {selected_values}'
                else:
                    default_desc = f'填写: {multi_user_inputs}'

        # ── 路径 B: Workflow continue（hitl_id 为空，step_requirements 非空）──
        else:
            if _timeout_pause is not None:
                # B 分支 continue 无法在同步侧回报 submission 结果；存在活动新协议
                # 暂停时保守停止，保留暂停给用户作答，不绕过一次性提交权。
                logger.info(
                    '[HitlAutoResume] B 分支存在活动新协议暂停，超时保守停止 '
                    'session=%s pause=%s', session_id, _timeout_pause.pk)
                return
            step_reqs = review.get('step_requirements') or []
            if not isinstance(step_reqs, list) or not step_reqs:
                logger.info('[HitlAutoResume] no hitl_id and no step_requirements for session %s, skip', session_id)
                return

            # wizard 感知：B 分支主 agent
            # 本地多题 wizard 进行中（已收集未集齐）时跳过自动 resume，防用户答最后一题集齐瞬间
            # 被 hitl_auto_resume 抢先用原始未答 payload resume 致答案丢失。wizard_key =
            # hitl_id or pause_run_id（B 分支 hitl_id 空，用 pause_run_id 兜底，与 maybe_build /
            # _handle_wizard_collect 同口径）。集齐不拦（wizard 集齐 resume 可能已在进行，
            # 由 wizard 回调路径收口）。
            from django.core.cache import cache as _wiz_auto_cache
            from agent.extensions import SLOT_HITL_LIFECYCLE as _SLOT_E5
            _e5_wiz = _ext_e2.get(_SLOT_E5)
            _auto_hitl_ctx = _wiz_auto_cache.get(f'hitl_pause_ctx:{session_id}') or {}
            _auto_wizard_key = str(
                _auto_hitl_ctx.get('pause_run_id')
                or review.get('pause_run_id') or '').strip()
            if _auto_wizard_key and _e5_wiz is not None and _e5_wiz.wizard_in_progress(
                    session_id=session_id, wizard_key=_auto_wizard_key):
                logger.info(
                    '[HitlAutoResume] wizard 进行中，跳过自动 resume session=%s',
                    session_id)
                return

            req = _pick_latest_step_requirement(step_reqs)
            run_id = str(req.get('run_id') or review.get('pause_run_id') or '')
            if not run_id:
                logger.info('[HitlAutoResume] step_requirement has no run_id for session %s, skip', session_id)
                return

            # 构造用户回答，填入 step_requirement
            filled_step_reqs = copy.deepcopy(step_reqs)
            target_idx = next(
                (i for i, r in enumerate(step_reqs) if r is req), 0)

            # 从全部未答 executor_requirements 聚合 schema 用配置默认值填充（多 er 分发：
            # agno 一次暂停里每个 tool call 产生一条独立 er（如两次 get_user_input = 2 条），
            # 只取 er[-1] 会丢前序题——与 IM 卡片 wizard 路径「分发到全部未答 er」同口径，
            # 由 _fill_step_requirement_with_answer(distribute_all=True) 遍历分发；
            # 已答 er（多轮 loop_execute stale 轮）跳过，与 _pick_latest_step_requirement
            # 外层选「最新」口径一致）。
            from agent.utils.hitl_resume import _er_is_answered
            executor_reqs = req.get('executor_requirements') or []
            unanswered_ers = [
                er for er in executor_reqs
                if isinstance(er, dict) and not _er_is_answered(er)
            ]
            if not unanswered_ers:
                # 防御：无未答 er 时回退 er[-1]，保留既有兜底语义
                unanswered_ers = [executor_reqs[-1]] if executor_reqs else []

            selected_value = ''
            selected_values = []
            multi_selections = []     # [{values:[...]}]，按未答 er 原序聚合选择题答案
            multi_user_inputs = []    # [{name, value}]，按 name 跨 er 幂等匹配

            for er in unanswered_ers:
                tool_exec = er.get('tool_execution') or {} if isinstance(er, dict) else {}

                # 选择题
                er_feedback = (er.get('user_feedback_schema') or
                               (tool_exec.get('user_feedback_schema') if tool_exec else None) or [])
                if er_feedback and isinstance(er_feedback, list):
                    for item in er_feedback:
                        if not isinstance(item, dict):
                            continue
                        options = item.get('options') or []
                        labels = {str(o.get('label', '')) for o in options if isinstance(o, dict)}
                        vals = [v for v in config.default_option_values if v in labels]
                        if not vals and labels:
                            vals = [next(iter(labels))]
                        if vals:
                            multi_selections.append({'values': vals})

                # 填空题
                er_input = (er.get('user_input_schema') or
                            (tool_exec.get('user_input_schema') if tool_exec else None) or [])
                if er_input and isinstance(er_input, list):
                    for item in er_input:
                        if not isinstance(item, dict):
                            continue
                        name = str(item.get('name') or item.get('id') or '').strip()
                        if name:
                            multi_user_inputs.append({
                                'name': name,
                                'value': config.match_input_defaults.get(name, ''),
                            })

            # 无任何可填默认值时保守停止：工具确认类暂停（executor_requirement 无
            # selection/input schema）会收集到空答案，而 legacy 填充路径仍无条件置
            # ``tool_execution.answered = True``，continue 后 agno 视作「未确认/拒绝」，
            # 把「超时未响应」变成用户拒绝（现场：定时任务创建被判拒绝）。保持暂停。
            if not multi_selections and not any(
                    str(i.get('value') or '').strip() for i in multi_user_inputs):
                logger.info(
                    '[HitlAutoResume] 无可填默认值（疑似工具确认类暂停），跳过自动 resume '
                    'session=%s', session_id)
                return

            if multi_selections:
                _sel0_vals = multi_selections[0].get('values') or []
                selected_value = str(_sel0_vals[0]) if _sel0_vals else ''
                selected_values = _sel0_vals

            _fill_step_requirement_with_answer(
                filled_step_reqs[target_idx],
                selected_value=selected_value,
                selected_values=selected_values,
                multi_selections=multi_selections or None,
                user_input='',
                input_field_name='',
                user_inputs=multi_user_inputs or None,
                # 多未答 er 时即使纯 input-only（multi_selections 空）也遍历分发到全部 er
                distribute_all=len(unanswered_ers) > 1,
            )

            # 构造 session_state
            user_obj = session.user
            user_email = (user_obj.email or user_obj.username or '').strip() if user_obj else ''
            session_state_payload = session_commons.build_agno_session_state(
                group_name, user_email,
                user_name=(user_obj.last_name or user_obj.username or '') if user_obj else '',
                session_id=session_id,
            )

            base_url, workflow_id = _resolve_default_agno_endpoint()
            logger.info(
                '[HitlAutoResume] continue_workflow session=%s, run_id=%s',
                session_id, run_id,
            )
            # 主持群 → 主持循环 resume（stream_continue + 四回调 + 状态机，与卡片回调路径同口径）；
            # 非主持群 / 识别失败 → 现状 _spawn_detached_continue（web-only，零回归）。
            # 延迟导入避免 agent.tasks ↔ IM 卡片回调循环依赖。
            _e5_mod = _ext_e2.get(_SLOT_E5)
            mod_resp = (None if _e5_mod is None else
                        _e5_mod.moderator_continue_resume(
                            chat_session=session, session_id=session_id,
                            run_id=run_id, base_url=base_url,
                            workflow_id=workflow_id, user_id=user_id,
                            step_requirements=filled_step_reqs,
                            session_state=session_state_payload))
            if mod_resp is None:
                _spawn_detached_continue(
                    base_url=base_url,
                    workflow_id=workflow_id,
                    run_id=run_id,
                    session_id=session_id,
                    user_id=user_id,
                    step_requirements=filled_step_reqs,
                    session_state=session_state_payload,
                )

            if selected_values:
                default_desc = f'选择: {selected_values}'
            elif multi_user_inputs:
                default_desc = f'填写: {multi_user_inputs}'
            else:
                default_desc = '自动继续'

        # ── 更新 IM 卡片状态 + 超时通知（均经 E5；未注册时跳过）──
        from agent import extensions
        from agent.extensions import SLOT_HITL_LIFECYCLE
        _lifecycle = extensions.get(SLOT_HITL_LIFECYCLE)
        if _lifecycle is not None:
            try:
                _lifecycle.mark_timeout_submitted(
                    session_id=session_id, hitl_id=hitl_id)
            except Exception as exc:
                logger.warning('[HitlAutoResume] mark timeout submitted failed '
                               'session=%s: %s', session_id, exc)
        if _lifecycle is None:
            logger.info('[HitlAutoResume] IM 渠道未启用，跳过超时通知 session=%s',
                        session_id)
        else:
            try:
                _lifecycle.on_timeout_auto_resume(
                    session=session, session_id=session_id, config=config,
                    hitl_id=hitl_id, default_desc=default_desc)
            except Exception as exc:
                logger.warning('[HitlAutoResume] im timeout notify failed session=%s: %s',
                               session_id, exc)
    except Exception as exc:
        logger.error('[HitlAutoResume] error: session_id=%s, %s', session_id, exc, exc_info=True)
    finally:
        close_old_connections()


@shared_task(bind=True, ignore_result=True, name='agent.tasks.hitl_timeout_sweep')
def hitl_timeout_sweep(self):
    """Beat 兜底扫描：处理因 worker 重启/Redis 异常导致 countdown 任务丢失的 HITL 超时。

    注册方式（django-celery-beat admin 或 shell）：
        IntervalSchedule: every 5 minutes
        PeriodicTask: agent.tasks.hitl_timeout_sweep
    """
    close_old_connections()
    try:
        configs = list(HitlTimeoutConfig.objects.filter(enabled=True).select_related('group'))
        if not configs:
            return

        # 按 group 分组
        group_configs = {}
        for config in configs:
            group_configs.setdefault(config.group_id, []).append(config)

        now = timezone.now()
        resumed_count = 0

        for group_id, config_list in group_configs.items():
            min_timeout = min(c.timeout_hours for c in config_list)
            cutoff = now - timedelta(hours=min_timeout)
            stale_sessions = ChatSession.objects.filter(
                group_id=group_id,
                status='review',
                updated_at__lt=cutoff,
                updated_at__gte=now - timedelta(days=7),
                deleted=False,
            )
            for session in stale_sessions:
                review = (session.last_activity or {}).get('review', {})
                if review.get('hitl_auto_resumed'):
                    continue
                hitl_id = (review.get('hitl_id') or '').strip()

                # 找匹配的 config（同时校验该 config 的超时是否真的到了）
                for config in config_list:
                    if session.updated_at and (now - session.updated_at).total_seconds() < config.timeout_hours * 3600:
                        continue
                    if match_hitl_config(review, config, session.related_person):
                        logger.info('[HitlTimeoutSweep] auto-resuming session=%s, hitl_id=%s, config=%s',
                                    session.session_id, hitl_id, config.id)
                        hitl_auto_resume(session.session_id, hitl_id, config.id)
                        resumed_count += 1
                        break

        if resumed_count:
            logger.info('[HitlTimeoutSweep] dispatched %d auto-resume tasks', resumed_count)

    except Exception as exc:
        logger.error('[HitlTimeoutSweep] error: %s', exc, exc_info=True)
    finally:
        close_old_connections()


@shared_task(bind=True, ignore_result=True,
             name='agent.tasks.release_devices_for_session')
def release_devices_for_session(self, session_id: str):
    """ChatSession 离开 running/review 时，释放其占用的所有设备"""
    serialnos = list(DeviceSession.objects.filter(
        session_id=session_id).values_list('serialno', flat=True))
    if not serialnos:
        return

    cs = ChatSession.objects.filter(
        session_id=session_id).values('group__name').first()
    _, error = occupy_devices_on_dk(
        devices=serialnos, occupy=False, group=cs.get('group__name')) 
    if error:
        logger.error('[DeviceRelease] DK failed: session=%s, error=%s', session_id, error)

    DeviceSession.objects.filter(session_id=session_id).delete()
    logger.info('[DeviceRelease] session=%s, devices=%s', session_id, serialnos)
    

@shared_task(bind=True, ignore_result=True, name='agent.tasks.process_webhook_event')
def process_webhook_event(self, group_name, source, token, raw_data, user_id):
    from agent.utils.webhooks import (
        normalize_redmine_event, normalize_gitlab_event, evaluate_condition_tree, _trigger_all, forward_fallback,
        expert_target_team_id,
    )
    from agent.models import WebhookRule, DigitalWorker
    from django.contrib.auth import get_user_model

    User = get_user_model()
    try:
        user = User.objects.get(id=user_id)
    except User.DoesNotExist:
        logger.error('[WebhookTask] user_id=%s not found', user_id)
        return

    logger.info('[WebhookTask] processing event, group=%s, source=%s, user=%s', group_name, source, user.username)

    if source == 'redmine':
        event_data = normalize_redmine_event(raw_data)
        logger.info('[WebhookTask] normalized event: %s', json.dumps(event_data, ensure_ascii=False))
    elif source == 'gitlab':
        event_data = normalize_gitlab_event(raw_data)
        logger.info('[WebhookTask] normalized gitlab event: %s', json.dumps(event_data, ensure_ascii=False))
    else:
        event_data = raw_data

    event_json = json.dumps(event_data, ensure_ascii=False, indent=2)

    rules = list(
        WebhookRule.objects.filter(
            group__name=group_name, enabled=True,
            nature_rule='',
        ).only('name', 'condition_tree', 'targets', 'expert_targets')
    )
    user_rules = list(
        WebhookRule.objects.filter(
            group__name=group_name, enabled=True,
        ).exclude(nature_rule='').values_list('nature_rule', flat=True)
    )
    user_rules = [r.strip() for r in user_rules if r and r.strip()]

    if not rules:
        if user_rules:
            forward_fallback(group_name, token, event_data, user_rules)
        else:
            logger.info('[WebhookTask] no matched rule and no nature_rule, skip forward')
        return

    worker_ids = set()
    for rule in rules:
        for target in (rule.targets or []):
            tid = target.get('id', '')
            if tid:
                worker_ids.add(tid)

    workers_map = {}
    if worker_ids:
        workers_map = {
            str(w['pk']): w
            for w in DigitalWorker.objects.filter(
                pk__in=worker_ids, is_active=True
            ).values('pk', 'name', 'sample_prompt')
        }

    trigger_tasks = []
    matched_count = 0

    from agent.models import TASK_TYPE_WEBHOOK
    from agent.utils.task_notify_config import resolve_effective_notify_config
    _wh_group = None
    try:
        from api.models import Group as _Group
        _wh_group = _Group.objects.filter(name=group_name).first()
    except Exception:
        _wh_group = None

    for rule in rules:
        if not evaluate_condition_tree(rule.condition_tree, event_data):
            logger.info('[Webhook] rule="%s" not matched, event_key=%s', rule.name, event_data.get('event_key', ''))
            continue
        matched_count += 1
        logger.info('[Webhook] rule="%s" matched, event_key=%s', rule.name, event_data.get('event_key', ''))
        try:
            rule_notify_config = resolve_effective_notify_config(
                TASK_TYPE_WEBHOOK, rule.id, _wh_group)
        except Exception as exc:
            logger.warning('[Webhook] resolve notify_config failed rule=%s: %s', rule.name, exc)
            rule_notify_config = {}
        entries = [(t, False) for t in (rule.targets or [])] + \
                  [(t, True) for t in (rule.expert_targets or [])]
        for target, is_team in entries:
            target_id = expert_target_team_id(target) if is_team else target.get('id', '')
            prompt_override = (target.get('prompt') or '').strip()
            worker = None if is_team else workers_map.get(target_id)
            if not is_team and not worker:
                continue
            if is_team and not target_id:
                continue
            base_prompt = prompt_override or (worker['sample_prompt'] if worker else '')
            if base_prompt:
                placeholders = {**event_data, 'json': event_json}
                filled_prompt = base_prompt
                for k, v in placeholders.items():
                    filled_prompt = filled_prompt.replace('{' + k + '}', str(v))
                message = (
                    f'**任务指令：**\n{filled_prompt}\n\n'
                    f'**触发数据：**\n```json\n{event_json}\n```'
                )
            else:
                message = (
                    f'[Webhook 触发] 规则「{rule.name}」命中\n\n'
                    f'```json\n{event_json}\n```'
                )
            trigger_tasks.append({
                'group_name': group_name,
                'message': message,
                'target_type': 'expert_team' if is_team else 'worker',
                'team_id': target_id if is_team else '',
                'worker_name': worker['name'] if worker else '',
                'source': source,
                'rule_name': rule.name,
                'related_person': event_data.get('follow_qa', ''),
                'notifier': event_data.get('follow_qa_email', ''),
                'domain': event_data.get('domain', ''),
                'redmine_issue_id': event_data.get('issue_id', None),
                'issue_title': event_data.get('issue_title', ''),
                'notify_config': rule_notify_config,
            })

    if not trigger_tasks:
        if matched_count == 0:
            if user_rules:
                forward_fallback(group_name, token, event_data, user_rules)
            else:
                logger.info('[WebhookTask] no matched rule and no nature_rule, skip forward')
        logger.info('[WebhookTask] matched_rule_count=%d, triggered_target_count=0', matched_count)
        return

    session_ids = asyncio.run(_trigger_all(trigger_tasks, user))
    logger.info('[WebhookTask] matched_rule_count=%d, triggered_target_count=%d', matched_count, len(session_ids))


@shared_task(bind=True, max_retries=0, ignore_result=True,
             name='agent.tasks.dispatch_dw_offline_alert')
def dispatch_dw_offline_alert(self, worker_ids=None):
    """扫描离线数字员工并发送告警。

    - Beat 定时调用（无参数）：扫描所有离线 config
    - Consul watch 调用（传 worker_ids）：只扫指定 worker，用于 cooldown=0 立即通知
    """
    now = timezone.now()
    qs = (
        DigitalWorkerMonitorConfig.objects
        .select_related('digital_worker__group')
        .filter(enabled=True, last_offline_at__isnull=False,
                digital_worker__is_active=True)
    )
    if worker_ids:
        qs = qs.filter(digital_worker_id__in=worker_ids, cooldown_minutes=0)

    configs = list(qs)
    if not configs:
        return
    logger.info(
        '[dw_monitor] scan start: mode=%s, candidates=%d',
        'immediate' if worker_ids else 'beat', len(configs))

    sent_count = 0
    for config in configs:
        try:
            cooldown = timedelta(minutes=max(0, config.cooldown_minutes or 0))
            if now - config.last_offline_at < cooldown:
                continue

            should_send = False
            if config.last_alert_sent_at is None:
                should_send = True
            elif config.repeat_minutes and config.repeat_minutes > 0:
                if now - config.last_alert_sent_at >= timedelta(minutes=config.repeat_minutes):
                    should_send = True

            if not should_send:
                continue

            worker = config.digital_worker
            worker.monitor_config = config
            any_success = False
            for channel in (config.channels or []):
                if not channel.get('enabled', True):
                    continue
                ok, _ = send_offline_alert(worker, channel)
                if ok:
                    any_success = True

            if any_success:
                config.last_alert_sent_at = now
                config.save(update_fields=['last_alert_sent_at'])
                sent_count += 1
                logger.info(
                    '[dw_monitor] alert sent: worker=%s (id=%d), offline_since=%s',
                    worker.name, worker.pk, config.last_offline_at)
        except Exception as exc:
            logger.error(
                '[dw_monitor] alert failed for config %s: %s',
                config.pk, exc, exc_info=True)

    if sent_count:
        logger.info('[dw_monitor] scan done: sent=%d/%d', sent_count, len(configs))


@shared_task(bind=True, ignore_result=True, name='agent.tasks.process_hosted_worker_skills')
def process_hosted_worker_skills(self, digital_worker_id: str, skills: list, group_name: str = '',
                                 access_token: str = '', auth_user: str = '', cli='claudecode',
                                 old_skills: list = None) -> None:
    """异步处理 hosted 数字员工的 skills：下载上传文件存储、转发主 Agent、回写 DB。

    access_token/auth_user 由 HTTP 层透传，用于获取真实用户认证。
    old_skills 为 save_func 覆盖前的旧 skills（仍带 url），用于合并，避免本轮失败技能
    冲掉上轮成功的 url。
    """
    close_old_connections()
    try:
        from agent.utils.dw_utils import forward_skill_digital_worker

        result = forward_skill_digital_worker(
            digital_worker_id, skills, group_name=group_name,
            access_token=access_token, auth_user=auth_user, cli=cli)

        worker = DigitalWorker.objects.filter(name=digital_worker_id).first()
        if worker:
            # 合并 skills：低优先先写，高优先后写覆盖（failed < old < success），
            # 再按本轮提交去重过滤，未提交的旧技能丢弃。
            by_id = {}
            for src in (result.get('failed_skills', []),
                        old_skills or [],
                        result.get('skills', [])):
                for s in src:
                    sid = s.get('skill_id') if isinstance(s, dict) else None
                    if sid:
                        by_id[sid] = s
            merged, seen = [], set()
            for s in (skills or []):
                sid = s.get('skill_id')
                if sid and sid not in seen and sid in by_id:
                    seen.add(sid)
                    merged.append(by_id[sid])
            worker.skills = merged
            worker.save(update_fields=['skills'])

        if result.get('failed_skills'):
            logger.warning(
                '[HostedWorker] %s: %d 个技能处理失败: %s',
                digital_worker_id, len(result['failed_skills']), result['failed_skills'])
    except Exception as exc:
        logger.error('[HostedWorker] %s 处理异常: %s', digital_worker_id, exc, exc_info=True)
    finally:
        close_old_connections()


# ── 自动化任务消息提醒：事件投递 + 超时扫描 ──────────────────────────────────

_NOTIFY_MAX_TARGETS_PER_EVENT = 20


@shared_task(bind=True, ignore_result=True, name='agent.tasks.dispatch_notify_event')
def dispatch_notify_event(self, session_id: str, event_type: str):
    """按事件投递提醒，每目标一条流水 + 幂等键防重放。

    读 ChatSession.notify_config，事件未订阅则跳过；task_creator/related_person 动态解析。
    """
    close_old_connections()
    from agent.models import ChatSession, SessionNotifyLog
    from agent.utils.task_notify_config import expand_targets, deliver_to_target

    chat_session = ChatSession.objects.select_related('group', 'user').filter(
        session_id=session_id).first()
    if not chat_session:
        return
    config = chat_session.notify_config or {}
    if event_type not in (config.get('events') or []):
        return

    task_type = config.get('task_type') or (chat_session.task_type or '')
    task_id = config.get('task_id') or 0
    config_source = config.get('config_source') or 'task'

    targets = expand_targets(config, chat_session)[:_NOTIFY_MAX_TARGETS_PER_EVENT]

    for target in targets:
        log = SessionNotifyLog.objects.create(
            task_type=task_type or '', task_id=task_id,
            group=chat_session.group,
            execution_id=session_id, event_type=event_type,
            target_type=target['target_type'], target_key=target['target_key'],
            target_display=target.get('target_display', ''),
            config_source=config_source,
            status=SessionNotifyLog.STATUS_FAILED,
        )
        ok, err = deliver_to_target(target, chat_session, event_type, config)
        log.status = SessionNotifyLog.STATUS_SUCCESS if ok else SessionNotifyLog.STATUS_FAILED
        log.error_message = err or ''
        log.save(update_fields=['status', 'error_message'])


@shared_task(bind=True, ignore_result=True, name='agent.tasks.notify_timeout_sweep')
def notify_timeout_sweep(self):
    """Beat 周期扫描 running/review 的 ChatSession，命中超时阈值发 on_timeout。

    阈值取 notify_config.timeout_minutes（建 session 时已解析，含全局兜底回退）。
    与 hitl_timeout_sweep 阈值独立：只提醒、不改任务状态、不中断执行。

    去重：命中后在 notify_config 落 on_timeout_notified 标记，下一轮直接跳过；
    额外用批量查出的历史 on_timeout 流水兜底（跨重启/标记缺失时不重发）。

    注册方式（django-celery-beat admin 或 shell）：
        IntervalSchedule: every 60 seconds
        PeriodicTask: agent.tasks.notify_timeout_sweep
    """
    close_old_connections()
    from agent.models import ChatSession, SessionFunction, SessionNotifyLog
    from django.db.models import Max

    now = timezone.now()
    try:
        running = list(ChatSession.objects.filter(
            status__in=['running', 'review'], deleted=False,
            created_at__gte=now - timedelta(days=2),
        ).exclude(notify_config__mode='off')
        .only('id', 'session_id', 'created_at', 'notify_config', 'status'))
        if not running:
            return

        session_ids = [cs.session_id for cs in running]

        # 批量取每个 session 最近一轮 SessionFunction 的 created_at（超时起算点）
        latest_sf = dict(
            SessionFunction.objects
            .filter(session_id__in=session_ids)
            .values('session_id')
            .annotate(last_round=Max('created_at'))
            .values_list('session_id', 'last_round')
        )
        # 批量取已发过 on_timeout 的 session（去重兜底，避免 for 内逐条 exists 查询）
        notified_ids = set(
            SessionNotifyLog.objects
            .filter(execution_id__in=session_ids, event_type='on_timeout')
            .values_list('execution_id', flat=True)
        )

        hit = 0
        for cs in running:
            config = cs.notify_config or {}
            tm = config.get('timeout_minutes')
            if not tm:
                continue
            # 超时起算点：最近一轮对话的创建时间，无 SessionFunction 时回退 session 创建时间
            anchor = latest_sf.get(cs.session_id) or cs.created_at
            if not anchor or (now - anchor) < timedelta(minutes=tm):
                continue
            # 去重：已标记 or 已有历史流水 → 跳过（内存判断，无 DB 查询）
            if cs.session_id in notified_ids:
                continue
            if 'on_timeout' not in (config.get('events') or []):
                continue
            # 命中超时：只按订阅发 on_timeout，不改任务状态
            # 单个 session 发送失败不影响其它 session，继续下一个
            try:
                dispatch_notify_event(cs.session_id, 'on_timeout')
                hit += 1
            except Exception as exc:
                logger.error('[NotifyTimeoutSweep] dispatch failed session=%s: %s',
                             cs.session_id, exc, exc_info=True)
        if hit:
            logger.info('[NotifyTimeoutSweep] notified %d sessions on_timeout', hit)
    except Exception as exc:
        logger.error('[NotifyTimeoutSweep] error: %s', exc, exc_info=True)
    finally:
        close_old_connections()
