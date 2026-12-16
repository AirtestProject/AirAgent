


import logging

from django.db.models import Q
from django.db.models.aggregates import Count
from django.utils import timezone
from rest_framework import status
from rest_framework.response import Response

from agent.models import ChatSession, TaskInfo
from agent.tasks import push_session_stats, release_devices_for_session
from agent.utils import session_commons
from agent.utils.common import clean_character_mixed
from agent.utils.agno import _build_headers
from aiplatform import settings
from api.platforms.proxy import proxy_api_request
from aiplatform import settings
from agent.models import SessionFunction, TestAgentSession, DigitalWorker
from agent.serializers import SessionFunctionSerializer
from api.models import UserSettings
from agent.utils.common import username2email
from agent.utils.s3_client import build_group_prefix, build_prefix
from api.storage.common import resolve_access_url

logger = logging.getLogger(__name__)


def _replay_taskinfo_events(session, session_id, user):
    """根据 TaskInfo 表中的现有记录，向 WebSocket 补发 TaskInfo 事件。

    触发场景：用户调用 GET /chat-session/runs/，可能是页面初次加载
    或断线重连。原有 TaskInfoViewSet.start/video 只在事件发生瞬间推送，
    此前错过的客户端无法恢复 UI 状态，这里按 status 重放。
    消息格式与 start/video 完全一致（由 push_task_info 统一构造），
    额外携带 replay=True 让前端可识别补发场景。
    """
    group_name = getattr(getattr(session, 'group', None), 'name', None)
    if not group_name:
        return

    # 同一 (session_id, run_id) 可能存在多条 TaskInfo（参见 timers.py 中的
    # 兜底 create 逻辑），按 run_id 取最新一条
    session_is_active = session.status in ('running', 'review')

    # 若 session 不在 running/review，将 status=0 的 TaskInfo 置为 2
    if not session_is_active:
        TaskInfo.objects.filter(session_id=session_id, status=0).update(status=2)

    task_infos = (
        TaskInfo.objects
        .filter(session_id=session_id)
        .order_by('id')
    )
    for ti in task_infos:
        # 只推送: status=0 且 session 活跃，或 status=2 且 video_url 不为空
        if ti.status == 0 and session_is_active:
            pass
        elif ti.status == 2 and ti.video_url:
            pass
        else:
            continue
        if user and user.is_authenticated:
            consumer_group_name = f"multi_agent_single_user_{user.id}" 
            session_commons.push_task_info(
                consumer_group_name=consumer_group_name,
                session_id=session_id,
                run_id=ti.run_id,
                stream=ti.stream if ti.stream else f'{ti.session_id}_{ti.run_id}',
                group_name=group_name,
                status=ti.status,
                video_url=ti.video_url,
                replay=True,
                label=ti.label,
                metadata=ti.metadata,
            )
            

def _build_bm_result(bm_record, im_group_info):
    results = {
        "run_input": bm_record.input_text,
        "content": str(bm_record.results),
        "events":[{
            "event": "WorkflowCompleted",
            "run_id": "4eecc8ab-082c-4032-a5bc-91ceb5742c01",
            "content": str(bm_record.results),
            "created_at": 1778126992,
            "session_id": "d4246c19-e53d-4f33-b60a-c4e7b79eef4d",
            "workflow_id": "orchestrationworkflow",
            "content_type": "str",
            "workflow_name": "OrchestrationWorkflow"
            }],
        "conetnt_type": "list",
        "run_id": "1111111-1111-1111-1111-111111111111",
        "status": "COMPLETED",
        "im_group": im_group_info,
    }
    return results


def _handle_review_runs(request, session, session_id, im_group_info=None):
    """处理 trigger_source='knowledge-review' 的 runs 请求。

    1. 始终构造一个"伪 run"，包含 KnowledgeReview 审核明细数据。
    2. 尝试从 Agno 拉取真实 runs（审核通过后触发 agent 执行才有）。
    3. 最终返回 [伪_run, *agno_runs]。
    """
    from collections import Counter
    from knowledge.models import KnowledgeReview
    from knowledge.serializers import KnowledgeReviewSerializer

    reviews = list(
        (KnowledgeReview.objects
         .filter(review_session_id=session_id)
         | KnowledgeReview.objects
         .filter(review_session_ids__contains=[session_id])
        ).select_related('directory', 'record').distinct()
    )
    mode_counter = Counter(r.mode for r in reviews)
    status_counter = Counter(r.status for r in reviews)
    admins_snapshot = reviews[0].admins_snapshot if reviews else []
    active = reviews[0].status != 'superseded' if reviews else False
    # 命中目录的完整 S3 路径前缀（取最上层/最短的目录路径）
    directory_paths = [
        r.directory.s3_path for r in reviews
        if r.directory_id and r.directory and r.directory.s3_path
    ]
    directory_path = min(directory_paths, key=len) if directory_paths else ''

    # 反查上游 KB session 的触发方式与触发人
    # review.record.kb_session_id → ChatSession（即上游 KB workflow session）
    kb_trigger = ''
    kb_trigger_by = ''
    kb_session_id = ''
    for r in reviews:
        if r.record_id and r.record and r.record.kb_session_id:
            kb_session_id = r.record.kb_session_id
            break
    if kb_session_id:
        kb_session = (
            ChatSession.objects
            .filter(session_id=kb_session_id)
            .select_related('user')
            .first()
        )
        if kb_session:
            kb_trigger = kb_session.trigger or ''
            if kb_session.user:
                kb_trigger_by = (
                    kb_session.user.last_name
                    or kb_session.user.username
                    or ''
                )

    # 构造"伪 run"
    review_run = {
        'run_id': session_id,
        'status': 'REVIEW',
        'active': active,
        'content_type': 'knowledge-review',
        'group_name': session.group.name if session.group else '',
        'shared_usernames': session.shared_usernames,
        'run_input': "管线刚完成一轮知识更新，以下模块有新的知识变更需要您审核：",
        "created_at": session.created_at.strftime('%Y-%m-%dT%H:%M:%SZ') if session.created_at else None,
        'content': {
            'session_id': session_id,
            'title': session.title or '',
            'session_status': session.status or 'pending',
            'admins_snapshot': admins_snapshot,
            'directory_path': directory_path,
            'kb_session_id': kb_session_id,
            'kb_trigger_by': kb_trigger_by,
            'kb_trigger': kb_trigger,
            'stats': {
                'added': mode_counter.get('added', 0),
                'modified': mode_counter.get('modified', 0),
                'deleted': mode_counter.get('deleted', 0),
                'approved': status_counter.get('approved', 0),
                'rejected': status_counter.get('rejected', 0),
                'pending': status_counter.get('pending', 0),
                'total': len(reviews),
            },
            'reviews': KnowledgeReviewSerializer(reviews, many=True).data,
        },
        'events': [],
        'im_group': im_group_info,
    }

    # 尝试从 Agno 拉取真实 runs（审核通过后触发 agent 执行才有）
    agno_runs = []
    try:
        url = f"{settings.AGNO_BASE_URL}/sessions/{session_id}/runs?type={settings.AGNO_MODE[:-1]}"
        headers = _build_headers()
        agno_resp = proxy_api_request(request, url, 'GET', headers=headers)
        if agno_resp.status_code == 200:
            agno_data = agno_resp.data
            if isinstance(agno_data, list):
                agno_runs = agno_data
    except Exception as exc:
        logger.debug(
            f"[Review] Agno runs 拉取跳过: session_id={session_id}, error={exc}"
        )

    result_list = [review_run] + agno_runs

    if 'share_token' not in request.query_params:
        return Response(result_list)
    else:
        return Response({
            'data': result_list,
            'title': session.title,
            'session_id': session_id,
            'group_name': session.group.name,
            'im_group': im_group_info,
        })


def update_session_activity(session_id, new_status, new_last_activity, ts_value, reason):
    """更新 session 状态/最近动态（纯 service，不依赖 request/Response）。

    入参已由视图层完成初步核验（存在性/枚举/类型/timestamp 解析）。
    这里负责当前 session 查询、条件 UPDATE、异步通知与 WebSocket 推送。
    返回 ``(http_status_code, data)``；data 为 None 表示无响应体的成功。
    """
    # 查询当前 session 信息（scope/group_name 用于 WS 推送；status 用于 review 通知判定）
    current = ChatSession.objects.filter(session_id=session_id).values(
        'scope', 'group__name', 'group__department', 'status', 'trigger', 'agent_names',
        'related_person', 'user__username',
    ).first()
    if not current:
        return status.HTTP_404_NOT_FOUND, {'error': 'session not found'}

    # 构建更新字段
    update_fields = {}
    now = timezone.now()
    
    # 做一层兜底，status 不会由 completed/failed/timeout/cancelled 变回 cancelled、timeout
    if new_status in ['cancelled', 'timeout'] and \
        current['status'] in ('completed', 'failed', 'cancelled', 'timeout'):
        logger.warning(
            "[activity] ignore cancelled/timeout for completed/failed/cancelled/timeout session: "
            "session_id=%s, current_status=%s, new_status=%s",
            session_id, current['status'], new_status)
        return status.HTTP_200_OK, {
            'skipped': True,
            'reason': 'ignore cancelled/timeout for completed/failed/cancelled/timeout session'}
        
    # 不是用户主动取消的取消，为超时
    is_user_cancelled = bool(reason) and reason.startswith('user ') and reason.endswith('cancelled')
    if not is_user_cancelled and new_status == 'cancelled':
        new_status = 'timeout'
        
    if new_status is not None:
        update_fields['status'] = new_status
        if new_status in ('completed', 'failed'):
            update_fields['end_at'] = now
    if new_last_activity is not None:
        update_fields['last_activity'] = new_last_activity
        new_names = session_commons.extract_agent_names(new_last_activity)
        existing_names = set(current.get('agent_names') or [])
        update_fields['agent_names'] = list(existing_names | new_names)
    # 只要有任何字段要改，就显式刷新 updated_at
    # （QuerySet.update() 不会触发 auto_now，必须手动带上）
    if update_fields:
        update_fields['updated_at'] = now

    # 带 ts 条件的 UPDATE：保证同一 session 只有 ts 更晚的请求能写入
    # ─────────────────────────────────────────────────────────────
    # 即使并发请求先后抵达 DB，也只有最大 ts 的那条能产生影响：
    # 1) A(ts=100) 先到：WHERE NULL OR <100 成立 → 写入 ts=100
    # 2) B(ts=200) 后到：WHERE <200 成立 → 写入 ts=200
    # 1') B(ts=200) 先到：WHERE NULL OR <200 成立 → 写入 ts=200
    # 2') A(ts=100) 后到：WHERE <100 不成立 → 0 行更新，本次请求被 DB 层丢弃
    # 未携带 timestamp 时退化为普通 UPDATE，保持向后兼容。
    qs = ChatSession.objects.filter(session_id=session_id)
    if ts_value is not None:
        update_fields['status_ts'] = ts_value
        qs = qs.filter(
            Q(status_ts__isnull=True) | Q(status_ts__lt=ts_value))

    rows = qs.update(**update_fields) if update_fields else 0

    if ts_value is not None and rows == 0:
        logger.info(
            "[activity] drop stale event: session_id=%s, ts=%s",
            session_id, format(ts_value, 'f'))
        return status.HTTP_200_OK, {'skipped': True, 'reason': 'stale_timestamp'}


    # 这里的超时场景：
    # 1、HITL 超时未处理，agent 主动取消，并上报 hitl timeout
    # ── HITL 超时或取消：更新卡片状态 + 发送超时通知，会上报两次，增加过滤，如果已经是 timeout, 则不发送 ──
    if rows > 0 and new_status in ['timeout', 'cancelled'] and current['status'] == 'review':
        from agent.tasks import handle_hitl_timeout_activity
        handle_hitl_timeout_activity.delay(session_id, current['status'], new_status)

    # ── 定时任务结果通知：状态真实翻转才发事件 ──
    # on_commit 等到事务提交后再投递，避免 worker 读到旧状态或给回滚的变更发通知。
    if rows > 0 and new_status in ('review', 'completed', 'failed', 'timeout', 'cancelled') \
            and new_status != current['status']:
        def _publish_result_activity(sid=session_id, activity_status=new_status):
            try:
                from agent.tasks import consume_task_result_activity
                consume_task_result_activity.delay(sid, activity_status)
            except Exception:
                logger.warning('[activity] result notify publish failed session_id=%s status=%s',
                               sid, activity_status, exc_info=True)
        from django.db import transaction
        transaction.on_commit(_publish_result_activity)

    # ── notify_config 事件投递（on_hitl 单独走 IM 卡片，不走此通道）──
    if rows > 0 and new_status and new_status != current['status']:
        _NOTIFY_STATUS_EVENT = {
            'completed': 'on_success',
            'failed': 'on_failure',
        }
        event = _NOTIFY_STATUS_EVENT.get(new_status)
        if event:
            try:
                nc = ChatSession.objects.filter(session_id=session_id).values_list(
                    'notify_config', flat=True).first()
                if nc and event in (nc.get('events') or []):
                    from agent.tasks import dispatch_notify_event
                    dispatch_notify_event.delay(session_id, event)
            except Exception as exc:
                logger.warning(
                    "[activity] dispatch_notify_event failed: session_id=%s, event=%s, error=%s",
                    session_id, event, exc)

    # ── review IM 卡片通知（on_hitl 保持原有发卡逻辑）──
    external_execution = (new_last_activity.get('review') or {}).get(
        'external_execution', False) if new_last_activity else False
    if (rows > 0
            and not external_execution
            and new_status == 'review'
            and (current['status'] or '') != 'review'):
        try:
            from agent.tasks import notify_session_review
            notify_session_review.delay(session_id, current['trigger'], current['group__name'])
        except Exception as exc:
            logger.warning(
                f"[activity] notify_session_review failed: "
                f"session_id={session_id}, error={exc}")

    # ── 实时统计推送（异步） ──
    if rows > 0 and new_status is not None:
        try:
            push_session_stats.delay(
                current.get('group__name') or '',
                current.get('group__department') or '')
            if new_status in ('completed', 'failed', 'cancelled'):
                release_devices_for_session.delay(session_id)
        except Exception as exc:
            logger.warning(
                f"[activity] push_session_stats or release_devices_for_session failed: "
                f"session_id={session_id}, error={exc}")

    # ── WebSocket 推送──
    if current['group__name']:
        session_commons.push_session_updated(
            session_id=session_id,
            group_name=current['group__name'],
            status=new_status,
            end_at=update_fields.get('end_at'),
            last_activity=new_last_activity,
            related_person=current.get('related_person') or [],
            owner_username=current.get('user__username') or '',
            scope=current.get('scope') or 'project'
        )
    return status.HTTP_200_OK, None
        
def compute_session_stats(queryset, related_me, related_person, user):
    counts = queryset.aggregate(
        running=Count('id', filter=Q(status='running')),
        review=Count('id', filter=Q(status='review')),
        completed=Count('id', filter=Q(status__in=['completed', 'failed', 'cancelled'])),
        timeout=Count('id', filter=Q(status='timeout')),
    )
    counts['total'] = counts['running'] + counts['review'] \
        + counts['completed'] + counts['timeout']

    person_map = {}
    for session in queryset.select_related('user').only('related_person', 'status', 'user', 'trigger'):
        st = session.status or ''
        if isinstance(session.related_person, str):
            continue
        persons = session.related_person or []
        if not persons:
            # related_person 为空且为手动触发时，回退到 user
            if session.trigger == 'manual' and session.user:
                persons = [session.user.last_name]
            else:
                continue
        for person in persons:
            person = clean_character_mixed(person)
            if person not in person_map:
                person_map[person] = {'review': 0, 'incomplete': 0, 'completed': 0, 'timeout': 0}
            bucket = person_map[person]
            if st == 'review':
                bucket['review'] += 1
            if st == 'timeout':
                bucket['timeout'] += 1
            if st in ('running', 'review', 'timeout'):
                bucket['incomplete'] += 1
            elif st in ('completed', 'cancelled', 'failed'):
                bucket['completed'] += 1

    person_stats = []
    for person, data in person_map.items():
        total = data['incomplete'] + data['completed']
        rate = round(data['completed'] / total * 100, 2) if total > 0 else 0
        person_stats.append({
            'person': person,
            'review': data['review'],
            'timeout': data['timeout'],
            'incomplete': data['incomplete'],
            'completed': data['completed'],
            'completion_rate': rate,
        })
    person_stats.sort(key=lambda x: x['completion_rate'])

    
    if related_me and related_me.lower() in ('true', '1'):
        me = user.username
        me_last = user.last_name or ''
        person_stats = [p for p in person_stats if p['person'] in (me, me_last)]
    elif related_person:
        person_stats = [p for p in person_stats if related_person in p['person']]

    counts['person_stats'] = person_stats
    return counts


def get_session_data(session_id, run_id, session):
    """组装 session 的所有关联数据。session 已由视图层核验，返回 dict。"""
    # 优先从 SessionFunction 读取 skills 和 bm_docsets，未找到时回退 ChatSession
    # 按 id 升序遍历，确保最后一条 SessionFunction 即最后一次调用
    if not run_id:
        sf = SessionFunction.objects.filter(session_id=session_id).order_by('id')
    else:
        sf = SessionFunction.objects.filter(
            session_id=session_id, run_id=run_id).order_by('id')
    data = SessionFunctionSerializer(sf, many=True).data
    skills = []
    bm_docsets = []
    attachments = []
    seen_skill_ids = set()  # 用于记录已经见过的skill_id
    seen_docset_ids = set()  # 用于记录已经见过的docset_id
    last_workers = []  # 最后一轮（即最后一条非空 digital_workers）的全部 worker
    last_teams = []  # 最后一轮（即最后一条非空 expert_team_snapshot）的专家团载荷
    post_hook = {}  # 最近一条 SessionFunction 关联的 post_hook
    for item in data:
        if item.get("skills_file_urls"):
            for skill_item in item["skills_file_urls"]:
                skill_id = skill_item.get('skill_id')
                if skill_id and skill_id not in seen_skill_ids:
                    skills.append(skill_item)
                    seen_skill_ids.add(skill_id)
                elif not skill_id:  # 如果没有skill_id，仍然添加
                    skills.append(skill_item)

        if item.get("bm_docsets"):
            for docset_item in item["bm_docsets"]:
                docset_id = docset_item.get('docset_id')
                if docset_id and docset_id not in seen_docset_ids:
                    bm_docsets.append(docset_item)
                    seen_docset_ids.add(docset_id)
                elif not docset_id:  # 如果没有docset_id，仍然添加
                    bm_docsets.append(docset_item)

        if item.get("files"):
            # 给 files 刷新文件存储 URL
            for file in item["files"]:
                file["url"] = resolve_access_url(file.get("url"))
            attachments.extend(item["files"])

        # 仅保留最后一条非空的专家团快照（触发时刻快照，不再回查 DB）
        if item.get("expert_team_snapshot"):
            if isinstance(item["expert_team_snapshot"], list):
                last_teams = item["expert_team_snapshot"]

        # 仅保留最后一条非空 digital_workers 的全部 worker
        if item.get("digital_workers"):
            current = [
                w for w in item["digital_workers"]
                if isinstance(w, dict) and w.get("name")
            ]
            if current:
                last_workers = current

        # 取最近一条 SessionFunction 的 post_hook（按 id 升序遍历，后写覆盖前值，空值也覆盖）
        post_hook = item.get("post_hook") or {}

    # 批量查询 DigitalWorker，补充可见性和可用范围和agent_url
    digital_workers_list = []
    if last_workers:
        names = [w["name"] for w in last_workers]
        worker_map = {
            w.name: w for w in DigitalWorker.objects.filter(
                name__in=names, is_active=True
            ).select_related('group', 'created_by')
        }
        for entry in last_workers:
            obj = worker_map.get(entry.get("name"))
            if obj:
                entry['group_name'] = obj.group.name if obj.group_id else ''
                entry['agent_url'] = obj.agent_url
                if obj.visibility == 'global':
                    scope = ['public']
                else:
                    scope = []
                    if obj.scope_group_names:
                        scope.extend(obj.scope_group_names)
                    if obj.scope_usernames:
                        scope.extend([username2email(u) for u in obj.scope_usernames])
                entry["visibility"] = scope
            else:
                entry['group_name'] = ''
                entry.setdefault('agent_url', '')
                entry["visibility"] = ['public']
        digital_workers_list = last_workers

    # 获取 test_agent_info 数据，保持原有格式
    test_agent = {}
    if session.task_type == 'bug-agent':
        try:
            test_agent_session = TestAgentSession.objects.get(session_id=session_id)
            test_agent = {
                "session_id": test_agent_session.test_agent_session_id,
                "version": test_agent_session.version,
            }
        except TestAgentSession.DoesNotExist:
            test_agent = {}

    # 获取 user_settings
    agent_reply_summary = True
    user_settings = UserSettings.objects.filter(user=session.user).first()
    if user_settings:
        agent_reply_summary = user_settings.agent_reply_summary

    # 构造响应数据
    response_data = {
        "session_id": session_id,
        "skills": skills,
        "bm_docsets": bm_docsets,
        "attachments": attachments,
        "knowledge": {
            "type": "s3",
            "endpoint": settings.S3_ENDPOINT,
            "bucket": settings.S3_BUCKET_NAME,
            "personal_space": build_prefix(
                group_name=session.group.name, username=session.user.email.split('@')[0]) if session.scope == 'private' else '',
            "group_space": build_group_prefix(group_name=session.group.name),
        },
        "digital_workers": digital_workers_list,
        # 专家团与 digital_workers 同处 session_data，编排侧按团队整体调度
        "expert_teams": last_teams,
        "post_hook": post_hook,
        "model": getattr(session, 'model', '') or '',
        "access_token": None,
        "agent_reply_summary": agent_reply_summary,
    }

    # 获取用户的 access_token
    try:
        from api.utils.common import get_user_access_token
        user_token = get_user_access_token(session.user)
        response_data["access_token"] = user_token  # 有效 Token 或 None
    except Exception as e:
        logger.warning(f"[SessionData] Failed to get access_token: {e}")

    if test_agent:
        response_data["test_agent"] = test_agent
    return response_data
