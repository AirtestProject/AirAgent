"""数字员工异步任务 API。

数字员工侧：注册（create）、统一上报（report，进度与终态共用）。
主 Agent 侧：结果查询（result）、通知确认（confirm）。

鉴权：GROUP_COMMON_PERMISSIONS_WITH_ROBOT（组成员/部门管理员/系统管理员/
BugAgent 机器人），组归属由 BasePermission 从请求的 session_id / group_name
解析；view 层再校验 job 与组绑定，防跨组越权。
"""
import logging
import re

from django.db import IntegrityError, transaction
from django.shortcuts import get_object_or_404
from rest_framework import status, viewsets
from rest_framework.decorators import action
from rest_framework.response import Response

from agent.models import AsyncJob, ChatSession, DigitalWorker
from agent.serializers import AsyncJobSerializer
from agent.utils.session_commons import _send_to_group
from api.models import AdminUser
from api.permissions import GROUP_COMMON_PERMISSIONS_WITH_ROBOT

logger = logging.getLogger(__name__)

ROBOT_USERNAMES = ('bugagent_robot',)


def _push_job_event(job, event: str) -> None:
    """向 session 频道推送异步任务完整内容（注册/更新），供前端实时刷新。"""
    data = dict(AsyncJobSerializer(job).data)
    data['event'] = event
    _send_to_group(f'multi_agent_session_{job.session_id}', data)


def _request_group_name(request):
    """从 query 或 body 提取 group_name（供 job 归属比对）。"""
    group_name = request.query_params.get('group_name') or ''
    if not group_name and isinstance(request.data, dict):
        group_name = request.data.get('group_name') or ''
    return group_name.strip()


def _is_privileged(request):
    """机器人或系统管理员：免 job 归属比对。"""
    if request.user.username in ROBOT_USERNAMES:
        return True
    return AdminUser.objects.filter(username=request.user.username).exists()


def _check_job_group(request, job) -> Response | None:
    """校验请求方所在组与 job 归属组一致，不一致 403。"""
    if _is_privileged(request) or job.group is None:
        return None
    group_name = _request_group_name(request)
    if not group_name or group_name.lower() != job.group.name.lower():
        return Response({'error': '无权操作该组的异步任务'},
                        status=status.HTTP_403_FORBIDDEN)
    return None


class AsyncJobViewSet(viewsets.ViewSet):
    """数字员工异步任务。"""

    permission_classes = GROUP_COMMON_PERMISSIONS_WITH_ROBOT
    lookup_value_regex = '[0-9a-fA-F-]+'

    # ── 注册：POST /agent/async-jobs ────────────────────────────────────

    def create(self, request):
        """注册异步任务，返回 job_id。

        组归属从 session_id 对应的 ChatSession 解析（权限层同步用它校验
        组内身份）；worker_name 若提供则校验其属于同组。

        幂等键规则：调用方只传业务键（client_key），平台拼接
        ``aj:{group_id}:{session_id}:{client_key}`` 作为最终 idempotency_key，
        幂等域 = 项目组 + 会话 + 业务键，跨组/跨会话天然隔离，调用方
        各项目自行定义业务键标准也不会互撞。
        """
        session_id = (request.data.get('session_id') or '').strip()
        client_key = (request.data.get('idempotency_key') or '').strip()
        description = (request.data.get('description') or '').strip()
        worker_name = (request.data.get('worker_name') or '').strip()
        join_context = request.data.get('join_context')
        join_context = True if join_context is None else bool(join_context)

        if not session_id or not client_key or not description:
            return Response(
                {'error': 'session_id, idempotency_key, description 均不能为空'},
                status=status.HTTP_400_BAD_REQUEST)

        # 业务键字符集/长度约束（防注入 composite 键、防超 255 上限）
        if len(client_key) > 128:
            return Response({'error': 'idempotency_key 长度不能超过 128'},
                            status=status.HTTP_400_BAD_REQUEST)
        if not re.fullmatch(r'[A-Za-z0-9._:@-]+', client_key):
            return Response(
                {'error': 'idempotency_key 仅允许字母、数字与 . _ : @ -'},
                status=status.HTTP_400_BAD_REQUEST)

        # 会话必须存在且已挂组：组归属与权限判定都依赖它
        chat_session = get_object_or_404(
            ChatSession, session_id=session_id, deleted=False)


        idempotency_key = f'aj:{chat_session.group_id}:{session_id}:{client_key}'

        existing = AsyncJob.objects.filter(idempotency_key=idempotency_key).first()
        if existing:
            return Response({'job_id': str(existing.job_id)}, status=status.HTTP_200_OK)

        try:
            with transaction.atomic():
                job = AsyncJob.objects.create(
                    session_id=session_id,
                    group=chat_session.group,
                    created_by=request.user,
                    idempotency_key=idempotency_key,
                    worker_name=worker_name,
                    description=description,
                    join_context=join_context,
                )
        except IntegrityError:
            # 并发下唯一键冲突：返回已存在记录
            existing = AsyncJob.objects.filter(idempotency_key=idempotency_key).first()
            if existing:
                return Response({'job_id': str(existing.job_id)}, status=status.HTTP_200_OK)
            raise

        logger.info('[AsyncJob] 注册成功 job_id=%s session_id=%s group=%s worker=%s',
                    job.job_id, session_id, chat_session.group.name, worker_name)
        _push_job_event(job, 'AsyncJobRegistered')
        # if job.join_context:
        from agent.tasks import deliver_async_job_result
        deliver_async_job_result(str(job.job_id), 'registered')
        return Response({'job_id': str(job.job_id)}, status=status.HTTP_201_CREATED)

    # ── 统一上报：PATCH /agent/async-jobs/<job_id>/report ──────────────

    @action(detail=True, methods=['patch'])
    def report(self, request, pk=None):
        """统一上报（进度 + 终态）。

        非终态 status（running）→ 仅更新进度；
        终态 status（succeeded/failed）→ 落结果，且本次 result_content 非空时
        派发 mailbox 投递通知主 agent。
        """
        job = AsyncJob.objects.filter(job_id=pk).first()
        if job is None:
            return Response({'error': f'任务 {pk} 不存在'},
                            status=status.HTTP_404_NOT_FOUND)

        deny = _check_job_group(request, job)
        if deny:
            return deny

        terminal_statuses = (AsyncJob.STATUS_SUCCEEDED, AsyncJob.STATUS_FAILED)
        new_status = (request.data.get('status') or '').strip()
        progress = request.data.get('progress')

        # # 已处终态：按 result_version 幂等，同版本重复上报直接 200
        # if job.status in terminal_statuses:
        #     result_version = request.data.get('result_version')
        #     if result_version is None or int(result_version) == job.result_version:
        #         return Response({'job_id': str(job.job_id), 'status': job.status})
        #     return Response({'error': 'Job already in terminal state'},
        #                     status=status.HTTP_409_CONFLICT)

        if not new_status:
            return Response({'error': 'status 不能为空'},
                            status=status.HTTP_400_BAD_REQUEST)

        update_fields = []
        if progress is not None:
            if not isinstance(progress, dict):
                return Response({'error': 'progress 必须为 object'},
                                status=status.HTTP_400_BAD_REQUEST)
            job.progress = progress
            update_fields.append('progress')
        

        try:
            job.transition_status(new_status)
        except ValueError as exc:
            return Response({'error': str(exc)}, status=status.HTTP_400_BAD_REQUEST)
        update_fields.append('status')

        result_content = (request.data.get('result_content') or '').strip()
        job.result_content = result_content
        update_fields.append('result_content')

        if new_status in terminal_statuses:
            result_artifacts = request.data.get('result_artifacts')
            result_version = request.data.get('result_version')
            if result_artifacts is not None and not isinstance(result_artifacts, list):
                return Response({'error': 'result_artifacts 必须为列表'},
                                status=status.HTTP_400_BAD_REQUEST)
            job.result_artifacts = result_artifacts or []
            job.result_version = int(result_version) if result_version is not None else 1
            update_fields += ['result_artifacts', 'result_version']

        job.save(update_fields=update_fields + ['updated_at'])

        # 仅本次上报带 result_content 才投递 mailbox，唤醒主 agent
        if result_content:
            from agent.tasks import deliver_async_job_result
            #deliver_async_job_result.delay(str(job.job_id))
            deliver_async_job_result(str(job.job_id))
        logger.info('[AsyncJob] 上报 job_id=%s status=%s join_context=%s',
                    job.job_id, new_status, job.join_context)
        _push_job_event(job, 'AsyncJobUpdated')

        return Response({'job_id': str(job.job_id), 'status': job.status})

    # ── 结果查询：GET /agent/async-jobs/<job_id>/result ─────────────────

    @action(detail=True, methods=['get'])
    def result(self, request, pk=None):
        """主 Agent 回源拉取任务结果。"""
        job = AsyncJob.objects.filter(job_id=pk).first()
        if job is None:
            return Response({'error': f'任务 {pk} 不存在'},
                            status=status.HTTP_404_NOT_FOUND)

        deny = _check_job_group(request, job)
        if deny:
            return deny

        return Response({
            'job_id': str(job.job_id),
            'session_id': job.session_id,
            'status': job.status,
            'result_content': job.result_content if job.status in (
                AsyncJob.STATUS_SUCCEEDED, AsyncJob.STATUS_FAILED) else '',
            'result_artifacts': job.result_artifacts,
            'result_version': job.result_version,
        })

    # ── 通知确认：POST /agent/async-jobs/<job_id>/confirm ───────────────

    @action(detail=True, methods=['post'])
    def confirm(self, request, pk=None):
        """主 Agent 确认通知已处理。"""
        job = AsyncJob.objects.filter(job_id=pk).first()
        if job is None:
            return Response({'error': f'任务 {pk} 不存在'},
                            status=status.HTTP_404_NOT_FOUND)

        deny = _check_job_group(request, job)
        if deny:
            return deny

        # pending → 409；notified → 确认；confirmed → 幂等 200
        if job.notify_state == AsyncJob.NOTIFY_NOTIFIED:
            job.transition_notify_state(AsyncJob.NOTIFY_CONFIRMED)
            job.save(update_fields=['notify_state', 'updated_at'])
        elif job.notify_state != AsyncJob.NOTIFY_CONFIRMED:
            return Response({'error': 'Job not yet notified'},
                            status=status.HTTP_409_CONFLICT)

        return Response({'job_id': str(job.job_id), 'notify_state': job.notify_state})
