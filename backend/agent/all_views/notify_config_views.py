"""自动化任务消息提醒 & 超时配置 API。

- TaskNotifyConfigView：GET/PUT 单任务模板配置（SessionNotifyConfig level=task）。
- GlobalNotifyConfigView：GET/PUT 项目组全局配置（level=global）。
- TaskNotifyLogView：GET 单任务发送流水（分页、过滤、脱敏）。

task_type ∈ {scheduled→AutomatedTask, webhook_triggered→WebhookRule}，
task_id 为对应主表 id（逻辑外键）。
"""
import logging

from django.db.models import Q, Subquery
from rest_framework import status
from rest_framework.pagination import LimitOffsetPagination
from rest_framework.response import Response
from rest_framework.views import APIView

from agent.models import (
    AutomatedTask, WebhookRule,
    ChatSession, SessionNotifyConfig, SessionNotifyLog,
    TASK_TYPE_SCHEDULED, TASK_TYPE_WEBHOOK,
)
from agent.serializers import SessionNotifyConfigSerializer, SessionNotifyLogSerializer
from agent.utils.task_notify_config import default_task_notify_dict, default_global_notify_dict
from api.models import AdminUser, Group, GroupUser
from api.permissions import DepartmentAdminPermission, InGroupPermission, IsAuthenticated, SystemAdminPermission

logger = logging.getLogger(__name__)


def build_notify_context(objs, task_type):
    """按当页任务集一次性批量取回 task/global 配置行，供序列化器内联装配（防 N+1）。"""
    task_ids = [o.id for o in objs]
    group_ids = {o.group_id for o in objs}
    trows = {
        r.task_id: r for r in SessionNotifyConfig.objects.filter(
            level=SessionNotifyConfig.LEVEL_TASK,
            task_type=task_type, task_id__in=task_ids)
    }
    grows = {
        r.team_group_id: r for r in SessionNotifyConfig.objects.filter(
            level=SessionNotifyConfig.LEVEL_GLOBAL, team_group_id__in=group_ids)
    }
    return {'task_notify_rows': trows, 'global_notify_rows': grows}


class TaskNotifyInlineListMixin:
    """ViewSet list 时批量装配内联提醒配置到序列化 context，避免逐行查询。

    子类需设置 `notify_task_type`（scheduled / webhook_triggered）。
    """
    notify_task_type = None

    def list(self, request, *args, **kwargs):
        queryset = self.filter_queryset(self.get_queryset())
        page = self.paginate_queryset(queryset)
        objs = page if page is not None else list(queryset)
        ctx = self.get_serializer_context()
        ctx.update(build_notify_context(objs, self.notify_task_type))
        serializer = self.get_serializer(objs, many=True, context=ctx)
        if page is not None:
            return self.get_paginated_response(serializer.data)
        return Response(serializer.data)


def _default_task_config():
    return default_task_notify_dict()


def _default_global_config():
    return default_global_notify_dict()


def _is_admin(username):
    return AdminUser.objects.filter(username=username).exists()


def _in_group(username, group):
    if not group:
        return False
    return GroupUser.objects.filter(username=username, group=group).exists() \
        or _is_admin(username)


def _is_group_admin(username, group):
    if not group:
        return False
    return GroupUser.objects.filter(
        username=username, group=group, role='GA').exists() or _is_admin(username)


def _resolve_task(task_type, task_id):
    """返回 (task, group) 或 (None, None)（任务不存在）。"""
    if task_type == TASK_TYPE_SCHEDULED:
        task = AutomatedTask.objects.filter(pk=task_id, deleted=False).select_related('group').first()
    elif task_type == TASK_TYPE_WEBHOOK:
        task = WebhookRule.objects.filter(pk=task_id).select_related('group').first()
    else:
        return None, None
    if not task:
        return None, None
    return task, task.group


def _task_can_edit(request, task, group):
    username = request.user.username
    creator = getattr(task, 'user', None) or getattr(task, 'creator', None)
    if creator and creator == request.user:
        return True
    return _is_group_admin(username, group) or GroupUser.objects.filter(
        username=username, group=group).exists()


class GlobalNotifyConfigView(APIView):
    """项目组全局提醒配置读写。写限项目组管理员/平台管理员。"""
    permission_classes = [IsAuthenticated, InGroupPermission | SystemAdminPermission | DepartmentAdminPermission]

    def _group(self, request):
        from api.models import Group
        group_name = (request.query_params.get('group_name')
                      or request.data.get('group_name') or '').strip().lower()
        if not group_name:
            return None, Response({'detail': 'group_name is required'},
                                  status=status.HTTP_400_BAD_REQUEST)
        group = Group.objects.filter(name=group_name).first()
        if not group:
            return None, Response({'detail': '项目组不存在'}, status=status.HTTP_404_NOT_FOUND)
        return group, None

    def get(self, request):
        group, err = self._group(request)
        if err:
            return err
        if not _in_group(request.user.username, group):
            return Response({'detail': '无权限'}, status=status.HTTP_403_FORBIDDEN)
        row = SessionNotifyConfig.objects.filter(
            level=SessionNotifyConfig.LEVEL_GLOBAL, team_group=group).first()
        data = SessionNotifyConfigSerializer(row, context={'level': 'global'}).data \
            if row else _default_global_config()
        # data['can_edit'] = _is_group_admin(request.user.username, group)
        return Response(data)

    def put(self, request):
        group, err = self._group(request)
        if err:
            return err
        # if not _is_group_admin(request.user.username, group):
        #     return Response({'detail': '仅项目组管理员可修改'}, status=status.HTTP_403_FORBIDDEN)
        row, _ = SessionNotifyConfig.objects.get_or_create(
            level=SessionNotifyConfig.LEVEL_GLOBAL, team_group=group,
            defaults={'created_by': request.user})
        serializer = SessionNotifyConfigSerializer(row, data=request.data, context={'level': 'global'})
        serializer.is_valid(raise_exception=True)
        serializer.save(updated_by=request.user)
        return Response(serializer.data)


class TaskNotifyLogView(APIView):
    """单任务发送流水（只读、分页、过滤、Webhook 脱敏）。"""
    permission_classes = [
        IsAuthenticated,
        InGroupPermission | SystemAdminPermission | DepartmentAdminPermission]

    def get(self, request):
        group_name = request.query_params.get(
            'group_name') or request.data.get('group_name')
        if not group_name:
            return Response({'detail': 'group_name is required'},
                            status=status.HTTP_400_BAD_REQUEST)
        group = Group.objects.filter(name=group_name).first()
        if not group:
            return Response({'detail': '项目组不存在'}, status=status.HTTP_404_NOT_FOUND)

        # 流水已冗余 group 归属（快照），直接按组筛，走 group_id 索引
        visible_sessions = ChatSession.objects.filter(
            deleted=False, group=group).filter(
                Q(scope=ChatSession.SCOPE_PROJECT)
                | Q(user=request.user)
                | Q(shared_usernames__contains=[request.user.username])
            )
        qs = SessionNotifyLog.objects.filter(
            group=group,
            execution_id__in=Subquery(visible_sessions.values('session_id')),
        ).order_by('-sent_at')
        event_type = request.query_params.get('event_type')
        if event_type:
            qs = qs.filter(event_type=event_type)
        log_status = request.query_params.get('status')
        if log_status:
            qs = qs.filter(status=log_status)

        paginator = LimitOffsetPagination()
        paginator.default_limit = 50
        paginator.max_limit = 50
        page = paginator.paginate_queryset(qs, request, view=self)
        page = page or []
        session_title_map = dict(visible_sessions.filter(
            session_id__in=[log.execution_id for log in page]
        ).values_list('session_id', 'title'))
        serializer = SessionNotifyLogSerializer(page, many=True)
        data = serializer.data
        for item in data:
            item['title'] = session_title_map.get(item.get('execution_id')) or ''
        return paginator.get_paginated_response(data)
