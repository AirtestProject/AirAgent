"""专家团（ExpertTeam）CRUD 接口。

路由：`/agent/expert-teams`，与同模块其它资源一致经 `?group_name=` 做组鉴权。
编辑/删除权限复用 `agent.utils.dw_permissions` 的既有口径（系统管理员 / 创建者 /
团队所属组 GA），不在本模块重写判定。
"""
import logging

from rest_framework import viewsets
from rest_framework.exceptions import PermissionDenied, ValidationError
from rest_framework.pagination import LimitOffsetPagination

from django.db import transaction

from agent.filters import ExpertTeamFilter
from agent.models import AutomatedTask, ExpertTeam
from agent.serializers import ExpertTeamSerializer
from agent.utils.dw_permissions import (
    is_system_admin, user_accessible_group_names, user_can_edit_expert_team,
)
from api.models import GroupUser
from api.permissions import GROUP_COMMON_PERMISSIONS_WITHOUT_ROBOT

logger = logging.getLogger(__name__)


class ExpertTeamViewSet(viewsets.ModelViewSet):
    """专家团 CRUD（列表/详情/创建/更新/软删除）。

    list     GET    /agent/expert-teams?group_name=xxx
    create   POST   /agent/expert-teams?group_name=xxx
    retrieve GET    /agent/expert-teams/{id}?group_name=xxx
    update   PUT    /agent/expert-teams/{id}?group_name=xxx
    destroy  DELETE /agent/expert-teams/{id}?group_name=xxx  （软删除）
    """
    serializer_class = ExpertTeamSerializer
    permission_classes = GROUP_COMMON_PERMISSIONS_WITHOUT_ROBOT
    pagination_class = LimitOffsetPagination
    filterset_class = ExpertTeamFilter  # ?group_name= 精确过滤（与同模块其它 ViewSet 一致）

    def _group_name(self) -> str:
        data = self.request.data if isinstance(self.request.data, dict) else {}
        return (self.request.query_params.get('group_name')
                or data.get('group_name') or '').strip().lower()

    def get_serializer_context(self):
        """预查 `is_editable` 所需的管理员标记与 GA 组集合（每次请求固定 1~2 条查询）。

        逐团队调 `user_can_edit_expert_team` 会为每条团队各查一次 `AdminUser` 与
        `GroupUser`，列表接口因此 N+1；这里按 `dw_views` 的既有做法一次性算出。
        """
        ctx = super().get_serializer_context()
        user = self.request.user
        if getattr(user, 'is_authenticated', False):
            group_roles = list(
                GroupUser.objects.filter(username=user.username)
                .values_list('group_id', 'role'))
            ctx['is_sys_admin'] = is_system_admin(user)
            ctx['ga_group_ids'] = {gid for gid, role in group_roles if role == 'GA'}
        else:
            ctx['is_sys_admin'] = False
            ctx['ga_group_ids'] = set()
        return ctx

    def initial(self, request, *args, **kwargs):
        super().initial(request, *args, **kwargs)
        if not self._group_name():
            raise ValidationError({'group_name': 'group_name is required'})

    def get_queryset(self):
        qs = (ExpertTeam.objects.filter(is_active=True)
              .select_related('group', 'created_by')
              .prefetch_related('members__digital_worker'))
        user = self.request.user
        if is_system_admin(user):
            return qs
        # group=NULL 的团队仅系统管理员可见
        return qs.filter(group__name__in=user_accessible_group_names(user))

    def _check_editable(self, instance):
        """编辑/删除：系统管理员 / 创建者 / 团队所属组 GA。"""
        if not user_can_edit_expert_team(self.request.user, instance):
            raise PermissionDenied('您没有权限编辑或删除该专家团')

    def perform_create(self, serializer):
        group = serializer.validated_data.get('group')
        user = self.request.user
        if not is_system_admin(user):
            # 非系统管理员：group 必填且用户须属于该组（组内成员均可创建，与
            # 使用/可见口径一致）；group=NULL 仅系统管理员可建。编辑/删除仍走 _check_editable。
            if not group or group.name not in user_accessible_group_names(user):
                raise PermissionDenied('仅所属项目组成员可在该组创建专家团')
        serializer.save()

    def perform_update(self, serializer):
        self._check_editable(serializer.instance)
        serializer.save()

    def perform_destroy(self, instance):
        self._check_editable(instance)
        with transaction.atomic():
            # 软删除：team_id 仍占用唯一约束，不可再建同名团队
            instance.is_active = False
            instance.save(update_fields=['is_active', 'updated_at'])
            # 定时任务关联同步清空：否则任务会一直引用一个已停用团队，
            # 每轮触发都失败且用户无从察觉（保存期已禁止再选停用团队）。
            cleared = AutomatedTask.expert_teams.through.objects.filter(
                expertteam_id=instance.pk).delete()[0]
        logger.info('[ExpertTeam] soft-deleted team=%s, cleared %s task refs',
                    instance.team_id, cleared)
