
import logging

from agent.models import ChatSession
from api.models import AdminUser, DepartmentAdmin, GroupUser
from rest_framework import permissions
from rest_framework.permissions import IsAuthenticated
from api.models import Group

logger = logging.getLogger(__name__)


class BasePermission(object):
    """docstring for BasePermission"""

    def _values(self, request, key):
        """取该 key 在 query/body 里的全部取值（去重）。

        列表请求里每项可能是不同的值（如批量操作多个 session_id），这里不做
        “不一致即拒绝”，由调用方决定是逐个校验还是直接拒绝。
        """
        data = request.data
        if isinstance(data, dict):
            body = [data[key]] if data.get(key) else []
        elif isinstance(data, list):
            body = [item.get(key) for item in data
                    if isinstance(item, dict) and item.get(key)]
        else:
            body = []
        query = request.query_params.get(key)
        return list(dict.fromkeys(str(v) for v in body + ([query] if query else [])))

    def _resolve_group(self, value):
        """组主键或组名 -> Group，找不到返回 None。"""
        if not value:
            return None
        if value.isdigit():
            return Group.objects.filter(pk=value).first()
        return Group.objects.filter(name=value).first()

    def _reject(self, view, reason, **extra):
        """越权尝试：记录日志并清空作用域，调用方随即鉴权失败。"""
        logger.warning(
            'permission denied: %s view=%s action=%s user=%s %s',
            reason,
            view.__class__.__name__ if view is not None else '',
            getattr(view, 'action', '') if view is not None else '',
            getattr(self.user, 'username', ''), extra)
        self.group = None
        self.group_obj = None
        self.department = None

    def __init__(self, request, view=None):
        super(BasePermission, self).__init__()
        self.user = request.user
        self.group = None
        self.group_obj = None
        self.department = None
        self.group_name = None
        self.session_id = None

        # 组标识：group / group_name / group_code 各自只能有一个取值，且必须指向同一个组
        group_ids = self._values(request, 'group')
        group_names = list(dict.fromkeys(
            self._values(request, 'group_name')))
        if len(group_ids) > 1 or len(group_names) > 1:
            return self._reject(view, 'conflicting group identifiers',
                                group=group_ids, group_name=group_names)

        by_id = self._resolve_group(group_ids[0] if group_ids else None)
        by_name = self._resolve_group(group_names[0] if group_names else None)
        self.group_name = group_names[0] if group_names else None
        if by_id and by_name and by_id.id != by_name.id:
            return self._reject(view, 'group != group_name',
                                group=group_ids, group_name=group_names)
            
        # 只使用 group_name 鉴权
        self.group_obj = by_name
        self.group = self.group_obj.id if self.group_obj else None

        # session_id：前端点开会话链接时 group 可能与 session 不一致，白名单接口以 session 为准，
        # 其余接口要求 session 与请求的组一致。列表请求（批量上报）里 session_id 只是数据字段，
        # 每项自带 group_name 且已要求全批同组，写入范围由 group_name 决定，不校验 session。
        session_ids = self._values(request, 'session_id')
        self.session_id = session_ids[0] if len(session_ids) == 1 else None
        if session_ids and not isinstance(request.data, list):
            sessions = list(ChatSession.objects.filter(
                session_id__in=session_ids).select_related('group'))
            session_groups = {s.group_id for s in sessions}
            if session_groups and not self._session_group_authoritative(view):
                if self.group and session_groups - {self.group}:
                    return self._reject(view, 'session group != request group',
                                        group=self.group, session_id=session_ids)
                if not self.group and len(session_groups) > 1:
                    return self._reject(view, 'sessions span multiple groups',
                                        session_id=session_ids)
            if sessions:
                self.group = sessions[0].group_id
                self.group_obj = sessions[0].group

        # 处理三级部门管理员的权限范围 - 仅限所属部门的组
        self.department = self.group_obj.department if self.group_obj else None

    @staticmethod
    def _session_group_authoritative(view):
        """view 为空（视图内手动构造 BasePermission 算 is_admin）时保持旧行为。"""
        return view is None or getattr(view, 'session_group_authoritative', False)
        
    @property
    def system_admin(self):
        """是否是系统管理员."""
        user_role = AdminUser.objects.filter(
            username=self.user.username)
        return user_role.exists()

    @property
    def group_admin(self):
        """是否是组管理员."""
        group_role = GroupUser.objects.filter(
            group_id=self.group, username=self.user.username, role='GA')
        return group_role.exists()

    @property
    def in_group(self):
        group_role = GroupUser.objects.filter(
            group_id=self.group, username=self.user.username)
        return group_role.exists()

    @property
    def has_group(self):
        group_role = GroupUser.objects.filter(username=self.user.username)
        return group_role.exists()
    
    @property
    def department_admin(self):
        """是否是指定项目的部门管理员."""
        if not self.user or not self.user.is_authenticated or not self.department:
            return False
        user_role = DepartmentAdmin.filter_by_email(self.user.email).filter(
            department=self.department)
        return user_role.exists()
    
    @property
    def is_department_admin_exists(self):
        """是否是部门管理员."""
        if not self.user or not self.user.is_authenticated:
            return False
        user_role = DepartmentAdmin.filter_by_email(self.user.email).exists()
        return user_role


class SystemAdminPermission(permissions.BasePermission):

    def has_permission(self, request, view):
        base = BasePermission(request, view)
        return base.system_admin

    def has_object_permission(self, request, view, obj):
        base = BasePermission(request, view)
        return base.system_admin


class GroupAdminPermission(permissions.BasePermission):

    def has_permission(self, request, view):
        base = BasePermission(request, view)
        return base.group_admin
    
class InGroupPermission(permissions.BasePermission):
    def has_permission(self, request, view):
        base = BasePermission(request, view)
        return base.in_group
    
    
class ReadOnlyPermission(permissions.BasePermission):
    def has_permission(self, request, view):
        return request.method in permissions.SAFE_METHODS
    

class TestAgentSessionPermission(permissions.BasePermission):
    """测试 Agent 会话权限 - 仅系统管理员可访问"""

    def has_permission(self, request, view):
        if request.user.username in ["testagent_robot"]:
            return True
        return False
    
class BugAgentSessionPermission(permissions.BasePermission):
    """测试 Agent 会话权限 - 仅系统管理员可访问"""

    def has_permission(self, request, view):
        if request.user.username in ["bugagent_robot"]:
            return True
        return False
    
class SRSRobotPermission(permissions.BasePermission):
    """测试 Agent 会话权限 - 仅系统管理员可访问"""

    def has_permission(self, request, view):
        if request.user.username in ["srs_robot"]:
            return True
        return False
    

class KbpilotRobotPermission(permissions.BasePermission):
    
    def has_permission(self, request, view):
        if request.user.username in [
            "bugagent_robot", 
            "testagent_robot", "qastudio_robot"]:
            return True
        return False
    

class DepartmentAdminPermission(permissions.BasePermission):

    def has_permission(self, request, view):
        base = BasePermission(request, view)
        return base.department_admin
    
    
class DepartmentAdminExistsPermission(permissions.BasePermission):

    def has_permission(self, request, view):
        base = BasePermission(request, view)
        return base.is_department_admin_exists


class ShareTokenPermission(permissions.BasePermission):
    """分享令牌权限 - 验证 share_token 是否有效

    支持两种来源：
    1. URL path 参数 (view.kwargs['share_token'])  — SharedSessionView 场景
    2. query 参数 (?share_token=xxx)                — 复用已有接口场景

    当 query 参数中同时提供了 session_id 时，会校验 token 所属 session 是否匹配，
    防止用一个有效 token 越权访问其他会话数据。
    """

    def has_permission(self, request, view):
        from agent.models import ShareToken
        # 优先从 URL path 取，再从 query_params 取
        share_token = view.kwargs.get('share_token') or request.query_params.get('share_token')
        if not share_token:
            return False
        try:
            token_obj = ShareToken.objects.select_related('chat_session').get(token=share_token)
        except ShareToken.DoesNotExist:
            return False
        if not token_obj.is_valid:
            return False
        # 如果请求中指定了 session_id，校验令牌是否属于该 session
        session_id = request.query_params.get('session_id')
        if not session_id:
            return False
        if session_id and token_obj.chat_session.session_id != session_id:
            return False
        # 将验证通过的 token_obj 挂到 request 上，方便后续使用
        request._share_token_obj = token_obj
        return True


# 项目组最常用的权限组合
# 项目组普通成员只读权限，管理员和系统管理员有全部权限
GROUP_COMMON_PERMISSIONS = (
    IsAuthenticated,
    (InGroupPermission & ReadOnlyPermission)
    | GroupAdminPermission | DepartmentAdminPermission | SystemAdminPermission,
)


# 不限制ReadOnlyPermission的权限组合，包括 bug agent 机器人
GROUP_COMMON_PERMISSIONS_WITH_ROBOT = [
    IsAuthenticated, 
    InGroupPermission | DepartmentAdminPermission \
        | SystemAdminPermission | BugAgentSessionPermission]


GROUP_COMMON_PERMISSIONS_WITHOUT_ROBOT = [
    IsAuthenticated, 
    InGroupPermission | DepartmentAdminPermission | SystemAdminPermission]