"""按用户角色收窄 group_name 可见范围（evaluate 各看板共用）。"""
from rest_framework.exceptions import PermissionDenied, ValidationError


def get_permitted_groups(user):
    """返回 (allow_all, permitted_set)。

    - 系统管理员 / 部门管理员：allow_all=True, permitted 为其可见全部 group name
    - 普通成员：allow_all=False, permitted 为所属 group name 集合
    """
    from api.models import AdminUser, DepartmentAdmin, GroupUser, Group

    if AdminUser.objects.filter(username=user.username).exists():
        permitted = set(Group.objects.values_list('name', flat=True))
        return True, permitted

    departments = list(
        DepartmentAdmin.filter_by_email(user.email)
        .values_list('department', flat=True))
    if departments:
        permitted = set(
            Group.objects.filter(department__in=departments)
            .values_list('name', flat=True))
        return True, permitted

    permitted = set(
        GroupUser.objects.filter(username=user.username)
        .values_list('group__name', flat=True))
    return False, permitted


def scope_queryset_by_group(qs, user, group_name_param, group_name_field='group_name'):
    """根据用户权限收窄 queryset。

    group_name_param: 请求中传入的 group_name 筛选值
    group_name_field: queryset 上 group_name 所在字段路径（如 'worker__group__name'）
    """
    allow_all, permitted = get_permitted_groups(user)

    if group_name_param:
        if group_name_param not in permitted:
            raise PermissionDenied('无权限访问该项目组')
        return qs.filter(**{group_name_field: group_name_param})
    if not allow_all:
        raise ValidationError('普通成员必须选择一个项目组')
    return qs.filter(**{f'{group_name_field}__in': permitted})
