from api.models import Group, GroupSettings, GroupUser, ModelPricing, Redmine, ReleaseNote, UserSettings, WebPlugin
from django_filters import rest_framework as filters
from django.contrib.auth.models import User
from django.db.models import Q


class GroupFilter(filters.FilterSet):
    """Group 过滤器 - 支持根据 name 和 description 过滤"""
    only_stats = filters.BooleanFilter(method='filter_only_stats')
    class Meta:
        model = Group
        fields = ['only_stats']
        
    def filter_only_stats(self, queryset, name, value):
        """如果 only_stats 为 True，则只返回统计信息"""
        if value in [True, 'true', 'True', '1']:
            from agent.all_views.stastics.groups_settings import group_deps
            group_names = group_deps.keys()
            return queryset.filter(name__in=group_names)
        return queryset

class GroupUserFilter(filters.FilterSet):
    """GroupUser 过滤器 - 支持根据 group_id 和 user_id 过滤"""
    group_id = filters.NumberFilter(field_name='group__id')
    user_id = filters.NumberFilter(field_name='user__id')
    group_name = filters.CharFilter(field_name='group__name', lookup_expr='exact')
    exists = filters.BooleanFilter(method='filter_exists')
    username = filters.CharFilter(method='filter_username')

    class Meta:
        model = GroupUser
        fields = ['group_id', 'user_id', 'group_name', 'username']
        
    def filter_exists(self, queryset, name, value):
        """username 在 User 表中存在则返回 True，否则返回 False"""
        usernames = User.objects.all().values_list('username', flat=True)
        if value in [True, 'true', 'True', '1']:
            return queryset.filter(username__in=usernames)
        
    def filter_username(self, queryset, name, value):
        """GroupUser.username 直接匹配，或 User 表的 username / last_name 匹配"""
        usernames = User.objects.filter(
            Q(username__icontains=value) | Q(last_name__icontains=value)
        ).values_list('username', flat=True)
        return queryset.filter(
            Q(username__icontains=value) | Q(username__in=usernames)
        )


class RedmineFilter(filters.FilterSet):
    """Redmine 过滤器 - 支持根据 group_id 和 user_id 过滤"""
    group_name = filters.CharFilter(field_name='group__name', lookup_expr='exact')
    class Meta:
        model = Redmine
        fields = ['group', 'group_name']

class ReleaseNoteFilter(filters.FilterSet):
    """ReleaseNote 过滤器 - 支持根据 version 和 platform 过滤"""
    released = filters.BooleanFilter(field_name='released')

    class Meta:
        model = ReleaseNote
        fields = ['released']


class AllUserFilter(filters.FilterSet):
    search = filters.CharFilter(method='search_filter')
    # is_admin = filters.BooleanFilter(field_name='is_admin')
    department = filters.CharFilter(method='department_filter')

    class Meta:
        model = User
        fields = ['search', 'department']

    def search_filter(self, queryset, name, value):
        return queryset.filter(Q(username__icontains=value) | Q(last_name__icontains=value))

    def department_filter(self, queryset, name, value):
        if value in ['一级管理员', '一级部门管理员', '一级部门 管理员']:
            return queryset.filter(is_admin=True)
        user_ids = UserSettings.objects.filter(
            dep3=value).values_list('user_id', flat=True)
        return queryset.filter(id__in=user_ids)


class GroupSettingsFilter(filters.FilterSet):
    group_name = filters.CharFilter(field_name='group__name', lookup_expr='exact')

    class Meta:
        model = GroupSettings
        fields = ['group', 'group_name']


class ModelPricingFilter(filters.FilterSet):
    model_name = filters.CharFilter(field_name='model_name', lookup_expr='icontains')

    class Meta:
        model = ModelPricing
        fields = ['model_name', 'is_active']


class WebPluginFilter(filters.FilterSet):
    name = filters.CharFilter(field_name='name', lookup_expr='icontains')
    group_name = filters.CharFilter(field_name='group__name', lookup_expr='exact')

    class Meta:
        model = WebPlugin
        fields = ['name', 'group', 'group_name', 'visibility', 'enabled']
    