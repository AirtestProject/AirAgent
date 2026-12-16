from django_filters import rest_framework as filters
from agent.models import (
    ChatSession, DocsetEnabled, SessionContextMessage, SessionFunction, SkillEnabled, TaskInfo, TaskLog,
    SessionReport, SessionReportResult, TestAgentSession,
    DigitalWorker, SessionDigitalWorker,
    ConnectorEnabled,
    AutomatedTask, HitlTimeoutConfig,
    ExpertTeam,
    WebhookRule,
    UserFeedback,
)
from django.db.models import Exists, OuterRef, Q


def _resolve_agent_names(value):
    """模糊匹配 DigitalWorker 的 name/display_name，返回精确 name 集合"""
    matched = set(
        DigitalWorker.objects.filter(
            Q(name__icontains=value) | Q(display_name__icontains=value)
        ).values_list('name', flat=True)
    )
    matched.add(value)
    return matched

class ChatSessionFilter(filters.FilterSet):
    title = filters.CharFilter(field_name='title', lookup_expr='icontains')
    session_id = filters.CharFilter(field_name='session_id', lookup_expr='exact')
    group_name = filters.CharFilter(field_name='group__name', lookup_expr='exact')
    group_code = filters.CharFilter(field_name='group__name', lookup_expr='exact')
    status = filters.CharFilter(method='filter_status')
    # 多状态过滤：status_in=running,review,completed（逗号分隔）
    status_in = filters.CharFilter(method='filter_status_in')
    # 触发方式过滤（manual / celery / api）
    trigger = filters.CharFilter(field_name='trigger', lookup_expr='exact')
    trigger_in = filters.CharFilter(method='filter_trigger_in')
    trigger_source = filters.CharFilter(field_name='trigger_source', lookup_expr='exact')
    # 时间跨度过滤
    created_after = filters.IsoDateTimeFilter(field_name='created_at', lookup_expr='gte')
    created_before = filters.IsoDateTimeFilter(field_name='created_at', lookup_expr='lte')
    updated_after = filters.IsoDateTimeFilter(field_name='updated_at', lookup_expr='gte')
    updated_before = filters.IsoDateTimeFilter(field_name='updated_at', lookup_expr='lte')
    # 关联成员过滤（支持 username 精确匹配）
    username = filters.CharFilter(field_name='user__username', lookup_expr='exact')
    # 关联人过滤（JSONField 列表包含该 username）
    related_person = filters.CharFilter(method='filter_related_person')
    related_me = filters.BooleanFilter(method='filter_related_me')
    agent = filters.CharFilter(method='filter_agent')
    search = filters.CharFilter(method='filter_search')
    scope = filters.CharFilter(method='filter_scope')

    class Meta:
        model = ChatSession
        fields = [
            'title', 'group', 'group_name', 'group_code', 'user',
            'status', 'status_in', 'trigger', 'trigger_in', 'trigger_source',
            'created_after', 'created_before', 'updated_after', 'updated_before',
            'username', 'related_person', 'scope',
        ]

    def filter_status_in(self, queryset, name, value):
        """支持逗号分隔的多状态过滤，如 ?status_in=running,review,completed"""
        statuses = [s.strip() for s in value.split(',') if s.strip()]
        if statuses:
            return queryset.filter(status__in=statuses)
        return queryset

    def filter_trigger_in(self, queryset, name, value):
        """支持逗号分隔的多触发方式过滤，如 ?trigger_in=manual,celery,api"""
        triggers = [t.strip() for t in value.split(',') if t.strip()]
        if triggers:
            return queryset.filter(trigger__in=triggers)
        return queryset
    
    def filter_status(self, queryset, name, value):
        if value == 'completed':
            return queryset.filter(status__in=['completed', 'failed', 'cancelled'])
        return queryset.filter(status=value)

    def filter_scope(self, queryset, name, value):
        """scope 过滤：'all'（或空）表示不限 scope，可见性由视图 get_queryset 决定；
        否则按 scope 精确过滤（private / project）。"""
        if value in (None, '', 'all'):
            return queryset
        return queryset.filter(scope=value)

    def filter_related_person(self, queryset, name, value):
        """关联人过滤：有 related_person 则匹配 related_person，否则匹配 user"""
        if value:
            has_related = Q(related_person__isnull=False) & ~Q(related_person=[])
            no_related = Q(related_person__isnull=True) | Q(related_person=[])
            return queryset.filter(
                (has_related & Q(related_person__icontains=value)) |
                (no_related & (Q(user__username__icontains=value) | Q(user__last_name__icontains=value)))
            ).distinct()
        return queryset

    def filter_related_me(self, queryset, name, value):
        """关联人过滤：有 related_person 则检查是否包含当前用户，否则匹配 user"""
        if value:
            user = self.request.user
            has_related = Q(related_person__isnull=False) & ~Q(related_person=[])
            no_related = Q(related_person__isnull=True) | Q(related_person=[])
            return queryset.filter(
                (has_related & (Q(related_person__contains=[user.username]) | Q(related_person__contains=[user.last_name]))) |
                Q(user=user) | Q(shared_usernames__contains=[user.username])
            ).distinct()
        return queryset
    
    def filter_agent(self, queryset, name, value):
        """通过 DigitalWorker name/display_name 模糊匹配，再用 GIN 索引精确查 agent_names"""
        if value:
            matched_names = _resolve_agent_names(value)
            q = Q()
            for n in matched_names:
                q |= Q(agent_names__contains=[n])
            return queryset.filter(q)
        return queryset
    
    def filter_search(self, queryset, name, value):
        """模糊搜索 title + agent（走 GIN 索引）"""
        if value:
            matched_names = _resolve_agent_names(value)
            q = Q(title__icontains=value)
            # isdigit() 会放过 '²'、超长数字串等 int() 转不了的值，直接转换会 500
            try:
                issue_num = int(value)
            except (TypeError, ValueError):
                issue_num = None
            if issue_num is not None and 0 <= issue_num <= 2147483647:
                q |= Q(redmine_issue_id=issue_num)
            for n in matched_names:
                q |= Q(agent_names__contains=[n])
            return queryset.filter(q)
        return queryset
               
        
class SkillEnabledFilter(filters.FilterSet):
    group_name = filters.CharFilter(field_name='group__name', lookup_expr='exact')
    group_code = filters.CharFilter(field_name='group__name', lookup_expr='exact')
    search = filters.CharFilter(method='search_filter')
    default_mount = filters.BooleanFilter(field_name='default_mount')
    
    class Meta:
        model = SkillEnabled
        fields = ['group_name', 'group_code', 'search', 'default_mount']
        
        
    def search_filter(self, queryset, name, value):
        return queryset.filter(
            Q(skill_name__icontains=value) \
                | Q(display_name__icontains=value) \
                | Q(skill_id__icontains=value) \
                | Q(description__icontains=value))


class DocsetEnabledFilter(filters.FilterSet):
    group_name = filters.CharFilter(field_name='group__name', lookup_expr='exact')
    group_code = filters.CharFilter(field_name='group__name', lookup_expr='exact')
    search = filters.CharFilter(method='search_filter')
    default_mount = filters.BooleanFilter(field_name='default_mount')

    class Meta:
        model = DocsetEnabled
        fields = ['group_name', 'group_code', 'search', 'default_mount']

    def search_filter(self, queryset, name, value):
        return queryset.filter(
            Q(name__icontains=value) | Q(docset_id__icontains=value))

        
class TaskLogFilter(filters.FilterSet):
    session_id = filters.CharFilter(field_name='session_id', lookup_expr='exact')
    run_id = filters.CharFilter(field_name='run_id', lookup_expr='exact')    
    class Meta:
        model = TaskLog
        fields = ['session_id', 'run_id']
        

class TaskInfoFilter(filters.FilterSet):
    session_id = filters.CharFilter(field_name='session_id', lookup_expr='exact')
    run_id = filters.CharFilter(field_name='run_id', lookup_expr='exact')    
    class Meta:
        model = TaskInfo
        fields = ['session_id', 'run_id']        
        
        
class SessionFunctionFilter(filters.FilterSet):
    session_id = filters.CharFilter(field_name='session_id', lookup_expr='exact')
    run_id = filters.CharFilter(field_name='run_id', lookup_expr='exact')    
    class Meta:
        model = SessionFunction
        fields = ['session_id', 'run_id']
        
class SessionReportFilter(filters.FilterSet):
    session_id = filters.CharFilter(field_name='session_id', lookup_expr='exact')
    testagent_session_id = filters.CharFilter(method='testagent_session_filter')
    # testagent_title = filters.CharFilter(method='testagent_title_filter')    
    # session_title = filters.CharFilter(method='session_title_filter')
    search = filters.CharFilter(method='search_filter')
    # 时间范围
    created_after = filters.IsoDateTimeFilter(field_name='created_at', lookup_expr='gte')
    created_before = filters.IsoDateTimeFilter(field_name='created_at', lookup_expr='lte')
    # 与我相关
    related_me = filters.BooleanFilter(method='filter_related_me')
    # 关联人筛选
    related_person = filters.CharFilter(method='filter_related_person')
    # 是否有 bug（存在至少一条 SessionReportResult.is_bug=True）
    has_bug = filters.BooleanFilter(method='filter_has_bug')
    # confidence 阈值筛选：命中至少一条 is_bug=True 且 confidence 满足条件的 bug
    confidence_gt = filters.NumberFilter(method='filter_confidence_gt')
    confidence_gte = filters.NumberFilter(method='filter_confidence_gte')
    confidence_lt = filters.NumberFilter(method='filter_confidence_lt')
    confidence_lte = filters.NumberFilter(method='filter_confidence_lte')


    class Meta:
        model = SessionReport
        fields = [
            'session_id', 'created_after', 'created_before',
            'related_me', 'related_person', 'has_bug',
            'confidence_gt', 'confidence_gte', 'confidence_lt', 'confidence_lte',
        ]
        
    def testagent_session_filter(self, queryset, name, value):
        group_name = self.request.query_params.get('group_name')
        session_ids = TestAgentSession.objects.filter(
            group__name=group_name,
            test_agent_session_id=value).values_list('session_id', flat=True)
        return queryset.filter(session_id__in=session_ids)
    
    def search_filter(self, queryset, name, value):
        group_name = self.request.query_params.get('group_name')
        chat_session_ids = ChatSession.objects.filter(
            group__name=group_name,
            title__icontains=value,
        ).values_list('session_id', flat=True)
        test_session_ids = TestAgentSession.objects.filter(
            group__name=group_name,
            test_agent_session_id=value,
        ).values_list('session_id', flat=True)
        return queryset.filter(
            Q(title__icontains=value) |
            (Q(title='') & Q(session_id__in=chat_session_ids)) |
            Q(session_id=value) | Q(session_id__in=test_session_ids)
        )

    def filter_related_me(self, queryset, name, value):
        """与我相关：关联 ChatSession 的 related_person 中包含当前用户，或是我发起的会话"""
        if value:
            user = self.request.user
            existing_session_ids = queryset.values_list('session_id', flat=True)
            related_session_ids = ChatSession.objects.filter(
                session_id__in=existing_session_ids
            ).filter(
                Q(related_person__contains=[user.username]) |
                Q(related_person__contains=[user.last_name]) |
                Q(user=user)
            ).values_list('session_id', flat=True)
            return queryset.filter(session_id__in=related_session_ids)
        return queryset

    def filter_related_person(self, queryset, name, value):
        """关联人筛选：模糊搜索关联 ChatSession 的 related_person、user.username、user.last_name"""
        if value:
            existing_session_ids = queryset.values_list('session_id', flat=True)
            related_session_ids = ChatSession.objects.filter(
                session_id__in=existing_session_ids
            ).filter(
                Q(related_person__icontains=value) |
                Q(user__username__icontains=value) |
                Q(user__last_name__icontains=value)
            ).values_list('session_id', flat=True)
            return queryset.filter(session_id__in=related_session_ids)
        return queryset

    def filter_has_bug(self, queryset, name, value):
        """是否有 bug：命中至少一条 is_bug=True 或满足 confidence 筛选的 SessionReportResult"""
        confidence_lookups = {
            'gt': 'confidence_gt',
            'gte': 'confidence_gte',
            'lt': 'confidence_lt',
            'lte': 'confidence_lte',
        }
        cond = Q(is_bug=True)
        for lookup, param in confidence_lookups.items():
            raw = self.request.query_params.get(param)
            if raw not in (None, ''):
                cond |= Q(**{f'confidence__{lookup}': raw})
        subq = SessionReportResult.objects.filter(cond, report=OuterRef('pk'))
        if value:
            return queryset.filter(Exists(subq))
        return queryset.filter(~Exists(subq))

    def _confidence_exists(self, queryset, lookup, value):
        """confidence 阈值 Exists 子查询：仅命中 is_bug=True 的 bug"""
        subq = SessionReportResult.objects.filter(
            report=OuterRef('pk'),
            **{f'confidence__{lookup}': value},
        )
        return queryset.filter(Exists(subq))

    def filter_confidence_gt(self, queryset, name, value):
        return self._confidence_exists(queryset, 'gt', value)

    def filter_confidence_gte(self, queryset, name, value):
        return self._confidence_exists(queryset, 'gte', value)

    def filter_confidence_lt(self, queryset, name, value):
        return self._confidence_exists(queryset, 'lt', value)

    def filter_confidence_lte(self, queryset, name, value):
        return self._confidence_exists(queryset, 'lte', value)


class SessionReportResultFilter(filters.FilterSet):
    """SessionReport 下 bug 列表的分页/筛选。

    典型请求：
      /agent/session-report-result?report=123&is_bug=true
        &confidence_gte=0.8&confidence_lte=1.0
        &type=crash&level=P0&source=video&has_ticket=true
        &limit=20&offset=0&ordering=-confidence
    """
    report = filters.NumberFilter(field_name='report_id', lookup_expr='exact')
    session_id = filters.CharFilter(field_name='session_id', lookup_expr='exact')
    testagent_session_id = filters.CharFilter(method='testagent_session_filter')
    is_bug = filters.BooleanFilter(field_name='is_bug')
    confidence_gt = filters.NumberFilter(field_name='confidence', lookup_expr='gt')
    confidence_gte = filters.NumberFilter(field_name='confidence', lookup_expr='gte')
    confidence_lt = filters.NumberFilter(field_name='confidence', lookup_expr='lt')
    confidence_lte = filters.NumberFilter(field_name='confidence', lookup_expr='lte')
    type = filters.CharFilter(field_name='type', lookup_expr='exact')
    level = filters.CharFilter(field_name='level', lookup_expr='exact')
    source = filters.CharFilter(field_name='source', lookup_expr='exact')
    has_ticket = filters.BooleanFilter(method='filter_has_ticket')
    # 时间范围
    created_after = filters.IsoDateTimeFilter(field_name='created_at', lookup_expr='gte')
    created_before = filters.IsoDateTimeFilter(field_name='created_at', lookup_expr='lte')
    # 与我相关
    related_me = filters.BooleanFilter(method='filter_related_me')
    # 关联人筛选
    related_person = filters.CharFilter(method='filter_related_person')
    search = filters.CharFilter(method='filter_search')
    ordering = filters.OrderingFilter(fields=(
        ('confidence', 'confidence'),
        ('created_at', 'created_at'),
    ))

    class Meta:
        model = SessionReportResult
        fields = [
            'report', 'session_id', 'testagent_session_id', 'is_bug',
            'confidence_gt', 'confidence_gte', 'confidence_lt', 'confidence_lte',
            'type', 'level', 'source', 'has_ticket',
            'created_after', 'created_before', 'related_me', 'related_person', 'search',
        ]

    def testagent_session_filter(self, queryset, name, value):
        group_name = self.request.query_params.get('group_name')
        session_ids = TestAgentSession.objects.filter(
            group__name=group_name,
            test_agent_session_id=value).values_list('session_id', flat=True)
        return queryset.filter(session_id__in=session_ids)

    def filter_related_me(self, queryset, name, value):
        """与我相关：关联 ChatSession 的 related_person 中包含当前用户，或是我发起的会话"""
        if value:
            user = self.request.user
            existing_session_ids = queryset.values_list('session_id', flat=True)
            related_session_ids = ChatSession.objects.filter(
                session_id__in=existing_session_ids
            ).filter(
                Q(related_person__contains=[user.username]) |
                Q(related_person__contains=[user.last_name]) |
                Q(user=user)
            ).values_list('session_id', flat=True)
            return queryset.filter(session_id__in=related_session_ids)
        return queryset

    def filter_related_person(self, queryset, name, value):
        """关联人筛选：模糊搜索关联 ChatSession 的 related_person、user.username、user.last_name"""
        if value:
            existing_session_ids = queryset.values_list('session_id', flat=True)
            related_session_ids = ChatSession.objects.filter(
                session_id__in=existing_session_ids
            ).filter(
                Q(related_person__icontains=value) |
                Q(user__username__icontains=value) |
                Q(user__last_name__icontains=value)
            ).values_list('session_id', flat=True)
            return queryset.filter(session_id__in=related_session_ids)
        return queryset

    def filter_has_ticket(self, queryset, name, value):
        # tickets JSON 数组非空判定：不与 [] 相等即视为已提单
        if value:
            return queryset.exclude(tickets=[])
        return queryset.filter(tickets=[])

    def filter_search(self, queryset, name, value):
        group_name = self.request.query_params.get('group_name')
        chat_session_ids = ChatSession.objects.filter(
            group__name=group_name,
            title__icontains=value,
        ).values_list('session_id', flat=True)
        test_session_ids = TestAgentSession.objects.filter(
            group__name=group_name,
            test_agent_session_id=value,
        ).values_list('session_id', flat=True)
        return queryset.filter(
            Q(bug__icontains=value) |
            Q(report__title__icontains=value) |
            (Q(report__title='') & Q(session_id__in=chat_session_ids)) |
            Q(session_id=value) | Q(session_id__in=test_session_ids)
        )


class DigitalWorkerFilter(filters.FilterSet):
    category = filters.CharFilter(field_name='category__name', lookup_expr='exact')
    category_id = filters.NumberFilter(field_name='category__id', lookup_expr='exact')
    search = filters.CharFilter(method='search_filter')
    visibility = filters.CharFilter(method='visibility_filter')
    review_status = filters.CharFilter(field_name='review_status', lookup_expr='exact')
    # group_name = filters.CharFilter(method='group_name_filter')
    is_favorited = filters.CharFilter(method='favorited_filter')
    is_callable = filters.BooleanFilter(field_name='is_callable')
    # 筛选项：最热（按收藏数排序）、最新（按创建时间排序）、可用、本组、收藏
    ordering = filters.CharFilter(method='ordering_filter')
    in_group = filters.CharFilter(method='in_group_filter')
    filter_group_names = filters.CharFilter(method='group_name_filter')
    filter_users = filters.CharFilter(method='filter_user')
    is_online = filters.BooleanFilter(field_name='is_online')
    is_available = filters.BooleanFilter(field_name='is_available')
    is_official = filters.BooleanFilter(field_name='is_official')

    class Meta:
        model = DigitalWorker
        fields = [
            'category', 'category_id', 'search', 'visibility', 'review_status',
            'is_favorited', 'ordering', 'is_callable', 'in_group',
        ]

    def search_filter(self, queryset, name, value):
        return queryset.filter(
            Q(name__icontains=value)
            | Q(display_name__icontains=value)
            | Q(description__icontains=value))

    def visibility_filter(self, queryset, name, value):
        if value == 'project':
            value = 'private'
        if value == 'private':
            return queryset.filter(~Q(visibility='global'))
        return queryset.filter(visibility=value)
        
    # def group_name_filter(self, queryset, name, value):
    #     return queryset.filter(group__name=value)

    def favorited_filter(self, queryset, name, value):
        if value.lower() == 'true':
            user = self.request.user
            if user and user.is_authenticated:
                return queryset.filter(favorites__user=user)
        return queryset

    def ordering_filter(self, queryset, name, value):
        """排序筛选项：hottest=按收藏数降序，newest=按创建时间降序"""
        if value == 'hottest':
            return queryset.order_by('-favorite_count', '-id')
        elif value == 'newest':
            return queryset.order_by('-created_at', '-id')
        return queryset

    def in_group_filter(self, queryset, name, value):
        """本组筛选：所属项目组 scope_group_names 包含传入 group_name"""
        if value:
            return queryset.filter(Q(group__name=value))
        return queryset
    
    def group_name_filter(self, queryset, name, value):
        """筛选项：所属项目组 group_name 包含在传入的逗号分隔列表中"""
        value = value.split(',')
        if value:
            return queryset.filter(group__name__in=value)
        return queryset
    
    def filter_user(self, queryset, name, value):
        """根据用户名过滤：返回所属项目组包含该用户的 Digital Worker"""
        value = value.split(',')
        if value:
            return queryset.filter(
                Q(created_by__username__in=value) \
                    | Q(created_by__last_name__in=value)).distinct()
        return queryset


class SessionDigitalWorkerFilter(filters.FilterSet):
    class Meta:
        model = SessionDigitalWorker
        fields = []


class ConnectorEnabledFilter(filters.FilterSet):
    group_name = filters.CharFilter(field_name='group__name', lookup_expr='exact')
    scope = filters.CharFilter(field_name='scope', lookup_expr='exact')

    class Meta:
        model = ConnectorEnabled
        fields = ['group_name', 'scope']
        

class SessionContextMessageFilter(filters.FilterSet):
    session_id = filters.CharFilter(field_name='session_id', lookup_expr='exact')
    
    class Meta:
        model = SessionContextMessage
        fields = ['session_id']


class AutomatedTaskFilter(filters.FilterSet):
    name = filters.CharFilter(field_name='name', lookup_expr='icontains')
    username = filters.CharFilter(field_name='user__username', lookup_expr='exact')
    created_after = filters.IsoDateTimeFilter(field_name='created_at', lookup_expr='gte')
    created_before = filters.IsoDateTimeFilter(field_name='created_at', lookup_expr='lte')
    frequency_type = filters.CharFilter(field_name='frequency_type', lookup_expr='exact')

    class Meta:
        model = AutomatedTask
        fields = ['name', 'username', 'created_after', 'created_before', 'frequency_type']


class ExpertTeamFilter(filters.FilterSet):
    group_name = filters.CharFilter(field_name='group__name', lookup_expr='iexact')
    title = filters.CharFilter(field_name='title', lookup_expr='icontains')

    class Meta:
        model = ExpertTeam
        fields = ['group_name', 'title']


class HitlTimeoutConfigFilter(filters.FilterSet):
    group_name = filters.CharFilter(field_name='group__name', lookup_expr='exact')

    class Meta:
        model = HitlTimeoutConfig
        fields = ['group_name']


class WebhookRuleFilter(filters.FilterSet):
    group_name = filters.CharFilter(field_name='group__name', lookup_expr='exact')

    class Meta:
        model = WebhookRule
        fields = ['group_name', 'enabled']


class DigitalWorkerMonitorFilter(filters.FilterSet):
    """作用于 DigitalWorker queryset：按 agent/channel target 模糊搜索 + 按监控状态过滤。

    status: on | off | none | all (默认 all)
    search: 匹配 name / display_name / id / channels[].target
    """
    search = filters.CharFilter(method='filter_search')
    status = filters.CharFilter(method='filter_status')
    group_name = filters.CharFilter(field_name='group__name', lookup_expr='exact')

    class Meta:
        model = DigitalWorker
        fields = ['search', 'status', 'group_name']

    def filter_search(self, queryset, name, value):
        value = (value or '').strip()
        if not value:
            return queryset
        q = Q(name__icontains=value) | Q(display_name__icontains=value)
        if value.isdigit():
            q |= Q(pk=int(value))
        # channels[].target 模糊：JSONField icontains 对 Postgres 有效
        q |= Q(monitor_config__channels__icontains=value)
        return queryset.filter(q).distinct()

    def filter_status(self, queryset, name, value):
        value = (value or '').strip().lower()
        if value in ('', 'all'):
            return queryset
        if value == 'on':
            return queryset.filter(monitor_config__enabled=True)
        if value == 'off':
            return queryset.filter(monitor_config__enabled=False)
        if value == 'none':
            return queryset.filter(monitor_config__isnull=True)
        return queryset


class UserFeedbackFilter(filters.FilterSet):
    start = filters.DateTimeFilter(field_name='created_at', lookup_expr='gte')
    end = filters.DateTimeFilter(field_name='created_at', lookup_expr='lte')

    class Meta:
        model = UserFeedback
        fields = ['feedback_type', 'group_name', 'start', 'end']
