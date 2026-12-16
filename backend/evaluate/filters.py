from datetime import datetime, timezone

from django_filters import rest_framework as filters
from django.db.models import Q

from api.models import AdminUser, DepartmentAdmin, Group, GroupUser
from evaluate.models import EvalOptimizationReport, L3JudgmentResult, L3CertifiedPipeline
from evaluate.utils.period import (
    SHANGHAI_TZ, current_period_key, week_start_end,
    month_key_from_ts, month_start_end, weeks_in_month,
)


class EvalReportPeriodFilter(filters.FilterSet):
    """评测报告筛选。

    普通字段：worker_id、status、period_type。
    时间范围：period（week/month）+ period_key，把报告收窄到对应周报告集合——
    - period=week：period_key 为 week_index，取该周单份周报告；
    - period=month：period_key 为 YYYYMM，展开为 weeks_in_month 覆盖的周报告集合。
    period_key 缺省时兜底取最新一个有 ok 周报告的历史周（月取其所在月），
    解析结果经 resolved_period_key 暴露；未传 period 时按 -period_key 返回全部。
    """
    worker_id = filters.NumberFilter(field_name='worker_id')
    dw_name = filters.CharFilter(method='filter_dw_name')
    owner = filters.CharFilter(method='filter_owner')
    category = filters.CharFilter(field_name='worker__category_id')
    department = filters.CharFilter(method='filter_department')
    group_name = filters.CharFilter(field_name='worker__group__name')
    start_time = filters.DateTimeFilter(field_name='created_at', lookup_expr='gte')
    end_time = filters.DateTimeFilter(field_name='created_at', lookup_expr='lte')

    class Meta:
        model = EvalOptimizationReport
        fields = ['worker_id', 'dw_name', 'owner',
                  'category', 'department', 'group_name', 'start_time', 'end_time']

    def filter_dw_name(self, queryset, name, value):
        """按数字员工 name 或 display_name 模糊筛选。"""
        return queryset.filter(
            Q(worker__name__icontains=value) | Q(worker__display_name__icontains=value))

    def filter_owner(self, queryset, name, value):
        """按创建人 username 或 last_name 模糊筛选。"""
        return queryset.filter(
            Q(worker__created_by__username__icontains=value)
            | Q(worker__created_by__last_name__icontains=value))

    def filter_department(self, queryset, name, value):
        """按部门筛选：仅返回该部门下的数字员工报告。"""
        group_ids = Group.objects.filter(department=value).values_list('id', flat=True)
        return queryset.filter(worker__group_id__in=group_ids)


class L3DashboardFilter(filters.FilterSet):
    pipeline_name = filters.CharFilter(method='filter_pipeline_name')
    group_names = filters.CharFilter(method='filter_group_names')
    redmine_id = filters.CharFilter(field_name='redmine_id')
    keyword = filters.CharFilter(method='filter_keyword')
    is_agent_led = filters.BooleanFilter(field_name='is_agent_led')
    related_user = filters.CharFilter(method='filter_related_user')
    start_time = filters.DateTimeFilter(field_name='last_invocation_at', lookup_expr='gte')
    end_time = filters.DateTimeFilter(field_name='last_invocation_at', lookup_expr='lte')
    period = filters.CharFilter(method='filter_period')
    department = filters.CharFilter(method='filter_department')
    doc_analysis_level = filters.CharFilter(method='filter_stage_level')
    case_generation_level = filters.CharFilter(method='filter_stage_level')
    test_execution_level = filters.CharFilter(method='filter_stage_level')
    result_judgment_level = filters.CharFilter(method='filter_stage_level')
    version_id = filters.CharFilter(method='filter_version_id')
    reason_condition_1 = filters.CharFilter(method='filter_reason_condition')
    reason_condition_2 = filters.CharFilter(method='filter_reason_condition')
    reason_condition_3 = filters.CharFilter(method='filter_reason_condition')
    ordering = filters.OrderingFilter(fields=(
        ('last_invocation_at', 'last_invocation_at'),
        ('last_updated_at', 'last_updated_at'),
    ))
    ids = filters.CharFilter(method='filter_ids')
    
    class Meta:
        model = L3JudgmentResult
        fields = ['pipeline_name', 'group_name', 'group_names',
                  'redmine_id', 'keyword', 'is_agent_led', 'related_user',
                  'start_time', 'end_time', 'period', 'department',
                  'doc_analysis_level', 'case_generation_level',
                  'test_execution_level', 'result_judgment_level', 'version_id',
                  'reason_condition_1', 'reason_condition_2', 'reason_condition_3']

    def filter_keyword(self, queryset, name, value):
        return queryset.filter(
            Q(redmine_id=value) | Q(redmine_title__icontains=value))

    def filter_related_user(self, queryset, name, value):
        q = Q()
        for e in value.split(','):
            e = e.strip()
            if e:
                q |= Q(related_user__contains=[{'email': e}])
        return queryset.filter(q) if q else queryset
    
    def filter_department(self, queryset, name, value):
        """按部门筛选：仅返回该部门下的管线报告。"""
        if value == '未分配部门':
            group_names = Group.objects.filter(
                department='').values_list('name', flat=True)
        else:
            group_names = Group.objects.filter(
                department=value).values_list('name', flat=True)
        return queryset.filter(group_name__in=group_names)
    
    def filter_pipeline_name(self, queryset, name, value):
        values = [v.strip() for v in value.split(',') if v.strip()]
        values = ['' if v == '未指定管线' else v for v in values]
        if len(values) == 1:
            return queryset.filter(pipeline_name=values[0])
        return queryset.filter(pipeline_name__in=values)

    def filter_group_names(self, queryset, name, value):
        names = [v.strip() for v in value.split(',') if v.strip()]
        if len(names) == 1:
            return queryset.filter(group_name=names[0])
        return queryset.filter(group_name__in=names)

    L3_PERIOD_MIN = 202608

    def _clamp_period_month(self, month_int, clamp=True):
        """clamp=True 时 period 最早从 202608 开始；False 时原样返回。"""
        return max(month_int, self.L3_PERIOD_MIN) if clamp else month_int

    def filter_period(self, queryset, name, value):
        # period 支持单月(YYYYMM)、范围(YYYYMM-YYYYMM)、多选月份(YYYYMM,YYYYMM)。
        # overview/export-pipeline 按关单时间统计；其它接口以关单月优先，未关单的单
        # 回退到最近调用月（invoke_time 早于关单月时仍能按关单月命中）。
        view = (getattr(self.request, 'parser_context', {}) or {}).get('view') if self.request else None
        action = getattr(view, 'action', '')
        closed_only = action in ('overview', 'export_pipeline')
        q = Q()
        for chunk in value.split(','):
            chunk = chunk.strip()
            if not chunk:
                continue
            if '-' in chunk:
                start_key, end_key = chunk.split('-', 1)
            else:
                start_key = end_key = chunk
            # 关单时间口径统一 clamp 到 L3_PERIOD_MIN，避免同一 period 在
            # overview 与 list 命中不同的月份窗口。
            closed_start, _ = month_start_end(
                self._clamp_period_month(int(start_key), True))
            _, closed_end = month_start_end(
                self._clamp_period_month(int(end_key), True))
            # redmine关闭时间的字面值已是北京时间，但入库存成了 UTC。
            # 仅将关单筛选边界重标为 UTC（不转换时刻），避免再次 +8 导致跨月；不改原数据。
            # 同一约定还有两处：l3_views.overview 的 named_qs 月度窗口、l3_views.pipeline_diff，
            # 改动需三处同步，否则 named_pipeline_grand_total 会与看板口径漂移。
            closed_q = Q(redmine_closed_on__gte=closed_start.replace(tzinfo=timezone.utc),
                         redmine_closed_on__lt=closed_end.replace(tzinfo=timezone.utc))
            if closed_only:
                q |= closed_q
            else:
                start, _ = month_start_end(int(start_key))
                _, end = month_start_end(int(end_key))
                q |= (closed_q
                      | Q(redmine_closed_on__isnull=True,
                          last_invocation_at__gte=start,
                          last_invocation_at__lt=end))
        return queryset.filter(q)

    def filter_version_id(self, queryset, name, value):
        """支持 group_name:version_id 格式，逗号分隔多选。
        示例：?version_id=projA:v1,projB:v2
        不含冒号时按纯 version_id 匹配（向后兼容）。
        """
        pairs = [v.strip() for v in value.split(',') if v.strip()]
        q = Q()
        for pair in pairs:
            if ':' in pair:
                gn, vid = pair.split(':', 1)
                q |= Q(group_name=gn, version_id=vid)
            else:
                q |= Q(version_id=pair)
        return queryset.filter(q)

    def filter_stage_level(self, queryset, name, value):
        stage = name.removesuffix('_level')
        levels = [v.strip() for v in value.split(',') if v.strip()]
        if len(levels) == 1:
            level = levels[0]
            if level == 'none':
                return queryset.filter(
                    Q(**{f'stage_results__{stage}__level': 'none'})
                    | ~Q(stage_results__has_key=stage))
            return queryset.filter(**{f'stage_results__{stage}__level': level})
        q = Q()
        for level in levels:
            if level == 'none':
                q |= (Q(**{f'stage_results__{stage}__level': 'none'})
                       | ~Q(stage_results__has_key=stage))
            else:
                q |= Q(**{f'stage_results__{stage}__level': level})
        return queryset.filter(q)

    def filter_reason_condition(self, queryset, name, value):
        """按判定理由条件筛选，支持逗号分隔多选。
        值为 true/false，对应达标/未达标。
        """
        condition = name.removeprefix('reason_')  # condition_1 / condition_2 / condition_3
        values = [v.strip().lower() for v in value.split(',') if v.strip()]
        q = Q()
        for v in values:
            if v in ('true', 'false'):
                q |= Q(**{f'reason__{condition}__met': v == 'true'})
        return queryset.filter(q) if q else queryset

    def filter_ids(self, queryset, name, value):
        """按 id 列表过滤，逗号分隔。"""
        ids = [v.strip() for v in value.split(',') if v.strip()]
        return queryset.filter(id__in=ids)


class L3CertifiedPipelineFilter(filters.FilterSet):
    department = filters.CharFilter(field_name='department')
    group_name = filters.CharFilter(field_name='group_name', lookup_expr='iexact')
    cert_no = filters.CharFilter(field_name='cert_no')
    search = filters.CharFilter(method='filter_search')

    class Meta:
        model = L3CertifiedPipeline
        fields = ['department', 'group_name', 'cert_no', 'search', 'pipeline_name']

    def filter_search(self, queryset, name, value):
        """按项目 / 管线 / 负责人模糊筛选。"""
        return queryset.filter(
            Q(project_name__icontains=value)
            | Q(pipeline_name__icontains=value)
            | Q(owner__icontains=value))
        
    