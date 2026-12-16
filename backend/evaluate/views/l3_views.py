import logging
from collections import defaultdict
from datetime import timedelta, timezone as datetime_timezone

from django.conf import settings
from django.core.cache import cache
from django.db import transaction
from django.db.models import Count, Q, Sum
from django.utils import timezone
from rest_framework import serializers, status, viewsets, mixins
from rest_framework.decorators import action
from rest_framework.views import APIView
from rest_framework.permissions import IsAuthenticated
from rest_framework.response import Response

from evaluate.models import (
    L3InvocationRecord, L3JudgmentResult, L3GroupPipeline, L3DataDeleteLog,
    L3PipelineIssueDetail, L3CertifiedPipeline, L3MonthlyRequirementTotal,
)
from evaluate.serializers import (
    L3InvocationRecordSerializer, L3JudgmentResultSerializer, L3GroupPipelineSerializer,
    L3CertifiedPipelineSerializer,
)
from evaluate.services.l3_judgment import compute_all, compute_incremental, sync_qastudio_execution_ratio
from evaluate.services.l3_pipeline import build_pipeline_overview_data, _expand_period_months
from evaluate.utils.period import month_start_end
from evaluate.tasks import l3_sync_group_pipelines
from evaluate.filters import L3DashboardFilter, L3CertifiedPipelineFilter
from evaluate.utils.scope import get_permitted_groups, scope_queryset_by_group
from evaluate.utils.l3_export import (
    build_pipeline_workbook, build_result_workbook, xlsx_response,
)
from api.permissions import GROUP_COMMON_PERMISSIONS, GROUP_COMMON_PERMISSIONS_WITH_ROBOT, GROUP_COMMON_PERMISSIONS_WITHOUT_ROBOT, BugAgentSessionPermission, DepartmentAdminPermission, InGroupPermission, SystemAdminPermission, ReadOnlyPermission
from rest_framework.pagination import LimitOffsetPagination
from rest_framework.throttling import UserRateThrottle

logger = logging.getLogger(__name__)

STAGES = ['doc_analysis', 'case_generation', 'test_execution', 'result_judgment']


class SyncPipelineThrottle(UserRateThrottle):
    scope = 'sync_pipeline'
    rate = '5/min'

    # def parse_rate(self, rate):
    #     return (1, 120)
    
class SyncRedmineStatusThrottle(UserRateThrottle):
    scope = 'sync_redmine_status'
    rate = '60/min'


# 上报触发同步的去抖窗口：窗口内同组只投递一次，靠 30 分钟定时任务兜底
L3_SYNC_DEBOUNCE_SECONDS = 300
L3_SYNC_COUNTDOWN_SECONDS = 30


def _schedule_pipeline_sync(group_name):
    """去抖投递组同步任务；窗口内重复上报直接丢弃投递。"""
    if not cache.add(f'l3_sync_group_pipeline:{group_name}', 1, L3_SYNC_DEBOUNCE_SECONDS):
        logger.info('[l3_pipeline_report] group=%s sync debounced', group_name)
        return
    l3_sync_group_pipelines.apply_async(
        (group_name,), {'with_redmine_status': False}, countdown=L3_SYNC_COUNTDOWN_SECONDS)
    # l3_sync_group_pipelines(group_name, with_redmine_status=False)


def _as_list(value):
    """归一化为 list：兼容历史上被写成字符串的 JSON 列表字段。"""
    if isinstance(value, str):
        return [value] if value else []
    return value or []


class L3InvocationViewSet(mixins.CreateModelMixin, viewsets.GenericViewSet):
    serializer_class = L3InvocationRecordSerializer
    permission_classes = (IsAuthenticated, InGroupPermission | SystemAdminPermission)
    queryset = L3InvocationRecord.objects.all()
    DEFAULT_TYPE = 'external'

    _UPSERT_FIELDS = [
        f.name for f in L3InvocationRecord._meta.get_fields()
        if hasattr(f, 'column') and f.name not in ('id', 'redmine_id', 'group_name', 'stage', 'session_id', 'created_at', 'updated_at', 'reported_at')
    ]

    def _inject_defaults(self, data):
        if isinstance(data, list):
            for item in data:
                item['type'] = self.DEFAULT_TYPE
                item.pop('execution_ratio', None)
        else:
            data['type'] = self.DEFAULT_TYPE
            data.pop('execution_ratio', None)

    _MERGE_LIST_FIELDS = ('artifact_ref', 'consumed_artifact_ref')

    @staticmethod
    def _preserve_auto_trigger(existing_trigger, data):
        """原值为 auto 且新上报非 auto 时保留原 auto；新值为 auto 可覆盖。"""
        if existing_trigger == 'auto' and data.get('trigger_type') != 'auto':
            data.pop('trigger_type', None)

    def create(self, request, *args, **kwargs):
        data = request.data
        self._inject_defaults(data)
        if isinstance(data, list):
            return self._bulk_upsert(request, data)
        serializer = self.get_serializer(data=data)
        serializer.is_valid(raise_exception=True)
        user = request.user if request.user.is_authenticated else None
        merge_values = {
            f: serializer.validated_data.pop(f, []) or []
            for f in self._MERGE_LIST_FIELDS
        }
        lookup = {
            'redmine_id': serializer.validated_data.pop('redmine_id'),
            'group_name': serializer.validated_data.pop('group_name', ''),
            'stage': serializer.validated_data.pop('stage'),
            'session_id': serializer.validated_data.pop('session_id'),
        }
        existing = L3InvocationRecord.objects.filter(**lookup).first()
        if existing:
            self._preserve_auto_trigger(existing.trigger_type, serializer.validated_data)
        now = timezone.now()
        obj, created = L3InvocationRecord.objects.update_or_create(
            **lookup,
            defaults={**serializer.validated_data, 
                      'reported_by': user,
                      'reported_at': now},
        )
        save_fields = []
        for field, new_items in merge_values.items():
            if not new_items:
                continue
            if created:
                setattr(obj, field, new_items)
            else:
                existing = _as_list(getattr(obj, field))
                setattr(obj, field, list(dict.fromkeys(existing + new_items)))
            save_fields.append(field)
        if save_fields:
            obj.save(update_fields=save_fields)
        out = self.get_serializer(obj).data
        return Response(out, status=status.HTTP_201_CREATED if created else status.HTTP_200_OK)

    def _bulk_upsert(self, request, items):
        user = request.user if request.user.is_authenticated else None
        now = timezone.now()
        valid, errors = [], []
        for i, item in enumerate(items):
            ser = self.get_serializer(data=item)
            if ser.is_valid():
                obj = L3InvocationRecord(**ser.validated_data, reported_by=user)
                obj.updated_at = now
                obj.reported_at = now
                valid.append(obj)
            else:
                errors.append({'index': i, 'errors': ser.errors})
        upserted = 0
        if valid:
            existing_triggers = {
                (r.redmine_id, r.group_name, r.stage, r.session_id): r.trigger_type
                for r in L3InvocationRecord.objects.filter(
                    redmine_id__in={o.redmine_id for o in valid}
                ).only('redmine_id', 'group_name', 'stage', 'session_id', 'trigger_type')
            }
            for o in valid:
                key = (o.redmine_id, o.group_name, o.stage, o.session_id)
                if existing_triggers.get(key) == 'auto' and o.trigger_type != 'auto':
                    o.trigger_type = 'auto'
            L3InvocationRecord.objects.bulk_create(
                valid,
                update_conflicts=True,
                unique_fields=['redmine_id', 'group_name', 'stage', 'session_id'],
                update_fields=self._UPSERT_FIELDS + ['updated_at', 'reported_at'],
            )
            upserted = len(valid)
        return Response(
            {'upserted': upserted, 'failed': len(errors), 'errors': errors},
            status=status.HTTP_201_CREATED if upserted else status.HTTP_400_BAD_REQUEST)
        
        
class L3AgentInvocationViewSet(L3InvocationViewSet):
    permission_classes = (IsAuthenticated, 
                          BugAgentSessionPermission | SystemAdminPermission | InGroupPermission)
    DEFAULT_TYPE = 'agent'

    def _inject_defaults(self, data):
        super()._inject_defaults(data)
        items = data if isinstance(data, list) else [data]
        for item in items:
            if not item.get('interaction_rounds'):
                item.pop('interaction_rounds', None)

    def create(self, request, *args, **kwargs):
        data = request.data
        self._inject_defaults(data)
        if isinstance(data, list):
            return self._bulk_upsert(request, data)
        serializer = self.get_serializer(data=data)
        serializer.is_valid(raise_exception=True)
        user = request.user if request.user.is_authenticated else None
        lookup = {
            'redmine_id': serializer.validated_data.pop('redmine_id'),
            'group_name': serializer.validated_data.pop('group_name', ''),
            'stage': serializer.validated_data.pop('stage'),
            'session_id': serializer.validated_data.pop('session_id'),
        }
        try:
            obj = L3InvocationRecord.objects.get(**lookup)
        except L3InvocationRecord.DoesNotExist:
            obj = L3InvocationRecord.objects.create(
                **lookup, **serializer.validated_data, reported_by=user,
                reported_at=timezone.now(),
            )
            return Response(self.get_serializer(obj).data, status=status.HTTP_201_CREATED)
        if obj.type == 'external':
            save_fields = []
            for field in self._MERGE_LIST_FIELDS:
                new_items = serializer.validated_data.get(field) or []
                if not new_items:
                    continue
                existing = _as_list(getattr(obj, field))
                setattr(obj, field, list(dict.fromkeys(existing + new_items)))
                save_fields.append(field)
            if serializer.validated_data.get('consumed_upstream') and not obj.consumed_upstream:
                obj.consumed_upstream = True
                save_fields.append('consumed_upstream')
            if serializer.validated_data.get('trigger_type') == 'auto' and obj.trigger_type != 'auto':
                obj.trigger_type = 'auto'
                save_fields.append('trigger_type')
            if save_fields:
                obj.qastudio_requested = False
                save_fields.append('qastudio_requested')
                obj.save(update_fields=save_fields)
        else:
            merge_values = {
                f: serializer.validated_data.pop(f, []) or []
                for f in self._MERGE_LIST_FIELDS
            }
            self._preserve_auto_trigger(obj.trigger_type, serializer.validated_data)
            for k, v in serializer.validated_data.items():
                setattr(obj, k, v)
            obj.reported_by = user
            obj.reported_at = timezone.now()
            obj.save()
            save_fields = []
            for field, new_items in merge_values.items():
                if not new_items:
                    continue
                existing = _as_list(getattr(obj, field))
                setattr(obj, field, list(dict.fromkeys(existing + new_items)))
                save_fields.append(field)
            if save_fields:
                obj.save(update_fields=save_fields)
        return Response(self.get_serializer(obj).data, status=status.HTTP_200_OK)



class L3PipelineViewSet(mixins.CreateModelMixin, viewsets.GenericViewSet):
    """批量接收用户上报的管线信息，落 L3GroupPipeline 表。

    请求体：{group_name, mode?, data: [{pipeline_name, period, issue_ids}, ...]}
    group_name 顶层用于鉴权；data 每项 {pipeline_name, period, issue_ids}。
    mode: 'overwrite'(默认，覆盖 issue_ids) | 'append'(增量合并，去重保序)。
    幂等：(group_name, pipeline_name, period) 联合唯一。
    source 固定 user_uploaded；pipeline_key 不在 update_fields，冲突时保留已有值。
    """
    serializer_class = L3GroupPipelineSerializer
    permission_classes = (IsAuthenticated, InGroupPermission | SystemAdminPermission)
    queryset = L3GroupPipeline.objects.all()

    _UPSERT_FIELDS = ['issue_count', 'issue_ids', 'reported_issue_ids', 'source', 'synced_at']
    _VALID_MODES = ('overwrite', 'append')

    def create(self, request, *args, **kwargs):
        group_name = (request.data.get('group_name') or '').strip()
        items = request.data.get('data')
        mode = (request.data.get('mode') or 'overwrite').strip()
        if not group_name:
            return Response({'detail': 'group_name is required'},
                            status=status.HTTP_400_BAD_REQUEST)
        if mode not in self._VALID_MODES:
            return Response({'detail': f'mode must be one of {self._VALID_MODES}'},
                            status=status.HTTP_400_BAD_REQUEST)
        if not isinstance(items, list) or not items:
            return Response({'detail': 'data (non-empty list) is required'},
                            status=status.HTTP_400_BAD_REQUEST)

        now = timezone.now()
        valid, errors = [], []
        for i, item in enumerate(items):
            if not isinstance(item, dict):
                errors.append({'index': i, 'errors': 'item must be an object'})
                continue
            ser = self.get_serializer(data={**item, 'group_name': group_name})
            if ser.is_valid():
                v = ser.validated_data
                issue_ids = list(dict.fromkeys(v.get('issue_ids') or []))
                valid.append(L3GroupPipeline(
                    group_name=group_name,
                    pipeline_name=v['pipeline_name'],
                    pipeline_key=0,
                    period=v['period'],
                    issue_count=0,
                    issue_ids=[],
                    reported_issue_ids=issue_ids,
                    source='user_uploaded',
                    synced_at=now,
                ))
            else:
                errors.append({'index': i, 'errors': ser.errors})

        upserted = 0
        if valid:
            # 预查 + 分流：避免 bulk_create(update_conflicts) 烧 sequence 导致主键空洞
            existing = {
                (o.pipeline_name, o.period): o
                for o in L3GroupPipeline.objects.filter(
                    group_name=group_name,
                    pipeline_name__in={o.pipeline_name for o in valid},
                    period__in={o.period for o in valid},
                )
            }
            to_create, to_update = [], []
            changed = False
            for o in valid:
                obj = existing.get((o.pipeline_name, o.period))
                if obj:
                    if mode == 'append':
                        merged = list(dict.fromkeys((obj.reported_issue_ids or []) + (o.reported_issue_ids or [])))
                    else:
                        merged = o.reported_issue_ids
                    if merged != (obj.reported_issue_ids or []):
                        changed = True
                        obj.reported_issue_ids = merged
                    obj.source = o.source
                    obj.synced_at = now
                    to_update.append(obj)
                else:
                    changed = True
                    to_create.append(o)
            if to_create:
                L3GroupPipeline.objects.bulk_create(to_create)
            if to_update:
                L3GroupPipeline.objects.bulk_update(to_update, self._UPSERT_FIELDS)
            upserted = len(valid)
            if changed:
                transaction.on_commit(lambda: _schedule_pipeline_sync(group_name))

        return Response(
            {'upserted': upserted, 'failed': len(errors), 'errors': errors},
            status=status.HTTP_201_CREATED if upserted else status.HTTP_400_BAD_REQUEST)


class L3ComputeView(viewsets.ViewSet):
    permission_classes = (IsAuthenticated, SystemAdminPermission)

    @action(detail=False, methods=['post'], url_path='')
    def compute(self, request):
        pipeline_name = request.data.get('pipeline_name')
        redmine_ids = request.data.get('redmine_ids')
        mode = request.data.get('mode', 'incremental')
        if mode == 'full':
            count = compute_all(pipeline_name=pipeline_name, redmine_ids=redmine_ids)
        else:
            count = compute_incremental()
        return Response({'computed': count, 'mode': mode})


class L3DashboardViewSet(viewsets.ReadOnlyModelViewSet):
    """L3 看板：list 明细分页，overview 概览统计+管线拆解。"""
    serializer_class = L3JudgmentResultSerializer
    queryset = L3JudgmentResult.objects.all()
    filterset_class = L3DashboardFilter
    pagination_class = LimitOffsetPagination

    def get_queryset(self):
        qs = super().get_queryset().filter(visible=self.action != 'hidden')
        group_name = self.request.query_params.get('group_name', '') or \
            self.request.data.get('group_name', '')
        return scope_queryset_by_group(qs, self.request.user, group_name)
    
    def _supplement_invoked_pipelines(self, pipe_rows):
        """补充「已上报但未关单」的管线到 pipe_rows。

        复用 filter_queryset 获取全部筛选条件，但 period 按 last_invocation_at 过滤，
        找出不在 pipe_rows 中的管线，以零值 stub 追加。
        """
        original_action = self.action
        self.action = '_supplement_invoked'
        try:
            qs = self.filter_queryset(
                self.get_queryset()).exclude(pipeline_name='', redmine_is_closed=True)
        finally:
            self.action = original_action
        invoked_keys = set(qs.values_list('group_name', 'pipeline_name').distinct())
        existing_keys = {(r['group_name'], r['pipeline_name'] or '未指定管线') for r in pipe_rows}
        for gname, pname in invoked_keys:
            if (gname, pname or '未指定管线') in existing_keys:
                continue
            stub = {'group_name': gname, 'pipeline_name': pname, 'agent_total': 0, 'l3_total': 0}
            for stage in STAGES:
                stub[f'{stage}__led'] = 0
                stub[f'{stage}__involved'] = 0
            pipe_rows.append(stub)

    @action(detail=False, methods=['get'])
    def overview(self, request):
        qs = self.filter_queryset(self.get_queryset())

        # 1) 一次性 SQL 聚合：total / agent_led / named_agent_led / 每阶段 led|involved|none|not_reported
        agg_kwargs = {
            'total': Count('id'),
            'agent_led_count': Count('id', filter=Q(is_agent_led=True)),
            'named_agent_led_count': Count(
                'id', filter=Q(is_agent_led=True) & ~Q(pipeline_name='')),
        }
        for stage in STAGES:
            lvl = f'stage_results__{stage}__level'
            has = Q(stage_results__has_key=stage)
            agg_kwargs[f'{stage}__led'] = Count('id', filter=Q(**{lvl: 'led'}))
            agg_kwargs[f'{stage}__involved'] = Count('id', filter=Q(**{lvl: 'involved'}))
            agg_kwargs[f'{stage}__none'] = Count('id', filter=Q(**{lvl: 'none'}))
            agg_kwargs[f'{stage}__not_reported'] = Count('id', filter=~has)
        agg = qs.aggregate(**agg_kwargs)

        total = agg['total']
        agent_led_count = agg['agent_led_count']
        named_agent_led_count = agg['named_agent_led_count']
        agent_led_ratio = round(agent_led_count / total, 4) if total else None

        # 2) 按 (group_name, pipeline_name) 分组聚合（替代原 by_pipeline Python 循环）
        pipe_annotate = {
            'agent_total': Count('id'),
            'l3_total': Count('id', filter=Q(is_agent_led=True)),
        }
        for stage in STAGES:
            lvl = f'stage_results__{stage}__level'
            pipe_annotate[f'{stage}__led'] = Count('id', filter=Q(**{lvl: 'led'}))
            pipe_annotate[f'{stage}__involved'] = Count('id', filter=Q(**{lvl: 'involved'}))
        pipe_rows = list(
            qs.order_by().values('group_name', 'pipeline_name').annotate(**pipe_annotate))

        # 预取 L3GroupPipeline 数据 + version_id/related_user 筛选
        group_name_filter = request.query_params.get('group_name', '').strip()
        period_filter = request.query_params.get('period', '').strip()
        version_id_filter = request.query_params.get('version_id', '').strip()
        related_user_filter = request.query_params.get('related_user', '').strip()
        pipeline_name_filter = request.query_params.get('pipeline_name', '').strip()

        pipeline_map, _ = build_pipeline_overview_data(
            group_name=group_name_filter,
            period=period_filter,
            version_id=version_id_filter,
            related_user=related_user_filter,
            pipeline_name=pipeline_name_filter,
        )

        # 项目专项统计修正（内部配置见 settings_internal.L3_PIPELINE_COUNT_PATCH）
        _period_months = _expand_period_months(period_filter) or ([period_filter] if period_filter else [])
        for (p_group, p_pipe, p_period), p_count in getattr(settings, 'L3_PIPELINE_COUNT_PATCH', {}).items():
            if (not group_name_filter or group_name_filter == p_group) and p_period in _period_months:
                if (p_group, p_pipe) in pipeline_map:
                    pipeline_map[(p_group, p_pipe)] += p_count

        scoped_group_names = set(self.get_queryset().values_list('group_name', flat=True).distinct())
        if group_name_filter:
            scoped_group_names &= {group_name_filter}

        # 补充「已上报但未关单」的管线到 pipe_rows
        self._supplement_invoked_pipelines(pipe_rows)

        # 3) 组装 pipeline_breakdown。pipe_rows 来自已关闭 result；pipeline_map 来自 L3GroupPipeline。has_invoked_set 中可能有未关闭的管线，需补充。
        cert_map = {
            (c.group_name, c.pipeline_name): c.cert_no
            for c in L3CertifiedPipeline.objects.all()
        }
        pipeline_breakdown = []
        seen_pipeline_keys = set()
        for row in pipe_rows:
            gname = row['group_name']
            pname = row['pipeline_name']
            agent_total = row['agent_total']
            l3_total = row['l3_total']
            display_name = pname or '未指定管线'
            pipeline_total = pipeline_map.get((gname, display_name), 0) or pipeline_map.get((gname, pname), 0)
            cert_no = cert_map.get((gname, display_name)) or cert_map.get((gname, pname))
            pipeline_breakdown.append({
                'group_name': gname,
                'pipeline_name': display_name,
                'pipeline_total': pipeline_total,
                'agent_total': agent_total,
                'agent_total_ratio': round(agent_total / pipeline_total, 4) if pipeline_total else None,
                'l3_total': l3_total,
                'l3_total_ratio': round(l3_total / pipeline_total, 4) if pipeline_total else None,
                'is_l3': pipeline_total > 0 and round(l3_total / pipeline_total, 4) >= 0.8,
                'cert_no': cert_no,
                'is_certified': bool(cert_no),
            })
            seen_pipeline_keys.add((gname, display_name))

        pipeline_breakdown.sort(key=lambda x: x.get('l3_total_ratio') or 0, reverse=True)

        monthly_qs = scope_queryset_by_group(
            L3MonthlyRequirementTotal.objects.all(), request.user, group_name_filter)
        named_qs = scope_queryset_by_group(
            L3PipelineIssueDetail.objects.filter(is_closed=True).exclude(
                pipeline_name__in=['', '未指定管线']), request.user, group_name_filter)
        months = set(_expand_period_months(period_filter) or ([period_filter] if period_filter else []))
        if months:
            monthly_qs = monthly_qs.filter(period__in=months)
            month_q = Q()
            for month in months:
                start, end = month_start_end(int(month))
                # 时区口径（与 filters.filter_period、pipeline_diff 保持一致，改这里必须三处同改）：
                # L3PipelineIssueDetail.closed_on 由 _parse_redmine_closed_on 写入，无 tzinfo 时按
                # settings.TIME_ZONE(=UTC) 打标，即库内存的是「北京时间字面值 + UTC 标签」，不是真 UTC。
                # 因此边界必须 replace(tzinfo=utc) 重标；若直接沿用 month_start_end 的 +08:00，
                # Django 会把它换算成 UTC（-8h），月窗口整体前移 8 小时，月初 0-8 点关单漏计、
                # 上月最后一天 16 点后关单误计，named_pipeline_grand_total 随之偏小/偏大。
                month_q |= Q(
                    closed_on__gte=start.replace(tzinfo=datetime_timezone.utc),
                    closed_on__lt=end.replace(tzinfo=datetime_timezone.utc))
            named_qs = named_qs.filter(month_q)
        if pipeline_name_filter:
            named_qs = named_qs.filter(pipeline_name__in=[
                p.strip() for p in pipeline_name_filter.split(',') if p.strip()])
        if version_id_filter:
            version_q = Q()
            for pair in version_id_filter.split(','):
                if ':' in pair:
                    gn, vid = pair.split(':', 1)
                    version_q |= Q(group_name=gn.strip(), version_id=vid.strip())
            if version_q:
                named_qs = named_qs.filter(version_q)
        if related_user_filter:
            named_qs = named_qs.filter(cf_19__contains=[{'name': related_user_filter}])
        # 分子口径不同、分母口径相同：named 来自明细 closed_on（北京时间字面值 + UTC 标签，
        # 见上方窗口注释），monthly 来自 period 快照字段，后者天然无时区问题。
        pipeline_grand_total = monthly_qs.aggregate(total=Sum('total_count'))['total'] or 0
        named_pipeline_grand_total = named_qs.count()

        # 阶段统计（依赖 pipeline_grand_total，必须在其之后）
        phase_stats = {s: {'led': 0, 'involved': 0, 'none': 0, 'not_reported': 0} for s in STAGES}
        phase_total_reported, phase_total_led = 0, 0
        phase_total_all = total * len(STAGES)
        top_human_led_phase, top_human_led_count = None, -1
        for stage in STAGES:
            s = phase_stats[stage]
            s['led'] = agg[f'{stage}__led']
            s['involved'] = agg[f'{stage}__involved']
            s['none'] = agg[f'{stage}__none']
            s['not_reported'] = agg[f'{stage}__not_reported']
            stage_reported = total - s['not_reported']
            s['total_reported'] = total
            s['total_all'] = pipeline_grand_total
            s['ratio_reported'] = round(s['led'] / total, 4) if total else None
            s['ratio_all'] = round(s['led'] / pipeline_grand_total, 4) if pipeline_grand_total else None
            phase_total_reported += stage_reported
            phase_total_led += s['led']
            if s['involved'] > top_human_led_count:
                top_human_led_count = s['involved']
                top_human_led_phase = stage

        # L3 标杆管线条数（剔除未指定管线）
        l3_pipeline_count = sum(
            1 for p in pipeline_breakdown
            if p['is_l3'] and p['pipeline_name'] != '未指定管线'
        )
        named_pipeline_count = sum(
            1 for p in pipeline_breakdown
            if p['pipeline_name'] != '未指定管线'
        )

        return Response({
            'total_requirements': total,
            'agent_led_count': named_agent_led_count, # 指标迭代，分子不需要考虑未指定管线
            'agent_led_count_named': named_agent_led_count,
            'agent_led_ratio': agent_led_ratio,
            'pipeline_grand_total': pipeline_grand_total,
            'pipeline_grand_total_named': named_pipeline_grand_total,
            'l3_pipeline_ratio': round(named_agent_led_count / pipeline_grand_total, 4) if pipeline_grand_total else None,
            'l3_pipeline_ratio_named': round(named_agent_led_count / named_pipeline_grand_total, 4) if named_pipeline_grand_total else None,
            'l3_pipeline_count': l3_pipeline_count,
            'named_pipeline_count': named_pipeline_count,
            'phase_agent_led_count': phase_total_led,
            'phase_executed_count_reported': phase_total_reported,
            'phase_executed_count_all': phase_total_all,
            'phase_agent_led_ratio_reported': round(phase_total_led / phase_total_reported, 4) if phase_total_reported else None,
            'phase_agent_led_ratio_all': round(phase_total_led / phase_total_all, 4) if phase_total_all else None,
            'human_led_count': phase_total_reported - phase_total_led,
            'top_human_led_phase': top_human_led_phase if top_human_led_count > 0 else None,
            'phase_comparison': phase_stats,
            'pipeline_breakdown': pipeline_breakdown,
            'funnel':{
                'total': pipeline_grand_total,
                'pipeline_named_total': named_pipeline_grand_total,
                'pipeline_agent_led_total': named_agent_led_count,
            }
        })

    @action(detail=False, methods=['get'], url_path='pipeline-diff')
    def pipeline_diff(self, request):
        """对比管线上报 issue_ids 与对应关单月份的可见判定单。"""
        group_name = request.query_params.get('group_name', '').strip()
        if not group_name:
            return Response({'detail': 'group_name is required'}, status=status.HTTP_400_BAD_REQUEST)

        pipeline_name = request.query_params.get('pipeline_name', '').strip()
        period = request.query_params.get('period', '').strip()
        scoped_results = scope_queryset_by_group(
            L3JudgmentResult.objects.filter(visible=True), request.user, group_name)
        group_pipelines = L3GroupPipeline.objects.filter(group_name=group_name)
        if pipeline_name:
            group_pipelines = group_pipelines.filter(pipeline_name=pipeline_name)
        group_pipelines = group_pipelines.exclude(pipeline_name='未指定管线')

        # 与 overview 统一：优先用前端传入的 period 确定月份范围
        if period:
            months = set(_expand_period_months(period) or ([period] if period != '0' else []))
            group_pipelines = group_pipelines.filter(period__in=months)
        else:
            months = set()
            for p in group_pipelines.values_list('period', flat=True).distinct():
                months.update(_expand_period_months(p) or ([p] if p != '0' else []))
        closed_on_q = Q()
        for month in months:
            start, end = month_start_end(int(month))
            # 与看板筛选一致：关闭时间存储字面值即北京时间，边界重标 UTC 而非转换时区。
            # 仅兼容统计口径，不修改关单原值，避免月末记录被计入下月。
            # 反例：直接用 month_start_end 的 +08:00 会让 Django 换算 -8h，窗口前移 8 小时。
            closed_on_q |= Q(
                redmine_closed_on__gte=start.replace(tzinfo=datetime_timezone.utc),
                redmine_closed_on__lt=end.replace(tzinfo=datetime_timezone.utc))

        judgment_ids = defaultdict(set)
        judgment_l3_ids = defaultdict(set)
        detail_map = {}  # rid -> (title, url)
        if months:
            results = scoped_results.filter(
                redmine_is_closed=True, visible=True).filter(closed_on_q)
            if pipeline_name:
                results = results.filter(pipeline_name=pipeline_name)
            for name, redmine_id, is_agent_led, title, url in results.values_list(
                    'pipeline_name', 'redmine_id', 'is_agent_led',
                    'redmine_title', 'redmine_url'):
                try:
                    rid = int(redmine_id)
                except (TypeError, ValueError):
                    logger.info('skip non-numeric redmine_id: %s', redmine_id)
                    continue
                judgment_ids[name].add(rid)
                detail_map[rid] = (title or '', url or '')
                if is_agent_led:
                    judgment_l3_ids[name].add(rid)

        pipeline_ids = defaultdict(set)
        for name, issue_ids in group_pipelines.values_list('pipeline_name', 'issue_ids'):
            for issue_id in issue_ids or []:
                try:
                    pipeline_ids[name].add(int(issue_id))
                except (TypeError, ValueError):
                    logger.info('skip non-numeric issue_id in pipeline: %s', issue_id)

        # 项目专项问题单补丁（内部配置见 settings_internal.L3_PIPELINE_ISSUE_PATCH）
        for (p_group, p_pipe, p_period), p_ids in getattr(settings, 'L3_PIPELINE_ISSUE_PATCH', {}).items():
            if group_name == p_group and p_period in months:
                pipeline_ids[p_pipe].update(p_ids)

        # 管线中但没判定结果的 rid，去 L3PipelineIssueDetail 补 title，URL 用 redmine host 拼接
        pipeline_only_rids = {r for s in pipeline_ids.values() for r in s} - set(detail_map)
        if pipeline_only_rids:
            redmine_host = ''
            from api.models import Group, Redmine
            try:
                redmine_host = Group.objects.get(name=group_name).redmine.host
            except (Group.DoesNotExist, Redmine.DoesNotExist):
                pass
            titles = dict(L3PipelineIssueDetail.objects.filter(
                group_name=group_name,
                redmine_id__in=[str(r) for r in pipeline_only_rids],
                ).values_list('redmine_id', 'title'))
            for rid in pipeline_only_rids:
                url = f'https://{redmine_host}/issues/{rid}' if redmine_host else ''
                detail_map[rid] = (titles.get(str(rid), '') or '', url)

        def _items(rids):
            return [{'redmine_id': r, 'title': detail_map.get(r, ('', ''))[0],
                     'url': detail_map.get(r, ('', ''))[1]} for r in sorted(rids)]

        pipeline_names = sorted(set(pipeline_ids) | set(judgment_ids))
        return Response({
            'group_name': group_name,
            'pipeline_diff': [{
                'pipeline_name': name,
                'pipeline_redmines': _items(pipeline_ids[name]),
                'judgment_redmines': _items(judgment_ids[name]),
                'judgenment_l3_redmines': _items(judgment_l3_ids[name]),
                'pipeline_total': len(pipeline_ids[name]),
                'judgment_total': len(judgment_ids[name]),
                'judgment_l3_total': len(judgment_l3_ids[name]),
                'extra': sorted(judgment_ids[name] - pipeline_ids[name]),
                'missing': sorted(pipeline_ids[name] - judgment_ids[name]),
                'extra_redmine': _items(judgment_ids[name] - pipeline_ids[name]),
                'missing_redmine': _items(pipeline_ids[name] - judgment_ids[name]),
            } for name in pipeline_names],
        })

    @action(detail=False, methods=['get'], url_path='export-pipeline')
    def export_pipeline(self, request):
        """导出 overview 的 pipeline_breakdown（请求参数同 overview）。"""
        breakdown = self.overview(request).data['pipeline_breakdown']
        wb = build_pipeline_workbook(breakdown)
        return xlsx_response(
            wb, f"L3管线拆解_{timezone.localtime().strftime('%Y%m%d_%H%M')}.xlsx")

    @action(detail=False, methods=['get'], url_path='export-result')
    def export_result(self, request):
        """导出判定明细（请求参数同 list/dashboard）。"""
        qs = self.filter_queryset(self.get_queryset())
        if 'ordering' not in request.query_params:
            qs = qs.order_by('group_name', 'pipeline_name', '-last_invocation_at')
        wb = build_result_workbook(qs.iterator(chunk_size=500))
        return xlsx_response(
            wb, f"L3redmine单明细_{timezone.localtime().strftime('%Y%m%d_%H%M')}.xlsx")

    @action(detail=False, methods=['get'])
    def filters(self, request):
        """返回当前用户有权限的近 3 个月管线列表，供前端筛选。"""
        cutoff = timezone.now() - timedelta(days=90)
        qs = self.filter_queryset(
            self.get_queryset()).filter(last_invocation_at__gte=cutoff)

        names = set()
        seen_emails = set()
        related_users = []
        for pname, ru_list in qs.values_list('pipeline_name', 'related_user'):
            names.add(pname or '未指定管线')
            for u in (ru_list or []):
                email = (u.get('email') or '').strip()
                if email and email not in seen_emails:
                    seen_emails.add(email)
                    name = (u.get('name') or '').strip() or email.split('@')[0]
                    related_users.append({'name': name, 'email': email})
        related_users.sort(key=lambda u: u['email'])

        return Response({
            'pipeline_names': [{'pipeline_name': pname} for pname in sorted(names)],
            'related_users': related_users,
        })

    @action(detail=False, methods=['get'])
    def hidden(self, request):
        """已屏蔽的判定结果（筛选参数同 list）；恢复显示走 POST visible。"""
        qs = self.filter_queryset(self.get_queryset())
        if 'ordering' not in request.query_params:
            qs = qs.order_by('-hidden_at', '-id')
        page = self.paginate_queryset(qs)
        if page is not None:
            return self.get_paginated_response(self.get_serializer(page, many=True).data)
        return Response(self.get_serializer(qs, many=True).data)

    @action(detail=False, methods=['post'], url_path='visible',
            permission_classes=GROUP_COMMON_PERMISSIONS)
    def set_visible(self, request):
        ids = request.data.get('ids')
        redmine_ids = request.data.get('redmine_ids')
        group_name = request.data.get('group_name')
        visible = request.data.get('visible', False)
        visible_on_report = request.data.get('visible_on_report', False)
        clear_records = request.data.get('clear_records', False)
        for name, value in (('visible_on_report', visible_on_report), ('clear_records', clear_records)):
            if not isinstance(value, bool):
                return Response({'detail': f'{name} must be a boolean'},
                                status=status.HTTP_400_BAD_REQUEST)
        if (not isinstance(ids, list) or not ids) and \
            (not isinstance(redmine_ids, list) or not redmine_ids):
            return Response({
                'detail': 'ids or redmine_ids are required and must be non-empty lists'
                }, status=status.HTTP_400_BAD_REQUEST)
        if isinstance(ids, list) and ids and isinstance(redmine_ids, list) and redmine_ids:
            return Response({'detail': 'ids and redmine_ids cannot be used together'},
                            status=status.HTTP_400_BAD_REQUEST)
        if visible is None or not isinstance(visible, bool):
            return Response({
                'detail': 'visible is required and must be a boolean'
                }, status=status.HTTP_400_BAD_REQUEST)
        if visible and clear_records:
            return Response({'detail': 'clear_records is not allowed when visible=true'},
                            status=status.HTTP_400_BAD_REQUEST)
        qs = L3JudgmentResult.objects.all()
        group_name = self.request.query_params.get('group_name', '') or \
            self.request.data.get('group_name', '')
        if redmine_ids and not group_name:
            return Response({'detail': 'group_name is required when using redmine_ids'},
                            status=status.HTTP_400_BAD_REQUEST)
        if ids:
            # ids 模式可跨项目，但仍需按用户可访问的项目组收窄
            admin, permitted = get_permitted_groups(self.request.user)
            if admin:
                qs = qs.filter(group_name__in=permitted)
            else:
                qs = qs.filter(group_name__in=permitted, group_name=group_name)
            qs = qs.filter(id__in=ids)
        else:
            qs = scope_queryset_by_group(qs, self.request.user, group_name)
        if redmine_ids:
            qs = qs.filter(redmine_id__in=redmine_ids)
            if group_name:
                qs = qs.filter(group_name=group_name)
        all_pairs = set(qs.values_list('redmine_id', 'group_name'))
        if not all_pairs:
            return Response({'updated': 0})
        log_action = 'restore' if visible else 'hide'
        with transaction.atomic():
            logs = []
            by_group = defaultdict(list)
            for rid, gname in all_pairs:
                by_group[gname].append(rid)
            for gname, rids in by_group.items():
                logs.append(L3DataDeleteLog(
                    group_name=gname,
                    redmine_ids=rids,
                    action=log_action,
                    visible_on_report=visible_on_report,
                    clear_records=clear_records,
                    payload=request.data,
                    query_params=dict(request.query_params),
                    deleted_by=request.user if request.user.is_authenticated else None,
                    deleted_by_username=request.user.username,
                ))
            L3DataDeleteLog.objects.bulk_create(logs)
            if visible:
                updated = qs.update(
                    visible=True, hidden_at=None, updated_by=request.user.username)
            else:
                q = Q()
                for rid, gname in all_pairs:
                    q |= Q(redmine_id=rid, group_name=gname)
                if clear_records:
                    L3InvocationRecord.objects.filter(q).delete()
                    _, detail = L3JudgmentResult.objects.filter(q).delete()
                    updated = detail.get('evaluate.L3JudgmentResult', 0)
                else:
                    updated = qs.update(
                        visible=False, visible_on_report=visible_on_report,
                        hidden_at=timezone.now(), updated_by=request.user.username)
        return Response({'updated': updated})

    @action(detail=False, methods=['post'], url_path='sync-ratio',
            permission_classes=GROUP_COMMON_PERMISSIONS_WITHOUT_ROBOT)
    def sync_ratio(self, request):
        """从 QAStudio 同步指定需求单的 execution_ratio。

        ids 模式（网页操作）：可跨项目，按 group_name 分组同步。
        redmine_ids 模式（项目接口）：必传 group_name。
        同步后重新计算判定结果并返回更新后的条目。
        """
        group_name = (request.data.get('group_name') or '').strip()
        ids = request.data.get('ids')
        redmine_ids = request.data.get('redmine_ids')
        if (not isinstance(ids, list) or not ids) and \
           (not isinstance(redmine_ids, list) or not redmine_ids):
            return Response(
                {'detail': 'ids or redmine_ids are required and must be non-empty lists'},
                status=status.HTTP_400_BAD_REQUEST)

        total = 0
        qs = self.get_queryset()
        all_pairs = set()

        if isinstance(redmine_ids, list) and redmine_ids:
            if not group_name:
                return Response({'detail': 'group_name is required when using redmine_ids'},
                                status=status.HTTP_400_BAD_REQUEST)
            total += sync_qastudio_execution_ratio(
                group_name=group_name, redmine_ids=redmine_ids)
            all_pairs.update((rid, group_name) for rid in redmine_ids)

        if isinstance(ids, list) and ids:
            pairs = qs.filter(id__in=ids).values_list('redmine_id', 'group_name')
            by_group = defaultdict(list)
            for rid, gname in pairs:
                by_group[gname].append(rid)
                all_pairs.add((rid, gname))
            for gname, rids in by_group.items():
                total += sync_qastudio_execution_ratio(
                    group_name=gname, redmine_ids=rids)

        if all_pairs:
            by_group = defaultdict(list)
            q = Q()
            for rid, gname in all_pairs:
                by_group[gname].append(rid)
                q |= Q(redmine_id=rid, group_name=gname)
            for gname, rids in by_group.items():
                compute_all(group_name=gname, redmine_ids=rids)
            results = qs.filter(q)
        else:
            results = qs.none()
        serializer = self.get_serializer(results, many=True)
        return Response({'synced': total, 'results': serializer.data})

    METADATA_EDITABLE_FIELDS = {
        'redmine_url', 'redmine_title', 'version', 'version_id',
        'root_id', 'pipeline_name', 'related_user',
        'redmine_status', 'redmine_is_closed', 'redmine_closed_on',
    }

    @action(detail=False, methods=['post'], url_path='update-metadata',
            permission_classes=GROUP_COMMON_PERMISSIONS)
    def update_metadata(self, request):
        """批量修改 L3JudgmentResult 及关联 L3InvocationRecord 的 redmine 元数据。

        请求体: {group_name: "xxx", data: [{redmine_id, ...可修改字段}, ...]}
        """
        group_name = (request.data.get('group_name') or '').strip()
        items = request.data.get('data')
        if not group_name or not isinstance(items, list) or not items:
            return Response(
                {'detail': 'group_name and data (non-empty list) are required'},
                status=status.HTTP_400_BAD_REQUEST)

        # 1. 纯内存校验，收集 valid_updates: {redmine_id: {field: value}}
        errors = []
        valid_updates = {}
        for i, item in enumerate(items):
            raw_id = item.get('redmine_id', '')
            redmine_id = raw_id.strip() if isinstance(raw_id, str) else str(raw_id)
            if not redmine_id:
                errors.append({'index': i, 'detail': 'redmine_id is required'})
                continue
            updates = {k: v for k, v in item.items() if k in self.METADATA_EDITABLE_FIELDS}
            if not updates:
                errors.append({'index': i, 'detail': 'no editable fields provided'})
                continue
            try:
                if 'redmine_closed_on' in updates:
                    updates['redmine_closed_on'] = serializers.DateTimeField(
                        allow_null=True).run_validation(updates['redmine_closed_on'])
                if 'redmine_is_closed' in updates:
                    updates['redmine_is_closed'] = serializers.BooleanField().run_validation(
                        updates['redmine_is_closed'])
            except serializers.ValidationError as exc:
                errors.append({'index': i, 'detail': str(exc.detail[0])})
                continue
            valid_updates[redmine_id] = (i, updates)

        if not valid_updates:
            return Response({'updated': 0, 'failed': len(errors), 'errors': errors})

        # 2. 一次查询拿到权限范围内的 result 对象
        result_qs = L3JudgmentResult.objects.filter(
            redmine_id__in=valid_updates.keys(), group_name=group_name)
        result_qs = scope_queryset_by_group(result_qs, request.user, group_name)
        results_by_rid = {r.redmine_id: r for r in result_qs}

        # 3. 内存赋值，收集要更新的字段集合
        to_update_results = []
        all_fields = set()
        matched_rids = set()
        for redmine_id, (idx, updates) in valid_updates.items():
            obj = results_by_rid.get(redmine_id)
            if not obj:
                errors.append({'index': idx, 'detail': f'record not found: redmine_id={redmine_id}'})
                continue
            for k, v in updates.items():
                setattr(obj, k, v)
                all_fields.add(k)
            obj.updated_by = request.user.username
            to_update_results.append(obj)
            matched_rids.add(redmine_id)

        # 4. 批量写 result
        if to_update_results:
            all_fields.add('updated_by')
            L3JudgmentResult.objects.bulk_update(to_update_results, list(all_fields))

        # 5. 批量写 record：一次查询 + 内存赋值 + bulk_update
        if matched_rids:
            record_fields = all_fields - {'updated_by'}
            records = list(L3InvocationRecord.objects.filter(
                redmine_id__in=matched_rids, group_name=group_name))
            for rec in records:
                updates = valid_updates[rec.redmine_id][1]
                for k, v in updates.items():
                    setattr(rec, k, v)
            if records:
                L3InvocationRecord.objects.bulk_update(records, list(record_fields))

            try:
                status_fields = {'redmine_status', 'redmine_is_closed', 'redmine_closed_on'}
                recalculate_ids = [
                    rid for rid in matched_rids
                    if status_fields <= valid_updates[rid][1].keys()
                ]
                if recalculate_ids:
                    compute_all(group_name=group_name, redmine_ids=recalculate_ids)
            except Exception as e:
                logger.exception(f"[L3] compute_all 失败: {e}")

        return Response({
            'updated': len(to_update_results),
            'failed': len(errors),
            'errors': errors,
        })

    @action(detail=False, methods=['post'], url_path='sync-issue-status',
            permission_classes=GROUP_COMMON_PERMISSIONS_WITHOUT_ROBOT,
            throttle_classes=[SyncRedmineStatusThrottle])
    def sync_issue_status(self, request):
        """批量同步redmine单的关单状态。

        请求体:
          - group_name (可选): 限定项目组
          - redmine_ids (可选): 指定需求单 ID 列表
          - include_closed (可选): 为 true 时也同步已关闭的单（用于检测重新打开），默认 true
        两者都不传时同步所有未关闭记录。
        """
        from evaluate.services.l3_feishu_pipeline import (
            get_feishu_group, sync_feishu_requirement_status,
        )
        from evaluate.services.l3_pipeline import sync_redmine_issue_status

        group_name = (request.data.get('group_name') or '').strip()
        redmine_ids = request.data.get('redmine_ids')
        if redmine_ids is not None and (not isinstance(redmine_ids, list) or not redmine_ids):
            return Response({'detail': 'redmine_ids must be a non-empty list if provided'},
                            status=status.HTTP_400_BAD_REQUEST)
        redmine_ids = [str(r) for r in redmine_ids] if redmine_ids else None

        feishu_group = get_feishu_group()
        if feishu_group and group_name == feishu_group:
            synced = sync_feishu_requirement_status(group_name, redmine_ids=redmine_ids)
            if synced:
                compute_all(group_name=group_name, redmine_ids=redmine_ids)
            return Response({'synced': synced})

        include_closed = bool(request.data.get('include_closed', True))
        if not group_name or not redmine_ids:
            return Response({'detail': 'group_name and redmine_ids are required when syncing specific issues'},
                            status=status.HTTP_400_BAD_REQUEST)
        synced = sync_redmine_issue_status(
            group_name=group_name or None, redmine_ids=redmine_ids,
            include_closed=include_closed)
        if synced and redmine_ids:
            compute_all(group_name=group_name or None, redmine_ids=redmine_ids)
        return Response({'synced': synced})

    @action(detail=False, methods=['post'], url_path='sync-pipeline',
            permission_classes=GROUP_COMMON_PERMISSIONS_WITHOUT_ROBOT,
            throttle_classes=[SyncPipelineThrottle])
    def sync_pipeline(self, request):
        """异步同步 pipeline 数据，通过 WebSocket 推送进度。

        请求体: [{group_name, pipeline_name, period?}, ...]
        period 不传时同步近 3 个月。
        同组同 pipeline 不同 period 可多条传入。
        返回 task_id，完成后通过 DataDashboardConsumer WebSocket 推送结果。

        权限：同组成员可传相同 group_name；跨组需系统管理员。
        """
        data = request.data
        if not isinstance(data, list) or not data:
            return Response({'detail': 'request body must be a non-empty list'},
                            status=status.HTTP_400_BAD_REQUEST)

        from evaluate.tasks import _recent_periods
        default_periods = None

        sync_items = []
        for i, item in enumerate(data):
            if not isinstance(item, dict):
                return Response({'detail': f'items[{i}]: must be an object'},
                                status=status.HTTP_400_BAD_REQUEST)
            gn = (item.get('group_name') or '').strip()
            pn = (item.get('pipeline_name') or '').strip()
            if not gn or not pn:
                return Response(
                    {'detail': f'items[{i}]: group_name and pipeline_name are required'},
                    status=status.HTTP_400_BAD_REQUEST)
            period = str(item.get('period') or '').strip()
            if period:
                periods = _expand_period_months(period) or [period]
            else:
                if default_periods is None:
                    default_periods = _recent_periods()
                periods = default_periods
            sync_items.append({
                'group_name': gn, 'pipeline_name': pn, 'periods': periods,
            })

        from agent.consumers.base import DATA_GROUP_PREFIX
        from agent.utils.common import sanitize_channel_group_name
        from evaluate.tasks import l3_batch_sync_pipelines

        target_channel_group = sanitize_channel_group_name(
            f"{DATA_GROUP_PREFIX}_user_{request.user.id}")

        result = l3_batch_sync_pipelines.delay(
            sync_items,
            target_channel_group=target_channel_group,
        )
        return Response({
            'task_id': result.id if result else None,
            'status': 'pending',
            # 'items': sync_items,
        })


class L3CertifiedPipelinePagination(LimitOffsetPagination):
    default_limit = 20


class L3CertifiedPipelineViewSet(viewsets.ModelViewSet):
    """L3 认证通过管线的增删改查。读仅需登录，写限系统管理员。"""
    serializer_class = L3CertifiedPipelineSerializer
    queryset = L3CertifiedPipeline.objects.all()
    pagination_class = L3CertifiedPipelinePagination
    filterset_class = L3CertifiedPipelineFilter
    permission_classes = [IsAuthenticated, 
                          (ReadOnlyPermission & (InGroupPermission | DepartmentAdminPermission)) 
                          | SystemAdminPermission]

    def get_queryset(self):
        """沿用看板的组范围收窄：传 group_name 按该组过滤，不传返回权限内全部组。"""
        group_name = (self.request.query_params.get('group_name') or '').strip()
        return scope_queryset_by_group(
            super().get_queryset(), self.request.user, group_name)


class L3VersionViewSet(APIView):
    """根据项目获取redmine版本（仅 open/locked）。"""
    permission_classes = GROUP_COMMON_PERMISSIONS_WITHOUT_ROBOT
    
    def get(self, request):
        group_name = request.query_params.get('group_name', '').strip()
        if not group_name:
            return Response({'detail': 'group_name is required'}, status=status.HTTP_400_BAD_REQUEST)

        from api.models import Group, Redmine
        from api.platforms.internal import RedmineApi

        try:
            group = Group.objects.get(name=group_name)
        except Group.DoesNotExist:
            return Response({'detail': f'Group not found: {group_name}'}, status=status.HTTP_404_NOT_FOUND)

        try:
            redmine_config = group.redmine
        except Redmine.DoesNotExist:
            return Response({'detail': f'Redmine config not found for group: {group_name}'}, status=status.HTTP_404_NOT_FOUND)

        redmine = RedmineApi(host=redmine_config.host, project=redmine_config.project)
        ok, versions = redmine.list_versions(cache=False)
        if not ok:
            return Response({'detail': 'Failed to fetch versions'}, status=status.HTTP_502_BAD_GATEWAY)

        period = request.query_params.get('period', '').strip()
        if period:
            from evaluate.services.l3_pipeline import _select_version_ids
            if ',' in period:
                # 多选月份：各月版本取并集
                months = [m.strip() for m in period.split(',') if m.strip()]
                version_ids = set()
                for m in months:
                    version_ids.update(_select_version_ids(versions, m))
            else:
                version_ids = set(_select_version_ids(versions, period))
            versions = [v for v in versions if str(v.get('id')) in version_ids]

        return Response(versions)
