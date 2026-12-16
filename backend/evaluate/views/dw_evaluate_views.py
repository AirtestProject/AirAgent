import logging

import os
from collections import defaultdict, Counter

from django.contrib.auth.models import User
from django.db.models import Q
from rest_framework import viewsets, status
from rest_framework.decorators import action
from rest_framework.response import Response

from agent.models import DigitalWorker
from evaluate.models import (
    EvalTemplate, DigitalWorkerEvalConfig,
    EvalConfigChangeLog, EvalOptimizationReport,
)
from evaluate.serializers import (
    EvalTemplateSerializer, DigitalWorkerEvalConfigSerializer,
    EvalReportSerializer, _normalize_weights,
)
from evaluate.utils.period import week_index_from_ts
from evaluate.filters import EvalReportPeriodFilter
from agent.utils.session_commons import _send_to_group
from api.permissions import GROUP_COMMON_PERMISSIONS_WITH_ROBOT, BugAgentSessionPermission, SystemAdminPermission
from rest_framework.permissions import IsAuthenticated, AllowAny
from rest_framework.exceptions import PermissionDenied, ValidationError
from rest_framework import mixins

logger = logging.getLogger(__name__)


class EvalTemplateViewSet(viewsets.ModelViewSet):
    """评测模板库：platform 全平台可见、mine 仅创建者可见、agent 默认不可见。

    by-session 接口：GET /templates/by-session/?session_id=<sid> 取该 session 最新 agent 模板。
    """
    queryset = EvalTemplate.objects.select_related('created_by')
    serializer_class = EvalTemplateSerializer
    # permission_classes = GROUP_COMMON_PERMISSIONS_WITH_ROBOT

    def get_queryset(self):
        user = self.request.user
        base = self.queryset.exclude(type='agent')
        if not user.is_authenticated:
            qs = base.filter(type='platform')
        else:
            qs = base.filter(Q(type='platform') | (Q(type='mine') & Q(created_by=user)))
        # 传 digital_worker_name 时附带该数字员工的 agent 模板（只取最新一条）；
        # 明细操作（改/删）也需命中 agent 模板
        dw = self.request.query_params.get('digital_worker_name', '').strip()
        if dw or self.action in ('retrieve', 'update', 'partial_update', 'destroy'):
            agent_qs = self.queryset.filter(type='agent')
            if dw:
                latest = agent_qs.filter(digital_worker_name=dw).first()
                agent_qs = agent_qs.filter(pk=latest.pk) if latest else agent_qs.none()
            qs = qs | agent_qs
        return qs

    def perform_create(self, serializer):
        # 用户只能创建 mine 类型 
        serializer.save(
            created_by=self.request.user if self.request.user.is_authenticated else None,
            type='mine')
    
    def update(self, request, *args, **kwargs):
        # 仅支持修改 agent / mine 类型，platform 模板不可修改
        if self.get_object().type == 'platform':
            raise PermissionDenied('平台模板不支持修改')
        return super().update(request, *args, **kwargs)

    def perform_destroy(self, instance):
        # agent 类型：连带删除该数字员工的全部 agent 模板
        if instance.type == 'agent':
            qs = EvalTemplate.objects.filter(type='agent')
            if instance.digital_worker_name:
                qs = qs.filter(digital_worker_name=instance.digital_worker_name)
            else:
                qs = qs.filter(pk=instance.pk)
            qs.delete()
            return
        # 用户只能删除自己创建的 mine 类型
        if instance.type == 'mine' and instance.created_by == self.request.user:
            instance.delete()
            return
        raise PermissionDenied('无权限删除该模板')

    @action(detail=False, methods=['get'], url_path='by-dw')
    def by_dw(self, request):
        dw = request.query_params.get('digital_worker_name', '').strip()
        if not dw:
            return Response({'detail': 'digital_worker_name 必填'}, status=status.HTTP_400_BAD_REQUEST)
        latest = (EvalTemplate.objects.filter(type='agent', digital_worker_name=dw)
                  .order_by('-created_at').first())
        if not latest:
            return Response([])
        ser = self.get_serializer(latest)
        return Response(ser.data)
    
    
class AgentEvalTemplateViewSet(EvalTemplateViewSet):
    permission_classes = (IsAuthenticated, BugAgentSessionPermission | SystemAdminPermission)
    """agent 评测模板库：仅 agent 可见。"""
    def perform_create(self, serializer):
        instance = serializer.save(
            created_by=self.request.user if self.request.user.is_authenticated else None,
            type='agent')
        try:
            if instance.session_id:
                group_name = f"multi_agent_session_{instance.session_id}"
                _send_to_group(group_name, {
                    "event": "eval_template_created",
                    "session_id": instance.session_id,
                    "template": EvalTemplateSerializer(instance).data,
                })
        except Exception as e:
            logger.exception(f"[eval_template] send_to_group failed: {e}")


class DigitalWorkerEvalConfigViewSet(viewsets.ReadOnlyModelViewSet):
    """员工专属评测配置：只读（retrieve）。

    写入统一走数字员工创建/编辑接口（DigitalWorkerViewSet），不再单独提供写路径。
    无配置员工返回空配置。
    """
    permission_classes = (IsAuthenticated, BugAgentSessionPermission | SystemAdminPermission)
    serializer_class = DigitalWorkerEvalConfigSerializer
    lookup_field = 'worker_id'
    queryset = DigitalWorkerEvalConfig.objects.select_related('worker__group', 'updated_by')

    def get_queryset(self):
        qs = self.queryset.filter(worker__is_active=True)
        if self.action in ('list', 'search'):
            qs = qs.exclude(langfuse_public_key='', langfuse_secret_key_encrypted='')
        return qs

    def retrieve(self, request, worker_id=None):
        cfg = self.get_queryset().filter(worker_id=worker_id).first()
        if not cfg:
            return Response({'worker': worker_id, 'config_snapshot': [], 'updated_at': None})
        ser = self.get_serializer(cfg)
        return Response(ser.data)

    @action(detail=False, methods=['post'], url_path='search')
    def search(self, request):
        """POST /configs/search  body: {"worker_ids": [1,2], "worker_names": ["xx"]}"""
        worker_ids = request.data.get('worker_ids') or []
        worker_names = request.data.get('worker_names') or []
        qs = self.get_queryset()
        if worker_ids or worker_names:
            q = Q()
            if worker_ids:
                q |= Q(worker_id__in=worker_ids)
            for name in worker_names:
                q |= Q(worker__name__icontains=name)
            qs = qs.filter(q)
        ser = self.get_serializer(qs, many=True)
        return Response(ser.data)


def _get_or_create_config(worker_id):
    """读 worker 配置快照；不存在返回 None（调用方决定跳过或绑定默认）。"""
    return DigitalWorkerEvalConfig.objects.filter(worker_id=worker_id).first()


class WeeklyScoreViewSet(viewsets.ViewSet):
    """当周/历史周得分 + 26 周趋势。从本地 EvalOptimizationReport 读取。"""
    permission_classes = (IsAuthenticated, )

    @action(detail=True, methods=['get'], url_path='trend')
    def trend(self, request, pk=None):
        """hover 趋势：近半年（26 周）读本地周报告 score，附 ⚑ 标准调整标记。"""
        wid = int(pk)
        from agent.models import DigitalWorker
        from agent.utils.dw_permissions import user_can_access_worker
        worker = DigitalWorker.objects.filter(pk=wid, is_active=True).first()
        if not worker:
            return Response({'detail': 'worker not found'}, status=status.HTTP_404_NOT_FOUND)
        if not user_can_access_worker(request.user, worker):
            return Response({'detail': '无权限访问该数字员工'}, status=status.HTTP_403_FORBIDDEN)
        from evaluate.services.dw_eval import build_trend
        seq = build_trend(wid, worker.created_at)
        # ⚑ 标记：审计 log operated_at 派生 week_index distinct
        log_times = (EvalConfigChangeLog.objects
                     .filter(worker_id=wid)
                     .values_list('operated_at', flat=True))
        adjusted_set = {week_index_from_ts(t) for t in log_times}
        for pt in seq:
            pt['standard_adjusted'] = (pt['week_index'] in adjusted_set)
        # 时间范围取窗口首尾（起点不早于 created_at 所在周）
        date_range = {
            'start': seq[0]['week_start'],
            'end': seq[-1]['week_end'],
        } if seq else None
        return Response({'worker_id': wid, 'date_range': date_range, 'sequence': seq})


class EvalReportViewSet(mixins.ListModelMixin,
                   viewsets.GenericViewSet):
    """优化建议报告（周报/月报/日报）统一资源。

    - list：报告集合，跟随 period/period_key 筛选（报告附件用）。
    - dashboard：按数字员工聚合的评测看板（含权限范围）。
    - item-detail：单员工细项聚合。
    - callback：评测平台回调写入。

    看板筛选仅历史周/历史月（不含当周当月，避免未完成评测）：
    period=week 取该历史周；period=month 聚合该月覆盖的周报告（起始日归属该月），
    总分取均值、session 求和、细项按名取均值。缺省取最新有结果的历史周（月取其所在月）。
    """
    serializer_class = EvalReportSerializer
    queryset = EvalOptimizationReport.objects.filter(
        worker__is_active=True).select_related('worker__group')
    filterset_class = EvalReportPeriodFilter
    permission_classes = GROUP_COMMON_PERMISSIONS_WITH_ROBOT

    def get_queryset(self):
        return self._scope_by_permission(super().get_queryset())

    def _scope_by_permission(self, qs):
        """按登录用户角色收窄报告范围（list / dashboard 共用）。"""
        from evaluate.utils.scope import scope_queryset_by_group
        group_name = self.request.query_params.get('group_name', '').strip()
        return scope_queryset_by_group(
            qs, self.request.user, group_name,
            group_name_field='worker__group__name')

    @staticmethod
    def _aggregate(week_reports):
        """聚合一组周报告为一行看板数据。"""
        if not week_reports:
            return {'total_score': None, 'item_scores': None,
                    'session_count': None, 'has_report': False, 'status': None}
        if len(week_reports) == 1:
            r = week_reports[0]
            rd = r.report_data or {}
            return {'total_score': r.score, 'item_scores': rd.get('item_scores'),
                    'session_count': rd.get('session_count'),
                    'has_report': True, 'status': r.status}
        scores = [r.score for r in week_reports if r.score is not None]
        session_count = 0
        item_acc = defaultdict(list)
        for r in week_reports:
            rd = r.report_data or {}
            sc = rd.get('session_count')
            if isinstance(sc, (int, float)):
                session_count += sc
            for it in (rd.get('item_scores') or []):
                if it.get('score') is not None:
                    item_acc[it.get('name', '')].append(it['score'])
        item_scores = [{'name': n, 'score': round(sum(v) / len(v), 2)}
                       for n, v in item_acc.items()] if item_acc else None
        return {
            'total_score': round(sum(scores) / len(scores), 2) if scores else None,
            'item_scores': item_scores,
            'session_count': session_count,
            'has_report': True,
            'status': 'ok',
        }

    @action(detail=False, methods=['get'])
    def dashboard(self, request):
        """数据看板：按数字员工聚合评测表格（所选时间/范围内汇总）。

        session 数由 ChatSession.agent_names 在同一时间范围内统计得出。
        """
        from agent.models import ChatSession
        queryset = self.filter_queryset(
            self.get_queryset(
                ).select_related('worker__created_by', 'worker__category'))
        
        # 排除不 ok 的报告
        queryset = queryset.filter(status='ok')

        by_worker = defaultdict(list)
        workers = {}
        for r in queryset:
            by_worker[r.worker_id].append(r)
            workers[r.worker_id] = r.worker

        # 时间范围内按 agent_names 统计关联 session 数（一次查询，内存计数）
        start = request.query_params.get('start_time', '').strip()
        end = request.query_params.get('end_time', '').strip()
        sess_qs = ChatSession.objects.filter(deleted=False)
        if start:
            sess_qs = sess_qs.filter(created_at__gte=start)
        if end:
            sess_qs = sess_qs.filter(created_at__lte=end)
        session_counter = Counter()
        for names in sess_qs.values_list('agent_names', flat=True):
            session_counter.update(names or [])

        rows = []
        for wid, reports in by_worker.items():
            dw = workers[wid]
            rows.append({
                'worker_id': wid,
                'agent': dw.display_name,
                'category': dw.category.name if dw.category else '',
                'owner': dw.created_by.last_name if dw.created_by else '',
                **self._aggregate(reports),
                'session_count': session_counter.get(dw.name, 0),
            })
        return Response(rows)

    @action(detail=False, methods=['post'], url_path='callback',
            permission_classes=(IsAuthenticated, BugAgentSessionPermission | SystemAdminPermission))
    def callback(self, request):
        """评测平台回调：接收异步评测结果，写入 EvalOptimizationReport。"""
        data = request.data
        report_id = data.get('report_id')
        if not report_id:
            return Response({'detail': 'report_id required'},
                            status=status.HTTP_400_BAD_REQUEST)
        try:
            report = EvalOptimizationReport.objects.get(pk=report_id)
        except EvalOptimizationReport.DoesNotExist:
            return Response({'detail': 'report not found'},
                            status=status.HTTP_404_NOT_FOUND)

        report_html = data.get('report_html', '')
        report_data = data.get('report_data') or {}
        cb_status = 'ok' if report_html else (data.get('status') or 'failed')
        score = report_data.get('total_score') if isinstance(report_data, dict) else None

        report.report_html = report_html
        report.report_data = report_data
        report.score = score
        report.status = cb_status
        report.save(update_fields=['report_html', 'report_data', 'score', 'status'])

        logger.info('[eval_callback] report_id=%s worker=%s status=%s',
                    report_id, report.worker_id, cb_status)
        return Response({'detail': 'ok'})
