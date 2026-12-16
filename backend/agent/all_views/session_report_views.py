"""SessionReport 相关 API：报告本身 + 报告下的结果项（bug/case）。

- SessionReportViewSet：报告 CRUD + 按 session_id 分组 + redmine 提单。
- SessionReportResultViewSet：结果项（SessionReportResult）分页 / 筛选。
"""
import json
import logging
from collections import defaultdict
from django.db import transaction
from django.db.models import Count, Max, Q
from django.utils import timezone
from rest_framework import status, viewsets
from rest_framework.decorators import action
from rest_framework.pagination import LimitOffsetPagination
from rest_framework.response import Response
from agent.filters import SessionReportFilter, SessionReportResultFilter
from agent.models import (
    ChatSession, SessionReport, SessionReportResult, SessionRedmineTicket,
    TestAgentSession,
)
from agent.serializers import (
    SessionReportResultSerializer, SessionReportSerializer,
)
from agent.utils.report_export import (
    RESULT_EXPORT_COLUMNS, collect_result_rows, build_results_xlsx,
)
from agent.utils.test_agent_s3 import resign_detail_images
from aiplatform import settings
from api.models import CustomSettings, Redmine
from api.permissions import GROUP_COMMON_PERMISSIONS_WITH_ROBOT
from api.storage.common import resolve_access_url
from api.platforms.internal import RedmineApi
from django.db.models import F, Max

logger = logging.getLogger(__name__)


class SessionReportViewSet(viewsets.ModelViewSet):
    """会话报告 CRUD 接口"""
    queryset = SessionReport.objects.all().order_by("-id")
    serializer_class = SessionReportSerializer
    filterset_class = SessionReportFilter
    permission_classes = GROUP_COMMON_PERMISSIONS_WITH_ROBOT
    pagination_class = LimitOffsetPagination

    def get_queryset(self):
        qs = super().get_queryset()
        group_name = self.request.query_params.get('group_name') \
            or self.request.data.get('group_name')
        if not group_name:
            return qs.none()  # 强制要求 group_name 参数，否则不返回任何数据
        # 直接走 SessionReport.group FK，命中 group_id 索引；Group 表小，join 成本可忽略
        return qs.filter(group__name=group_name)

    @staticmethod
    def _confidence_match(confidence, threshold):
        """命中当前请求的 confidence 阈值组合（gt/gte/lt/lte）。

        threshold: {'gt': v, 'gte': v, 'lt': v, 'lte': v}，未设置的键跳过。
        """
        if not threshold:
            return True
        if confidence is None:
            return False
        if 'gt' in threshold and not (confidence > threshold['gt']):
            return False
        if 'gte' in threshold and not (confidence >= threshold['gte']):
            return False
        if 'lt' in threshold and not (confidence < threshold['lt']):
            return False
        if 'lte' in threshold and not (confidence <= threshold['lte']):
            return False
        return True

    @classmethod
    def _group_reports_by_session(cls, results, confidence_threshold=None,
                                  include_results=True):
        """将报告按 session_id 分组，并补充 title / testagent 信息。

        report 的 results 字段用 SessionReportResult 表内容替换（含 tickets/is_bug 最新态），
        JSON 快照仅作历史存档，接口对外统一走 bug 表。

        confidence_threshold 存在时，results 只保留命中阈值的项，
        overview.testcase_summary.failed/passed 按阈值动态重算：
        failed = 命中阈值且 bug 非空的项数量；passed = total - failed。

        include_results=False 时仅聚合已确认 bug 总数及阈值命中数，跳过明细和签名计算。
        """
        session_ids = [item['session_id'] for item in results]
        report_ids = [item['id'] for item in results if 'id' in item]
        # 批量查询 session_id -> title 映射，避免 N+1 查询
        chat_sessions = ChatSession.objects.filter(
            session_id__in=session_ids).values('session_id', 'title')
        session_id_title_map = {cs['session_id']: cs['title'] for cs in chat_sessions}

        # 批量处理 session_id -> testagent_session_id 映射，避免 N+1 查询
        testagent_sessions = TestAgentSession.objects.filter(
            session_id__in=session_ids).values('session_id', 'test_agent_session_id', 'test_agent_info')
        session_id_testagent_map = {
            tas['session_id']: tas for tas in testagent_sessions}

        counts = {'confirmed': Count('id', filter=Q(is_bug=True))}
        if confidence_threshold:
            counts['failed'] = Count('id', filter=~Q(bug='') & Q(**{
                f'confidence__{key}': value
                for key, value in confidence_threshold.items()
            }))
        counts_by_report = {
            row['report_id']: row
            for row in SessionReportResult.objects.filter(
                report_id__in=report_ids,
            ).order_by().values('report_id').annotate(**counts)
        }

        bugs_by_report = defaultdict(list)
        if include_results:
            bug_fields = (
                'id', 'report_id', 'bug', 'reason', 'operation_step',
                'type', 'level', 'source', 'duration',
                'is_bug', 'confidence', 'tickets', 'detail',
            )
            for b in SessionReportResult.objects.filter(
                    report_id__in=report_ids).order_by('report_id', 'id').values(*bug_fields):
                rid = b.pop('report_id')
                resign_detail_images(b.get('detail'))
                if cls._confidence_match(b['confidence'], confidence_threshold):
                    bugs_by_report[rid].append(b)

        # 按照 session_id 分组返回，方便前端展示
        grouped_results = {}
        for item in results:
            sid = item['session_id']
            item['title'] = item.get('title') or session_id_title_map.get(sid, '')
            if sid not in grouped_results:
                grouped_results[sid] = {
                    'session_id': sid,
                    'testagent_session_id': session_id_testagent_map.get(
                        sid, {}).get('test_agent_session_id', ''),
                    'testagent_info': session_id_testagent_map.get(
                        sid, {}).get('test_agent_info', {}),
                    'title': item['title'],
                    'reports': [],
                    'results_total_count': 0,
                    'results_is_bug_count': 0,
                    'results_redmine_count': 0,
                }
            item.pop('session_id', None)  # 已经在外层了，内层不需要了
            # 用 bug 表内容覆盖 results 字段
            bugs = bugs_by_report.get(item.get('id'), [])
            report_counts = counts_by_report.get(item.get('id'), {})
            grouped_results[sid]['results_is_bug_count'] += report_counts.get('confirmed', 0)
            item['results'] = bugs
            item['video_url'] = resolve_access_url(item.get('video_url')) \
                or session_id_testagent_map.get(sid, {}).get('test_agent_info', {}).get('video_url', '')
            # overview.testcase_summary 按 confidence 阈值动态重算
            if confidence_threshold:
                overview = item.get('overview') or {}
                summary = overview.get('testcase_summary')
                if isinstance(summary, dict):
                    failed = report_counts.get('failed', 0)
                    total = summary.get('total', failed)
                    summary['failed'] = failed
                    summary['passed'] = max(0, total - failed)
                    overview['testcase_summary'] = summary
                    item['overview'] = overview
            grouped_results[sid]['reports'].append(item)
            grouped_results[sid]['results_total_count'] += len(bugs)
            grouped_results[sid]['results_redmine_count'] += sum(
                1 for b in bugs if b['tickets'])

        return list(grouped_results.values())

    def list(self, request, *args, **kwargs):
        """重写 list 方法，添加 group_name 参数校验"""
        params = request.query_params if request.method == 'GET' else request.data
        session_id = request.query_params.get('session_id')
        if not session_id:
            queryset = self.filter_queryset(self.get_queryset())
        else:
            queryset = self.get_queryset().filter(session_id=session_id)
        # queryset = self.filter_queryset(self.get_queryset())

        # 从请求中提取 confidence 阈值，用于 overview.testcase_summary 动态重算
        confidence_threshold = {}
        for key in ('gt', 'gte', 'lt', 'lte'):
            raw = params.get(f'confidence_{key}')
            if raw in (None, ''):
                continue
            try:
                confidence_threshold[key] = float(raw)
            except (TypeError, ValueError):
                continue

        include_results = bool(session_id)

        # 按 session_id 去重分页：先对 distinct session_id 分页，再拉对应全部 report
        distinct_sids = queryset.values('session_id').annotate(
            latest_id=Max('id')).order_by('-latest_id').values_list(
            'session_id', flat=True)
        # 借用 paginator 对 session_id 列表分页
        page_sids = self.paginate_queryset(distinct_sids)
        if page_sids is not None:
            paged_reports = queryset.filter(session_id__in=page_sids)
            serializer = self.get_serializer(paged_reports, many=True)
            grouped_list = self._group_reports_by_session(
                serializer.data, confidence_threshold=confidence_threshold,
                include_results=include_results)
            return self.get_paginated_response(grouped_list)

        serializer = self.get_serializer(queryset, many=True)
        grouped_list = self._group_reports_by_session(
            serializer.data, confidence_threshold=confidence_threshold,
            include_results=include_results)
        # 转换为列表
        if 'session_id' in params and params['session_id']:
            return Response(grouped_list[0] if grouped_list else {})
        if 'testagent_session_id' in params and params['testagent_session_id']:
            return Response(grouped_list[0] if grouped_list else {})
        return Response(grouped_list)

    @classmethod
    def _route_bugs(cls, group_name, bug_ids):
        """按 bug 所属报告路由到 bug 单项目，同项目的 bug 归为一组。

        返回 (redmine_config, groups, msg)，groups 为 [{'entry': {...}, 'bug_ids': [...]}]，msg 非空即失败。
        """
        redmine_config = Redmine.objects.filter(group__name=group_name).last()
        if redmine_config is None:
            return None, [], '未配置redmine相关参数'
        if not redmine_config.bug_projects:
            return None, [], '未配置 bug 单项目（bug_projects 为空）'
        srbs = list(SessionReportResult.objects.filter(
            id__in=bug_ids, report__group__name=group_name).select_related('report'))
        if len(srbs) != len(set(bug_ids)):
            return None, [], f'bug_ids 存在无效值: 期望{len(set(bug_ids))}命中{len(srbs)}'
        routes, groups = {}, {}
        for srb in srbs:
            if srb.report_id not in routes:
                routes[srb.report_id] = cls._resolve_issue_project(srb.report, redmine_config)
            entry = routes[srb.report_id]
            group = groups.setdefault(
                (entry['project'], entry['tracker']), {'entry': entry, 'bug_ids': []})
            group['bug_ids'].append(srb.id)
        return redmine_config, list(groups.values()), ''

    @staticmethod
    def _resolve_issue_project(report, redmine_config):
        """选出 report 对应的 bug 单项目配置 {project, tracker, extras}。

        bug_projects 只有 1 个时直接用它。多个时取关联redmine单号：优先 report.issue_id，
        其次 ChatSession.redmine_issue_id；现查该单归属项目，在 bug_projects 里按
        issue_project（项目 name）匹配。无单号 / 查不到 / 匹配不到时默认用第一个。
        任何解析异常都回退，绝不因路由失败阻断提单。调用方需保证 bug_projects 非空。
        """
        mappings = [m for m in (redmine_config.bug_projects or [])
                    if isinstance(m, dict)]
        if not mappings:
            return {
                "project": redmine_config.project,
                "tracker": redmine_config.tracker,
                "extras": {},
            }

        def _entry(m):
            return {
                "project": m.get('project') or redmine_config.project,
                "tracker": m.get('tracker') or redmine_config.tracker,
                "extras": m.get('extras') or {},
            }

        if len(mappings) == 1:
            return _entry(mappings[0])

        # 关联redmine单号：优先 report.issue_id，其次会话上的 redmine_issue_id
        issue_id = str(getattr(report, 'issue_id', '') or '').strip()
        if not issue_id and report.session_id:
            ticket = SessionRedmineTicket.objects.filter(
                session__session_id=report.session_id).order_by('-created_at').first()
            if ticket:
                issue_id = ticket.issue_id

        if issue_id:
            try:
                from agent.utils.redmine_capture import normalize_redmine_host
                host = normalize_redmine_host(redmine_config.host or '')
                if host:
                    api = RedmineApi(host, settings.REDMINE_TOKEN, project='')
                    success, data = api.api_request(
                        'issue', 'get', issue_id=issue_id, cache=False)
                    if success and isinstance(data, dict):
                        inner = data.get('data') or {}
                        issue = inner.get('issue') or inner or {}
                        name = (issue.get('project') or {}).get('name', '')
                        if name:
                            for m in mappings:
                                if m.get('issue_project') == name:
                                    return _entry(m)
            except Exception as e:
                logger.warning("解析redmine单归属 project 失败，回退默认: %s", e)

        # 无单号 / 未匹配 → 默认第一个
        return _entry(mappings[0])

    @action(detail=False, methods=['post'], url_path='redmine-issue')
    def redmine_issue(self, request, pk=None):
        """对选定的 bug 提单，链接写入 SessionReportResult.tickets。

        请求体：
            group_name: group_name
            bug_ids: 需提单的 SessionReportResult id 列表，须属于同一 bug 单项目
            project: bug 单项目，须为该组 bug_projects 中的一项
            tracker: 该项目对应的 tracker
            extras: 传给 Redmine 的字段
        """
        data = request.data
        group_name = data.get("group_name")
        bug_ids = data.get("bug_ids", [])
        project = data.get("project")
        tracker = data.get("tracker")
        fields = data.get("extras", {})
        res = {"status": "success"}

        if not bug_ids:
            res["status"] = "failed"
            res["msg"] = "未选择需要提单的 bug"
            return Response(status=status.HTTP_400_BAD_REQUEST, data=res)

        redmine_config = Redmine.objects.filter(group__name=group_name).last()
        if redmine_config is None:
            res["status"] = "failed"
            res["msg"] = "未配置redmine相关参数"
            return Response(status=status.HTTP_400_BAD_REQUEST, data=res)

        mapping = next((m for m in (redmine_config.bug_projects or [])
                        if isinstance(m, dict) and m.get('project') == project
                        and m.get('tracker') == tracker), None)
        if mapping is None:
            res["status"] = "failed"
            res["msg"] = "project/tracker 不属于该组的 bug 单项目"
            return Response(status=status.HTTP_400_BAD_REQUEST, data=res)

        srbs = list(SessionReportResult.objects.filter(
            id__in=bug_ids, report__group__name=group_name))
        if len(srbs) != len(set(bug_ids)):
            res["status"] = "failed"
            res["msg"] = f"bug_ids 存在无效值: 期望{len(set(bug_ids))}命中{len(srbs)}"
            return Response(status=status.HTTP_400_BAD_REQUEST, data=res)

        try:
            fields.update(**{"tracker": tracker, "project": project})
            for k, v in (mapping.get("extras") or {}).items():
                fields.setdefault(k, v)
            token = settings.REDMINE_TOKEN
            redmine_api = RedmineApi(redmine_config.host, token, project)

            # 处理一下 extras 中的 fix_version_id
            version_name = redmine_api.get_version_info(
                fields.get('fixed_version_id', {})).get('name')
            fields.update(**{"version": version_name})

            success, redmine_res = redmine_api.api_request(
                "create_issue", "post", **fields)
            if not success or not redmine_res.get("success"):
                logger.error(f"提单失败: {redmine_res}")
                res["status"] = "failed"
                res["msg"] = redmine_res.get('msg', '')
                return Response(data=res, status=status.HTTP_200_OK)

            issue_id = redmine_res.get("data").get("id")
            issue_url = f"https://{redmine_config.host}/v6/issues/{issue_id}"
            res["status"] = "success"
            res["url"] = issue_url
            res['issue_id'] = issue_id
            res['created_at'] = timezone.now().strftime('%Y-%m-%dT%H:%M:%SZ')

            ticket = {
                'url': issue_url,
                'issue_id': issue_id,
                'created_at': timezone.now().strftime('%Y-%m-%dT%H:%M:%SZ'),
            }
            with transaction.atomic():
                for srb in SessionReportResult.objects.select_for_update().filter(
                        id__in=bug_ids):
                    tickets = srb.tickets if isinstance(srb.tickets, list) else []
                    tickets.append(ticket)
                    srb.tickets = tickets
                    srb.is_bug = True
                    srb.updated_by = request.user if request.user.is_authenticated else None
                    srb.save(update_fields=['tickets', 'updated_by', 'updated_at', 'is_bug'])
        except Exception as e:
            logger.error(f"提单失败: {e}")
            res["status"] = "failed"
            res["msg"] = str(e)
        return Response(data=res, status=status.HTTP_200_OK)

    @staticmethod
    def _fetch_group_fields(redmine_config, entry):
        """拉单个 bug 单项目的字段定义。返回 (fields, msg)，msg 非空即失败。"""
        api = RedmineApi(redmine_config.host, settings.REDMINE_TOKEN,
                         entry['project'])
        try:
            success, res = api.api_request(
                'issue_fields_options', 'get', tracker=entry['tracker'])
        except Exception as exc:
            logger.exception('Redmine issue_fields_options failed: %s', exc)
            return None, '调用 Redmine 字段接口失败'
        if not success or not isinstance(res, dict) or not res.get('success'):
            return None, res

        try:
            processed = api.process_issue_fields(res)
            fields = processed[1] if isinstance(processed, (list, tuple)) and len(processed) > 1 else processed
        except Exception as exc:
            logger.exception('process_issue_fields failed: %s', exc)
            return None, '处理 Redmine 字段失败'

        # 默认值：命中的 bug_projects 条目 extras 优先，回退配置单份 extras
        extras = entry.get('extras') or redmine_config.extras or {}
        if extras and isinstance(fields, list):
            for item in fields:
                key = item.get('id') if isinstance(item, dict) else None
                if key in extras and extras.get(key):
                    item['default'] = extras.get(key)
        return fields, ''

    @action(detail=False, methods=['post'], url_path='issue-fields')
    def issue_fields(self, request):
        """提单前拉 Redmine 字段定义。按 bug 所属的 bug 单项目分组返回，每组带 fields。

        请求体：group_name、bug_ids（SessionReportResult id 列表）。
        返回列表：[{project, tracker, extras, bug_ids, fields}]，单项目时长度为 1。
        项目路由复用 `_route_bugs`，与 `redmine-issue` 提单的项目选择一致。
        """
        data = request.data
        group_name = data.get('group_name')
        bug_ids = data.get('bug_ids') or []
        if not group_name:
            return Response({'msg': '参数不全，缺少 group_name'},
                            status=status.HTTP_400_BAD_REQUEST)
        if not bug_ids:
            return Response({'msg': '参数不全，缺少 bug_ids'},
                            status=status.HTTP_400_BAD_REQUEST)

        redmine_config, groups, msg = self._route_bugs(group_name, bug_ids)
        if msg:
            return Response({'msg': msg}, status=status.HTTP_400_BAD_REQUEST)

        result = []
        for g in groups:
            fields, err = self._fetch_group_fields(redmine_config, g['entry'])
            if err:
                return Response({'msg': err}, status=status.HTTP_400_BAD_REQUEST)
            result.append({
                'project': g['entry']['project'],
                'tracker': g['entry']['tracker'],
                'bug_ids': g['bug_ids'],
                'fields': fields,
            })
        return Response(result, status=status.HTTP_200_OK)

    @action(detail=False, methods=['post'], url_path='export')
    def export(self, request):
        """导出指定报告下的结果项为 Excel。

        请求体：
            group_name: string，必填
            report_id: int，必填，目标报告
            select_all: bool，true 时导出该报告下满足筛选条件的全部结果项
                        （筛选条件同 SessionReportResultFilter），否则按 ids 多选
            ids: list[int]，多选的 SessionReportResult id 列表
        """
        data = request.data
        group_name = data.get('group_name')
        report_id = data.get('report_id')
        if not group_name:
            return Response(
                {'status': 'failed', 'msg': 'group_name 必填'},
                status=status.HTTP_400_BAD_REQUEST)
        if not report_id:
            return Response(
                {'status': 'failed', 'msg': 'report_id 必填'},
                status=status.HTTP_400_BAD_REQUEST)

        report = SessionReport.objects.filter(
            id=report_id, group__name=group_name).first()
        if report is None:
            return Response(
                {'status': 'failed', 'msg': '报告不存在'},
                status=status.HTTP_400_BAD_REQUEST)

        base = SessionReportResult.objects.filter(report_id=report_id)
        result_qs = SessionReportResultFilter(
            data, queryset=base, request=request).qs
        if not data.get('select_all'):
            ids = data.get('ids') or []
            if not ids:
                return Response(
                    {'status': 'failed', 'msg': '未选择要导出的数据'},
                    status=status.HTTP_400_BAD_REQUEST)
            result_qs = result_qs.filter(id__in=ids)

        result_qs = result_qs.order_by('id')
        rows = collect_result_rows(result_qs)
        columns = data.get('columns') or []
        filename = f'检测报告导出_{timezone.now().strftime("%Y%m%d%H%M%S")}.xlsx'
        return build_results_xlsx(rows, filename, columns=columns)

    @action(detail=False, methods=['get'], url_path='config')
    def config(self, request):
        """获取报告相关的全局配置（只读，通用）。

        配置存于 CustomSettings（set_type='ReportConfig'，settings 为 JSON），
        以 defaults 兜底后返回完整 JSON，未来新增配置项直接扩充 defaults 即可。
        """
        defaults = {
            'recommended_confidence': 0.3554,
            'export_columns': [
                {'id': key, 'label': label}
                for key, label in RESULT_EXPORT_COLUMNS
            ],
        }
        raw = CustomSettings.objects.filter(
            set_type='ReportConfig').values_list('settings', flat=True).first()
        config = dict(defaults)
        if raw:
            try:
                config.update(json.loads(raw))
            except (json.JSONDecodeError, TypeError):
                pass
        return Response(config)


class SessionReportResultViewSet(viewsets.ModelViewSet):
    """SessionReport 下 bug 的分页/筛选接口。

    数据来源于 SessionReport.results 的关系型镜像（SessionReportResult）。
    支持 report_id/session_id 定位、confidence 阈值、type/level/source 精确筛选、
    has_ticket 提单状态筛选，以及 confidence/created_at 排序。
    """
    queryset = SessionReportResult.objects.annotate(
        report_title=F('report__title'),
    ).order_by('-id')
    serializer_class = SessionReportResultSerializer
    filterset_class = SessionReportResultFilter
    permission_classes = GROUP_COMMON_PERMISSIONS_WITH_ROBOT
    pagination_class = LimitOffsetPagination

    def get_queryset(self):
        qs = super().get_queryset()
        group_name = self.request.query_params.get('group_name') \
            or self.request.data.get('group_name')
        if not group_name:
            return qs.none()
        return qs.filter(group__name=group_name)

    def _session_titles(self, session_ids):
        ids = {sid for sid in session_ids if sid}
        if not ids:
            return {}
        return dict(
            ChatSession.objects.filter(session_id__in=ids)
            .values_list('session_id', 'title')
        )

    def list(self, request, *args, **kwargs):
        queryset = self.filter_queryset(self.get_queryset().exclude(bug=''))
        page = self.paginate_queryset(queryset)
        items = page if page is not None else list(queryset)
        titles = self._session_titles([i.session_id for i in items])
        serializer = self.get_serializer(
            items, many=True, context={**self.get_serializer_context(),
                                       'session_titles': titles})
        if page is not None:
            return self.get_paginated_response(serializer.data)
        return Response(serializer.data)

    def retrieve(self, request, *args, **kwargs):
        instance = self.get_object()
        titles = self._session_titles([instance.session_id])
        serializer = self.get_serializer(
            instance, context={**self.get_serializer_context(),
                               'session_titles': titles})
        return Response(serializer.data)

    @action(detail=False, methods=['post'], url_path='mark-bug')
    def mark_bug(self, request):
        """批量标注是否为 bug（覆盖式）。

        请求体：
            group_name: string，必填，鉴权范围
            ids: list[int]，必填，SessionReportResult id 列表
            is_bug: bool，必填，目标状态
        """
        data = request.data
        group_name = data.get('group_name')
        ids = data.get('ids') or []
        is_bug = data.get('is_bug')

        if not group_name:
            return Response(
                {'status': 'failed', 'msg': 'group_name 必填'},
                status=status.HTTP_400_BAD_REQUEST)
        if not ids or not isinstance(ids, list):
            return Response(
                {'status': 'failed', 'msg': 'ids 必填且为列表'},
                status=status.HTTP_400_BAD_REQUEST)
        if not isinstance(is_bug, bool):
            return Response(
                {'status': 'failed', 'msg': 'is_bug 必填且为 bool'},
                status=status.HTTP_400_BAD_REQUEST)

        qs = SessionReportResult.objects.filter(
            id__in=ids, group__name=group_name)
        user = request.user if request.user.is_authenticated else None
        updated = qs.update(
            is_bug=is_bug, updated_by=user, updated_at=timezone.now())
        return Response({'status': 'success', 'updated': updated})

    @action(detail=False, methods=['post'], url_path='export')
    def export(self, request):
        """导出结果项为 Excel。

        请求体：
            group_name: string，必填（也可放 query params，get_queryset 会校验）
            select_all: bool，true 时按 body 中筛选条件全选（同 list 接口字段），
                        否则按 ids 多选
            ids: list[int]，多选的 SessionReportResult id 列表
        """
        data = request.data
        group_name = request.query_params.get('group_name') or data.get('group_name')
        if not group_name:
            return Response(
                {'status': 'failed', 'msg': 'group_name 必填'},
                status=status.HTTP_400_BAD_REQUEST)

        qs = self.filterset_class(
            data, queryset=self.get_queryset(), request=request).qs
        if not data.get('select_all'):
            ids = data.get('ids') or []
            if not ids:
                return Response(
                    {'status': 'failed', 'msg': '未选择要导出的数据'},
                    status=status.HTTP_400_BAD_REQUEST)
            qs = qs.filter(id__in=ids)

        qs = qs.order_by('-id')
        rows = collect_result_rows(qs)
        columns = data.get('columns') or []
        filename = f'检测结果导出_{timezone.now().strftime("%Y%m%d%H%M%S")}.xlsx'
        return build_results_xlsx(rows, filename, columns=columns)
