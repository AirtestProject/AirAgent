"""
Agent 维度统计接口

GET /agent/stats/agent-usage?period=month&group_name=xxx

参数：
- period: month(本月/历史月) / week(当周) / today(今日) / realtime(实时)，默认 month
- group_name: 项目组名称，传入仅统计该组
- month: YYYY-MM 格式，仅 period=month 时有效，默认当月；传历史月份可查历史数据
"""

import calendar
import json
import logging
import zoneinfo
from collections import defaultdict
from datetime import datetime, timedelta

from django.core.cache import cache
from django.db.models import Count, Q
from django.utils import timezone
from rest_framework.permissions import IsAuthenticated
from rest_framework.response import Response
from rest_framework.views import APIView

from agent.models import ChatSession, DigitalWorker, SessionFunction, ExternalSessionReport
from agent.all_views.stastics.stastics_views import (
    _resolve_data_scope,
    _build_group_name_to_id,
    _filter_usage_rows,
    _aggregate_usage_rows,
    _query_external_session_data,
    _merge_ext_data,
    _calc_agent_status,
    _scope_label,
    RESPONSE_CACHE_TTL,
    SHANGHAI_TZ,
)
from agent.all_views.stastics.groups_settings import group_deps
from agent.all_views.stastics.orchestrator_query import (
    query_session_agent_stats,
    query_token_usage,
)
from agent.all_views.stastics.test_agent import fetch_test_agent_stats
from api.models import Group

logger = logging.getLogger(__name__)

AGENT_CACHE_PREFIX = 'stats:agent_usage'


def _agent_cache_key(role, scope_group_ids, period, month_str, request):
    scope = _scope_label(role, scope_group_ids, request)
    month_part = month_str if month_str else 'current'
    group_name = request.query_params.get('group_name')
    group_part = group_name if group_name else 'all'
    return f'{AGENT_CACHE_PREFIX}:{scope}:{period}:{month_part}'


class AgentUsageView(APIView):
    """Agent 使用情况统计接口

    GET /agent/stats/agent-usage?period=month&group_name=xxx&month=2026-06
    """
    permission_classes = [IsAuthenticated]

    def get(self, request):
        role, scope_group_ids = _resolve_data_scope(request)
        self.role = role
        if role is None:
            return Response({'error': '无权限访问统计看板，请联系管理员'}, status=403)

        period = request.query_params.get('period', 'month')
        if period not in ('month', 'week', 'today', 'realtime'):
            return Response({'error': 'period 参数错误，可选值: month/week/today/realtime'}, status=400)

        month_str = request.query_params.get('month', '')
        if month_str:
            try:
                parts = month_str.split('-')
                y, m = int(parts[0]), int(parts[1])
                if m < 1 or m > 12:
                    raise ValueError
            except (ValueError, IndexError):
                return Response({'error': '月份格式错误，请使用 YYYY-MM 格式'}, status=400)

        # group_name 过滤
        group_name = request.query_params.get('group_name', '')
        department = request.query_params.get('department', '')
        if group_name and group_name not in ['全部', 'all']:
            target_group = Group.objects.filter(name=group_name).first()
            if not target_group:
                return Response({'error': f'项目组 {group_name} 不存在'}, status=400)
            if scope_group_ids is not None and target_group.id not in scope_group_ids:
                return Response({'error': '无权限访问该项目组'}, status=403)
            scope_group_ids = [target_group.id]

        # 缓存（realtime 不缓存）
        if period != 'realtime':
            shanghai_tz = zoneinfo.ZoneInfo('Asia/Shanghai')
            now_sh = timezone.now().astimezone(shanghai_tz)
            current_month_str = now_sh.strftime('%Y-%m')
            is_history = period == 'month' and month_str and month_str != current_month_str

            resp_cache_key = _agent_cache_key(role, scope_group_ids, period, month_str, request)
            cached_resp = cache.get(resp_cache_key)
            if cached_resp is not None:
                return Response(json.loads(cached_resp))

        if period == 'month':
            data = self._compute_month(scope_group_ids, month_str)
        elif period == 'week':
            data = self._compute_week(scope_group_ids)
        elif period == 'today':
            data = self._compute_today(scope_group_ids)
        else:
            data = self._compute_realtime(scope_group_ids)

        # 写缓存
        if period != 'realtime':
            ttl = None if is_history else RESPONSE_CACHE_TTL
            cache.set(resp_cache_key, json.dumps(data, ensure_ascii=False), timeout=ttl)

        return Response(data)

    def _compute_month(self, scope_group_ids, month_str):
        shanghai_tz = zoneinfo.ZoneInfo('Asia/Shanghai')
        now = timezone.now().astimezone(shanghai_tz)
        if month_str:
            y, m = month_str.split('-')
            y, m = int(y), int(m)
            period_start = datetime(y, m, 1, tzinfo=shanghai_tz)
            last_day = calendar.monthrange(y, m)[1]
            period_end = datetime(y, m, last_day, 23, 59, 59, 999999, tzinfo=shanghai_tz)
        else:
            period_start = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
            last_day = calendar.monthrange(now.year, now.month)[1]
            period_end = now.replace(day=last_day, hour=23, minute=59, second=59, microsecond=999999)
        return self._compute_period(scope_group_ids, period_start, min(period_end, now))

    def _compute_week(self, scope_group_ids):
        shanghai_tz = zoneinfo.ZoneInfo('Asia/Shanghai')
        now = timezone.now().astimezone(shanghai_tz)
        week_start = (now - timedelta(days=now.weekday())).replace(hour=0, minute=0, second=0, microsecond=0)
        return self._compute_period(scope_group_ids, week_start, now)

    def _compute_today(self, scope_group_ids):
        shanghai_tz = zoneinfo.ZoneInfo('Asia/Shanghai')
        now = timezone.now().astimezone(shanghai_tz)
        today_start = now.replace(hour=0, minute=0, second=0, microsecond=0)
        return self._compute_period(scope_group_ids, today_start, now)

    def _compute_period(self, scope_group_ids, period_start, period_end):
        """统一计算指定时间范围内的 Agent 统计。"""

        period_start_str = period_start.strftime('%Y-%m-%d')
        period_end_str = period_end.strftime('%Y-%m-%d')

        group_name_to_id = _build_group_name_to_id()
        gid_to_name, scope_group_names, name_to_gid = self._build_scope_maps(scope_group_ids)

        # ── 主库 ChatSession：sessions / 活跃 Agent（一次扫描）──
        stats = query_session_agent_stats(period_start, period_end, scope_group_ids)
        agent_stats = defaultdict(lambda: {'session_ids': set(), 'group_ids': set()})
        for name, sids in stats['agent_sessions'].items():
            agent_stats[name]['session_ids'].update(sids)
        for name, gids in stats['agent_groups'].items():
            agent_stats[name]['group_ids'].update(gids)

        # ── Token（daily 覆盖段 + log 段）──
        all_usage_rows = query_token_usage(period_start_str, period_end_str, scope_group_names)

        # ── 外部数据（ExternalSessionReport + test-agent）──
        ext_data = _query_external_session_data(period_start, period_end, scope_group_ids, group_name_to_id)

        ta_ext, ta_by_group, ta_summary = fetch_test_agent_stats(
            period_start_str, period_end_str, scope_group_ids, group_name_to_id
        )
        # test-agent 全量项目数（不受 scope 限制，用于 linked_projects）—— 命中缓存无额外 HTTP
        _, ta_all_by_group, _ = fetch_test_agent_stats(
            period_start_str, period_end_str, group_name_to_id=group_name_to_id
        )

        _merge_ext_data(ext_data, ta_ext)

        for gid, agent_sids in ext_data['agent_sids_by_group'].items():
            for aname, sids in agent_sids.items():
                agent_stats[aname]['session_ids'].update(sids)
                agent_stats[aname]['group_ids'].add(gid)

        # ── 真实 Session 计数（与 overview 一致，从 ChatSession 表 + 外部数据）──
        real_total_sessions = len(stats['sid_to_group']) + sum(
            ext_data['session_count_by_group'].values()
        )

        # ── Token 聚合 ──
        usage_rows = _filter_usage_rows(all_usage_rows, scope_group_ids, group_name_to_id)
        usage = _aggregate_usage_rows(usage_rows)
        usage_by_dw = usage.get('by_dw_name', {})

        # ── 构建列表 ──
        agent_list, kpi = self._build_agent_list(
            agent_stats, usage_by_dw, ta_by_group, ta_summary,
            scope_group_ids, group_name_to_id, ta_all_by_group,
            real_total_sessions,
            period_start, period_end,
        )

        return {
            'kpi': kpi,
            'agent_list': agent_list,
        }

    def _compute_realtime(self, scope_group_ids):
        """实时运行中 Agent 统计。"""
        shanghai_tz = zoneinfo.ZoneInfo('Asia/Shanghai')
        now = timezone.now().astimezone(shanghai_tz)
        today_start = now.replace(hour=0, minute=0, second=0, microsecond=0)

        realtime_filter = Q(
            deleted=False,
            status__in=['running', 'review'],
            created_at__gte=today_start,
        )
        if scope_group_ids is not None:
            realtime_filter &= Q(group_id__in=scope_group_ids)

        # agent_name → {session_count, group_ids}
        agent_stats = defaultdict(lambda: {'session_count': 0, 'group_ids': set()})

        for gid, last_activity in ChatSession.objects.filter(realtime_filter).values_list('group_id', 'last_activity'):
            if not last_activity or not isinstance(last_activity, dict):
                continue
            for agent in last_activity.get('running_agents', []):
                name = agent.get('name', '') if isinstance(agent, dict) else str(agent)
                if name:
                    agent_stats[name]['session_count'] += 1
                    agent_stats[name]['group_ids'].add(gid)

        # DW 信息
        _excluded = {'default', 'unknown'}
        dw_info = self._get_dw_info(scope_group_ids)

        agent_list = []
        for agent_name in sorted(set(agent_stats.keys()) - _excluded):
            data = agent_stats[agent_name]
            dw = dw_info.get(agent_name, {})
            agent_list.append({
                'agent_name': agent_name,
                'display_name': dw.get('display_name', agent_name),
                'category': dw.get('category', ''),
                'realtime_sessions': data['session_count'],
                'active_projects': len(data['group_ids']),
            })

        agent_list.sort(key=lambda x: x['realtime_sessions'], reverse=True)

        return {
            'kpi': {
                'realtime_running': len(agent_list),
                'realtime_total_sessions': sum(a['realtime_sessions'] for a in agent_list),
            },
            'agent_list': agent_list,
        }

    # ─── 公共辅助方法 ───

    @staticmethod
    def _build_scope_maps(scope_group_ids):
        """构建 scope 相关映射。"""
        if scope_group_ids is not None:
            group_id_set = set(scope_group_ids)
        else:
            group_id_set = set(Group.objects.values_list('id', flat=True))

        gid_to_name = dict(Group.objects.filter(id__in=group_id_set).values_list('id', 'name'))
        scope_group_names = list(gid_to_name.values())
        name_to_gid = {v: k for k, v in gid_to_name.items()}
        return gid_to_name, scope_group_names, name_to_gid

    @staticmethod
    def _get_dw_info(scope_group_ids):
        """查询 DigitalWorker display_name + category + linked_projects。

        linked_projects 计算规则：
        - visibility 非 global: scope_group_names 中属于有效项目组的数量（至少为 1）
        - visibility=global: group_deps.keys() 总数（全部项目组）
        """
        dw_filter = Q(is_active=True)
        # if scope_group_ids is not None:
        #     dw_filter &= Q(group_id__in=scope_group_ids)

        all_project_count = len(group_deps.keys())
        valid_groups = set(group_deps.keys())

        dw_map = {}
        for row in DigitalWorker.objects.filter(dw_filter).values(
            'name', 'display_name', 'group_id', 'category__name',
            'visibility', 'scope_group_names'
        ):
            name = row['name']
            if name in dw_map:
                continue
            visibility = row['visibility'] or 'global'
            if visibility == 'global':
                linked = all_project_count
            else:
                sg_names = row['scope_group_names'] or []
                linked = len([g for g in sg_names if g in valid_groups])
                if linked == 0:
                    linked = 1

            dw_map[name] = {
                'display_name': row['display_name'] or name,
                'category': row['category__name'] or '',
                'linked_projects': linked,
            }
        return dw_map

    def _build_agent_list(self, agent_stats, usage_by_dw, ta_by_group, ta_summary, scope_group_ids, group_name_to_id, ta_all_by_group=None, real_total_sessions=None, period_start=None, period_end=None):
        """从 agent_stats 构建 agent_list + kpi（month/today 共用）。"""

        _excluded = {'default', 'unknown'}
        all_agent_names = set(agent_stats.keys()) - _excluded

        # 批量查 session 状态（分片避免超长 IN 子句）
        all_sids = set()
        for aname in all_agent_names:
            all_sids.update(agent_stats[aname]['session_ids'])

        session_status_map = {}
        session_sf_counts = {}
        if all_sids:
            CHUNK = 10000

            # 按 session_id 分片查状态（走 session_id 索引）
            all_sids_list = list(all_sids)
            for i in range(0, len(all_sids_list), CHUNK):
                chunk = all_sids_list[i:i + CHUNK]
                cs_filter = Q(deleted=False, session_id__in=chunk)
                if scope_group_ids is not None:
                    cs_filter &= Q(group_id__in=scope_group_ids)
                for sid, st in ChatSession.objects.filter(cs_filter).values_list('session_id', 'status'):
                    session_status_map[sid] = st

            # 只对 ChatSession 中存在的 sids 查 SF
            cs_sids_list = list(session_status_map.keys())
            for i in range(0, len(cs_sids_list), CHUNK):
                chunk = cs_sids_list[i:i + CHUNK]
                session_sf_counts.update(dict(
                    SessionFunction.objects.filter(session_id__in=chunk)
                    .values('session_id')
                    .annotate(cnt=Count('id'))
                    .values_list('session_id', 'cnt')
                ))

            # 补充外部 session
            ext_sids = all_sids - set(session_status_map.keys())
            if ext_sids:
                ext_list = list(ext_sids)
                for i in range(0, len(ext_list), CHUNK):
                    chunk = ext_list[i:i + CHUNK]
                    for sid, st in ExternalSessionReport.objects.filter(
                        session_id__in=chunk
                    ).values_list('session_id', 'status'):
                        session_status_map[sid] = st
                    for sid, rounds in ExternalSessionReport.objects.filter(
                        session_id__in=chunk
                    ).values_list('session_id', 'dialogue_rounds'):
                        if rounds and rounds > 1:
                            session_sf_counts[sid] = rounds

        # test-agent status 补充
        for gid, info in ta_by_group.items():
            project_id = (info.get('project_id', '') or '').lower()
            success_count = info.get('success_count', 0) or 0
            failed_count = info.get('failed_count', 0) or 0
            for i in range(success_count + failed_count):
                sid = f'test-agent-{project_id}-{i}'
                if sid in all_sids:
                    session_status_map[sid] = 'completed' if i < success_count else 'failed'

        # DW 信息（全量 is_active，用于 display_name/category/linked_projects + 存在性过滤）
        dw_info = self._get_dw_info(scope_group_ids)
        valid_dw_names = set(dw_info.keys())
        valid_dw_names.add('test-agent平台Agent')

        # 构建列表
        agent_list = []
        total_sessions = 0
        total_cost = 0.0

        for agent_name in sorted(all_agent_names):
            # 已从 DigitalWorker 删除的 Agent 不返回
            if agent_name not in valid_dw_names:
                continue
            data = agent_stats[agent_name]
            sids = data['session_ids']
            session_count = len(sids)
            dw = dw_info.get(agent_name, {})

            # Token
            a_usage = usage_by_dw.get(agent_name, {})
            a_tokens = a_usage.get('tokens', 0)
            a_cost = a_usage.get('cost', 0)
            if agent_name == 'test-agent平台Agent' and ta_summary:
                a_tokens += (ta_summary.get('total_tokens', 0) or 0)
                a_cost += (ta_summary.get('total_cost', 0) or 0)

            # per-session 分母：主库关联 Session 数
            per_session_cost = round(a_cost / session_count, 4) if session_count else 0

            # 单次遍历 sids 同时计算 completed / intervened / sf_total / sf_count
            completed = 0
            intervened = 0
            sf_total = 0
            sf_count = 0
            for s in sids:
                if session_status_map.get(s) == 'completed':
                    completed += 1
                sf_val = session_sf_counts.get(s, 0)
                if sf_val > 1:
                    intervened += 1
                if sf_val > 0:
                    sf_total += sf_val
                    sf_count += 1

            if agent_name == 'test-agent平台Agent' and ta_summary:
                total_success = ta_summary.get('total_success_count', 0) or 0
                total_settled = total_success + (ta_summary.get('total_failed_count', 0) or 0)
                success_rate = round(total_success / total_settled * 100, 1) if total_settled else 0.0
                intervention_rate = 0.0
                status = 'healthy' if success_rate >= 90 else ('warning' if success_rate >= 70 else 'critical')
            else:
                status, success_rate, intervention_rate = _calc_agent_status(
                    session_count, completed, intervened
                )

            # 平均轮数
            avg_turns = round(sf_total / sf_count, 1) if sf_count else 0

            # linked_projects / active_projects
            active_projects = len(data['group_ids'])
            if agent_name == 'test-agent平台Agent':
                # linked = 全量项目数（不受 scope 限制）
                linked_projects = len(ta_all_by_group) if ta_all_by_group else len(ta_by_group)
                active_projects = max(active_projects, linked_projects)
                avg_turns = 1
                calls = session_count
                per_session_cost = round(a_cost / session_count, 4) if session_count else 0
            else:
                linked_projects = dw.get('linked_projects', 0)
                calls = session_count

            total_sessions += session_count
            total_cost += a_cost

            agent_list.append({
                'agent_name': agent_name,
                'display_name': dw.get('display_name', agent_name),
                'category': dw.get('category', ''),
                'linked_projects': linked_projects,
                'sessions': session_count,
                'calls': calls,
                'active_projects': active_projects,
                'success_rate': success_rate,
                'avg_turns': max(avg_turns, 1),
                'total_tokens': a_tokens,
                'total_cost': round(a_cost, 4),
                'per_session_cost': per_session_cost,
                'intervention_rate': intervention_rate,
                'status': status,
            })

        agent_list.sort(key=lambda x: x['sessions'], reverse=True)

        dw_filter = Q(is_active=True)
        group_name_input = self.request.query_params.get('group_name')
        if not(self.role == 'system_admin' and group_name_input in [None, '全部', 'all']):
            dw_filter &= Q(group_id__in=scope_group_ids)
        total_deployed = DigitalWorker.objects.filter(dw_filter).values('name').distinct().count()

        kpi = {
            'total_deployed': total_deployed,
            'active_agents': len(agent_list),
            'total_sessions': real_total_sessions if real_total_sessions is not None else total_sessions,
            # 'total_cost': round(total_cost, 4),
        }

        return agent_list, kpi
