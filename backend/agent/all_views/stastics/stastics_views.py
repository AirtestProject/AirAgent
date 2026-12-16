"""
数据统计看板接口

提供以下 API：
- GET /agent/stats/overview       总览 KPI + 趋势 + Token 消耗 + Agent Top10 + 项目组 Top10
- GET /agent/stats/project-usage  项目组使用情况：四象限 + 项目明细表 + 部门汇总

缓存策略：
- 接口整体响应缓存（按 role + scope），TTL 300s
- 外部 /metrics/usage 接口结果独立缓存 300s
- 趋势已完结月份永久缓存，当月已完结日 48h 缓存（Celery 凌晨预热）
- 本月 SF / project period_data 截至昨天 48h 缓存（Celery 凌晨预热）
- 历史月份 project-usage 响应永久缓存
"""

import calendar
import json
import logging
import math
import os
import zoneinfo
from collections import defaultdict
from datetime import datetime, timedelta

from django.conf import settings
from django.core.cache import cache
from django.db.models import Count, Q
from django.db.models.functions import TruncDate
from django.utils import timezone
from rest_framework.permissions import IsAuthenticated
from rest_framework.response import Response
from rest_framework.views import APIView

from agent.models import ChatSession, DailySessionPeak, DigitalWorkerCategory, SessionFunction, DigitalWorker, ExternalSessionReport, SessionRedmineTicket
from agent.all_views.stastics.groups_settings import dep_groups, group_deps, get_all_qas
from agent.all_views.stastics.orchestrator_query import (
    query_session_agent_stats,
    query_token_usage,
)
from agent.all_views.stastics.test_agent import fetch_test_agent_stats
from api.models import AdminUser, CustomSettings, DepartmentAdmin, Group, GroupUser

logger = logging.getLogger(__name__)

SHANGHAI_TZ = zoneinfo.ZoneInfo('Asia/Shanghai')

CACHE_PREFIX = 'stats:overview'
PROJECT_CACHE_PREFIX = 'stats:project'

# 特殊日期区间：编排库无数据，活跃 Agent 从 SessionFunction.digital_workers 取
SF_FALLBACK_START = '2026-05-01'
SF_FALLBACK_END = '2026-06-17'
# 接口整体响应缓存 TTL（秒），Celery 预热时可设为更长
RESPONSE_CACHE_TTL = getattr(settings, 'RESPONSE_CACHE_TTL', 300)

# 当日级中间数据缓存 TTL（48h，次日 key 变化后旧 key 自动淘汰）
DAILY_CACHE_TTL = 48 * 3600

# 接入广度加成常量
BREADTH_MAX_ACTIVE = getattr(settings, 'BREADTH_MAX_ACTIVE', 20)
BREADTH_BONUS_CAP = getattr(settings, 'BREADTH_BONUS_CAP', 12)


# ─────────────────────────────────────────────────────────────────────
# 权限
# ─────────────────────────────────────────────────────────────────────

def _get_excluded_group_ids():
    """获取需要从统计中排除的组 ID（_demo 组和 top 组）。"""
    return set(
        Group.objects.filter(
            Q(name='top') | Q(name='_demo')
        ).values_list('id', flat=True)
    )


def _resolve_data_scope(request):
    """根据登录用户角色解析可见数据范围，并按 department / group_name 参数筛选。

    支持查询参数：
    - department: 按部门筛选（dep_groups key）
    - group_name: 按项目组名筛选

    筛选逻辑：先确定用户有权限的 group_ids，再用请求参数取交集。
    相同参数 → 相同数据范围，与用户角色无关（只要有权限）。

    Returns:
        tuple: (role, group_ids)
        - role: 'system_admin' | 'department_admin' | 'group_admin' | None
        - group_ids: list[int]（[] 表示无权限）
    """
    user = request.user
    excluded_ids = _get_excluded_group_ids()

    # ── 1. 确定用户权限范围 ──
    role = None
    permitted_ids = []

    # permitted_map: {group_id: group_name} — 一次查询，后续内存过滤
    if AdminUser.objects.filter(username=user.username).exists():
        role = 'system_admin'
        permitted_map = dict(
            Group.objects.filter(name__in=list(group_deps.keys()))
            .exclude(id__in=excluded_ids)
            .values_list('id', 'name')
        )
    else:
        dept_admin = DepartmentAdmin.filter_by_email(
            user.email).values_list('department', flat=True)
        if dept_admin:
            role = 'department_admin'
            permitted_map = {}
            for dept in dept_admin:
                group_names = dep_groups.get(dept, [])
                permitted_map.update(dict(
                    Group.objects.filter(name__in=group_names)
                    .exclude(id__in=excluded_ids)
                    .values_list('id', 'name')
                ))
        else:
            admin_group_ids = list(
                GroupUser.objects.filter(username=user.username)
                .values_list('group_id', flat=True)
            )
            if admin_group_ids:
                role = 'group_admin'
                permitted_map = dict(
                    Group.objects.filter(id__in=admin_group_ids)
                    .values_list('id', 'name')
                )

    if role is None:
        return None, []

    # ── 2. 按 department / group_name 参数在内存中过滤 ──
    req_department = request.query_params.get('department', '').strip()
    req_group_name = request.query_params.get('group_name', '').strip()

    if req_department:
        allowed_names = set(dep_groups.get(req_department, []))
        if not allowed_names:
            return role, []
        permitted_map = {gid: name for gid, name in permitted_map.items() if name in allowed_names}
    if req_group_name:
        permitted_map = {gid: name for gid, name in permitted_map.items() if name == req_group_name}

    return role, list(permitted_map.keys())


def _scope_cache_key(role, scope_group_ids, trend_range, request):
    """生成接口整体响应的缓存 key。"""
    logger.info(f'cache_key: {CACHE_PREFIX}:resp:{_scope_label(role, scope_group_ids, request)}:{trend_range}')
    return f'{CACHE_PREFIX}:resp:{_scope_label(role, scope_group_ids, request)}:{trend_range}'


# ─────────────────────────────────────────────────────────────────────
# 工具函数
# ─────────────────────────────────────────────────────────────────────

def _scope_label(role, scope_group_ids, request):
    """根据角色生成可读的 scope 标识（用于响应缓存 key）。

    - system_admin → 'all'
    - department_admin → 部门名
    - group_admin → 项目组名
    """
    department_input = request.query_params.get('department') if request else None
    group_name_input = request.query_params.get('group_name') if request else None
    department_invalid = department_input in [None, 'all', '全部', '']
    group_name_invalid = group_name_input in [None, 'all', '全部', '']
            
    if role == 'system_admin' and department_invalid and group_name_invalid:
        return 'all'
    if role == 'department_admin' and department_invalid and group_name_invalid:
        # dep_groups key = 部门名, value = [group_code, ...]
        # 从 scope_group_ids 反查属于哪个部门
        depts = Group.objects.filter(id__in=scope_group_ids).values_list('department', flat=True)
        depts = set(depts)
        return "_".join(depts) or 'unknown_dept'
    
    if not group_name_invalid:
        return group_name_input
    
    if not department_invalid:
        return department_input
    
    # group_admin — 直接取组名
    name = Group.objects.filter(id=scope_group_ids[0]).values_list('name', flat=True).first()
    return name or 'unknown_group'


def _month_start():
    """当月 1 号 00:00:00（Asia/Shanghai）"""
    now = timezone.now().astimezone(zoneinfo.ZoneInfo('Asia/Shanghai'))
    return now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)


def _today_start():
    """今日 00:00:00（Asia/Shanghai）"""
    now = timezone.now().astimezone(zoneinfo.ZoneInfo('Asia/Shanghai'))
    return now.replace(hour=0, minute=0, second=0, microsecond=0)


def _calc_agent_status(month_sessions, completed_count, intervened_count):
    """Agent 健康状态判断（成功率 + 人工干预率）。

    - 成功率 = completed / total × 100%
    - 人工干预率 = intervened / total × 100%

    状态：
    - 健康: 成功率 >= 90% 且 人工干预率 <= 15%
    - 关注: 成功率 >= 70% 且 人工干预率 <= 40%
    - 异常: 其余情况 或 本月无 Session
    """
    if month_sessions == 0:
        return 'critical', 0.0, 0.0

    success_rate = round(completed_count / month_sessions * 100, 1)
    intervention_rate = round(intervened_count / month_sessions * 100, 1)

    if success_rate >= 90:
        status = 'healthy'
    elif success_rate >= 70:
        status = 'warning'
    else:
        status = 'critical'

    return status, success_rate, intervention_rate



def _get_dept_realtime_active_agents(scope_group_ids, group_id_set, dept_group_ids_map):
    """统计各部门当前实时活跃 Agent 数。

    从 running/review 状态的 ChatSession.last_activity.running_agents 中提取
    正在运行的 Agent name，按部门去重汇总。

    Args:
        scope_group_ids: 权限范围 group_id 列表，None 表示全量
        group_id_set: 要统计的 group_id 集合
        dept_group_ids_map: {dept_name: [group_id, ...]} 部门到组的映射

    Returns:
        dict: {dept_name: set(agent_name)} 各部门实时活跃 Agent 名称集合
    """
    today_start = _today_start()
    realtime_filter = Q(
        deleted=False,
        status__in=['running', 'review'],
        created_at__gte=today_start,
    )
    if scope_group_ids is not None:
        realtime_filter &= Q(group_id__in=scope_group_ids)

    # 预建 gid → dept_name 映射，O(1) 查找
    gid_to_dept = {}
    for dept_name, gids in dept_group_ids_map.items():
        for gid in gids:
            gid_to_dept[gid] = dept_name

    realtime_qs = ChatSession.objects.filter(realtime_filter, group_id__in=group_id_set)
    dept_realtime_agents = defaultdict(set)
    for gid, last_activity in realtime_qs.values_list('group_id', 'last_activity'):
        if not last_activity:
            continue
        dept_name = gid_to_dept.get(gid)
        if not dept_name:
            continue
        running_agents = last_activity.get('running_agents', []) if isinstance(last_activity, dict) else []
        for agent in running_agents:
            name = agent.get('name', '') if isinstance(agent, dict) else str(agent)
            if name:
                dept_realtime_agents[dept_name].add(name)
    return dept_realtime_agents


# ─────────────────────────────────────────────────────────────────────
# Token 数据查询 & 过滤
# ───────────────────────────────────────────────────────────────────


def _build_group_name_to_id():
    """构建 group_name → group_id 映射（轻量，仅查 Group 表）。

    用于从 metrics agent_id（格式 "{group_name}-{dw_name}"）中快速解析归属组。
    """
    return dict(Group.objects.values_list('name', 'id'))


def _parse_group_from_agent_id(agent_id: str, group_name_to_id: dict):
    """从 metrics 的 agent_id 解析出 group_id。

    agent_id 格式: "{group_name}-{dw_name}"
    用第一个 '-' 分割即可（group_name 不含 '-'）。
    """
    parts = agent_id.split('-', 1)
    if len(parts) < 2:
        return None
    return group_name_to_id.get(parts[0])


def _parse_dw_name_from_agent_id(agent_id: str) -> str:
    """从 metrics 的 agent_id 解析出 dw_name 部分。"""
    parts = agent_id.split('-', 1)
    return parts[1] if len(parts) == 2 else agent_id


def _filter_aggregate_usage_with_group(rows, scope_group_ids, group_name_to_id):
    """单次遍历完成过滤 + 聚合 + 按 group 汇总 token/cost。

    合并 _filter_usage_rows + _aggregate_usage_rows + group_month_tokens 逻辑，
    仅在 overview _compute 中使用，避免万行级数据遍历 3 次。

    Returns:
        tuple: (usage, group_month_tokens, group_month_cost)
        - usage: 与 _aggregate_usage_rows 返回结构一致
        - group_month_tokens: {group_id: int}
        - group_month_cost: {group_id: float}
    """
    scope_set = set(scope_group_ids) if scope_group_ids else None

    usage = {
        'total_tokens': 0,
        'total_input': 0,
        'total_output': 0,
        'total_cost': 0,
        'by_date': defaultdict(lambda: {'tokens': 0, 'input': 0, 'output': 0, 'cost': 0}),
        'by_agent': defaultdict(lambda: {'tokens': 0, 'input': 0, 'output': 0, 'cost': 0, 'sessions': 0}),
        'by_dw_name': defaultdict(lambda: {'tokens': 0, 'input': 0, 'output': 0, 'cost': 0, 'sessions': 0}),
        'by_model': defaultdict(lambda: {'tokens': 0, 'input': 0, 'output': 0, 'cost': 0, 'sessions': 0}),
    }
    grp_tokens = defaultdict(int)
    grp_cost = defaultdict(float)

    for row in rows:
        project = row.get('project', '')
        gid = group_name_to_id.get(project)
        if scope_set and gid not in scope_set:
            continue

        tokens = row.get('total_tokens', 0) or 0
        inp = row.get('input_tokens', 0) or 0
        out = row.get('output_tokens', 0) or 0
        cost = row.get('cost', 0) or 0
        sess = row.get('session_count', 0) or 0
        date_str = row.get('date', '')
        agent_id = row.get('agent_id', '')
        model_id = row.get('model_id', '')

        usage['total_tokens'] += tokens
        usage['total_input'] += inp
        usage['total_output'] += out
        usage['total_cost'] += cost

        d = usage['by_date'][date_str]
        d['tokens'] += tokens
        d['input'] += inp
        d['output'] += out
        d['cost'] += cost

        a = usage['by_agent'][agent_id]
        a['tokens'] += tokens
        a['input'] += inp
        a['output'] += out
        a['cost'] += cost
        a['sessions'] += sess

        dw_name = _parse_dw_name_from_agent_id(agent_id)
        dn = usage['by_dw_name'][dw_name]
        dn['tokens'] += tokens
        dn['input'] += inp
        dn['output'] += out
        dn['cost'] += cost
        dn['sessions'] += sess

        m = usage['by_model'][model_id]
        m['tokens'] += tokens
        m['input'] += inp
        m['output'] += out
        m['cost'] += cost
        m['sessions'] += sess

        # 按 group 聚合
        if gid is not None:
            grp_tokens[gid] += tokens
            grp_cost[gid] += cost

    return usage, grp_tokens, grp_cost


def _filter_usage_rows(rows, scope_group_ids, group_name_to_id):
    """根据权限范围过滤 usage rows。

    使用 row 中的 project 字段（表示哪个项目组使用了此 agent）进行过滤。
    """
    if scope_group_ids is None:
        return rows
    scope_set = set(scope_group_ids)
    return [
        row for row in rows
        if group_name_to_id.get(row.get('project', '')) in scope_set
    ]


def _aggregate_usage_rows(rows):
    """聚合 usage rows 为 by_date / by_agent / by_dw_name / by_model 维度。"""
    result = {
        'total_tokens': 0,
        'total_input': 0,
        'total_output': 0,
        'total_cost': 0,
        'by_date': defaultdict(lambda: {'tokens': 0, 'input': 0, 'output': 0, 'cost': 0}),
        'by_agent': defaultdict(lambda: {'tokens': 0, 'input': 0, 'output': 0, 'cost': 0, 'sessions': 0}),
        'by_dw_name': defaultdict(lambda: {'tokens': 0, 'input': 0, 'output': 0, 'cost': 0, 'sessions': 0}),
        'by_model': defaultdict(lambda: {'tokens': 0, 'input': 0, 'output': 0, 'cost': 0, 'sessions': 0}),
    }

    for row in rows:
        tokens = row.get('total_tokens', 0) or 0
        inp = row.get('input_tokens', 0) or 0
        out = row.get('output_tokens', 0) or 0
        cost = row.get('cost', 0) or 0
        sess = row.get('session_count', 0) or 0
        date_str = row.get('date', '')
        agent_id = row.get('agent_id', '')
        model_id = row.get('model_id', '')

        result['total_tokens'] += tokens
        result['total_input'] += inp
        result['total_output'] += out
        result['total_cost'] += cost

        d = result['by_date'][date_str]
        d['tokens'] += tokens
        d['input'] += inp
        d['output'] += out
        d['cost'] += cost

        a = result['by_agent'][agent_id]
        a['tokens'] += tokens
        a['input'] += inp
        a['output'] += out
        a['cost'] += cost
        a['sessions'] += sess

        # 按 dw_name 聚合（去掉 group_name 前缀）
        dw_name = _parse_dw_name_from_agent_id(agent_id)
        dn = result['by_dw_name'][dw_name]
        dn['tokens'] += tokens
        dn['input'] += inp
        dn['output'] += out
        dn['cost'] += cost
        dn['sessions'] += sess

        m = result['by_model'][model_id]
        m['tokens'] += tokens
        m['input'] += inp
        m['output'] += out
        m['cost'] += cost
        m['sessions'] += sess

    return result


# ─────────────────────────────────────────────────────────────────────
# 趋势数据（带缓存）
# ─────────────────────────────────────────────────────────────────────

def _build_trend_data(trend_start, now, scope_group_ids, scope_key='all', peak_scopes=None,
                      today_point=None, **kwargs):
    """构建趋势数据（sessions + active_agents + peak_sessions per day）。

    Args:
        today_point: 可选 dict {'date': str, 'sessions': int, 'active_agents': int}。
                     传入时跳过今天的 _query_trend_db 调用，直接使用外部已算好的值。
    """

    current_month_start = _month_start()
    today_start = _today_start()

    all_trend = {}

    # ── 1. 已完结月份 → 按月永久缓存 ──
    if trend_start < current_month_start:
        cursor = trend_start.replace(day=1)
        while cursor < current_month_start:
            year, month = cursor.year, cursor.month
            cache_key = f'{CACHE_PREFIX}:trend:db:{year}-{month:02d}:{scope_key}'
            cached = cache.get(cache_key)

            if cached is not None:
                month_db_data = json.loads(cached)
            else:
                month_end = cursor.replace(
                    month=month + 1 if month < 12 else 1,
                    year=year if month < 12 else year + 1,
                )
                month_db_data = _query_trend_db(cursor, month_end, scope_group_ids)
                cache.set(cache_key, json.dumps(month_db_data, ensure_ascii=False), timeout=None)

            for item in month_db_data:
                d = item['date']
                all_trend[d] = {
                    'date': d,
                    'sessions': item['sessions'],
                    'active_agents': item['active_agents'],
                }

            cursor = cursor.replace(
                month=month + 1 if month < 12 else 1,
                year=year if month < 12 else year + 1,
            )

    # ── 2. 当月已完结日（月初到昨天）→ 按日缓存 ──
    if current_month_start < today_start:
        cache_key = f'{CACHE_PREFIX}:trend:days:{current_month_start.strftime("%Y-%m")}:{today_start.strftime("%Y-%m-%d")}:{scope_key}'
        cached = cache.get(cache_key)

        if cached is not None:
            past_days_data = json.loads(cached)
        else:
            past_days_data = _query_trend_db(current_month_start, today_start, scope_group_ids)
            # 缓存到明天凌晨失效（由 Celery 预热任务刷新）
            cache.set(cache_key, json.dumps(past_days_data, ensure_ascii=False), timeout=DAILY_CACHE_TTL)

        for item in past_days_data:
            d = item['date']
            all_trend[d] = {
                'date': d,
                'sessions': item['sessions'],
                'active_agents': item['active_agents'],
            }

    # ── 3. 今天 → 优先使用外部传入的 today_point，避免重复查询 ──
    if today_point:
        d = today_point['date']
        all_trend[d] = {
            'date': d,
            'sessions': today_point['sessions'],
            'active_agents': today_point['active_agents'],
        }
    else:
        today_data = _query_trend_db(today_start, now, scope_group_ids)
        for item in today_data:
            d = item['date']
            all_trend[d] = {
                'date': d,
                'sessions': item['sessions'],
                'active_agents': item['active_agents'],
            }

    # ── 4. 合并每日峰值并发（从 DailySessionPeak 表查询，多 scope 求和） ──
    peak_map = defaultdict(int)
    if peak_scopes:
        cursor = trend_start.replace(day=1)
        scope_filter = Q()
        for scope in peak_scopes:
            scope_filter |= Q(scope_type=scope['scope_type'], scope_name=scope['scope_name'])
        peak_qs = DailySessionPeak.objects.filter(
            scope_filter,
            date__gte=cursor.date(),
            date__lte=now.date(),
        ).values_list('date', 'peak_sessions')
        for d, p in peak_qs:
            peak_map[d.isoformat()] += p

    for entry in all_trend.values():
        entry['peak_sessions'] = peak_map.get(entry['date'], 0)

    return sorted(all_trend.values(), key=lambda x: x['date'])


# def preheat_trend_cache(scope_group_ids=None, scope_key='all'):
#     """预热趋势缓存：计算当月已完结日数据并写入缓存。"""

#     current_month_start = _month_start()
#     today_start = _today_start()

#     if current_month_start >= today_start:
#         # 月初第一天，无已完结日
#         return

#     past_days_data = _query_trend_db(current_month_start, today_start, scope_group_ids)
#     cache_key = f'{CACHE_PREFIX}:trend:days:{current_month_start.strftime("%Y-%m")}:{today_start.strftime("%Y-%m-%d")}:{scope_key}'
#     cache.set(cache_key, json.dumps(past_days_data, ensure_ascii=False), timeout=DAILY_CACHE_TTL)


# ─────────────────────────────────────────────────────────────────────
# 外部 Session 上报数据查询
# ─────────────────────────────────────────────────────────────────────

def _query_external_session_data(start_dt, end_dt, scope_group_ids=None, group_name_to_id=None):
    """查询 ExternalSessionReport 并返回结构化统计数据。

    Args:
        start_dt: 开始时间
        end_dt: 结束时间
        scope_group_ids: 权限范围 group_id 列表，None 表示全量
        group_name_to_id: {group_name: group_id} 映射，传入可避免额外查 DB

    Returns:
        dict 包含以下 key:
        - session_count_by_group: {group_id: int}
        - dialogue_rounds_by_group: {group_id: int}
        - sessions_by_date_group: {group_id: {date_str: [session_id, ...]}}
        - agent_sids_by_group: {group_id: {agent_name: set(session_id)}}
        - user_emails_by_group: {group_id: set(email)}
        - agent_names_by_date: {date_str: set(agent_name)}
        - total_dialogue_rounds: int
    """
    if group_name_to_id is None:
        group_name_to_id = dict(Group.objects.values_list('name', 'id'))

    ext_filter = Q(created_at__gte=start_dt, created_at__lt=end_dt)

    if scope_group_ids is not None:
        scope_id_set = set(scope_group_ids)
        scope_group_names = [n for n, gid in group_name_to_id.items() if gid in scope_id_set]
        ext_filter &= Q(group_name__in=scope_group_names)

    qs = ExternalSessionReport.objects.filter(ext_filter)

    result = {
        'session_count_by_group': defaultdict(int),
        'dialogue_rounds_by_group': defaultdict(int),
        'sessions_by_date_group': defaultdict(lambda: defaultdict(list)),
        'agent_sids_by_group': defaultdict(lambda: defaultdict(set)),
        'user_emails_by_group': defaultdict(set),
        'agent_names_by_date': defaultdict(set),
        'total_dialogue_rounds': 0,
    }

    for row in qs.annotate(
        date=TruncDate('created_at', tzinfo=SHANGHAI_TZ)
    ).values_list('session_id', 'group_name', 'agent_name', 'user_email',
                  'dialogue_rounds', 'date'):
        sid, gname, aname, email, rounds, dt = row
        gid = group_name_to_id.get(gname)
        if not gid:
            continue
        date_str = dt.strftime('%Y-%m-%d') if dt else ''

        result['session_count_by_group'][gid] += 1
        result['dialogue_rounds_by_group'][gid] += (rounds or 1)
        result['total_dialogue_rounds'] += (rounds or 1)
        if date_str:
            result['sessions_by_date_group'][gid][date_str].append(sid)
            result['agent_names_by_date'][date_str].add(aname)
        result['agent_sids_by_group'][gid][aname].add(sid)
        if email:
            result['user_emails_by_group'][gid].add(email)

    return result


def _query_active_agents_from_sf(start_dt, end_dt):
    """从 SessionFunction.digital_workers 按日期提取活跃 Agent（特殊期间补全用）。

    digital_workers 格式: [{"name": "xxx", "description": "...", "display_name": "..."}]

    Returns:
        dict[str, set[str]] - {date_str: {agent_name, ...}}
    """
    sf_qs = SessionFunction.objects.filter(
        created_at__gte=start_dt, created_at__lt=end_dt,
        digital_workers__isnull=False,
    ).exclude(digital_workers=[]).annotate(
        date=TruncDate('created_at', tzinfo=SHANGHAI_TZ)
    ).values_list('date', 'digital_workers')

    result = defaultdict(set)
    for dt, dw_list in sf_qs:
        if not dt or not dw_list:
            continue
        d = dt.strftime('%Y-%m-%d')
        for item in dw_list:
            if isinstance(item, dict):
                name = item.get('name', '')
            else:
                name = str(item)
            if name:
                result[d].add(name)
    return result


def _query_trend_db(start_dt, end_dt, scope_group_ids=None):
    """查询 DB 中的趋势数据（Session 数 + 活跃 Agent 数），不含 Token。

    数据源：default 库 ChatSession（agent_names + created_at），
    经 query_session_agent_stats 一次扫描产出 session_by_date / date_agents。

    Returns:
        list[dict]: [{date, sessions, active_agents}]
    """
    stats = query_session_agent_stats(start_dt, end_dt, scope_group_ids)
    session_by_date = defaultdict(int, stats['session_by_date'])
    agent_by_date = stats['date_agents']

    # 特殊期间：编排库无数据，从 SessionFunction.digital_workers 补全
    fb_start = datetime.strptime(SF_FALLBACK_START, '%Y-%m-%d').replace(tzinfo=SHANGHAI_TZ)
    fb_end = datetime.strptime(SF_FALLBACK_END, '%Y-%m-%d').replace(tzinfo=SHANGHAI_TZ) + timedelta(days=1)
    overlap_start = max(start_dt, fb_start)
    overlap_end = min(end_dt, fb_end)
    if overlap_start < overlap_end:
        sf_agents_by_date = _query_active_agents_from_sf(overlap_start, overlap_end)
        for d, names in sf_agents_by_date.items():
            if d not in agent_by_date:
                agent_by_date[d] = set()
            agent_by_date[d].update(names)

    # 合并外部 Session 上报数据
    ext_data = _query_external_session_data(start_dt, end_dt, scope_group_ids)
    # 合并 test-agent 数据
    start_str = start_dt.strftime('%Y-%m-%d')
    # end_dt 是 exclusive 边界（created_at__lt=end_dt），需要转为 inclusive 日期给外部查询
    # 如果 end_dt 恰好是 midnight(00:00:00)，则最后包含日期是前一天；否则是当天
    if end_dt.hour == 0 and end_dt.minute == 0 and end_dt.second == 0:
        end_str = (end_dt - timedelta(days=1)).strftime('%Y-%m-%d')
    else:
        end_str = end_dt.strftime('%Y-%m-%d')
    ta_ext, _, _ = fetch_test_agent_stats(start_str, end_str, scope_group_ids, with_trends=True)
    _merge_ext_data(ext_data, ta_ext)
    for gid, date_sids in ext_data['sessions_by_date_group'].items():
        for d, sids in date_sids.items():
            session_by_date[d] += len(sids)
    for d, agent_names in ext_data['agent_names_by_date'].items():
        if d not in agent_by_date:
            agent_by_date[d] = set()
        agent_by_date[d].update(agent_names)

    all_dates = sorted(set(list(session_by_date.keys()) + list(agent_by_date.keys())))
    return [
        {
            'date': d,
            'sessions': session_by_date.get(d, 0),
            'active_agents': len(agent_by_date.get(d, set())),
        }
        for d in all_dates
    ]


# ─────────────────────────────────────────────────────────────────────
# 峰值并发（Redis）
# ─────────────────────────────────────────────────────────────────────

PEAK_KEY_PREFIX = "session_stats:peak"


def _merge_ext_data(target, source):
    """将 source（与 _query_external_session_data 相同结构）合并到 target 中。"""
    for gid, cnt in source['session_count_by_group'].items():
        target['session_count_by_group'][gid] += cnt
    for gid, rounds in source['dialogue_rounds_by_group'].items():
        target['dialogue_rounds_by_group'][gid] += rounds
    target['total_dialogue_rounds'] += source['total_dialogue_rounds']
    for gid, date_sids in source['sessions_by_date_group'].items():
        for d, sids in date_sids.items():
            target['sessions_by_date_group'][gid][d].extend(sids)
    for gid, agents in source['agent_sids_by_group'].items():
        for aname, sids in agents.items():
            target['agent_sids_by_group'][gid][aname].update(sids)
    for gid, emails in source['user_emails_by_group'].items():
        target['user_emails_by_group'][gid].update(emails)
    for d, names in source['agent_names_by_date'].items():
        target['agent_names_by_date'][d].update(names)


def _resolve_peak_scopes(role, scope_group_ids, request):
    """解析峰值并发的 scope 列表（department_admin 可能对应多个部门）。

    Returns:
        list[dict]: [{'scope_type': ..., 'scope_name': ...}, ...]
        无法确定 scope 时返回空列表。
    """
    if not role or role not in ('system_admin', 'department_admin', 'group_admin'):
        return []

    department_input = request.query_params.get('department') if request else None
    group_name_input = request.query_params.get('group_name') if request else None
    department_invalid = department_input in [None, 'all', '全部']
    group_name_invalid = group_name_input in [None, 'all', '全部']

    if role == 'system_admin' and department_invalid and group_name_invalid:
        return [{'scope_type': 'platform', 'scope_name': 'platform'}]

    if not group_name_invalid:
        return [{'scope_type': 'group', 'scope_name': group_name_input}]

    if not department_invalid:
        return [{'scope_type': 'department', 'scope_name': department_input}]

    if role == 'department_admin':
        depts = set(
            Group.objects.filter(id__in=scope_group_ids)
            .values_list('department', flat=True)
        )
        if depts:
            return [{'scope_type': 'department', 'scope_name': d} for d in depts]

    if role == 'group_admin' and scope_group_ids:
        gname = Group.objects.filter(
            id=scope_group_ids[0]
        ).values_list('name', flat=True).first()
        if gname:
            return [{'scope_type': 'group', 'scope_name': gname}]

    return []


def _get_peak_sessions(role: str, scope_group_ids: list, group_name_to_id: dict = None, request=None) -> int:
    """从 Redis 缓存读取当日峰值并发 Session 数。

    根据角色 + 权限范围自动解析 peak scope，再从缓存读取并求和：
    - system_admin → platform
    - department_admin → 所有管辖部门之和
    - group_admin → group_{组名}

    Args:
        group_name_to_id: 可选，传入则避免额外 DB 查询。反转为 id→name 查找。

    Returns:
        int: 当日峰值并发数，无记录或无权限时为 0
    """
    peak_scopes = _resolve_peak_scopes(role, scope_group_ids, request)
    if not peak_scopes:
        return 0

    today_str = timezone.now().astimezone(zoneinfo.ZoneInfo('Asia/Shanghai')).date().isoformat()
    total = 0
    for scope in peak_scopes:
        scope_type = scope['scope_type']
        scope_name = scope['scope_name']
        if scope_type == 'platform':
            cache_scope = 'platform'
        elif scope_type == 'department':
            cache_scope = f'dept_{scope_name}'
        else:
            cache_scope = f'group_{scope_name}'

        key = f"{PEAK_KEY_PREFIX}:{cache_scope}:{today_str}"
        try:
            total += int(cache.get(key) or 0)
        except (ValueError, TypeError):
            pass
    return total


# ─────────────────────────────────────────────────────────────────────
# View
# ─────────────────────────────────────────────────────────────────────

class DashboardOverviewView(APIView):
    """总览面板统计接口

    GET /agent/stats/overview?trend_range=1m&group_name=xxx

    缓存：整体响应缓存 300s（可由 Celery 定时任务预热刷新）。
    """
    permission_classes = [IsAuthenticated]

    def get(self, request):
        # ===== 权限校验 =====
        role, scope_group_ids = _resolve_data_scope(request)
        if role is None:
            return Response({'error': '无权限访问统计看板，请联系管理员'}, status=403)

        trend_range = request.query_params.get('trend_range', '1m')

        # # ===== 接口整体响应缓存 =====
        resp_cache_key = _scope_cache_key(role, scope_group_ids, trend_range, request)
        cached_resp = cache.get(resp_cache_key)
        if cached_resp is not None:
            # 命中缓存时只实时刷新几个计数值
            data = json.loads(cached_resp)
           #  data['kpi'].update(self._realtime_kpi(scope_group_ids, role=role))
            return Response(data)

        # ===== 实时计算 =====
        data = self._compute(role, scope_group_ids, trend_range)

        # 写入缓存
        cache.set(resp_cache_key, json.dumps(data, ensure_ascii=False), timeout=RESPONSE_CACHE_TTL)
        return Response(data)

    # @staticmethod
    # def _realtime_kpi(scope_group_ids, role=None) -> dict:
    #     """实时计算需要即时更新的 KPI 值。"""
    #     today_start = _today_start()
    #     month_start = _month_start()

    #     base_filter = Q(deleted=False)
    #     if scope_group_ids is not None:
    #         base_filter &= Q(group_id__in=scope_group_ids)

    #     # today_qs = ChatSession.objects.filter(base_filter, created_at__gte=today_start)
    #     # month_qs = ChatSession.objects.filter(base_filter, created_at__gte=month_start)

    #     realtime_filter = Q(
    #         deleted=False,
    #         status__in=['running', 'review'],
    #         created_at__gte=today_start,
    #     )
    #     if scope_group_ids is not None:
    #         realtime_filter &= Q(group_id__in=scope_group_ids)

    #     ext_filter_today = Q(created_at__gte=today_start)
    #     ext_filter_month = Q(created_at__gte=month_start)
    #     if scope_group_ids is not None:
    #         scope_names = list(Group.objects.filter(
    #             id__in=scope_group_ids).values_list('name', flat=True))
    #         ext_filter_today &= Q(group_name__in=scope_names)
    #         ext_filter_month &= Q(group_name__in=scope_names)

    #     result = {
    #         'realtime_sessions': ChatSession.objects.filter(realtime_filter).count(),
    #         # 'today_sessions': today_qs.count()\
    #         #     + ExternalSessionReport.objects.filter(ext_filter_today).count(),
    #         # 'month_sessions': month_qs.count()\
    #         #     + ExternalSessionReport.objects.filter(ext_filter_month).count(),
    #     }

    #     # 当日峰值并发（从 Redis 读取，由 push_session_stats 任务维护）
    #     if role:
    #         result['today_peak_sessions'] = _get_peak_sessions(role, scope_group_ids)

    #     return result

    def _compute(self, role, scope_group_ids, trend_range):
        """核心计算逻辑，可被 Celery 任务直接调用。"""
        import time as _time
        _t0 = _time.time()

        now = timezone.now()
        today_start = _today_start()
        month_start = _month_start()

        # 趋势时间范围（滚动天数，从今天往前推）
        trend_days = {'1m': 30, '2m': 60, '3m': 90, '6m': 180, '12m': 365}
        days = trend_days.get(trend_range, 30)
        trend_start = (now - timedelta(days=days)).replace(hour=0, minute=0, second=0, microsecond=0)

        # 请求级：group_name → group_id 映射（轻量，一次 DB 查询复用）
        group_name_to_id = _build_group_name_to_id()
        # scope_group_names：一次算好，后续所有函数复用（避免多次 Group 查询和遍历）
        scope_id_set = set(scope_group_ids) if scope_group_ids else None
        scope_group_names = [name for name, gid in group_name_to_id.items()
                            if scope_id_set is None or gid in scope_id_set]
        _t1 = _time.time()
        logger.info('[Overview._compute] init: %.0fms', (_t1 - _t0) * 1000)

        # ===== 基础查询集（按权限过滤） =====
        base_filter = Q(deleted=False)
        if scope_group_ids is not None:
            base_filter &= Q(group_id__in=scope_group_ids)

        month_qs = ChatSession.objects.filter(base_filter, created_at__gte=month_start)

        # ===== 1. KPI =====
        department_input_invalid = self.request.query_params.get('department') in [None, '全部', 'all']
        group_name_input_invalid = self.request.query_params.get('group_name') in [None, '全部', 'all']
        if role == 'system_admin' and department_input_invalid and group_name_input_invalid:
            total_teams = len(group_deps.keys())
            dw_filter = Q(is_active=True)
        else:
            total_teams = len(scope_group_ids) if scope_group_ids else 0
            dw_filter = Q(is_active=True, group_id__in=scope_group_ids)
        deployed_agents = DigitalWorker.objects.filter(dw_filter).count()
        new_agents_this_month = DigitalWorker.objects.filter(
            dw_filter, created_at__gte=month_start).count()

        _t2 = _time.time()
        logger.info('[Overview._compute] KPI基础: %.0fms', (_t2 - _t1) * 1000)

        # ===== 今日数据（主库一次扫描产出全部派生结构） =====
        today_stats = query_session_agent_stats(today_start, now, scope_group_ids)
        today_session_ids = list(today_stats['sid_to_group'].keys())
        today_group_session_counts = defaultdict(int, today_stats['group_sessions'])

        # ===== 今日 SessionFunction 记录数（对话轮数） =====
        today_sf_count = 0
        if today_session_ids:
            today_sf_count = SessionFunction.objects.filter(
                session_id__in=today_session_ids).count()

        # 今日活跃 Agent（主库 agent_names 口径）
        today_active_dw = set(today_stats['agent_sessions'].keys())
        agent_today_stats = defaultdict(lambda: {'session_ids': set(), 'group_ids': set()})
        group_today_agents = defaultdict(set)  # group_id → set(agent_name)
        today_agent_month_map = defaultdict(set)  # 复用于月数据合并
        for name, sids in today_stats['agent_sessions'].items():
            agent_today_stats[name]['session_ids'].update(sids)
            today_agent_month_map[name].update(sids)
        for name, gids in today_stats['agent_groups'].items():
            agent_today_stats[name]['group_ids'].update(gids)
            for gid in gids:
                group_today_agents[gid].add(name)
        _t3 = _time.time()
        logger.info('[Overview._compute] 今日活跃Agent: %.0fms', (_t3 - _t2) * 1000)

        # ===== 本月 SF 数据：缓存截至昨天 + 实时查今天增量 =====
        month_start_str = month_start.strftime('%Y-%m-%d')
        today_str = now.strftime('%Y-%m-%d')
        today_date_str = today_start.strftime('%Y-%m-%d')
        now_date_str = now.strftime('%Y-%m-%d')

        # 截至昨天的月数据（缓存）
        scope_key = _scope_label(role, scope_group_ids, self.request)
        month_sf_cache_key = f'{CACHE_PREFIX}:month_sf:{month_start_str}:{today_str}:{scope_key}'
        cached_month_sf = cache.get(month_sf_cache_key)

        if cached_month_sf is not None:
            past_data = json.loads(cached_month_sf)
            past_active_dw = set(past_data.get('active_dw', []))
            past_agent_month_map = {k: set(v) for k, v in past_data.get('agent_map', {}).items()}
        else:
            # 本月截至昨天的活跃 Agent + 关联 session（主库 ChatSession 口径）
            past_active_dw = set()
            past_agent_month_map = {}
            if month_start < today_start:
                past_stats = query_session_agent_stats(month_start, today_start, scope_group_ids)
                past_active_dw = set(past_stats['agent_sessions'].keys())
                past_agent_month_map = {
                    name: set(sids) for name, sids in past_stats['agent_sessions'].items()
                }
            # 缓存到今天结束（明天会用新的 cache_key）
            cache.set(month_sf_cache_key, json.dumps({
                'active_dw': list(past_active_dw),
                'agent_map': {k: list(v) for k, v in past_agent_month_map.items()},
            }, ensure_ascii=False), timeout=DAILY_CACHE_TTL)

        # 合并：截至昨天 + 今天
        month_active_dw = past_active_dw | today_active_dw
        agent_month_map = defaultdict(set, {k: set(v) for k, v in past_agent_month_map.items()})
        for name, sids in today_agent_month_map.items():
            agent_month_map[name].update(sids)
        _t4 = _time.time()
        logger.info('[Overview._compute] 月SF(缓存=%s): %.0fms', cached_month_sf is not None, (_t4 - _t3) * 1000)

        # ===== 外部 Session 上报数据合并 =====
        ext_today = _query_external_session_data(today_start, now, scope_group_ids, group_name_to_id)
        ext_month = _query_external_session_data(month_start, now, scope_group_ids, group_name_to_id)

        # ===== test-agent 数据合并 =====
        ta_today_ext, _, _ = fetch_test_agent_stats(today_date_str, now_date_str, scope_group_ids, group_name_to_id)
        ta_month_ext, ta_month_by_group, ta_month_summary = fetch_test_agent_stats(month_start_str, today_str, scope_group_ids, group_name_to_id)
        _merge_ext_data(ext_today, ta_today_ext)
        _merge_ext_data(ext_month, ta_month_ext)

        # 合并今日活跃 Agent 和 agent_today_stats
        for gid, agent_sids in ext_today['agent_sids_by_group'].items():
            for aname, sids in agent_sids.items():
                today_active_dw.add(aname)
                agent_today_stats[aname]['session_ids'].update(sids)
                agent_today_stats[aname]['group_ids'].add(gid)
                group_today_agents[gid].add(aname)

        # 合并本月活跃 Agent
        for gid, agent_sids in ext_month['agent_sids_by_group'].items():
            for aname, sids in agent_sids.items():
                month_active_dw.add(aname)
                agent_month_map[aname].update(sids)

        # ===== Token 消耗（daily 覆盖段 + log 段，已按 scope 过滤） =====
        all_usage_rows = query_token_usage(month_start_str, today_date_str, scope_group_names)
        usage, group_month_tokens, group_month_cost = _filter_aggregate_usage_with_group(
            all_usage_rows, None, group_name_to_id)

        # ===== 趋势数据（已完结日缓存，仅实时查今天） =====
        peak_scopes = _resolve_peak_scopes(role, scope_group_ids, self.request)

        # 构造今天的趋势点（复用已有数据，避免 _build_trend_data 内部重查）
        today_sessions = len(today_session_ids) + sum(ext_today['session_count_by_group'].values())
        today_point = {
            'date': today_date_str,
            'sessions': today_sessions,
            'active_agents': len(today_active_dw),
        }

        daily_trend = _build_trend_data(
            trend_start, now, scope_group_ids, scope_key=scope_key,
            peak_scopes=peak_scopes, today_point=today_point)
        _t5 = _time.time()
        logger.info('[Overview._compute] Token+趋势: %.0fms', (_t5 - _t4) * 1000)

        # PRD 口径：实时运行 Session = 今日运行中 + 等待人工处理
        realtime_filter = Q(
            deleted=False,
            status__in=['running', 'review'],
            created_at__gte=today_start,
        )
        if scope_group_ids is not None:
            realtime_filter &= Q(group_id__in=scope_group_ids)
        realtime_sessions = ChatSession.objects.filter(realtime_filter).count()

        # today_sessions 已在上面构造 today_point 时计算
        month_sessions = month_qs.count() + sum(ext_month['session_count_by_group'].values())

        month_total_tokens = usage['total_tokens'] + (ta_month_summary.get('total_tokens', 0) or 0)
        month_total_cost = usage['total_cost'] + (ta_month_summary.get('total_cost', 0) or 0)
        per_session_tokens = round(month_total_tokens / month_sessions) if month_sessions else 0

        # 当日峰值并发（从 Redis 读取，由 push_session_stats 任务维护）
        today_peak = _get_peak_sessions(
            role, scope_group_ids, group_name_to_id, self.request)

        # 对话轮数 = SessionFunction 记录数 + 外部上报
        today_dialogue_rounds = today_sf_count + ext_today['total_dialogue_rounds']
        # 月对话轮数：截至昨天缓存 + 今天已有的 today_sf_count，避免子查询全月扫描
        past_sf_cache_key = f'{CACHE_PREFIX}:month_sf_count:{month_start_str}:{today_date_str}:{scope_key}'
        cached_past_sf = cache.get(past_sf_cache_key)
        if cached_past_sf is not None:
            past_sf_count = int(cached_past_sf)
        else:
            if scope_group_ids is None:
                # system_admin 全量：直接按时间范围 COUNT，无需子查询
                past_sf_count = SessionFunction.objects.filter(
                    created_at__gte=month_start, created_at__lt=today_start
                ).count()
            else:
                past_sids = ChatSession.objects.filter(
                    base_filter, created_at__gte=month_start, created_at__lt=today_start
                ).values('session_id')
                past_sf_count = SessionFunction.objects.filter(
                    session_id__in=past_sids
                ).count()
            cache.set(past_sf_cache_key, past_sf_count, timeout=DAILY_CACHE_TTL)
        month_dialogue_rounds = past_sf_count + today_sf_count + ext_month['total_dialogue_rounds']

        # adopted_teams 合并外部 group
        # ext_month_group_ids = set(ext_month['session_count_by_group'].keys())
        ext_month_group_names = set(ExternalSessionReport.objects.filter(
            group_name__in=scope_group_names).values_list('group_name', flat=True))
        adopted_teams_set = set(
            ChatSession.objects.filter(base_filter)
            .values_list('group__name', flat=True).distinct()
        ) | ext_month_group_names
        adopted_teams = len(adopted_teams_set)

        # 过滤已删除的 Agent（不在 DigitalWorker 中的不计入活跃）
        valid_dw_names = set(
            DigitalWorker.objects.filter(is_active=True).values_list('name', flat=True)
        )
        valid_dw_names.add('test-agent平台Agent')
        today_active_dw = today_active_dw & valid_dw_names
        month_active_dw = month_active_dw & valid_dw_names
        
        ticket_qs = SessionRedmineTicket.objects.filter(
            created_at__gte=month_start, session__group_id__in=scope_group_ids)
        distinct_issue = ticket_qs.values("issue_id").distinct().count()

        kpi = {
            'adopted_teams': adopted_teams,
            'total_teams': total_teams,
            'deployed_agents': deployed_agents,
            'new_agents_this_month': new_agents_this_month,
            'today_active_agents': len(today_active_dw),
            'month_active_agents': len(month_active_dw),
            'realtime_sessions': realtime_sessions,
            'today_sessions': today_sessions,
            'month_sessions': month_sessions,
            'month_issues': distinct_issue,
            'today_dialogue_rounds': today_dialogue_rounds,
            'month_dialogue_rounds': month_dialogue_rounds,
            'month_total_tokens': month_total_tokens,
            'month_total_cost': month_total_cost,
            'per_session_tokens': per_session_tokens,
            'per_session_cost': round(month_total_cost / month_sessions, 4) if month_sessions else 0,
            'today_peak_sessions': today_peak,
        }

        # # ===== 2. Token 明细（本月） =====
        # token_usage = {
        #     'total_tokens': month_total_tokens,
        #     'total_cost': month_total_cost,
        #     'total_input_tokens': usage['total_input'],
        #     'total_output_tokens': usage['total_output'],
        #     'per_session_tokens': per_session_tokens,
        #     'by_model': [
        #         {
        #             'model_id': mid,
        #             'total_tokens': info['tokens'],
        #             'input_tokens': info['input'],
        #             'output_tokens': info['output'],
        #             'cost': info['cost'],
        #             'sessions': info['sessions'],
        #         }
        #         for mid, info in sorted(
        #             usage['by_model'].items(), key=lambda x: x[1]['tokens'], reverse=True
        #         )
        #     ],
        # }

        # ===== 3. 趋势 =====

        # ===== 4. Agent Top10 =====
        _excluded_agent_names = {'default', 'unknown'}
        agent_sorted = sorted(
            ((k, v) for k, v in agent_today_stats.items()
             if k not in _excluded_agent_names and (k in valid_dw_names or k == 'test-agent平台Agent')),
            key=lambda x: len(x[1]['session_ids']), reverse=True
        )[:10]

        # display_name
        agent_names_top = [n for n, _ in agent_sorted]
        dw_map = {}
        if agent_names_top:
            dw_map = {
                dw['name']: dw for dw in DigitalWorker.objects.filter(
                    name__in=agent_names_top, is_active=True
                ).values('name', 'display_name', 'category__name')
            }

        # 状态计算（本月 session 状态分布 + 人工干预率）
        usage_by_dw_name = usage.get('by_dw_name', {})

        # 批量查询本月相关 session 状态 + SF 计数（仅 Top10 涉及的 agent）
        top10_related_sids = set()
        for name, _ in agent_sorted:
            top10_related_sids.update(agent_month_map.get(name, set()))

        session_status_map = dict(
            ChatSession.objects.filter(session_id__in=top10_related_sids, deleted=False)
            .values_list('session_id', 'status')
        ) if top10_related_sids else {}

        # 补充外部 session 的 status（不在 ChatSession 中的）
        ext_sids_in_top10 = top10_related_sids - set(session_status_map.keys())
        if ext_sids_in_top10:
            for sid, st in ExternalSessionReport.objects.filter(
                session_id__in=ext_sids_in_top10
            ).values_list('session_id', 'status'):
                session_status_map[sid] = st

        # 补充 test-agent fake sid 的 status（基于 success_count）
        for gid, info in ta_month_by_group.items():
            project_id = (info.get('project_id', '') or '').lower()
            success_count = info.get('success_count', 0) or 0
            failed_count = info.get('failed_count', 0) or 0
            settled_count = success_count + failed_count
            for i in range(settled_count):
                sid = f'test-agent-{project_id}-{i}'
                if sid in top10_related_sids:
                    session_status_map[sid] = 'completed' if i < success_count else 'failed'

        # 人工干预率：SessionFunction 记录数 > 1 的 Session 视为有人工干预
        session_sf_counts = dict(
            SessionFunction.objects.filter(session_id__in=top10_related_sids)
            .values('session_id')
            .annotate(cnt=Count('id'))
            .values_list('session_id', 'cnt')
        ) if top10_related_sids else {}

        # 外部 session：dialogue_rounds > 1 视为有人工干预
        if ext_sids_in_top10:
            for sid, rounds in ExternalSessionReport.objects.filter(
                session_id__in=ext_sids_in_top10
            ).values_list('session_id', 'dialogue_rounds'):
                if rounds and rounds > 1:
                    session_sf_counts[sid] = rounds

        agent_top10 = []
        for agent_name, stats in agent_sorted:
            dw_info = dw_map.get(agent_name, {})
            # 直接用 dw_name 查找 token 数据（by_dw_name 已按本地名聚合）
            a_usage = usage_by_dw_name.get(agent_name, {})
            a_tokens = a_usage.get('tokens', 0)
            a_cost = a_usage.get('cost', 0)
            # sessions 口径：主库 ChatSession 关联数
            a_sessions = len(agent_month_map.get(agent_name, set()))
            # test-agent 数据不在 usage_rows 中，从 ta_month_summary 补充
            if agent_name == 'test-agent平台Agent' and ta_month_summary:
                a_tokens += (ta_month_summary.get('total_tokens', 0) or 0)
                a_cost += (ta_month_summary.get('total_cost', 0) or 0)
                a_sessions += (ta_month_summary.get('total_task_count', 0) or 0)
            per_sess_tokens = round(a_tokens / a_sessions) if a_sessions else 0
            per_sess_cost = round(a_cost / a_sessions, 4) if a_sessions else 0

            agent_sids = agent_month_map.get(agent_name, set())
            agent_month_count = len(agent_sids)
            completed = sum(1 for s in agent_sids if session_status_map.get(s) == 'completed')
            intervened_count = sum(
                1 for s in agent_sids if session_sf_counts.get(s, 0) > 1
            )
            # test-agent 用 API 返回的 success_rate（分母为已结算任务）
            if agent_name == 'test-agent平台Agent' and ta_month_summary:
                total_success = ta_month_summary.get('total_success_count', 0) or 0
                total_settled = total_success + (ta_month_summary.get('total_failed_count', 0) or 0)
                success_rate = round(total_success / total_settled * 100, 1) if total_settled else 0.0
                intervention_rate = 0.0
                status = 'healthy' if success_rate >= 90 else ('warning' if success_rate >= 70 else 'critical')
            else:
                status, success_rate, intervention_rate = _calc_agent_status(
                    agent_month_count, completed, intervened_count
                )

            agent_top10.append({
                'agent_id': agent_name,
                'display_name': dw_info.get('display_name', agent_name),
                'active_projects': len(stats['group_ids']),
                'today_sessions': len(stats['session_ids']),
                'per_session_tokens': per_sess_tokens,
                'per_session_cost': per_sess_cost,
                'status': status,
                'success_rate': success_rate,
                'intervention_rate': intervention_rate,
            })

        # ===== 5. 项目组 Top10（今日 Session 数倒序） =====
        # today_group_session_counts 已在物化今日 Session 时构建

        # 合并外部今日 session 到项目组计数
        for gid, cnt in ext_today['session_count_by_group'].items():
            today_group_session_counts[gid] += cnt

        group_ids_with_sessions = [gid for gid, cnt in today_group_session_counts.items() if cnt > 0]
        group_name_map = dict(
            Group.objects.filter(id__in=group_ids_with_sessions).values_list('id', 'name')
        ) if group_ids_with_sessions else {}

        sorted_groups = sorted(
            today_group_session_counts.items(), key=lambda x: x[1], reverse=True
        )[:10]

        # 合并 test-agent tokens/cost 到项目组（group_month_tokens/cost 已由 _filter_aggregate_usage_with_group 生成）
        for gid, info in ta_month_by_group.items():
            group_month_tokens[gid] += (info.get('total_tokens', 0) or 0)
            group_month_cost[gid] += (info.get('total_cost', 0) or 0)

        group_top10 = []
        for grp_id, sess_count in sorted_groups:
            group_top10.append({
                'group_id': grp_id,
                'group_name': group_name_map.get(grp_id, str(grp_id)),
                'today_sessions': sess_count,
                'today_active_agents': len(group_today_agents.get(grp_id, set())),
                'month_total_tokens': group_month_tokens.get(grp_id, 0),
                'month_total_cost': group_month_cost.get(grp_id, 0),
            })

        _t6 = _time.time()
        # ===== test-agent 扩展指标汇总 =====
        test_agent_summary = ta_month_summary

        logger.info('[Overview._compute] Top10+组装: %.0fms', (_t6 - _t5) * 1000)
        logger.info('[Overview._compute] 总计: %.0fms', (_t6 - _t0) * 1000)

        return {
            'kpi': kpi,
            # 'token_usage': token_usage,
            'daily_trend': daily_trend,
            'agent_top10': agent_top10,
            'group_top10': group_top10,
            'test_agent_summary': test_agent_summary,
            'meta': {
                'role': role,
                'trend_range': trend_range,
                'trend_start': trend_start.strftime('%Y-%m-%d'),
                'trend_end': today_str,
                'month_start': month_start_str,
            },
        }


# ─────────────────────────────────────────────────────────────────────
# 项目组使用情况
# ─────────────────────────────────────────────────────────────────────

def _min_max_normalize(raw_values, score_map):
    """将一组 (key, value) 按 min-max 归一到 [0, 100]，写入 score_map。

    Args:
        raw_values: list of (key, value), value 可能为 None
        score_map: dict, key → normalized_score
    """
    vals = [(k, v) for k, v in raw_values if v is not None]
    if not vals:
        return
    min_v = min(v[1] for v in vals)
    max_v = max(v[1] for v in vals)
    if max_v == min_v:
        for k, _ in vals:
            score_map[k] = 50.0
        return
    for k, v in vals:
        score_map[k] = round((v - min_v) / (max_v - min_v) * 100, 1)


def _classify_quadrant(breadth, depth, breadth_median=1, depth_midline=100):
    """根据广度和深度判定四象限。"""
    if breadth >= breadth_median and depth >= depth_midline:
        return 'benchmark'       # 标杆项目
    elif breadth >= breadth_median:
        return 'shallow'         # 接入后待深化
    elif depth >= depth_midline:
        return 'narrow'          # 重点使用但覆盖不足
    else:
        return 'idle'            # 待运营推进


def _calc_breadth(covered_categories, total_categories, active_agents):
    """计算项目接入广度 = base + bonus（对数压缩加成）。

    满类时 bonus=0，保证 breadth=100 不越界。
    """
    if total_categories == 0:
        return 0
    base = covered_categories / total_categories * 100
    if covered_categories >= total_categories:
        return round(base, 2)
    bonus = (math.log(1 + min(active_agents, BREADTH_MAX_ACTIVE))
             / math.log(1 + BREADTH_MAX_ACTIVE) * BREADTH_BONUS_CAP)
    return round(base + bonus, 2)


def _project_scope_cache_key(role, scope_group_ids, month_str='', request=None):
    """项目组使用情况响应缓存 key。"""
    month_part = month_str if month_str else 'current'
    return f'{PROJECT_CACHE_PREFIX}:resp:{_scope_label(role, scope_group_ids, request)}:{month_part}'


# ─────────────────────────────────────────────────────────────────────
# 部门 QA 人数（外部接口 + 24h 缓存）
# ─────────────────────────────────────────────────────────────────────

def _fetch_dept_qa_info():
    """从 groups_settings.all_qas 配置读取各二级部门（dep3）QA 人数及人员邮箱集合。

    用于：
    1. 统计各部门 QA 总人数
    2. 校验 Session 用户是否真正属于该部门（排除机器人 / 跨部门用户）

    Returns:
        tuple: (dept_qa_count, dept_qa_users)
        - dept_qa_count: {dep3_name: 人数}
        - dept_qa_users: {dep3_name: set(im_email 的 username 部分)}
    """
    dept_qa_count = defaultdict(int)
    dept_qa_users = defaultdict(set)

    rows = get_all_qas().get('data', [])
    for person in rows:
        dep3 = person.get('dep3', '')
        im_account = person.get('im', '')
        if dep3:
            dept_qa_count[dep3] += 1
            if im_account:
                username = im_account.split('@')[0] if '@' in im_account else im_account
                dept_qa_users[dep3].add(username)

    return dict(dept_qa_count), {k: set(v) for k, v in dept_qa_users.items()}


class ProjectUsageView(APIView):
    """项目组使用情况统计接口

    GET /agent/stats/project-usage

    返回：
    - quadrant: 每个项目组的广度/深度/四象限（用于四象限图）
    - group_table: 项目组维度明细表
    - dept_summary: 二级部门聚合视图（仅管理员/部门管理员）

    缓存：整体响应缓存 300s。
    """
    permission_classes = [IsAuthenticated]

    def get(self, request):
        # ===== 权限校验 =====
        role, scope_group_ids = _resolve_data_scope(request)
        if role is None:
            return Response({'error': '无权限访问统计看板，请联系管理员'}, status=403)

        # ===== 月份参数 =====
        month_str = request.query_params.get('month', '')
        if month_str:
            try:
                parts = month_str.split('-')
                y, m = int(parts[0]), int(parts[1])
                if m < 1 or m > 12:
                    raise ValueError
            except (ValueError, IndexError):
                return Response({'error': '月份格式错误，请使用 YYYY-MM 格式'}, status=400)

        # ===== 判断是否历史月份 =====
        shanghai_tz = zoneinfo.ZoneInfo('Asia/Shanghai')
        now_sh = timezone.now().astimezone(shanghai_tz)
        current_month_str = now_sh.strftime('%Y-%m')
        is_history_month = month_str and month_str != current_month_str

        # ===== 全局缓存（全员数据，不按 scope）=====
        month_part = month_str if month_str else 'current'
        global_cache_key = f'{PROJECT_CACHE_PREFIX}:global:{month_part}'
        cached_global = cache.get(global_cache_key)

        if cached_global is not None:
            full_data = json.loads(cached_global)
        else:
            full_data = self._compute(month_str)
            ttl = None if is_history_month else RESPONSE_CACHE_TTL
            cache.set(global_cache_key, json.dumps(full_data, ensure_ascii=False), timeout=ttl)

        # ===== 检查用户项目是否在 full_data 中，缺失则补算 =====
        cached_group_ids = {r['group_id'] for r in full_data.get('group_table', [])}
        missing_ids = [gid for gid in scope_group_ids if gid not in cached_group_ids]
        if missing_ids:
            full_data = self._compute(month_str, only_group_ids=missing_ids)

        # ===== 按用户权限 + 请求参数过滤返回 =====
        data = self._filter_by_scope(full_data, scope_group_ids, request)
        return Response(data)

    @staticmethod
    def _query_period_data(stats,
                           group_sessions, group_session_date,
                           group_agent_sids, group_sf_total, group_sf_sessions):
        """将 query_session_agent_stats 的返回结构累加到传入的字典中（支持多段数据合并）。

        Args:
            stats: query_session_agent_stats(start_dt, end_dt, group_ids) 的返回结构，
                   session/agent 口径全部来自主库 ChatSession
        """
        for gid, cnt in stats['group_sessions'].items():
            group_sessions[gid] += cnt
        for gid, sid_date in stats['group_session_date'].items():
            group_session_date[gid].update(sid_date)

        # SF 查询（对话轮数）— 用显式 IN + DB 聚合替代子查询逐行遍历
        sid_to_group = stats['sid_to_group']
        if sid_to_group:
            CHUNK = 5000
            sids_list = list(sid_to_group.keys())
            for i in range(0, len(sids_list), CHUNK):
                chunk = sids_list[i:i + CHUNK]
                for sid, cnt in (
                    SessionFunction.objects.filter(session_id__in=chunk)
                    .values('session_id')
                    .annotate(cnt=Count('id'))
                    .values_list('session_id', 'cnt')
                ):
                    gid = sid_to_group.get(sid)
                    if not gid:
                        continue
                    group_sf_total[gid] += cnt
                    group_sf_sessions[gid].add(sid)

        # 每组每 Agent 的活跃日期集合
        for gid, agents in stats['group_agent_dates'].items():
            for name, dates in agents.items():
                group_agent_sids[gid][name].update(dates)

    def _compute(self, month_str, only_group_ids=None):
        """核心计算逻辑。

        Args:
            only_group_ids: 仅计算指定 group_id 列表，为 None 时按 group_deps 全量计算
        """
        # import time as _time
        # _t0 = _time.time()
        shanghai_tz = zoneinfo.ZoneInfo('Asia/Shanghai')

        # ===== 解析月份 → 周期起止 =====
        if month_str:
            y, m = month_str.split('-')
            y, m = int(y), int(m)
            period_start = datetime(y, m, 1, tzinfo=shanghai_tz)
            last_day = calendar.monthrange(y, m)[1]
            period_end = datetime(y, m, last_day, 23, 59, 59, tzinfo=shanghai_tz)
        else:
            now_sh = timezone.now().astimezone(shanghai_tz)
            period_start = now_sh.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
            last_day = calendar.monthrange(now_sh.year, now_sh.month)[1]
            period_end = now_sh.replace(day=last_day, hour=23, minute=59, second=59, microsecond=0)

        # period_days: 用于日均计算，当月取已过天数，历史月取整月天数
        now_sh = timezone.now().astimezone(shanghai_tz)
        if period_end.date() >= now_sh.date():
            # 当月（或未来月）：已过天数 = today - period_start + 1
            period_days = (now_sh.date() - period_start.date()).days + 1
        else:
            # 历史月：整月天数
            period_days = (period_end.date() - period_start.date()).days + 1
        period_start_str = period_start.strftime('%Y-%m-%d')
        period_end_str = period_end.strftime('%Y-%m-%d')
        month_label = month_str or period_start.strftime('%Y-%m')

        # 请求级：group_name → group_id 映射
        group_name_to_id = _build_group_name_to_id()

        # ===== 确定要统计的项目组 =====
        excluded_ids = _get_excluded_group_ids()
        if only_group_ids:
            base_filter = Q(id__in=only_group_ids)
        else:
            base_filter = Q(name__in=list(group_deps.keys()))
        all_groups = list(
            Group.objects.filter(base_filter)
            .exclude(id__in=excluded_ids)
            .values('id', 'name', 'department')
        )
        group_id_set = {g['id'] for g in all_groups}
        if not group_id_set:
            return {
                'quadrant': [],
                'group_table': [],
                'dept_summary': [],
                'meta': {'period': month_label},
            }

        # ===== 周期内 Session + SF 数据（当月按日拆分缓存） =====
        today_start = _today_start()
        is_current_month = period_end.date() >= now_sh.date()

        scope_key = 'all'  # 计算阶段全员，cache key 统一

        group_sessions = defaultdict(int)
        group_session_date = defaultdict(dict)
        group_agent_sids = defaultdict(lambda: defaultdict(set))
        group_sf_total = defaultdict(int)
        group_sf_sessions = defaultdict(set)

        if is_current_month and period_start < today_start:
            # ── 当月：截至昨天缓存 + 今天实时 ──
            past_cache_key = f'{PROJECT_CACHE_PREFIX}:period_data:{month_label}:{today_start.strftime("%Y-%m-%d")}:{scope_key}'
            cached_past = cache.get(past_cache_key)

            if cached_past is not None:
                past = json.loads(cached_past)
                group_sessions = defaultdict(int, {int(k): v for k, v in past['group_sessions'].items()})
                group_session_date = defaultdict(dict, {int(k): v for k, v in past['group_session_date'].items()})
                group_sf_total = defaultdict(int, {int(k): v for k, v in past['group_sf_total'].items()})
                group_sf_sessions = defaultdict(set, {int(k): set(v) for k, v in past['group_sf_sessions'].items()})
                for gid_str, agents in past.get('group_agent_sids', {}).items():
                    for name, sids in agents.items():
                        group_agent_sids[int(gid_str)][name] = set(sids)
            else:
                # 查截至昨天的数据（主库 ChatSession 一次扫描）
                past_stats = query_session_agent_stats(
                    period_start, today_start, group_id_set)
                self._query_period_data(
                    past_stats,
                    group_sessions, group_session_date,
                    group_agent_sids, group_sf_total, group_sf_sessions,
                )
                cache.set(past_cache_key, json.dumps({
                    'group_sessions': dict(group_sessions),
                    'group_session_date': {str(k): v for k, v in group_session_date.items()},
                    'group_sf_total': dict(group_sf_total),
                    'group_sf_sessions': {str(k): list(v) for k, v in group_sf_sessions.items()},
                    'group_agent_sids': {
                        str(gid): {name: list(sids) for name, sids in agents.items()}
                        for gid, agents in group_agent_sids.items()
                    },
                }, ensure_ascii=False), timeout=DAILY_CACHE_TTL)

            # 查今天的增量并合并
            today_stats = query_session_agent_stats(
                today_start, today_start + timedelta(days=1), group_id_set)
            self._query_period_data(
                today_stats,
                group_sessions, group_session_date,
                group_agent_sids, group_sf_total, group_sf_sessions,
            )
        else:
            # ── 历史月 或 当月首日：直接全量查 ──
            y, m = period_start.year, period_start.month
            period_end_exclusive = (
                datetime(y, m, calendar.monthrange(y, m)[1], tzinfo=shanghai_tz)
                + timedelta(days=1)
            )
            full_stats = query_session_agent_stats(
                period_start, period_end_exclusive, group_id_set)
            self._query_period_data(
                full_stats,
                group_sessions, group_session_date,
                group_agent_sids, group_sf_total, group_sf_sessions,
            )

        # 确保 period_sessions_qs 可用于后续查询（QA 渗透率等）
        period_sessions_qs = ChatSession.objects.filter(
            deleted=False, group_id__in=group_id_set,
            created_at__gte=period_start, created_at__lte=period_end,
        )

        # ===== 合并外部 Session 上报数据 =====
        group_name_to_id_local = {g['name']: g['id'] for g in all_groups}
        ext_period = _query_external_session_data(period_start, period_end, None, group_name_to_id_local)
        # ===== 合并 test-agent 数据到 ext_period =====
        # 当月 end_date 用今天（与 overview 一致），历史月用月末
        ta_end_str = now_sh.strftime('%Y-%m-%d') if is_current_month else period_end_str
        ta_period_ext, ta_period_by_group, _ = fetch_test_agent_stats(period_start_str, ta_end_str, None, group_name_to_id_local)
        _merge_ext_data(ext_period, ta_period_ext)
        for gid, cnt in ext_period['session_count_by_group'].items():
            group_sessions[gid] += cnt
        for gid, rounds in ext_period['dialogue_rounds_by_group'].items():
            group_sf_total[gid] += rounds
        for gid, agent_sids in ext_period['agent_sids_by_group'].items():
            for aname, sids in agent_sids.items():
                group_sf_sessions[gid].update(sids)
        for gid, date_sids in ext_period['sessions_by_date_group'].items():
            for d, sids in date_sids.items():
                for sid in sids:
                    group_session_date[gid][sid] = d
        for gid, agent_sids in ext_period['agent_sids_by_group'].items():
            for aname, sids in agent_sids.items():
                # 转为日期存储
                for sid in sids:
                    d = group_session_date[gid].get(sid)
                    if d:
                        group_agent_sids[gid][aname].add(d)
                # 外部 session 已自带 dialogue_rounds，标记为有轮数记录，避免被补 1
                group_sf_sessions[gid].update(sids)

        # ===== 批量：已部署 Agent 数（当前，不限周期）=====
        # _t1 = _time.time()
        # logger.info('[ProjectUsage._compute] Session+SF: %.0fms', (_t1 - _t0) * 1000)
        group_deployed = dict(
            DigitalWorker.objects.filter(is_active=True, group_id__in=group_id_set)
            .values('group_id')
            .annotate(cnt=Count('id'))
            .values_list('group_id', 'cnt')
        )

        # 当前部署的 Agent name → group_id 映射
        group_dw_names = defaultdict(list)
        for dw_name, gid in DigitalWorker.objects.filter(
            is_active=True, group_id__in=group_id_set
        ).values_list('name', 'group_id'):
            group_dw_names[gid].append(dw_name)

        # 活跃 Agent 数 per group（周期内，产生过 ≥1 个 Session 的 Agent 类型）
        # 过滤已删除的 Agent（不在 DigitalWorker 中的不计入活跃）
        valid_dw_names_project = set(
            DigitalWorker.objects.filter(is_active=True).values_list('name', flat=True)
        )
        valid_dw_names_project.add('test-agent平台Agent')
        for gid in list(group_agent_sids.keys()):
            group_agent_sids[gid] = {
                name: dates for name, dates in group_agent_sids[gid].items()
                if name in valid_dw_names_project
            }

        group_active_agents_period = {
            gid: len(agents) for gid, agents in group_agent_sids.items()
        }

        # 每个 agent 的活跃天数 per group（周期内）
        # group_agent_sids 中的值为 date_str 集合
        agent_active_dates = defaultdict(lambda: defaultdict(set))
        for gid, agents in group_agent_sids.items():
            for agent_name, dates in agents.items():
                agent_active_dates[gid][agent_name].update(dates)

        # ===== 批量：Token 消耗（周期内，daily 覆盖段 + log 段，与 overview 口径一致）=====
        # _t2 = _time.time()
        # logger.info('[ProjectUsage._compute] 已部署Agent: %.0fms', (_t2 - _t1) * 1000)
        all_group_names = [g['name'] for g in all_groups]
        token_end_str = now_sh.strftime('%Y-%m-%d') if is_current_month else period_end_str
        usage_rows = query_token_usage(period_start_str, token_end_str, all_group_names)
        usage = _aggregate_usage_rows(usage_rows)
        usage_by_dw_name = usage.get('by_dw_name', {})

        # 每个 group 的 token 成本（周期内）— 直接按 project(group_name) 聚合
        group_tokens = defaultdict(int)
        group_cost = defaultdict(float)
        group_name_to_id_local = {g['name']: g['id'] for g in all_groups}
        for row in usage_rows:
            gid = group_name_to_id_local.get(row.get('project', ''))
            if gid:
                group_tokens[gid] += (row.get('total_tokens', 0) or 0)
                group_cost[gid] += (row.get('cost', 0) or 0)
        # 合并 test-agent tokens/cost 到项目组
        for gid, info in ta_period_by_group.items():
            group_tokens[gid] += (info.get('total_tokens', 0) or 0)
            group_cost[gid] += (info.get('total_cost', 0) or 0)

        # ===== QA 人数（从 group_deps 三级部门 → all_qas dep4 计数）=====
        dep4_qa_count = defaultdict(int)
        for person in get_all_qas().get('data', []):
            dep4 = person.get('dep4', '')
            if dep4:
                dep4_qa_count[dep4] += 1

        group_qa_count = {}
        for g in all_groups:
            gid = g['id']
            gname = g['name']
            dep3 = group_deps.get(gname, {}).get('三级部门', '')
            group_qa_count[gid] = dep4_qa_count.get(dep3, 0)

        # _t3 = _time.time()
        # logger.info('[ProjectUsage._compute] Token: %.0fms', (_t3 - _t2) * 1000)

        group_sess_count = {g['id']: group_sessions.get(g['id'], 0) for g in all_groups}

        # ===== 每项目 Issues 数（周期内去重工单号）=====
        group_issues = defaultdict(int)
        issue_rows = SessionRedmineTicket.objects.filter(
            created_at__gte=period_start, created_at__lte=period_end,
            session__group_id__in=group_id_set,
        ).values_list('session__group_id', 'issue_id').distinct()
        for gid, _issue in issue_rows:
            group_issues[gid] += 1

        # ===== 广度（Breadth）=====
        # 广度 = 该项目有活跃 agent 所属的 DigitalWorkerCategory 去重数量
        all_active_names = set()
        for agents in group_agent_sids.values():
            all_active_names.update(agents.keys())
        agent_name_to_category = dict(
            DigitalWorker.objects.filter(
                name__in=all_active_names, is_active=True, category__isnull=False
            ).values_list('name', 'category_id')
        )
        # test-agent 不在 DigitalWorker 表中，手动补充分类为"测试执行"
        if 'test-agent平台Agent' in all_active_names and 'test-agent平台Agent' not in agent_name_to_category:
            test_exec_cat = DigitalWorkerCategory.objects.filter(name='测试执行', is_active=True).first()
            if test_exec_cat:
                agent_name_to_category['test-agent平台Agent'] = test_exec_cat.id
        total_categories = DigitalWorkerCategory.objects.filter(
            is_active=True).count()
        group_breadth = {}
        group_covered_categories = {}
        for g in all_groups:
            gid = g['id']
            active_names = set(group_agent_sids.get(gid, {}).keys())
            categories = {agent_name_to_category[n] for n in active_names if n in agent_name_to_category}
            covered = len(categories)
            group_covered_categories[gid] = covered
            active_agents_count = group_active_agents_period.get(gid, 0)
            group_breadth[gid] = _calc_breadth(covered, total_categories, active_agents_count)

        # ===== 深度（Depth）=====
        # 深度 = 人均月 Session 数 = sessions / qa_count
        group_depth = {}
        for g in all_groups:
            gid = g['id']
            qa = group_qa_count.get(gid, 0)
            sess = group_sess_count[gid]
            group_depth[gid] = round(sess / qa, 1) if qa else 0

        # ===== 四象限中间线（从 CustomSettings 取，无则用默认值）=====
        quadrant_settings = {}
        raw = CustomSettings.objects.filter(
            set_type='StatsQuadrant').values_list('settings', flat=True).first()
        if raw:
            try:
                quadrant_settings = json.loads(raw)
            except (json.JSONDecodeError, TypeError):
                pass
        breadth_midline = quadrant_settings.get('breadth_midline', 37.5)
        depth_midline = quadrant_settings.get('depth_midline', 100)

        # ===== 组装 group_table =====
        group_name_map = {g['id']: g['name'] for g in all_groups}
        group_dept_map = {g['id']: g['department'] or '' for g in all_groups}

        group_table = []
        for g in all_groups:
            gid = g['id']
            sess = group_sess_count[gid]
            act = group_active_agents_period.get(gid, 0)
            dep = group_deployed.get(gid, 0)
            tokens = group_tokens.get(gid, 0)
            cost = group_cost.get(gid, 0)
            per_sess = round(tokens / sess) if sess else 0
            per_sess_cost = round(cost / sess, 4) if sess else 0
            daily_avg = round(sess / period_days, 1) if period_days else 0
            sf_total = group_sf_total.get(gid, 0)
            # 没有 SF 记录的 Session 默认补 1 轮
            no_sf_count = sess - len(group_sf_sessions.get(gid, set()))
            avg_turns = round((sf_total + no_sf_count) / sess, 1) if sess else 0
            breadth = group_breadth[gid]
            depth = group_depth[gid]
            issues = group_issues.get(gid, 0)

            group_table.append({
                'group_id': gid,
                'group_name': group_name_map.get(gid, ''),
                'department': group_dept_map.get(gid, ''),
                'sessions': sess,
                'daily_avg_sessions': daily_avg,
                'avg_turns': avg_turns,
                'total_turns': sf_total,
                'active_agents': act,
                'deployed_agents': dep,
                'total_tokens': tokens,
                'total_cost': cost,
                'per_session_tokens': per_sess,
                'per_session_cost': per_sess_cost,
                'breadth': breadth,
                'breadth_detail': f"{group_covered_categories[gid]}/{total_categories} 类 + 活跃 {act} agent",
                'depth': depth,
                'quadrant': _classify_quadrant(breadth, depth, breadth_midline, depth_midline),
                'issues': issues,
            })

        # 按 sessions 降序
        group_table.sort(key=lambda x: x['sessions'], reverse=True)

        # ===== test-agent 扩展指标透传 =====
        for row in group_table:
            ta_data = ta_period_by_group.get(row['group_id'])
            if ta_data:
                row['test_agent'] = ta_data

        # ===== dept_summary（使用 dep_groups 计算部门渗透率）=====
        # 构建 group name → (gid, sessions, tokens, active_agents, deployed) 查找
        group_stats_by_name = {}
        for r in group_table:
            group_stats_by_name[r['group_name']] = {
                'gid': r['group_id'],
                'sessions': r['sessions'],
                'tokens': r['total_tokens'],
                'cost': r['total_cost'],
                'active_agents': r['active_agents'],
                'deployed_agents': r['deployed_agents'],
                'issues': r['issues'],
            }

        # 获取各二级部门 QA 总人数及人员名单（外部接口，24h 缓存）
        dept_qa_count, dept_qa_users = _fetch_dept_qa_info()

        # 统计各部门在周期内有 Session 的独立用户数（QA 渗透率分子）
        # 先构建 dep_groups 中部门名 → group_id 列表映射
        dept_group_ids = defaultdict(list)
        local_name_to_id = {g['name']: g['id'] for g in all_groups}
        for dept_name, codes in dep_groups.items():
            for code in codes:
                gid = local_name_to_id.get(code)
                if gid:
                    dept_group_ids[dept_name].append(gid)

        # 查询周期内各部门有 Session 的独立用户（仅统计属于该部门的真实 QA 人员）
        dept_active_users = defaultdict(set)
        if dept_group_ids:
            all_dept_gids = set()
            for gids in dept_group_ids.values():
                all_dept_gids.update(gids)
            # 查当前周期的用户
            user_sessions = period_sessions_qs.filter(
                group_id__in=all_dept_gids
            ).values_list('group_id', 'user__username').distinct()
            gid_to_dept = {}
            for dept_name, gids in dept_group_ids.items():
                for gid in gids:
                    gid_to_dept[gid] = dept_name
            for gid, username in user_sessions:
                if username:
                    dept = gid_to_dept.get(gid)
                    if not dept:
                        continue
                    # 校验：只统计属于该部门的 QA 人员（排除机器人 / 跨部门用户）
                    dept_members = dept_qa_users.get(dept, set())
                    if username in dept_members:
                        dept_active_users[dept].add(username)

        # 合并外部 user_email 到 QA 渗透率统计
        gid_to_dept_ext = {}
        for dept_name, gids in dept_group_ids.items():
            for gid in gids:
                gid_to_dept_ext[gid] = dept_name
        for gid, emails in ext_period['user_emails_by_group'].items():
            dept = gid_to_dept_ext.get(gid)
            if not dept:
                continue
            dept_members = dept_qa_users.get(dept, set())
            for email in emails:
                username = email.split('@')[0] if '@' in email else email
                if username in dept_members:
                    dept_active_users[dept].add(username)

        # 当前实时活跃 Agent 数按部门汇总
        dept_realtime_agents = _get_dept_realtime_active_agents(
            None, group_id_set, dept_group_ids
        )

        dept_summary = []
        # _t4 = _time.time()
        # logger.info('[ProjectUsage._compute] QA+渗透率: %.0fms', (_t4 - _t3) * 1000)
        for dept_name, codes in dep_groups.items():
            total_groups = len(codes)
            adopted = 0
            dept_sessions = 0
            dept_tokens = 0
            dept_cost = 0
            dept_active_agents = 0
            dept_deployed = 0
            dept_issues = 0

            for code in codes:
                stats = group_stats_by_name.get(code)
                if stats:
                    if stats['sessions'] > 0:
                        adopted += 1
                    dept_sessions += stats['sessions']
                    dept_tokens += stats['tokens']
                    dept_cost += stats['cost']
                    dept_active_agents += stats['active_agents']
                    dept_deployed += stats['deployed_agents']
                    dept_issues += stats['issues']

            qa_total = dept_qa_count.get(dept_name, 0)
            qa_used = len(dept_active_users.get(dept_name, set()))

            dept_summary.append({
                'department': dept_name,
                'group_count': adopted,
                'total_groups': total_groups,
                'group_penetration': round(adopted / total_groups * 100, 1) if total_groups else 0,
                'total_sessions': dept_sessions,
                'daily_avg_sessions': round(dept_sessions / period_days, 1) if period_days else 0,
                'realtime_active_agents': len(dept_realtime_agents.get(dept_name, set())),
                'total_tokens': dept_tokens,
                'total_cost': dept_cost,
                'active_agents': dept_active_agents,
                'deployed_agents': dept_deployed,
                'total_issues': dept_issues,
                'qa_total': qa_total,
                'qa_used': qa_used,
                'qa_penetration': round(qa_used / qa_total * 100, 1) if qa_total else 0,
            })

        # 按 total_sessions 降序
        dept_summary.sort(key=lambda x: x['total_sessions'], reverse=True)

        # _t5 = _time.time()
        # logger.info('[ProjectUsage._compute] 部门汇总+象限: %.0fms', (_t5 - _t4) * 1000)
        # logger.info('[ProjectUsage._compute] 总计: %.0fms', (_t5 - _t0) * 1000)

        return {
            'group_table': group_table,
            'dept_summary': dept_summary,
            'meta': {
                'period': month_label,
                'period_start': period_start_str,
                'period_end': period_end_str,
                'period_days': period_days,
                'breadth_midline': breadth_midline,
                'depth_midline': depth_midline,
            },
        }

    # @staticmethod
    # def _refresh_realtime(data: dict, scope_group_ids):
    #     """缓存命中时仅刷新实时活跃 Agent 数（dept_summary 中）。

    #     其余数据（sessions/tokens/quadrant 等）由缓存 TTL 300s 控制更新。
    #     """
    #     dept_summary = data.get('dept_summary', [])
    #     if not dept_summary:
    #         return

    #     # 从 group_table 重建 dept → group_ids 映射
    #     dept_group_ids_map = defaultdict(list)
    #     group_name_to_id_local = {}
    #     for row in data.get('group_table', []):
    #         gid = row.get('group_id')
    #         gname = row.get('group_name', '')
    #         if gid and gname:
    #             group_name_to_id_local[gname] = gid
    #     for dept_name, codes in dep_groups.items():
    #         for code in codes:
    #             gid = group_name_to_id_local.get(code)
    #             if gid:
    #                 dept_group_ids_map[dept_name].append(gid)

    #     all_dept_gids = set()
    #     for gids in dept_group_ids_map.values():
    #         all_dept_gids.update(gids)

    #     dept_realtime_agents = _get_dept_realtime_active_agents(
    #         scope_group_ids, all_dept_gids, dept_group_ids_map
    #     )

    #     for row in dept_summary:
    #         dept = row.get('department', '')
    #         row['realtime_active_agents'] = len(dept_realtime_agents.get(dept, set()))

    @staticmethod
    def _filter_by_scope(full_data, scope_group_ids, request):
        """从全员计算结果中按用户权限过滤 group_table / quadrant / dept_summary。"""
        group_table = full_data.get('group_table', [])
        dept_summary = full_data.get('dept_summary', [])
        meta = full_data.get('meta', {})

        # scope 过滤 group_table
        if scope_group_ids is not None:
            scope_set = set(scope_group_ids)
            group_table = [r for r in group_table if r['group_id'] in scope_set and r['sessions'] > 0]
        
        # quadrant 从过滤后的 group_table 生成
        quadrant = [
            {
                'group_id': r['group_id'],
                'group_name': r['group_name'],
                'department': r['department'],
                'breadth': r['breadth'],
                'breadth_detail': r['breadth_detail'],
                'active_agents': r['active_agents'],
                'depth': r['depth'],
                'quadrant': r['quadrant'],
            }
            for r in group_table
        ]

        # scope 过滤 dept_summary
        if scope_group_ids is not None:
            # 从 group_table 全集反查当前 scope 涉及的部门
            all_group_table = full_data.get('group_table', [])
            scope_depts = {r['department'] for r in all_group_table
                          if r['group_id'] in scope_set and r['department']}
            dept_summary = [d for d in dept_summary if d['department'] in scope_depts]

        # ===== 汇总指标（当前筛选范围内，从 group_table 汇总） =====
        total_sessions = sum(r['sessions'] for r in group_table)
        total_tokens = sum(r['total_tokens'] for r in group_table)
        total_cost = sum(r['total_cost'] for r in group_table)
        total_turns = sum(r['total_turns'] for r in group_table)
        total_issues = sum(r['issues'] for r in group_table)
        per_session_tokens = round(total_tokens / total_sessions) if total_sessions else 0
        per_session_cost = round(total_cost / total_sessions, 4) if total_sessions else 0

        summary = {
            'total_sessions': total_sessions,
            'total_tokens': total_tokens,
            'total_cost': round(total_cost, 2),
            'per_session_tokens': per_session_tokens,
            'per_session_cost': per_session_cost,
            'total_turns': total_turns,
            'total_issues': total_issues,
        }

        return {
            'summary': summary,
            'quadrant': quadrant,
            'group_table': group_table,
            'dept_summary': dept_summary,
            'meta': meta,
        }
