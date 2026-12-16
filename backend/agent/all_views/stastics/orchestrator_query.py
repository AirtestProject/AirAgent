"""统计口径跨库查询工具函数。

本模块同时承载两类查询：
- 主库 session/agent 口径：query_session_agent_stats 查 default 库 ChatSession
  （agent_names + created_at），产出统计看板全部 session/agent 派生结构。
  本函数查 default 库，放此模块只为收敛统计口径。
- 编排库 token 口径：query_token_usage 按 token_usage_daily 的 max(date) 边界
  自动切分——过去日期走 token_usage_daily（T+1 聚合，不含当天），daily 尚未
  覆盖的近期日期走 token_usage_log，两段区间不重叠。

编排库表中 agent_id 格式为 '{归属group_name}-{agent_name}'，按第一个 '-' 分割
去前缀得到 agent_name；project 字段表示哪个项目组使用了此 agent（对应本仓库
的 group_name）。
"""

import logging
import time
import zoneinfo
from collections import defaultdict
from datetime import datetime, timedelta

from django.db import connections

from agent.models import ChatSession

logger = logging.getLogger(__name__)

SHANGHAI_TZ = zoneinfo.ZoneInfo('Asia/Shanghai')

# _query_daily_max_date 探测结果的进程内缓存
_DAILY_MAX_DATE_TTL = 300
_NOT_CACHED = object()
_daily_max_date_cache = {'value': _NOT_CACHED, 'ts': 0.0}


def query_session_agent_stats(start_dt, end_dt, group_ids=None):
    """查 default 库 ChatSession，一次扫描产出统计看板全部 session/agent 派生结构。

    注意：本函数查 default 库 ChatSession，放此模块只为收敛统计口径。

    过滤条件：deleted=False + created_at ∈ [start_dt, end_dt) + group_id 范围。
    agent_names 为空的会话不计入任何 Agent 维度结构，但计入会话数类结构
    （session_by_date / sid_to_group / group_sessions 等），与趋势口径一致。
    本函数不过滤 default / unknown / 已删除 DigitalWorker，由 view 层处理。

    Args:
        start_dt: datetime - 开始时间（含），aware
        end_dt: datetime - 结束时间（不含），aware
        group_ids: list[int] | None - 权限范围 group_id，None 表示全量

    Returns:
        dict:
        - session_by_date: {date_str: int}                    每日会话数（趋势）
        - sid_to_group: {session_id: group_id}
        - sid_to_date: {session_id: date_str}
        - group_sessions: {group_id: int}                     每组会话数
        - group_session_date: {group_id: {session_id: date_str}}
        - agent_sessions: {agent_name: set(session_id)}       sessions / calls 口径
        - agent_groups: {agent_name: set(group_id)}           active_projects 口径
        - agent_dates: {agent_name: set(date_str)}            活跃天数
        - date_agents: {date_str: set(agent_name)}            每日活跃 Agent（趋势）
        - group_agent_dates: {group_id: {agent_name: set(date_str)}}  每组每 Agent 活跃日期
    """
    qs = ChatSession.objects.filter(
        deleted=False,
        created_at__gte=start_dt,
        created_at__lt=end_dt,
    )
    if group_ids is not None:
        qs = qs.filter(group_id__in=group_ids)

    session_by_date = defaultdict(int)
    sid_to_group = {}
    sid_to_date = {}
    group_sessions = defaultdict(int)
    group_session_date = defaultdict(dict)
    agent_sessions = defaultdict(set)
    agent_groups = defaultdict(set)
    agent_dates = defaultdict(set)
    date_agents = defaultdict(set)
    group_agent_dates = defaultdict(lambda: defaultdict(set))

    for sid, gid, created_at, agent_names in qs.values_list(
            'session_id', 'group_id', 'created_at', 'agent_names'):
        sid_to_group[sid] = gid
        group_sessions[gid] += 1
        if not created_at:
            continue
        # 日期用 SHANGHAI_TZ 在 Python 侧转换，避免 DB TruncDate 开销
        d = created_at.astimezone(SHANGHAI_TZ).strftime('%Y-%m-%d')
        session_by_date[d] += 1
        sid_to_date[sid] = d
        group_session_date[gid][sid] = d
        for name in (agent_names or []):
            if not name:
                continue
            agent_sessions[name].add(sid)
            agent_groups[name].add(gid)
            agent_dates[name].add(d)
            date_agents[d].add(name)
            group_agent_dates[gid][name].add(d)

    return {
        'session_by_date': dict(session_by_date),
        'sid_to_group': sid_to_group,
        'sid_to_date': sid_to_date,
        'group_sessions': dict(group_sessions),
        'group_session_date': {k: dict(v) for k, v in group_session_date.items()},
        'agent_sessions': {k: set(v) for k, v in agent_sessions.items()},
        'agent_groups': {k: set(v) for k, v in agent_groups.items()},
        'agent_dates': {k: set(v) for k, v in agent_dates.items()},
        'date_agents': {k: set(v) for k, v in date_agents.items()},
        'group_agent_dates': {
            gid: {name: set(dates) for name, dates in agents.items()}
            for gid, agents in group_agent_dates.items()
        },
    }


def _query_daily_max_date():
    """探测 token_usage_daily 的 max(date)（daily 聚合覆盖边界）。

    daily 为 T+1 聚合、不含当天；聚合任务延迟时 max(date) 自动前移，
    log 窗口随之扩大兜住缺口。结果进程内缓存 300s。

    Returns:
        str | None - 'YYYY-MM-DD'；表为空（无有效 project 行）时返回 None
    """
    now = time.monotonic()
    cached = _daily_max_date_cache['value']
    if cached is not _NOT_CACHED and now - _daily_max_date_cache['ts'] < _DAILY_MAX_DATE_TTL:
        return cached

    with connections['orchestrator'].cursor() as cursor:
        cursor.execute(
            "SELECT max(date) FROM token_usage_daily "
            "WHERE project IS NOT NULL AND project != ''"
        )
        max_date = cursor.fetchone()[0]

    result = str(max_date) if max_date is not None else None
    _daily_max_date_cache['value'] = result
    _daily_max_date_cache['ts'] = now
    return result


def query_token_usage_daily(starting_date, ending_date, project_names=None):
    """从 token_usage_daily 查询 token 聚合数据（T+1 聚合，不含当天）。

    Args:
        starting_date: str - 开始日期 'YYYY-MM-DD'（含）
        ending_date: str - 结束日期 'YYYY-MM-DD'（含）
        project_names: list[str] | None - 限定的 project 列表（group_name），None 表示全量

    Returns:
        list[dict] - 兼容 _aggregate_usage_rows 输入格式，含 project 字段
    """
    sql = """
        SELECT date, agent_id, model_id, session_count,
               input_tokens, output_tokens, total_tokens, cost, project
        FROM token_usage_daily
        WHERE date >= %s AND date <= %s
          AND project IS NOT NULL AND project != ''
    """
    params = [starting_date, ending_date]

    if project_names:
        placeholders = ','.join(['%s'] * len(project_names))
        sql += f' AND project IN ({placeholders})'
        params.extend(project_names)

    rows = []
    with connections['orchestrator'].cursor() as cursor:
        cursor.execute(sql, params)
        columns = [col[0] for col in cursor.description]
        for row in cursor.fetchall():
            row_dict = dict(zip(columns, row))
            if row_dict.get('date'):
                row_dict['date'] = str(row_dict['date'])
            rows.append(row_dict)

    return rows


def query_token_usage_log_realtime(start_date, end_date, project_names=None):
    """从 token_usage_log 查询日期区间的实时 token 数据（daily 尚未覆盖部分）。

    每行 session_count=0：一行代表一次 LLM 请求而非一个会话。
    返回格式兼容 _aggregate_usage_rows。

    Args:
        start_date: str - 开始日期 'YYYY-MM-DD'（含）
        end_date: str - 结束日期 'YYYY-MM-DD'（含）
        project_names: list[str] | None - 限定的 project 列表

    Returns:
        list[dict]
    """
    sql = """
        SELECT agent_id, model_id,
               (created_at AT TIME ZONE 'Asia/Shanghai')::date AS d,
               input_tokens, output_tokens, total_tokens, cost, project
        FROM token_usage_log
        WHERE created_at >= %s AND created_at < %s
          AND scope = 'remote_worker'
          AND project IS NOT NULL AND project != ''
    """
    end_exclusive = (
        datetime.strptime(end_date, '%Y-%m-%d') + timedelta(days=1)
    ).strftime('%Y-%m-%d')
    params = [f'{start_date}T00:00:00+08:00', f'{end_exclusive}T00:00:00+08:00']

    if project_names:
        placeholders = ','.join(['%s'] * len(project_names))
        sql += f' AND project IN ({placeholders})'
        params.extend(project_names)

    rows = []
    with connections['orchestrator'].cursor() as cursor:
        cursor.execute(sql, params)
        for agent_id, model_id, d, inp, out, total, cost, project in cursor.fetchall():
            rows.append({
                'date': str(d),
                'agent_id': agent_id,
                'model_id': model_id,
                'input_tokens': inp,
                'output_tokens': out,
                'total_tokens': total,
                'cost': cost,
                'project': project,
                'session_count': 0,
            })

    return rows


def query_token_usage(start_date, end_date, project_names=None):
    """按 daily 覆盖边界切分窗口的 token 查询。

    过去日期走 token_usage_daily（T+1 聚合），daily 尚未覆盖的近期日期走
    token_usage_log，两段区间不重叠、不重复计数：

    - daily_end = min(end_date, max(date))
    - daily 段: [start_date, daily_end]
    - log 段:   [max(start_date, daily_end + 1天), end_date]

    边界：start_date > max_date（全走 log）；end_date <= max_date（全走 daily，
    不查 log）；daily 为空表（全走 log）。

    Args:
        start_date: str - 开始日期 'YYYY-MM-DD'（含）
        end_date: str - 结束日期 'YYYY-MM-DD'（含）
        project_names: list[str] | None - 限定的 project 列表（group_name）

    Returns:
        list[dict] - 兼容 _aggregate_usage_rows 输入格式，含 project 字段
    """
    rows = []
    max_date = _query_daily_max_date()

    daily_end = min(end_date, max_date) if max_date else None
    if daily_end and start_date <= daily_end:
        rows.extend(query_token_usage_daily(start_date, daily_end, project_names))

    if max_date:
        log_start = max(
            start_date,
            (datetime.strptime(max_date, '%Y-%m-%d') + timedelta(days=1)).strftime('%Y-%m-%d'),
        )
    else:
        log_start = start_date
    if log_start <= end_date:
        rows.extend(query_token_usage_log_realtime(log_start, end_date, project_names))

    return rows
