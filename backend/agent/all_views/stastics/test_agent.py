# -*- coding: utf-8 -*-
import json
import logging
from collections import defaultdict

import httpx
from django.core.cache import cache
from aiplatform import settings
from api.models import Group

logger = logging.getLogger(__name__)

TEST_AGENT_API_URL = f"{getattr(settings, 'TEST_AGENT_BASE_URL', '')}/api/analytics/projects"
TEST_AGENT_OVERVIEW_URL = f"{getattr(settings, 'TEST_AGENT_BASE_URL', '')}/api/analytics/overview"
TEST_AGENT_CACHE_PREFIX = 'stats:test_agent'
TEST_AGENT_TOKEN = getattr(settings, 'TEST_AGENT_TOKEN', '')
TEST_AGENT_CACHE_TTL = 1800  # 30 分钟
HEADERS  = {"Authorization": f"Bearer {TEST_AGENT_TOKEN}"}


def _empty_ext_result():
    return {
        'session_count_by_group': defaultdict(int),
        'dialogue_rounds_by_group': defaultdict(int),
        'sessions_by_date_group': defaultdict(lambda: defaultdict(list)),
        'agent_sids_by_group': defaultdict(lambda: defaultdict(set)),
        'user_emails_by_group': defaultdict(set),
        'agent_names_by_date': defaultdict(set),
        'total_dialogue_rounds': 0,
    }


def fetch_test_agent_stats(start_date: str, end_date: str, scope_group_ids=None, group_name_to_id=None, with_trends=False):
    """从 test-agent API 拉取项目统计数据。

    Args:
        start_date: 开始日期 YYYY-MM-DD
        end_date: 结束日期 YYYY-MM-DD
        scope_group_ids: 权限范围 group_id 列表，None 表示全量
        group_name_to_id: {group_name: group_id} 映射，传入可避免额外查 DB

    Returns:
        tuple: (ext_data, raw_by_group, summary)
        - ext_data: 与 _query_external_session_data 相同结构，可直接 merge
        - raw_by_group: {group_id: {原始指标 dict}}，用于扩展字段透传
        - summary: {全局汇总指标}，用于 test_agent_summary
    """
    cache_key = f'{TEST_AGENT_CACHE_PREFIX}:{start_date}:{end_date}'
    cached = cache.get(cache_key)

    if cached is not None:
        raw_projects = json.loads(cached)
    else:
        try:
            resp = httpx.get(
                TEST_AGENT_API_URL,
                headers=HEADERS,
                params={'start_date': start_date, 'end_date': end_date},
                timeout=5.0,
            )
            resp.raise_for_status()
            data = resp.json()
            raw_projects = data.get('projects', [])
            cache.set(cache_key, json.dumps(raw_projects, ensure_ascii=False), timeout=TEST_AGENT_CACHE_TTL)
        except Exception as e:
            logger.warning('[test-agent] 请求失败: %s', e)
            return _empty_ext_result(), {}, {}

    if group_name_to_id is None:
        group_name_to_id = {name.lower(): gid for name, gid in Group.objects.values_list('name', 'id')}
    else:
        group_name_to_id = {name.lower(): gid for name, gid in group_name_to_id.items()}
    scope_id_set = set(scope_group_ids) if scope_group_ids is not None else None

    ext_data = _empty_ext_result()
    raw_by_group = {}
    summary = {
        'total_task_count': 0,
        'total_success_count': 0,
        'total_failed_count': 0,
        'total_tokens': 0,
        'total_cost': 0,
        'project_count': 0,
    }

    for project in raw_projects:
        project_id = (project.get('project_id') or '').lower()
        gid = group_name_to_id.get(project_id)
        if not gid:
            logger.debug('[test-agent] project_id=%s 无法匹配 Group', project_id)
            continue
        if scope_id_set is not None and gid not in scope_id_set:
            continue

        task_count = project.get('task_count', 0) or 0
        success_count = project.get('success_count', 0) or 0
        failed_count = project.get('failed_count', 0) or 0
        settled_count = success_count + failed_count
        avg_inferences = project.get('avg_inferences_per_task', 0) or 0
        dialogue_rounds = task_count

        # ext_data 结构
        ext_data['session_count_by_group'][gid] += task_count
        ext_data['dialogue_rounds_by_group'][gid] += dialogue_rounds
        ext_data['total_dialogue_rounds'] += dialogue_rounds
        fake_sids = {f'test-agent-{project_id}-{i}' for i in range(task_count)}
        ext_data['agent_sids_by_group'][gid]['test-agent平台Agent'].update(fake_sids)
        ext_data['sessions_by_date_group'][gid][start_date].extend(fake_sids)
        ext_data['agent_names_by_date'][start_date].add(f'{project_id}-test-agent平台Agent')

        # 原始指标
        raw_by_group[gid] = {
            'project_id': project.get('project_id', ''),
            'project_name': project.get('project_name', ''),
            'task_count': task_count,
            'success_count': project.get('success_count', 0),
            'failed_count': project.get('failed_count', 0),
            'success_rate': project.get('success_rate', 0),
            'avg_duration': project.get('avg_duration', 0),
            'total_cost': project.get('total_cost', 0),
            'total_tokens': project.get('total_tokens', 0),
            'avg_inferences_per_task': project.get('avg_inferences_per_task', 0),
            'avg_step_duration': project.get('avg_step_duration', 0),
            'playback_success_rate': project.get('playback_success_rate'),
            'memory_replay_rate': project.get('memory_replay_rate'),
        }

        # 全局汇总
        summary['total_task_count'] += task_count
        summary['total_success_count'] += (project.get('success_count', 0) or 0)
        summary['total_failed_count'] += (project.get('failed_count', 0) or 0)
        summary['total_tokens'] += (project.get('total_tokens', 0) or 0)
        summary['total_cost'] += (project.get('total_cost', 0) or 0)
        summary['project_count'] += 1

    if (summary['total_success_count'] + summary['total_failed_count']) > 0:
        summary['overall_success_rate'] = round(
            summary['total_success_count'] / (summary['total_success_count'] + summary['total_failed_count']) * 100, 1
        )

    # 拉取趋势数据填充 sessions_by_date_group 和 agent_names_by_date
    matched_gids = list(ext_data['session_count_by_group'].keys())
    if with_trends:
        trends = _fetch_test_agent_trends(start_date, end_date)
        if trends and matched_gids:
            # 用第一个 gid 作为载体放全量每日 task_count（趋势只需总数，不需按 group 拆分）
            trend_gid = matched_gids[0]
            for day in trends:
                date_str = day.get('date', '')
                day_task_count = day.get('task_count', 0) or 0
                if not date_str or not day_task_count:
                    continue
                ext_data['agent_names_by_date'][date_str].add('test-agent平台Agent')
                fake_day_sids = [f'test-agent-{date_str}-{i}' for i in range(day_task_count)]
                ext_data['sessions_by_date_group'][trend_gid][date_str].extend(fake_day_sids)
            summary['trends'] = trends

    return ext_data, raw_by_group, summary


def _fetch_test_agent_trends(start_date: str, end_date: str):
    """请求 test-agent overview 接口获取逐日趋势数据。"""
    cache_key = f'{TEST_AGENT_CACHE_PREFIX}:trends:{start_date}:{end_date}'
    cached = cache.get(cache_key)

    if cached is not None:
        return json.loads(cached)

    try:
        resp = httpx.get(
            TEST_AGENT_OVERVIEW_URL,
            headers=HEADERS,
            params={'start_date': start_date, 'end_date': end_date},
            timeout=5.0,
        )
        resp.raise_for_status()
        data = resp.json()
        trends = data.get('trends', [])
        cache.set(cache_key, json.dumps(trends, ensure_ascii=False), timeout=TEST_AGENT_CACHE_TTL)
        return trends
    except Exception as e:
        logger.warning('[test-agent] 趋势接口请求失败: %s', e)
        return []