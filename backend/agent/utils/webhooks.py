import json
import hashlib
import asyncio
import logging

import requests
from django.test import RequestFactory
from agent.all_views.agno_trigger_views import GenericAgnoTriggerView
from aiplatform import settings
from api.platforms.internal import RedmineApi

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Redmine -> Platform Standard Event Normalizer
# ---------------------------------------------------------------------------
def _extract_cf_value(cf_entry):
    """Extract display value from a custom field entry, handling user-type fields."""
    value = cf_entry.get('value')
    if value is None:
        return '', ''
    if isinstance(value, list):
        names = []
        emails = []
        for item in value:
            if isinstance(item, dict):
                user = item.get('user') or item
                names.append(user.get('name', ''))
                if user.get('mail'):
                    emails.append(user['mail'])
            else:
                names.append(str(item))
        return ','.join(n for n in names if n), ','.join(e for e in emails if e)
    return str(value), ''


def _extract_status_from_journal(raw_data):
    """Extract old/new status names from journal.details when issue lacks status objects."""
    journal = (raw_data.get('data') or {}).get('journal') or {}
    for detail in (journal.get('details') or []):
        if detail.get('prop_key') == 'status_id':
            return detail.get('old_value_name', ''), detail.get('value_name', '')
    return '', ''


def normalize_redmine_event(raw_data):
    """Convert raw Redmine hook payload to platform standard event."""
    issue = (raw_data.get('data') or {}).get('issue') or raw_data.get('issue') or {}

    cf_map = {}
    for cf in (issue.get('custom_field_values') or []):
        cf_info = cf.get('custom_field') or {}
        cf_id = cf_info.get('id')
        if cf_id is not None:
            name_val, email_val = _extract_cf_value(cf)
            cf_map[str(cf_id)] = {
                'name': cf_info.get('name', ''),
                'value': name_val,
                'email': email_val,
            }

    project = issue.get('project') or {}
    tracker = issue.get('tracker') or {}
    assigned_to_obj = issue.get('assigned_to') or {}

    # Status: prefer issue.status/old_status objects, fallback to journal.details
    status_obj = issue.get('status') or {}
    old_status_obj = issue.get('old_status') or {}
    new_status_name = status_obj.get('name', '')
    old_status_name = old_status_obj.get('name', '')
    if not new_status_name or not old_status_name:
        journal_old, journal_new = _extract_status_from_journal(raw_data)
        if not old_status_name:
            old_status_name = journal_old
        if not new_status_name:
            new_status_name = journal_new

    # Final fallback: resolve status_id via Redmine API
    if not new_status_name and issue.get('status_id'):
        instance = raw_data.get('instance') or {}
        domain = instance.get('domain', '')
        if domain:
            try:
                redmine = RedmineApi(host=domain)
                status_mapping = redmine.get_statuses()
                new_status_name = status_mapping.get(str(issue['status_id']), '')
            except Exception as e:
                logger.warning('[WebhookIngest] failed to resolve status_id=%s: %s', issue['status_id'], e)

    event_id = raw_data.get('event_id', '')
    if not event_id:
        event_id = hashlib.sha256(
            json.dumps(raw_data, ensure_ascii=False, sort_keys=True).encode()
        ).hexdigest()

    trigger_time = raw_data.get('updated_at', '') or raw_data.get('time', '') or issue.get('updated_on', '')

    # follow_qa: try well-known cf ids (101, 19)
    follow_qa_name = cf_map.get('101', {}).get('value', '') or cf_map.get('19', {}).get('value', '')
    follow_qa_email = cf_map.get('101', {}).get('email', '') or cf_map.get('19', {}).get('email', '')

    event = {
        'source_platform': 'redmine',
        'event_type': raw_data.get('event', ''),
        'domain': raw_data.get('instance', {}).get('domain', ''),
        'event_key': str(event_id),
        'issue_id': str(issue.get('id', '')),
        'issue_title': issue.get('subject', ''),
        'description': issue.get('description', ''),
        'project_name': project.get('name', ''),
        'project_id': str(project.get('id', '')),
        'project_identifier': project.get('identifier', ''),
        'tracker_name': tracker.get('name', ''),
        'tracker_id': str(tracker.get('id') or issue.get('tracker_id', '')),
        'old_status': old_status_name,
        'new_status': new_status_name,
        'assigned_to': assigned_to_obj.get('name', '') if isinstance(assigned_to_obj, dict) else str(assigned_to_obj),
        'follow_qa': follow_qa_name,
        'follow_qa_email': follow_qa_email,
        # 'test_version': cf_map.get('102', {}).get('value', ''),
        # 'milestone_version': cf_map.get('103', {}).get('value', ''),
        'issue_created_at': issue.get('created_on', ''),
        'issue_updated_at': issue.get('updated_on', ''),
        'trigger_time': trigger_time,
    }

    for cf_id, cf_data in cf_map.items():
        event[f'cf_{cf_id}'] = cf_data['value']

    return event


# ---------------------------------------------------------------------------
# GitLab -> Platform Standard Event Normalizer
# ---------------------------------------------------------------------------
def normalize_gitlab_event(raw_data):
    """Convert raw GitLab webhook payload to platform standard event."""
    event_type = raw_data.get('object_kind', '') or raw_data.get('event_name', '')
    project = raw_data.get('project') or {}
    commits = raw_data.get('commits') or []
    latest_commit = commits[0] if commits else {}

    added = []
    modified = []
    removed = []
    for commit in commits:
        added.extend(commit.get('added') or [])
        modified.extend(commit.get('modified') or [])
        removed.extend(commit.get('removed') or [])

    event = {
        'source_platform': 'gitlab',
        'event_type': event_type,
        'ref': raw_data.get('ref', ''),
        'user_name': raw_data.get('user_name', ''),
        'user_username': raw_data.get('user_username', ''),
        'project_name': project.get('name', ''),
        'project_id': str(project.get('id', '')),
        'project_url': project.get('web_url', ''),
        'namespace': project.get('namespace', ''),
        'default_branch': project.get('default_branch', ''),
        'before_commit_id': raw_data.get('before', ''),
        'commit_id': raw_data.get('after', '') or latest_commit.get('id', ''),
        'commit_message': latest_commit.get('message', '').strip(),
        'commit_timestamp': latest_commit.get('timestamp', ''),
        'commit_author': (latest_commit.get('author') or {}).get('name', ''),
        'total_commits_count': str(raw_data.get('total_commits_count', '')),
        'added': added,
        'modified': modified,
        'removed': removed,
    }
    return event


# ---------------------------------------------------------------------------
# Preset templates (code constants, not in DB)
# ---------------------------------------------------------------------------
PRESET_TEMPLATES = [
    {
        'id': 'redmine',
        'name': 'redmine' if getattr(
            settings, 'REDMINE_INTERNAL_NAME', '') == '' else settings.REDMINE_INTERNAL_NAME,
        'sample': {
            'source_platform': 'redmine',
            'event_type': 'update',
            'event_key': '127613',
            'issue_id': '44198',
            'issue_title': 'demo webhook test',
            'description': '',
            'project_name': 'test',
            'project_id': '13',
            'project_identifier': '',
            'tracker_name': '默认跟踪标签',
            'tracker_id': '24',
            'old_status': '新建',
            'new_status': '开发中',
            'assigned_to': 'xx',
            'follow_qa': 'xxx',
            'follow_qa_email': '',
            'issue_created_at': '2026-07-07T17:39:04+08:00',
            'issue_updated_at': '2026-07-08T10:43:48+08:00',
            'trigger_time': '2026-07-08T10:43:48.204+0800',
        },
        'field_labels': {
            'event_type': '触发事件（create/update)',
            'issue_id': '单号',
            'issue_title': '标题',
            'description': '描述',
            'project_name': '项目名称',
            'project_id': '项目ID',
            'tracker_name': '跟踪标签',
            'tracker_id': '跟踪标签ID',
            'old_status': '更新前状态',
            'new_status': '当前状态',
            'assigned_to': '指派给姓名',
            'follow_qa': '跟踪QA姓名',
            'follow_qa_email': '跟踪QA邮箱',
            'issue_created_at': '创建时间',
            'issue_updated_at': '更新时间',
            'trigger_time': '触发时间',
        },
    },
    {
        'id': 'gitlab',
        'name': 'GitLab 事件',
        'sample': {
            'source_platform': 'gitlab',
            'event_type': 'push',
            'ref': 'refs/heads/test',
            'user_name': 'xx',
            'user_username': 'xx',
            'project_name': 'demo-project',
            'project_id': '12530',
            'project_url': 'xxxx',
            'namespace': 'demo-group',
            'before_commit_id': 'd8a981319d36f3a8bc20327ab53ff6f6178624c5',
            'commit_id': '4ffbb2f87867ece05703c5b610c3f75827e83355',
            'commit_message': 'feature: demo commit',
            'commit_timestamp': '2026-07-31T18:02:49+08:00',
            'commit_author': 'xx',
            'total_commits_count': '1',
            'added': ['src/example.py'],
            'modified': ['src/app.py'],
            'removed': [],
        },
        'field_labels': {
            'event_type': '事件类型（push/tag_push/merge_request等）',
            'ref': '分支引用',
            'user_name': '操作用户姓名',
            'user_username': '操作用户名',
            'project_name': '项目名称',
            'project_id': '项目ID',
            'project_url': '项目地址',
            'namespace': '命名空间',
            'before_commit_id': '提交前的commit ID',
            'commit_id': '最新提交ID',
            'commit_message': '提交信息',
            'commit_timestamp': '提交时间',
            'commit_author': '提交作者',
            'total_commits_count': '提交总数',
            'added': '新增文件列表',
            'modified': '修改文件列表',
            'removed': '删除文件列表',
        },
    }
]

# Redmine 预设模板仅内部部署展示（开源版不暴露该集成）
if not getattr(settings, 'REDMINE_PRESET_ENABLED', False):
    PRESET_TEMPLATES = [t for t in PRESET_TEMPLATES if t['id'] != 'redmine']


# ---------------------------------------------------------------------------
# Condition tree evaluator
# ---------------------------------------------------------------------------
MAX_NESTING_DEPTH = 5

OPERATORS = [
    {'value': 'eq',           'label': '等于',   'need_value': True},
    {'value': 'ne',           'label': '不等于',  'need_value': True},
    {'value': 'contains',     'label': '包含',   'need_value': True},
    {'value': 'not_contains', 'label': '不包含',  'need_value': True},
    {'value': 'gt',           'label': '大于',   'need_value': True},
    {'value': 'lt',           'label': '小于',   'need_value': True},
    {'value': 'gte',          'label': '大于等于', 'need_value': True},
    {'value': 'lte',          'label': '小于等于', 'need_value': True},
    {'value': 'exists',       'label': '存在',   'need_value': False},
    {'value': 'not_exists',   'label': '不存在',  'need_value': False},
]
VALID_OPS = {op['value'] for op in OPERATORS}


def _get_field(data, field_path):
    parts = []
    for seg in field_path.replace('[', '.[').split('.'):
        if not seg:
            continue
        if seg.startswith('[') and seg.endswith(']'):
            try:
                parts.append(int(seg[1:-1]))
            except ValueError:
                return None, False
        else:
            parts.append(seg)

    current = data
    for part in parts:
        if isinstance(part, int):
            if isinstance(current, list) and 0 <= part < len(current):
                current = current[part]
            else:
                return None, False
        elif isinstance(current, dict) and part in current:
            current = current[part]
        else:
            return None, False
    return current, True


def _eval_condition(cond, data):
    field_path = cond.get('field', '')
    op = cond.get('op', '')
    config_value = cond.get('value', '')

    value, exists = _get_field(data, field_path)

    if op == 'exists':
        return exists
    if op == 'not_exists':
        return not exists
    if not exists:
        return False

    str_value = str(value) if value is not None else ''

    if op == 'eq':
        return str_value == config_value
    if op == 'ne':
        return str_value != config_value
    if op == 'contains':
        if isinstance(value, list):
            return config_value in [str(i) for i in value]
        if isinstance(value, str):
            return config_value in value
        return False
    if op == 'not_contains':
        if isinstance(value, list):
            return config_value not in [str(i) for i in value]
        if isinstance(value, str):
            return config_value not in value
        return True
    if op in ('gt', 'lt', 'gte', 'lte'):
        try:
            num_val = float(value)
            num_cfg = float(config_value)
        except (ValueError, TypeError):
            return False
        if op == 'gt':
            return num_val > num_cfg
        if op == 'lt':
            return num_val < num_cfg
        if op == 'gte':
            return num_val >= num_cfg
        if op == 'lte':
            return num_val <= num_cfg

    return False


def evaluate_condition_tree(node, data, depth=0):
    if depth > MAX_NESTING_DEPTH:
        return False
    node_type = node.get('type', '')
    if node_type == 'condition':
        return _eval_condition(node, data)
    if node_type == 'group':
        logic = node.get('logic', 'and')
        children = node.get('children', [])
        if not children:
            return False
        if logic == 'and':
            return all(evaluate_condition_tree(c, data, depth + 1) for c in children)
        else:
            return any(evaluate_condition_tree(c, data, depth + 1) for c in children)
    return False


def _validate_condition_tree(node, depth=0):
    if depth > MAX_NESTING_DEPTH:
        return False
    node_type = node.get('type', '')
    if node_type == 'condition':
        if not node.get('field') or not node.get('op'):
            return False
        if node['op'] not in VALID_OPS:
            return False
        if node['op'] not in ('exists', 'not_exists') and not str(node.get('value', '')).strip():
            return False
        return True
    if node_type == 'group':
        children = node.get('children', [])
        return any(_validate_condition_tree(c, depth + 1) for c in children)
    return False



_MAX_TRIGGER_CONCURRENCY = 8


def expert_target_team_id(target):
    """专家团目标的 team_id：优先 team_id（与定时任务一致），兼容 id。"""
    if not isinstance(target, dict):
        return ''
    return str(target.get('team_id') or target.get('id') or '').strip()


# ---------------------------------------------------------------------------
# Shared helpers (also used by celery task)
# ---------------------------------------------------------------------------
async def _trigger_all(trigger_tasks, user):
    semaphore = asyncio.Semaphore(_MAX_TRIGGER_CONCURRENCY)
    results = await asyncio.gather(*[
        _do_trigger(task, user, semaphore) for task in trigger_tasks
    ])
    return [sid for sid in results if sid]


async def _do_trigger(task, user, semaphore):
    factory = RequestFactory()
    data = {
        'group_name': task['group_name'],
        'message': task['message'],
        'trigger': 'webhook',
        'source': task['source'],
        'related_person': json.dumps([task['related_person']]) if task.get('related_person') else '[]',
        'notifier': json.dumps([task['notifier']]) if task.get('notifier') else '[]',
        'title': f'Webhook: {task["rule_name"]}',
    }
    is_team = task.get('target_type') == 'expert_team'
    if is_team:
        data['expert_team'] = json.dumps([task['team_id']])
    else:
        data['digital_workers'] = json.dumps([task['worker_name']])
    if task.get('redmine_issue_id') is not None:
        data['redmine_issue_id'] = task['redmine_issue_id']
    if task.get('notify_config'):
        data['notify_config'] = json.dumps(task['notify_config'])
    redmine_url = ''
    if task.get('domain') and task.get('redmine_issue_id'):
        redmine_url = f"https://{task['domain']}/v6/issues/{task['redmine_issue_id']}"
        data['redmine_url'] = redmine_url
    if task.get('redmine_issue_id'):
        l3_config = {
            'redmine_id': str(task['redmine_issue_id']),
            'redmine_url': redmine_url,
            'redmine_title': task.get('issue_title', ''),
            'group_name': task['group_name'],
            'agent_name': task['team_id'] if is_team else task['worker_name'],
            'trigger_event': 'webhook',
            'trigger_source_ref': redmine_url,
        }
        data['l3_config'] = json.dumps(l3_config)
    fake_request = factory.post('/agent/trigger', data=data)
    fake_request.user = user
    async with semaphore:
        try:
            view = GenericAgnoTriggerView()
            view.request = fake_request
            view.format_kwarg = None
            resp = await view.post(fake_request)
            if hasattr(resp, 'status_code') and resp.status_code < 400:
                resp_data = json.loads(resp.content) if hasattr(resp, 'content') else {}
                return resp_data.get('session_id')
            logger.warning(
                '[WebhookTrigger] rule=%s target=%s:%s status=%s body=%s',
                task['rule_name'], task.get('target_type', 'worker'),
                task.get('team_id') or task['worker_name'],
                getattr(resp, 'status_code', None),
                (getattr(resp, 'content', b'') or b'')[:500])
        except Exception as exc:
            logger.error('[WebhookTrigger] rule=%s error: %s', task['rule_name'], exc, exc_info=True)
    return None


def forward_fallback(group_name, token, payload, user_rules=None):
    url = getattr(settings, 'REDMINE_WEBHOOK_URL', '')
    if not url:
        logger.info('[WebhookFallback] REDMINE_WEBHOOK_URL not configured, skip forward')
        return
    body = {
        'group_name': group_name,
        'request_token': token,
        'webhook': payload,
        'user_rules': user_rules or [],
    }
    try:
        resp = requests.post(url, json=body, timeout=5)
        logger.info('[WebhookFallback] forwarded to %s, status=%s', url, resp.status_code)
    except requests.RequestException as e:
        logger.warning('[WebhookFallback] forward failed: %s', e)
