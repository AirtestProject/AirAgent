"""自动化任务消息提醒配置：校验工具 + 内联表示 + 仲裁。

Serializer 仍在 agent/serializers.py，此处放纯逻辑函数，
供 serializers、views、services 共用。
"""
from rest_framework import serializers as drf_serializers

from agent.models import (
    SessionNotifyConfig, NOTIFY_EVENT_CHOICES,
    NOTIFY_TARGET_TYPES, NOTIFY_TARGET_IM_GROUP,
    NOTIFY_TARGET_WEBHOOK, NOTIFY_TARGET_TASK_CREATOR,
    NOTIFY_TARGET_RELATED_PERSON,
)

# ── 常量 ─────────────────────────────────────────────────────────────────────

TIMEOUT_MIN = 1
TIMEOUT_MAX = 10080
TIMEOUT_RANGE_MSG = '超时时间需为 1–10080 分钟之间的整数'
NOTIFY_TARGET_MAX = 20
TIMEOUT_SOURCE_PRIORITY = {
    SessionNotifyConfig.INPUT_SOURCE_MANUAL: 0,
    SessionNotifyConfig.INPUT_SOURCE_PROMPT_PARAM: 1,
    SessionNotifyConfig.INPUT_SOURCE_AI: 2,
}


# ── 校验 ─────────────────────────────────────────────────────────────────────

def validate_notify_targets(value):
    """校验通知目标列表：类型合法、格式正确、去重、上限 20。"""
    if not isinstance(value, list):
        raise drf_serializers.ValidationError('通知目标必须是数组')
    if len(value) > NOTIFY_TARGET_MAX:
        raise drf_serializers.ValidationError(f'通知目标最多 {NOTIFY_TARGET_MAX} 个')
    seen = set()
    has_task_creator = False
    has_related_person = False
    cleaned = []
    for t in value:
        if not isinstance(t, dict):
            raise drf_serializers.ValidationError('通知目标元素必须是对象')
        tt = t.get('target_type')
        tid = (t.get('target_id') or '').strip()
        if tt not in NOTIFY_TARGET_TYPES:
            raise drf_serializers.ValidationError(f'无效通知目标类型：{tt}')
        if tt == NOTIFY_TARGET_TASK_CREATOR:
            if has_task_creator:
                continue
            has_task_creator = True
            tid = ''
        elif tt == NOTIFY_TARGET_RELATED_PERSON:
            if has_related_person:
                continue
            has_related_person = True
            tid = ''
        else:
            if not tid:
                raise drf_serializers.ValidationError('通知目标标识不能为空')
            if tt == NOTIFY_TARGET_IM_GROUP and not tid.isdigit():
                raise drf_serializers.ValidationError('IM 群号必须是纯数字')
            if tt == NOTIFY_TARGET_WEBHOOK and not tid.startswith(('http://', 'https://')):
                raise drf_serializers.ValidationError('Webhook 地址必须以 http(s):// 开头')
            key = (tt, tid)
            if key in seen:
                raise drf_serializers.ValidationError('该通知目标已存在')
            seen.add(key)
        cleaned.append({
            'target_type': tt,
            'target_id': tid,
            'display_name': (t.get('display_name') or '').strip(),
        })
    return cleaned


def has_any_event(attrs, instance=None):
    """attrs/instance 中四事件至少一个为 True。"""
    def field(name):
        if name in attrs:
            return attrs[name]
        return getattr(instance, name, False) if instance else False
    return any(field(e) for e in ('on_start', 'on_success', 'on_failure', 'on_timeout', 'on_hitl'))


# ── 仲裁 & 归一化 ────────────────────────────────────────────────────────────

def pick_timeout_by_priority(candidates):
    """多来源写超时时的优先级仲裁（manual > prompt_param > ai）。"""
    valid = [(s, v) for s, v in candidates if s in TIMEOUT_SOURCE_PRIORITY]
    if not valid:
        return None
    return min(valid, key=lambda sv: TIMEOUT_SOURCE_PRIORITY[sv[0]])


def normalize_notify_payload(payload, timeout=None):
    """API 内联 notify 归一化为 ChatSession.notify_config 存储结构。"""
    if payload in (None, ''):
        payload = {}
    if not isinstance(payload, dict):
        raise drf_serializers.ValidationError('notify 必须是对象')
    valid_events = {e for e, _ in NOTIFY_EVENT_CHOICES}
    events = [e for e in (payload.get('events') or []) if e in valid_events]
    norm_targets = []
    for t in (payload.get('targets') or []):
        if not isinstance(t, dict):
            raise drf_serializers.ValidationError('notify.targets 元素必须是对象')
        norm_targets.append({
            'target_type': t.get('type') or t.get('target_type'),
            'target_id': t.get('id') or t.get('url') or t.get('target_id') or '',
            'display_name': t.get('display_name') or '',
        })
    targets = validate_notify_targets(norm_targets)
    if timeout is not None and (timeout < TIMEOUT_MIN or timeout > TIMEOUT_MAX):
        raise drf_serializers.ValidationError(TIMEOUT_RANGE_MSG)
    return {
        'mode': payload.get('mode') or SessionNotifyConfig.NOTIFY_MODE_CUSTOM,
        'events': events,
        'targets': targets,
        'timeout_minutes': timeout,
    }


# ── 脱敏 ─────────────────────────────────────────────────────────────────────

def mask_webhook_url(url):
    """Webhook URL 脱敏：保留 scheme+host + path 前 8 字符。"""
    if not url:
        return ''
    try:
        from urllib.parse import urlparse
        p = urlparse(url)
        base = f'{p.scheme}://{p.netloc}'
        path = p.path or ''
        if not path:
            return base
        return f'{base}/{path[:8]}***'
    except Exception:
        return url[:16] + '***'


# ── 默认值 & 内联表示 ─────────────────────────────────────────────────────────

def default_task_notify_dict():
    return {
        'notify_mode': SessionNotifyConfig.NOTIFY_MODE_OFF,
    }


def default_global_notify_dict():
    return {
        'enabled': False, 'on_start': False, 'on_success': False,
        'on_failure': False, 'on_timeout': False, 'on_hitl': False,
        'targets': [], 'timeout_minutes': None,
    }


def inline_notify_config_representation(task_type, task_id, group_id, context):
    """任务 list/retrieve 内联完整提醒模板配置（含有效超时、全局配置）。

    列表场景优先读 context 中批量装配的 maps 避免 N+1。
    """
    # 延迟导入避免循环
    from agent.serializers import SessionNotifyConfigSerializer

    context = context or {}
    trows = context.get('task_notify_rows')
    row = trows.get(task_id) if trows is not None else (
        SessionNotifyConfig.objects.filter(
            level=SessionNotifyConfig.LEVEL_TASK,
            task_type=task_type, task_id=task_id).first())
    grows = context.get('global_notify_rows')
    grow = grows.get(group_id) if grows is not None else (
        SessionNotifyConfig.objects.filter(
            level=SessionNotifyConfig.LEVEL_GLOBAL, team_group_id=group_id).first())

    data = SessionNotifyConfigSerializer(row).data if row else default_task_notify_dict()

    # follow_global: 用全局配置值填充事件/目标/超时，让前端看到生效配置
    if data.get('notify_mode') == SessionNotifyConfig.NOTIFY_MODE_FOLLOW_GLOBAL and grow:
        gdata = SessionNotifyConfigSerializer(grow, context={'level': 'global'}).data
        for k in ('on_start', 'on_success', 'on_failure', 'on_timeout', 'on_hitl',
                  'targets', 'timeout_minutes'):
            data[k] = gdata.get(k, data.get(k))

    return data


# ── 生效配置解析 + 目标展开 + 投递 ────────────────────────────────────────────

import hashlib
import logging
import zoneinfo

import requests as _requests
from django.conf import settings
from django.utils import timezone

from agent.models import (
    NOTIFY_TARGET_IM_USER, NOTIFY_TARGET_IM_GROUP,
)
from agent import extensions
from agent.extensions import SLOT_NOTIFICATION

_logger = logging.getLogger(__name__)

SHANGHAI_TZ = zoneinfo.ZoneInfo('Asia/Shanghai')


def _events_of(row):
    """从配置行的四布尔位提取已开启事件名列表。"""
    return [e for e in ('on_start', 'on_success', 'on_failure', 'on_timeout', 'on_hitl')
            if getattr(row, e, False)]


def hash_webhook(url):
    """Webhook URL 的 SHA-256 摘要，作为流水幂等 target_key。"""
    return hashlib.sha256((url or '').encode('utf-8')).hexdigest()


def resolve_effective_notify_config(task_type, task_id, group, user=None):
    """解析单次执行的生效提醒配置，返回运行期结构。

    结构：{mode, events, targets, timeout_minutes, task_type, task_id, config_source}
    传入 user 时，targets 中的 task_creator 解析为发起人 IM 用户后存储。
    """
    task_row = SessionNotifyConfig.objects.filter(
        level=SessionNotifyConfig.LEVEL_TASK,
        task_type=task_type, task_id=task_id).first()
    mode = task_row.notify_mode if task_row else SessionNotifyConfig.NOTIFY_MODE_OFF
    task_timeout = task_row.timeout_minutes if task_row else None

    global_row = None
    if group is not None:
        global_row = SessionNotifyConfig.objects.filter(
            level=SessionNotifyConfig.LEVEL_GLOBAL, team_group=group).first()
    fallback = global_row.timeout_minutes if global_row else None
    timeout_minutes = task_timeout if task_timeout else fallback

    result = {
        'mode': mode, 'events': [], 'targets': [],
        'timeout_minutes': timeout_minutes,
        'task_type': task_type, 'task_id': task_id,
        'config_source': 'task',
    }

    if mode == SessionNotifyConfig.NOTIFY_MODE_OFF:
        return result
    if mode == SessionNotifyConfig.NOTIFY_MODE_CUSTOM:
        if task_row:
            result['events'] = _events_of(task_row)
            result['targets'] = _resolve_creator_targets(list(task_row.channels or []), user)
        return result

    # follow_global
    if global_row and global_row.enabled:
        result['events'] = _events_of(global_row)
        result['targets'] = _resolve_creator_targets(list(global_row.channels or []), user)
    result['config_source'] = 'global'
    return result


def _resolve_creator_targets(targets, user):
    """把 targets 中的 task_creator 解析为发起人 IM 用户目标并与已配 IM 用户去重。

    related_person 保留原样（运行期由 expand_targets 展开）。
    解析失败（拿不到 IM 账号）则原样保留 task_creator，投递期再兜底解析。
    """
    seen_im = set()
    for t in targets:
        if t.get('target_type') == NOTIFY_TARGET_IM_USER:
            acc = _im_account(t.get('target_id'))
            if acc:
                seen_im.add(acc)
    out = []
    for t in targets:
        tt = t.get('target_type')
        if tt == NOTIFY_TARGET_RELATED_PERSON:
            out.append(t)
            continue
        if tt != NOTIFY_TARGET_TASK_CREATOR:
            out.append(t)
            continue
        acc = _im_account((user.email or user.username) if user else '')
        if not acc:
            out.append(t)
            continue
        if acc in seen_im:
            continue
        seen_im.add(acc)
        out.append({
            'target_type': NOTIFY_TARGET_IM_USER,
            'target_id': acc,
            'display_name': t.get('display_name') or acc,
        })
    return out


def finalize_api_notify_config(notify_config, group, user):
    """API 触发存储期归一化（就地修改并返回同一 dict）。

    - follow_global：用组全局配置回填 events/targets/timeout，config_source 置 global；
    - task_creator 目标：解析为发起人 IM 用户账号后再存储。
    - related_person 目标：保留原样，运行期由 expand_targets 展开为 notifier 用户。
    """
    if not notify_config:
        return notify_config
    if notify_config.get('mode') == SessionNotifyConfig.NOTIFY_MODE_FOLLOW_GLOBAL:
        global_row = SessionNotifyConfig.objects.filter(
            level=SessionNotifyConfig.LEVEL_GLOBAL, team_group=group).first()
        if global_row and global_row.enabled:
            notify_config['events'] = _events_of(global_row)
            notify_config['targets'] = list(global_row.channels or [])
            if not notify_config.get('timeout_minutes'):
                notify_config['timeout_minutes'] = global_row.timeout_minutes
        else:
            notify_config['events'] = []
            notify_config['targets'] = []
        notify_config['config_source'] = 'global'
    notify_config['targets'] = _resolve_creator_targets(
        notify_config.get('targets') or [], user)
    return notify_config


def expand_targets(config, chat_session):
    """展开 targets；task_creator 解析为发起人，related_person 展开为 notifier 用户列表，
    均转换为 IM 用户并与已配 IM 用户去重。"""
    raw = config.get('targets') or []
    seen_im = set()
    out = []
    for t in raw:
        if t.get('target_type') == NOTIFY_TARGET_IM_USER:
            acc = _im_account(t.get('target_id'))
            if acc:
                seen_im.add(acc)
    for t in raw:
        tt = t.get('target_type')
        tid = (t.get('target_id') or '').strip()
        display = t.get('display_name') or tid
        if tt == NOTIFY_TARGET_TASK_CREATOR:
            acc = _creator_account(chat_session)
            if not acc or acc in seen_im:
                if not acc:
                    out.append({'target_type': tt, 'target_key': 'task_creator',
                                'target_display': display or '任务发起人', 'account': ''})
                continue
            seen_im.add(acc)
            out.append({'target_type': NOTIFY_TARGET_IM_USER, 'target_key': acc,
                        'target_display': display or acc, 'account': acc})
        elif tt == NOTIFY_TARGET_RELATED_PERSON:
            notifier_users = getattr(chat_session, 'notifier', None) or []
            for username in notifier_users:
                acc = _im_account(username)
                if not acc or acc in seen_im:
                    continue
                seen_im.add(acc)
                out.append({'target_type': NOTIFY_TARGET_IM_USER, 'target_key': acc,
                            'target_display': acc, 'account': acc})
        elif tt == NOTIFY_TARGET_IM_USER:
            acc = _im_account(tid)
            out.append({'target_type': tt, 'target_key': tid,
                        'target_display': display, 'account': acc})
        elif tt == NOTIFY_TARGET_IM_GROUP:
            out.append({'target_type': tt, 'target_key': tid,
                        'target_display': display, 'account': tid})
        elif tt == NOTIFY_TARGET_WEBHOOK:
            out.append({'target_type': tt, 'target_key': hash_webhook(tid),
                        'target_display': tid, 'account': tid})
    return out


def _im_account(value):
    if not value:
        return ''
    provider = extensions.get(SLOT_NOTIFICATION)
    if provider is None:
        return ''
    try:
        return provider.resolve_pop_account(value=value)
    except Exception:
        return ''


def _creator_account(chat_session):
    user = getattr(chat_session, 'user', None)
    if not user:
        return ''
    return _im_account(user.email or user.username)


def build_event_message(chat_session, event_type, config):
    """组装提醒文本。"""
    event_label = dict(NOTIFY_EVENT_CHOICES).get(event_type, event_type)
    if event_type == 'on_start':
        title = chat_session.first_message or ''[:50]
    else:
        title = chat_session.title or (
            chat_session.first_message or '')[:50] or chat_session.session_id
    trigger_mapping = {
        "celery": "定时任务",
        "webhook": "Webhook",
        "api": "API",
    }
    trigger = trigger_mapping.get(chat_session.trigger, chat_session.trigger)
    updated = chat_session.updated_at
    time_str = updated.astimezone(SHANGHAI_TZ).strftime('%Y-%m-%d %H:%M:%S') if updated else '-'
    lines = [
        f'【qa agent 任务提醒】{event_label}',
        f'任务：{title}',
        f'类型：{trigger}',
        f'时间：{time_str}',
    ]
    # if chat_session.trigger_source:
    #     lines.append(f'来源：{chat_session.trigger_source}')
    if event_type == 'on_timeout' and config.get('timeout_minutes'):
        lines.append(f'超时阈值：{config["timeout_minutes"]} 分钟')
    if event_type == 'on_failure':
        err = (chat_session.last_activity or {}).get('error') or ''
        if err:
            lines.append(f'原因：{str(err)[:200]}')
    link = _detail_link(chat_session)
    if link:
        lines.append(f'详情：{link}')
    return '\n'.join(lines)


def _detail_link(chat_session):
    host = (getattr(settings, 'LOCAL_HOST', '') or '').rstrip('/')
    if not host:
        return ''
    return f'{host}/?session={chat_session.session_id}'


def build_webhook_payload(chat_session, event_type, config):
    """出站 Webhook 固定 Payload。"""
    payload = {
        'event': event_type,
        'task_type': config.get('task_type') or (chat_session.task_type or ''),
        'task_id': config.get('task_id'),
        'session_id': chat_session.session_id,
        'title': chat_session.title or '',
        'status': chat_session.status or '',
        'trigger_source': chat_session.trigger_source or '',
        'occurred_at': chat_session.updated_at.isoformat() if chat_session.updated_at else None,
        'detail_url': _detail_link(chat_session),
    }
    if event_type == 'on_timeout':
        payload['timeout_minutes'] = config.get('timeout_minutes')
    if event_type == 'on_failure':
        payload['error'] = str((chat_session.last_activity or {}).get('error') or '')[:500]
    return payload


def deliver_to_target(target, chat_session, event_type, config):
    """单目标投递，返回 (ok, error_message)。"""
    tt = target['target_type']
    account = target.get('account') or ''
    if tt == NOTIFY_TARGET_IM_USER and not account:
        return False, '未能解析任务发起人' if target.get('target_key') == 'task_creator' else '无效 IM 账号'
    try:
        if tt in (NOTIFY_TARGET_IM_GROUP, NOTIFY_TARGET_IM_USER):
            provider = extensions.get(SLOT_NOTIFICATION)
            if provider is None:
                # 核心形态：IM 渠道未启用。跳过并记渠道不可用，不伪报成功。
                return False, '渠道不可用'
            text = build_event_message(chat_session, event_type, config)
            return provider.send_session_event(
                account=account, text=text,
                target_type=('im_group' if tt == NOTIFY_TARGET_IM_GROUP
                             else 'im_user'))
        if tt == NOTIFY_TARGET_WEBHOOK:
            body = build_webhook_payload(chat_session, event_type, config)
            r = _requests.post(account, json=body, timeout=10)
            return (200 <= r.status_code < 300), '' if r.status_code < 300 else f'http_{r.status_code}'
    except _requests.RequestException as e:
        return False, str(e)
    except Exception as e:
        _logger.error('[Notify] deliver error: %s', e, exc_info=True)
        return False, str(e)
    return False, f'unknown_target_type:{tt}'
