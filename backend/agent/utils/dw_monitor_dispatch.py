"""数字员工离线告警渠道发送。

三种渠道：
- 单聊：IM 单聊（通过 IM OpenAPI 富文本 P2P/USER 模式）
- 群消息：IM 群消息（通过 IM OpenAPI send_text）
- webhook：出站 HTTP POST，JSON payload
"""
import logging
import zoneinfo
from typing import Tuple

import requests
from django.conf import settings
from django.utils import timezone

SHANGHAI_TZ = zoneinfo.ZoneInfo('Asia/Shanghai')

logger = logging.getLogger(__name__)


def render_offline_message(worker) -> Tuple[str, dict]:
    """构造告警文本与 JSON payload。

    Returns:
        (text, payload)
    """
    now_local = timezone.now().astimezone(SHANGHAI_TZ)
    offline_at = (
        worker.monitor_config.last_offline_at.astimezone(SHANGHAI_TZ).strftime('%Y-%m-%d %H:%M:%S')
        if getattr(worker, 'monitor_config', None) and worker.monitor_config.last_offline_at
        else now_local.strftime('%Y-%m-%d %H:%M:%S')
    )
    alert_at = now_local.strftime('%Y-%m-%d %H:%M:%S')
    display_name = worker.display_name or worker.name
    group_name = worker.group.name if worker.group_id else ''
    agent_url = worker.agent_url or ''

    owner_line = (
        f'负责人：{worker.created_by.last_name}({worker.created_by.email})'
        if worker.created_by else ''
    )

    text = (
        f'⚠️【qa-agent】 数字员工离线告警\n'
        f'名称：{display_name}\n'
        f'ID：{worker.name}\n'
        f'项目组：{group_name or "-"}\n'
        f'离线时间：{offline_at}\n'
        f'告警时间：{alert_at}'
    )
    if owner_line:
        text += f'\n{owner_line}'
    payload = {
        'event': 'digital_worker.offline',
        'agent_id': worker.id,
        'agent_name': worker.name,
        'display_name': display_name,
        'agent_url': agent_url,
        'group_name': group_name,
        'offline_at': offline_at,
        'alert_at': alert_at,
    }
    return text, payload






def send_webhook(url: str, payload: dict, timeout: int = None) -> Tuple[bool, str]:
    """POST JSON 到 Webhook URL，2xx 视为成功。"""
    if timeout is None:
        timeout = getattr(settings, 'DW_MONITOR_WEBHOOK_TIMEOUT', 5)
    try:
        resp = requests.post(url, json=payload, timeout=timeout)
        if 200 <= resp.status_code < 300:
            return True, ''
        return False, f'HTTP {resp.status_code}: {resp.text[:200]}'
    except Exception as exc:
        return False, str(exc)[:200]


def send_offline_alert(worker, channel: dict, is_test: bool = False) -> Tuple[bool, str]:
    """按 channel_type 分派发送。channel 为 JSONField 中的单个元素。"""
    ch_type = channel.get('channel_type')
    target = channel.get('target', '')

    # 核心形态：IM 渠道未启用时直接跳过，不构造消息、不伪报成功。
    if ch_type in ('im_dm', 'im_group'):
        from agent import extensions
        from agent.extensions import SLOT_NOTIFICATION
        if extensions.get(SLOT_NOTIFICATION) is None:
            logger.info('[dw_monitor] IM 渠道未启用，跳过 agent_id=%s type=%s',
                        getattr(worker, 'id', '-'), ch_type)
            return False, '渠道不可用'

    text, payload = render_offline_message(worker)

    if is_test:
        text = '【测试发送，非真实告警】\n' + text
        payload['is_test'] = True

    if ch_type in ('im_dm', 'im_group'):
        from agent import extensions
        from agent.extensions import SLOT_NOTIFICATION
        provider = extensions.get(SLOT_NOTIFICATION)
        ok, err = provider.send_dw_offline(
            worker=worker, channel=channel, is_test=is_test)
    elif ch_type == 'webhook':
        ok, err = send_webhook(target, payload)
    else:
        ok, err = False, f'unknown channel_type: {ch_type}'

    logger.info(
        '[dw_monitor] send agent_id=%s type=%s target=%s ok=%s err=%s',
        worker.id, ch_type, target, ok, err[:120],
    )
    return ok, err
