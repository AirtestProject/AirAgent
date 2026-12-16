
import logging

import httpx

from django.conf import settings

from agent.utils.agno import _build_headers

logger = logging.getLogger(__name__)

LOG_PREFIX = '[Orchestration]'

_MAILBOX_ENVELOPES_PATH = '/api/mailbox/envelopes'
_TIMEOUT = 5.0


class MailboxDeliveryError(Exception):
    """mailbox 投递失败。``status_code`` 为 HTTP 状态码（网络异常时 None），
    ``body`` 为响应正文或原始异常。"""

    def __init__(self, message: str, status_code=None, body=None):
        super().__init__(message)
        self.status_code = status_code
        self.body = body


def _base_url() -> str:
    """编排服务根地址（AGNO_BASE_URL，去尾斜杠；未配置返回空串）。"""
    return (getattr(settings, 'AGNO_BASE_URL', '') or '').rstrip('/')


def send_steer_envelope(session_id: str, message_id) -> bool:
    """用户提交干预时，向 mailbox 投递一条只带 session_id 的 steer 信封。

    信封不携带正文（正文的事实源始终在后端），主 agent 收到信号后再走既有
    consume 接口拉取。``message_id`` 按"信号实例"生成，值为
    ``steer:{session_id}:{本次 create/update 的消息 id}``——重试复用同一值。

    best-effort：失败只记日志、不抛异常，不阻断调用方的 create/update。
    返回是否投递成功（HTTP 2xx）。
    """
    base_url = _base_url()
    if not base_url:
        logger.warning('%s AGNO_BASE_URL 未配置，跳过 steer 投递 session_id=%s',
                       LOG_PREFIX, session_id)
        return False

    envelope_message_id = f'steer:{session_id}:{message_id}'
    payload = {
        'message_id': envelope_message_id,
        'session_id': session_id,
        'envelope_type': 'steer',
        'source': 'steer',
    }
    try:
        resp = httpx.post(
            f'{base_url}{_MAILBOX_ENVELOPES_PATH}',
            json=payload, headers=_build_headers(), timeout=_TIMEOUT)
    except Exception as exc:
        logger.warning('%s steer 投递异常 message_id=%s: %s',
                       LOG_PREFIX, envelope_message_id, exc)
        return False

    if not 200 <= resp.status_code < 300:
        logger.warning('%s steer 投递失败 message_id=%s status=%s body=%s',
                       LOG_PREFIX, envelope_message_id, resp.status_code, resp.text[:200])
        return False
    logger.info('%s steer 投递成功 message_id=%s', LOG_PREFIX, envelope_message_id)
    return True


def send_message_envelope(session_id: str, content: str,
                          payload: dict = None, message_id: str = None,
                          source: str = 'async_task_callback') -> dict:
    """向 mailbox 投递一条 message 信封（异步任务结果回调 / 注册通知等）。

    ``message_id`` 为全库唯一幂等键，缺失时服务端生成 uuid（不保证幂等）。
    成功（2xx）返回解析后的 JSON 响应（含 ``action`` 字段）；失败抛
    ``MailboxDeliveryError``，由调用方决定重试策略。
    """
    base_url = _base_url()
    if not base_url:
        raise MailboxDeliveryError(
            'AGNO_BASE_URL 未配置，无法投递 message 信封', status_code=None)

    body = {
        'message_id': message_id,
        'session_id': session_id,
        'envelope_type': 'message',
        'content': content,
        'source': source,
    }
    if payload is not None:
        body['payload'] = payload
    logger.info(f"send_message_envelope body: {body}")
    try:
        resp = httpx.post(
            f'{base_url}{_MAILBOX_ENVELOPES_PATH}',
            json=body, headers=_build_headers(), timeout=_TIMEOUT)
    except Exception as exc:
        raise MailboxDeliveryError(
            f'message 信封投递异常: {exc}', status_code=None, body=exc)

    if not 200 <= resp.status_code < 300:
        raise MailboxDeliveryError(
            f'message 信封投递失败 status={resp.status_code}',
            status_code=resp.status_code, body=resp.text[:500])

    try:
        return resp.json()
    except Exception as exc:
        raise MailboxDeliveryError(
            f'message 信封响应解析失败: {exc}',
            status_code=resp.status_code, body=resp.text[:500])
