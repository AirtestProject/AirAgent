"""数字员工异步任务：终态结果投递主 Agent mailbox。

注意：所有任务显式 ``name='agent.tasks.<func>'``，移动文件不得改任务名。
"""
import logging
from celery import shared_task
from django.db import close_old_connections


logger = logging.getLogger(__name__)


# ── 数字员工异步任务：终态结果投递主 Agent mailbox ──────────────────────────


@shared_task(name='agent.tasks.deliver_async_job_result', ignore_result=True)
def deliver_async_job_result(job_id: str, event: str = 'report'):
    """异步任务事件后投递 message 信封到主 Agent mailbox。

    event='registered'：注册后通知（一次性，固定 message_id 幂等，
    description 空则用 '无'）；
    event='report'（默认）：每次上报（进度/终态）投一封，message_id 按单次
    上报实例生成（updated_at 随每次 report 落库变化），由 mailbox 幂等去重。
    首次投递成功（action=accepted）置 notify_state=notified；单次投递，
    失败/非 accepted 记录日志不重试（结果仍在 DB，主 Agent 可补拉）。
    """
    close_old_connections()
    from agent.models import AsyncJob
    from agent.utils.orchestration.mailbox import (
        MailboxDeliveryError, send_message_envelope)

    job = AsyncJob.objects.filter(job_id=job_id).first()
    if job is None:
        logger.warning('[AsyncJobDeliver] job_id=%s not found, skip', job_id)
        return

    if event == 'registered':
        # 注册通知：固定模板 + 固定 message_id，一 job 一封；description 空用 '无'
        description = job.description or '无'
        content = (f'数字员工创建了一个异步任务，job_id: {job.job_id}，'
                   f'任务描述: {description}')
        payload = {'job_id': str(job.job_id), 'description': description}
        message_id = f'job:{job.job_id}:registered'
        source = 'qa_agent'
    else:
        # report：每次上报一个键：updated_at 随 report 落库变化（微秒精度），
        # 同 job 多次上报各自唯一；mailbox 按键幂等去重
        content = job.result_content
        payload = {'job_id': str(job.job_id), 'artifacts': job.result_artifacts}
        message_id = f'job:{job.job_id}:u{job.updated_at:%Y%m%d%H%M%S%f}'
        source = 'async_task_callback'

    try:
        resp = send_message_envelope(
            session_id=job.session_id,
            content=content,
            payload=payload,
            message_id=message_id,
            source=source,
        )
    except MailboxDeliveryError as exc:
        logger.error('[AsyncJobDeliver] job_id=%s event=%s 投递失败 status=%s body=%s',
                     job_id, event, exc.status_code, exc.body)
        return

    action = (resp or {}).get('action')
    if action == 'accepted':
        # 仅 report 推进 notify_state（confirm 状态机依赖）；注册通知无状态机
        if event == 'report':
            AsyncJob.objects.filter(job_id=job_id, notify_state=AsyncJob.NOTIFY_PENDING) \
                .update(notify_state=AsyncJob.NOTIFY_NOTIFIED)
        logger.info('[AsyncJobDeliver] job_id=%s event=%s 投递成功', job_id, event)
    else:
        # resend_new_key / retry / key_conflict 等：单次投递不重试，仅记录
        logger.error('[AsyncJobDeliver] job_id=%s event=%s 未成功 action=%s, 响应=%s',
                     job_id, event, action, resp)
