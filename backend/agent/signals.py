from django.db.models.signals import pre_save, post_save
from django.dispatch import receiver
from agent.tasks import push_webhook
from api.utils.openai_compatible import OpenAIClient
from .models import ChatSession, SessionFunction, SessionReport, TestAgentSession, DigitalWorker
from api.models import Webhook
import logging
from django.conf import settings

logger = logging.getLogger(__name__)


# def _generate_title_async(instance_id, first_message):
#     """在后台线程中异步生成标题"""
#     try:
#         client = OpenAIClient(
#             model_name=settings.LLM_MODEL,
#             api_key=settings.OPENAI_API_KEY,
#             base_url=settings.OPENAI_BASE_URL
#         )
#         prompt = "你是一个专业的标题生成助手。请根据消息内容，生成一个简洁、准确的标题（不超过20个字）。\n\n重要要求：\n1.直接返回标题内容，不要有任何其他格式或标记"
#         messages = [
#             {
#                 "role": "user",
#                 "content": f"{prompt}\n\n消息内容为：{first_message}"
#             }
#         ]
#         title = client.get_response(messages)
#         # 去除可能的引号或多余空格
#         title = title.strip().strip('"').strip("'")
#         # 限制长度
#         if len(title) > 20:
#             title = title[:20]
#         # 更新标题
#         ChatSession.objects.filter(id=instance_id).update(title=title)
#         logger.info(f"成功为会话 {instance_id} 生成标题: {title}")
#     except Exception as e:
#         logger.error(f"生成会话标题失败 (instance_id={instance_id}): {e}", exc_info=True)
#         # 如果生成失败，可以使用默认标题或截取 first_message 的前部分
#         # try:
#         #     default_title = first_message[:20] if first_message else "新会话"
#         #     ChatSession.objects.filter(pk=session_id).update(title=default_title)
#         # except Exception as update_error:
#         #     logger.error(f"更新默认标题失败: {update_error}", exc_info=True)


# @receiver(post_save, sender=ChatSession)
# def create_session_title(sender, instance=None, created=False, **kwargs):
#     if created:
#         # 如果有第一条消息，在后台线程中异步生成标题
#         if instance.first_message:
#             # 保存必要的参数，避免在异步线程中访问 instance 对象
#             instance_id = instance.pk
#             first_message = instance.first_message
#             if len(first_message) <= 12:
#                 return
#             if instance.title and not first_message.startswith(instance.title):
#                 return
#             # 在后台线程中执行标题生成，不阻塞主流程
#             thread = threading.Thread(
#                 target=_generate_title_async,
#                 args=(instance_id, first_message),
#                 daemon=True
#             )
#             thread.start()


@receiver(post_save, sender=SessionReport)
def push_report_to_webhook(sender, instance=None, created=False, **kwargs):
    """SessionReport 创建后，匹配 Webhook 订阅并通过 Celery 异步推送"""
    if not created:
        return

    session_id = (instance.session_id or '').strip()
    if not session_id:
        return

    try:
        chat_session = ChatSession.objects.select_related('group').get(
            session_id=session_id)
    except ChatSession.DoesNotExist:
        logger.warning(f"Webhook 推送跳过: 找不到 ChatSession, session_id={session_id}")
        return

    task_type = (chat_session.task_type or '').strip()
    if not task_type:
        return

    group = chat_session.group
    group_name = (group.name or '').strip() if group else ''

    # ── 分组级 Webhook ──
    webhooks = Webhook.objects.filter(
        group=group,
        subscrib__icontains=task_type,
    ).values('url', 'token')

    # 查询 testagent_session_id
    testagent_session_id = ''
    testagent_info = {}
    try:
        tas = TestAgentSession.objects.filter(
            session_id=session_id
            ).first()
        if tas:
            testagent_session_id = tas.test_agent_session_id
            testagent_info = tas.test_agent_info
    except Exception:
        pass

    if webhooks:
        # 组装推送 payload，参考 SessionReportViewSet.list 的分组结构
        payload = {
            'event': 'session_report_created',
            'session_id': session_id,
            'testagent_session_id': testagent_session_id,
            'testagent_info': testagent_info,
            'title': instance.title or chat_session.title or '',
            'reports': [
                {
                    'id': instance.pk,
                    'report': instance.report,
                    'results': [r for r in (instance.results or []) if r.get('bug')],
                    'created_at': instance.created_at.isoformat() if instance.created_at else None,
                    'updated_at': instance.updated_at.isoformat() if instance.updated_at else None,
                }
            ],
        }
        
        try:
            # push_webhook(payload, list(webhooks))
            push_webhook.delay(payload, list(webhooks))
        except Exception as e:
            logger.error(f'[Webhook] 投递 Celery 任务异常: {e}', exc_info=True)
        
    # test_agent webhook 推送
    if not testagent_session_id:
        return
    report_url_base = getattr(settings, 'LOCAL_HOST', '')
    test_agent_base = getattr(settings, 'TEST_AGENT_BASE_URL', '')
    if not report_url_base or not test_agent_base:
        return
    test_agent_payload = {
        "qa_report_url":
            f"{report_url_base}/test-task-list?group_name={group_name}&session_id={session_id}",
    }
    test_agent_url = f"{test_agent_base}/api/sessions/{testagent_session_id}/qa-report"
    try:
        # push_webhook(test_agent_payload, [{'url': test_agent_url, 'token': ''}])
        push_webhook.delay(test_agent_payload, [{'url': test_agent_url, 'token': ''}])
    except Exception as e:
        logger.error(f'[Webhook] 投递 Celery 任务异常: {e}', exc_info=True)


# ── ChatSession 创建时 WebSocket 推送 ─────────────────────────────────────────
@receiver(post_save, sender=ChatSession)
def push_chatsession_started(sender, instance=None, created=False, **kwargs):
    """ChatSession 创建且 scope=project 时，自动推送 NewTaskStarted 事件。"""
    if not created or not instance:
        return
    if instance.scope != 'project':
        return
    try:
        from agent.utils.session_commons import push_new_task_started

        group_name = ''
        if instance.group:
            group_name = (instance.group.name or '').strip()
        if not group_name:
            return

        user_display_name = ''
        if instance.user:
            user_display_name = instance.user.last_name or instance.user.username or ''

        push_new_task_started(
            session_id=instance.session_id,
            group_name=group_name,
            title=instance.title or '',
            status=instance.status or '',
            trigger=instance.trigger or '',
            trigger_source=instance.trigger_source or '',
            scope=instance.scope,
            user_display_name=user_display_name,
            created_at=instance.created_at,
            last_activity=instance.last_activity,
            related_person=instance.related_person or [],
            owner_username=instance.user.username if instance.user else '',
        )
    except Exception as exc:
        logger.warning(f"[WS][Signal] 推送 NewTaskStarted 失败: session_id={instance.session_id}, error={exc}")


# ── 自动化任务消息提醒：按 ChatSession 状态流转触发事件 ─────────────────────────

# status → 同步事件映射（timeout 由 Beat 扫描单独处理，cancelled 不发）
_NOTIFY_STATUS_EVENT = {
    'completed': 'on_success',
    'failed': 'on_failure',
}


@receiver(post_save, sender=SessionFunction)
def fire_notify_on_round_start(sender, instance=None, created=False, **kwargs):
    """SessionFunction 新建时（每轮对话开始），若订阅 on_start 则投递。"""
    if not created:
        return
    try:
        session_id = instance.session_id
        if not session_id:
            return
        nc = ChatSession.objects.filter(session_id=session_id).values_list(
            'notify_config', flat=True).first()
        if not nc or 'on_start' not in (nc.get('events') or []):
            return
        from agent.tasks import dispatch_notify_event
        dispatch_notify_event.delay(session_id, 'on_start')
    except Exception as exc:
        logger.warning(f"[Notify][Signal] on_start 触发失败: session_id={getattr(instance,'session_id','')}, error={exc}")


# ── Consul 自动注册 ──────────────────────────────────────────────────────────
@receiver(pre_save, sender=DigitalWorker)
def capture_old_digital_worker_for_consul(sender, instance=None, **kwargs):
    """DigitalWorker 保存前，缓存旧的 agent_url/name/group，供 post_save 注销旧 Consul 记录。"""
    if not instance or not instance.pk:
        return
    try:
        old = DigitalWorker.objects.filter(pk=instance.pk).values('agent_url', 'name', 'group__name').first()
        if old:
            instance._consul_old_agent_url = (old.get('agent_url') or '').strip()
            instance._consul_old_worker_name = (old.get('name') or '').strip()
            instance._consul_old_group_name = (old.get('group__name') or '').strip() or 'unknown'
    except Exception:
        pass


@receiver(post_save, sender=DigitalWorker)
def register_digital_worker_to_consul(sender, instance=None, **kwargs):
    """DigitalWorker 创建或更新后，通过 Celery 异步注册到 Consul。注册失败不影响主流程。"""
    try:
        agent_url = (instance.agent_url or '').strip()
        if not agent_url:
            return

        worker_name = (instance.name or '').strip()
        group_name = ''
        if instance.group:
            group_name = (instance.group.name or '').strip()
        if not group_name:
            group_name = 'unknown'

        # 获取 pre_save 中缓存的旧信息
        old_agent_url = getattr(instance, '_consul_old_agent_url', '')
        old_worker_name = getattr(instance, '_consul_old_worker_name', '')
        old_group_name = getattr(instance, '_consul_old_group_name', '')

        from agent.tasks import register_digital_worker_to_consul as consul_task
        # consul_task(group_name, worker_name, agent_url,
        #             old_group_name=old_group_name,
        #             old_worker_name=old_worker_name,
        #             old_agent_url=old_agent_url)
        consul_task.delay(group_name, worker_name, agent_url,
                          old_group_name=old_group_name,
                          old_worker_name=old_worker_name,
                          old_agent_url=old_agent_url)
    except Exception as e:
        logger.error(f'[Consul] 触发注册信号异常: {e}', exc_info=True)


# ── 场景 A：对话开场建议 prompt 生成 ──────────────────────────────────────────
@receiver(post_save, sender=DigitalWorker)
def enqueue_suggested_prompts(sender, instance=None, **kwargs):
    """DigitalWorker 保存后，若能力指纹变化则异步重新生成建议 prompt。

    指纹只由 description/agent_detail/skills 决定，改名/头像/探活刷新不触发；
    生成任务用 update() 写回不再触发本信号，无回环。失败不影响主流程。
    """
    if not instance:
        return
    try:
        from agent.utils.dw_content import compute_suggested_fingerprint
        fp = compute_suggested_fingerprint(instance)
        if not fp or fp == (instance.suggested_prompts_fingerprint or ''):
            return
        from agent.tasks import generate_suggested_prompts
        generate_suggested_prompts.delay(instance.pk)
        # generate_suggested_prompts(instance.pk)
    except Exception as exc:
        logger.warning(f'[SuggestedPrompts][Signal] 入队失败: worker={getattr(instance,"name","")}, error={exc}')