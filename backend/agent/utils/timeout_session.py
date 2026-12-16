"""
agent/utils/timeout_session.py

超时会话「继续对话 / 终止」公共逻辑。

从原 IM 卡片超时处理逻辑提取，供 IM
卡片回调与 agent/views.py ChatSessionViewSet 的 web action 共用。
"""
import asyncio
import logging
import threading
from dataclasses import dataclass

from agent.models import ChatSession
from agent.utils import session_commons

logger = logging.getLogger(__name__)


# 与 agent/consumers/chat_consumers.py 中 HIL_GROUP_PREFIX 一致：detached continue
# 产生的 SSE 事件广播给同 session 的 web 端（如有连接）。
GROUP_SESSION_PREFIX = "multi_agent_session"

# 模块级集合：保持 detached continue 线程引用，避免被 GC 回收。
_detached_resume_tasks: set = set()
_detached_resume_lock = threading.Lock()


@dataclass
class ResumeSessionResult:
    """resume_timeout_session 的统一返回，供各调用方按自身响应格式转换。

    - success: True 表示已成功发起下一轮对话，``message`` 为提示文案（如「已发起继续对话（xxx）」）。
    - success: False 表示未发起，``message`` 为错误文案。
    - submitted: IM 卡片专用——是否锁定按钮显示「已提交」。忙态/守卫类错误 True，
      取数/发起失败类错误 False。web 端可忽略该字段。
    """
    success: bool
    message: str
    submitted: bool = True


def mark_session_running_for_resume(session_id: str) -> None:
    """继续对话新 run 已起后，把 ``ChatSession.status`` 翻回 running。

    复用既有 session 重开一轮时，prepare / SSE 消费链路均不写 status（全项目
    ``status='running'`` 只在新建 session 时落），需在此补。源状态限定可重开的
    非终态（timeout/failed/pending/空），排除 completed/cancelled（终态不该重开）、
    review（HITL 暂停态，→running 应由 HITL resume 路径处理）、running（已是目标态）。
    同步清 ``end_at``。条件 update 防乱序覆盖。
    """
    ChatSession.objects.filter(
        session_id=session_id,
        status__in=['timeout', 'failed', 'pending', ''],
    ).update(status='running', end_at=None)


async def drive_personal_continue_async(*, agno_msg: dict,
                                        session_function_id,
                                        session_id: str,
                                        execution_send=None) -> None:
    """个人超时「继续对话」后台驱动：开新 run 并全程消费 SSE。

    个人超时卡片没有 hitl_id 可 resume，只能用上次输入重新 start workflow。复用
    ``drive_sse_to_channel_group`` 的成熟 pause 落盘逻辑，但不做 IM 群聊广播。

    ``execution_send`` 非空时（可信 attempt 通道，6.2）经
    ``stream_with_send_claim`` 打开网络：必须持本次一次性发送权，并按可信顶层
    证据绑定/保留 unknown；默认 None 时行为不变。
    """
    from channels.db import database_sync_to_async
    from channels.layers import get_channel_layer
    from agent.utils.agno import drive_sse_to_channel_group

    channel_layer = get_channel_layer()
    group_name = f"{GROUP_SESSION_PREFIX}_{session_id}"
    log_tag = f"resume-personal-continue-{session_id[:8]}"

    async def _on_run_id(run_id: str) -> None:
        if not run_id:
            return
        if session_function_id:
            try:
                await database_sync_to_async(
                    session_commons.update_session_function_run_id)(
                        session_function_id, run_id)
            except Exception as exc:
                logger.warning(
                    "[timeout_session] %s on_run_id 回填失败: %s", log_tag, exc)
        try:
            await database_sync_to_async(
                mark_session_running_for_resume)(session_id)
        except Exception as exc:
            logger.warning(
                "[timeout_session] %s on_run_id 翻 running 失败: %s", log_tag, exc)

    if execution_send is None:
        sse_iter = session_commons.iter_agno_sse_events(agno_msg)
    else:
        from agent.services.agno_trigger_service import (
            stream_with_send_claim)
        sse_iter = stream_with_send_claim(agno_msg, execution_send)
    await drive_sse_to_channel_group(
        sse_iter, channel_layer, group_name,
        log_tag=log_tag, session_id=session_id,
        on_run_id=_on_run_id,
        broadcast=False,
    )


def spawn_detached_personal_continue(*, agno_msg: dict,
                                     session_function_id,
                                     session_id: str,
                                     execution_send=None) -> None:
    """启动后台线程跑个人超时继续的新 run SSE 消费。"""
    def _runner() -> None:
        loop = asyncio.new_event_loop()
        try:
            asyncio.set_event_loop(loop)
            loop.run_until_complete(drive_personal_continue_async(
                agno_msg=agno_msg,
                session_function_id=session_function_id,
                session_id=session_id,
                execution_send=execution_send,
            ))
        finally:
            try:
                loop.close()
            except Exception:
                pass
            with _detached_resume_lock:
                _detached_resume_tasks.discard(thread)

    thread = threading.Thread(
        target=_runner,
        name=f"resume-personal-continue-{session_id[:8]}",
        daemon=True,
    )
    with _detached_resume_lock:
        _detached_resume_tasks.add(thread)
    thread.start()
    logger.info(
        "[timeout_session] personal continue 后台 task 已启动 session_id=%s",
        session_id)


def _resume_personal_session(*, chat_session, user, uid_fallback,
                             last_user_input, session_id, source,
                             log_tag) -> ResumeSessionResult:
    """个人/非主持群会话兜底：prepare_agno_task 用 last_user_input 开新 run + detached SSE。"""
    from django.contrib.auth import get_user_model
    from asgiref.sync import async_to_sync
    from agent.services.agno_trigger_service import TriggerParams, prepare_agno_task
    from agent.utils.hil_pause import clear_hil_pause_context

    group_name = ''
    if getattr(chat_session, 'group_id', None):
        group_name = (chat_session.group.name or '').strip()

    target_user = user or getattr(chat_session, 'user', None)
    if not target_user and uid_fallback:
        User = get_user_model()
        try:
            email_prefix = uid_fallback.split('@')[0] if '@' in uid_fallback else uid_fallback
            target_user = User.objects.filter(username=email_prefix).first()
        except Exception:
            target_user = None
    if not target_user:
        return ResumeSessionResult(False, '无法确定用户身份，请前往网页端操作', submitted=False)

    try:
        result = async_to_sync(prepare_agno_task)(TriggerParams(
            group_name=group_name,
            message=last_user_input,
            user=target_user,
            session_id=session_id,
            source=source,
            trigger='api',
        ))
    except Exception as exc:
        logger.error(
            '[%s] resume prepare exception session=%s err=%s',
            log_tag, session_id, exc, exc_info=True)
        return ResumeSessionResult(False, '发起对话失败，请前往网页端操作', submitted=False)

    if not getattr(result, 'success', False) or not getattr(result, 'agno_msg', None):
        logger.warning(
            '[%s] resume prepare failed session=%s err=%s',
            log_tag, session_id, getattr(result, 'error', 'unknown'))
        return ResumeSessionResult(False, '发起对话失败，请前往网页端操作', submitted=False)

    # 个人超时恢复前先清掉旧 pause ctx。旧 Redis 可能残留上一轮 hitl_id，渲染新卡时
    # 覆盖 DB 并导致「该卡片已过期」。随后 detached SSE 消费新 run，新的 pause 会重新落盘。
    try:
        clear_hil_pause_context(session_id)
    except Exception as exc:
        logger.warning(
            '[%s] resume clear pause ctx failed session=%s err=%s',
            log_tag, session_id, exc)

    spawn_detached_personal_continue(
        agno_msg=result.agno_msg,
        session_function_id=result.session_function_id,
        session_id=session_id,
        execution_send=getattr(result, 'execution_send', None),
    )
    return ResumeSessionResult(True, f'已发起继续对话（{session_id[:8]}）', submitted=True)




def resume_timeout_session(*, chat_session, user=None, agno_fallback_email='',
                           uid_fallback='', source='im_card',
                           log_tag='resume') -> ResumeSessionResult:
    """超时会话「继续对话」公共入口：取最近 user_input，按会话类型分流重开一轮。

    调用方需先自行解析 ``chat_session`` 并完成鉴权（IM 用 uid 匹配、web 用 request.user）。
    本函数负责：running/review 忙态守卫 → 取最近 user_input → 主持群 / 个人会话分流。

    - 主持群（主持群模型 moderator_enabled 且 active/done）：走
      ``bots.moderator._finalize_and_resume`` 广播 IM 群。
    - 个人 / 非主持群会话：走 ``prepare_agno_task`` 用 last_user_input 开新 run + detached SSE。

    :param user: 归属新 run 的用户；为空时回落 ``chat_session.user`` 或 ``uid_fallback`` 前缀。
    :param agno_fallback_email: 拼 agno_user_id 的兜底邮箱（IM 传 uid，web 传 user.email）。
    :param source: prepare_agno_task 的来源标记（IM 卡片回调，web 可传 'api'）。
    """
    from agent.utils.agno import fetch_session_runs_history

    session_id = chat_session.session_id

    if chat_session.status in ['running', 'review']:
        return ResumeSessionResult(False, '会话正在进行，无法发起下一轮对话', submitted=True)

    agno_user_id = session_commons.get_agno_user_id_for_session(
        session_id,
        fallback_group=(chat_session.group.name if getattr(chat_session, 'group_id', None) else ''),
        fallback_email=agno_fallback_email,
    )
    rounds = fetch_session_runs_history(session_id, user_id=agno_user_id)
    if not rounds:
        return ResumeSessionResult(False, '无法获取历史消息，请前往网页端操作', submitted=False)

    last_user_input = (rounds[0].get('user_input') or '').strip()
    if not last_user_input:
        return ResumeSessionResult(False, '无法获取历史消息，请前往网页端操作', submitted=False)

    # 主持群分支属于 IM 域生命周期（E5）；未注册或非主持群时走通用个人会话重开。
    from agent import extensions
    from agent.extensions import SLOT_HITL_LIFECYCLE
    lifecycle = extensions.get(SLOT_HITL_LIFECYCLE)
    if lifecycle is not None:
        try:
            mod_result = lifecycle.moderator_resume(
                chat_session=chat_session, text=last_user_input,
                session_id=session_id, log_tag=log_tag)
        except Exception as exc:  # noqa: BLE001 - 主持群分支异常不阻断通用重开
            logger.warning('[%s] moderator resume failed, fallback personal: %s',
                           log_tag, exc)
            mod_result = None
        if mod_result is not None:
            return mod_result

    return _resume_personal_session(
        chat_session=chat_session, user=user, uid_fallback=uid_fallback,
        last_user_input=last_user_input, session_id=session_id,
        source=source, log_tag=log_tag)


def terminate_timeout_session(session_id: str) -> bool:
    """终止超时会话：把 ``status='timeout'`` 的会话改为 cancelled。

    仅对 timeout 态生效（条件 update），命中返回 True，否则 False（非 timeout / 不存在）。
    """
    affected = ChatSession.objects.filter(
        session_id=session_id,
        status='timeout',
    ).update(status='cancelled')
    return bool(affected)
