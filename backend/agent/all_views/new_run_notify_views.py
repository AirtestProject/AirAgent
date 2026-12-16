import asyncio
import json
import logging

from asgiref.sync import sync_to_async
from channels.layers import get_channel_layer
from django.http import JsonResponse
from django.utils.decorators import method_decorator
from django.views import View
from django.views.decorators.csrf import csrf_exempt

from agent.models import ChatSession
from agent.utils import session_commons
from aiplatform import settings

logger = logging.getLogger(__name__)

# 模块级 task 防 GC 集合（脱离 consumer 上下文的 detached async task）
_detached_sse_tasks: set = set()


@method_decorator(csrf_exempt, name='dispatch')
class NewRunNotifyView(View):
    """主 agent 创建新一轮对话后调用此接口，后端 resume 接入 Agno SSE 流并通过
    channel_layer 将事件 relay 给前端 WebSocket。

    POST payload:
    {
        "session_id": "必填",
        "run_id": "必填，Agno 侧已启动的 run_id",
        "group_name": "必填，项目组名称",
        "last_event_index": "可选，主 agent 已消费到的事件索引（0-based），后端从此位置之后 resume",
        "workflow_id": "可选，不传则使用默认 AGNO_WORKFLOW_ID"
    }

    处理流程：
    1. 更新 ChatSession.status → running
    2. 通过 channel_layer 推送 new_run_started 事件给前端
    3. 启动 detached async task：stream_sse_resume → drive_sse_to_channel_group
    """

    def _check_permissions(self, request, group_name):
        from rest_framework.authentication import TokenAuthentication
        from rest_framework.exceptions import AuthenticationFailed
        from api.models import AdminUser, GroupUser
        auth = TokenAuthentication()
        try:
            result = auth.authenticate(request)
        except AuthenticationFailed:
            return False
        if result is None:
            return False
        user, token = result
        request.user = user
        if user.username in ["bugagent_robot"]:
            return True
        if AdminUser.objects.filter(username=user.username).exists():
            return True
        if GroupUser.objects.filter(
            username=user.username, group__name=group_name).exists():
            return True
        return False

    async def post(self, request):
        try:
            data = json.loads(request.body)
        except (json.JSONDecodeError, ValueError):
            return JsonResponse({"error": "Invalid JSON"}, status=400)

        session_id = (data.get("session_id") or "").strip()
        run_id = (data.get("run_id") or "").strip()
        group_name = (data.get("group_name") or "").strip().lower()
        workflow_id = (data.get("workflow_id") or "").strip()

        if not session_id or not run_id:
            return JsonResponse(
                {"error": "session_id and run_id are required"}, status=400)

        # 解析 last_event_index（容忍缺失，与 _handle_resume 一致）
        last_event_index = data.get("last_event_index")
        if last_event_index is not None:
            try:
                last_event_index = int(last_event_index)
            except (TypeError, ValueError):
                last_event_index = None

        # 鉴权
        has_perm = await sync_to_async(self._check_permissions)(request, group_name)
        if not has_perm:
            return JsonResponse({"error": "权限不足"}, status=403)

        # 校验 session 存在
        try:
            session = await sync_to_async(
                ChatSession.objects.get)(session_id=session_id)
        except ChatSession.DoesNotExist:
            return JsonResponse(
                {"error": f"Session not found: {session_id}"}, status=404)

        # 1. 更新 session 状态
        await sync_to_async(
            ChatSession.objects.filter(session_id=session_id).update
        )(status='running', run_id=run_id)

        # 2. 通过 channel_layer 通知前端
        channel_layer = get_channel_layer()
        consumer_group_name = f"multi_agent_session_{session_id}"

        # 3. 构建 agent_url（与 _handle_resume / GenericAgnoResumeView 同口径）
        if not workflow_id:
            workflow_id = session_commons.get_agno_run_mode_id()
        base_url = getattr(settings, 'AGNO_BASE_URL', '').rstrip('/')
        agent_url = f"{base_url}/workflows/{workflow_id}"

        from agent.utils.agno import stream_sse_resume, drive_sse_to_channel_group

        log_tag = f"NewRunRelay-{session_id[:8]}"
        logger.info(
            f"[{log_tag}] resume run_id={run_id}, "
            f"last_event_index={last_event_index}, agent_url={agent_url}")

        # 4. 启动 detached async task：resume SSE → relay 到 channel_layer
        async def _relay():
            try:
                sse_iter = stream_sse_resume(
                    agent_url=agent_url,
                    run_id=run_id,
                    last_event_index=last_event_index,
                    session_id=session_id,
                    log_tag=log_tag,
                )
                await drive_sse_to_channel_group(
                    sse_iter,
                    channel_layer=channel_layer,
                    group_name=consumer_group_name,
                    log_tag=log_tag,
                    session_id=session_id,
                )
            except Exception as exc:
                logger.error(
                    f"[{log_tag}] SSE relay 异常: {exc}", exc_info=True)
                if channel_layer:
                    try:
                        await channel_layer.group_send(
                            consumer_group_name,
                            {
                                "type": "send_data",
                                "message": {
                                    "event": "RunError",
                                    "session_id": session_id,
                                    "content": f"SSE relay error: {exc}",
                                },
                            },
                        )
                    except Exception:
                        pass

        task = asyncio.ensure_future(_relay())
        _detached_sse_tasks.add(task)
        task.add_done_callback(_detached_sse_tasks.discard)

        return JsonResponse({
            "message": "SSE relay started",
            "session_id": session_id,
            "run_id": run_id,
        }, status=200)
