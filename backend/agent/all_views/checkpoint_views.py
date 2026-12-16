import json
import logging

import httpx
from django.http import StreamingHttpResponse
from rest_framework import status
from rest_framework.permissions import IsAuthenticated
from rest_framework.response import Response
from rest_framework.views import APIView

from agent.models import ChatSession
from agent.utils.agno import _build_headers, _append_session_id, stream_checkpoint_continue
from agent.utils.session_commons import get_agno_run_mode_id
from aiplatform import settings
from api.permissions import InGroupPermission, DepartmentAdminPermission, SystemAdminPermission
from django.shortcuts import get_object_or_404

logger = logging.getLogger(__name__)

CHECKPOINT_PERMISSIONS = [
    IsAuthenticated,
    InGroupPermission | DepartmentAdminPermission | SystemAdminPermission,
]


class CheckpointListView(APIView):
    """GET /checkpoints?session_id=xxx&run_id=xxx

    获取指定 workflow run 的 checkpoint 列表。
    """
    permission_classes = CHECKPOINT_PERMISSIONS

    def get(self, request):
        session_id = request.query_params.get('session_id', '').strip()
        run_id = request.query_params.get('run_id', '').strip()

        if not session_id or not run_id:
            return Response(
                {'error': '缺少必要参数: session_id 或 run_id'},
                status=status.HTTP_400_BAD_REQUEST,
            )

        get_object_or_404(ChatSession, session_id=session_id)

        base_url = settings.AGNO_BASE_URL.rstrip('/')
        workflow_id = get_agno_run_mode_id()
        url = f"{base_url}/workflows/{workflow_id}/runs/{run_id}/checkpoints"
        url = _append_session_id(url, session_id)

        try:
            resp = httpx.get(url, headers=_build_headers(), timeout=30.0)
        except httpx.HTTPError as exc:
            logger.error(f"[Checkpoint] 请求失败: {exc}")
            return Response(
                {'error': f'请求 checkpoint 列表失败: {exc}'},
                status=status.HTTP_502_BAD_GATEWAY,
            )

        if resp.status_code != 200:
            return Response(
                {'error': f'HTTP {resp.status_code}, {resp.text[:500]}'},
                status=status.HTTP_502_BAD_GATEWAY,
            )

        return Response(resp.json())


class CheckpointContinueView(APIView):
    """POST /checkpoints/continue

    从指定 checkpoint 继续运行。

    请求体:
        run_id: workflow_run_id
        session_id: 会话 ID
        continue_from: checkpoint 的 message_index
        input: 可选，追加到上下文的新输入
        stream: 可选，默认 true。false 时只返回触发结果
    """
    permission_classes = CHECKPOINT_PERMISSIONS

    def post(self, request):
        run_id = (request.data.get('run_id') or '').strip()
        session_id = (request.data.get('session_id') or '').strip()
        continue_from = request.data.get('continue_from')
        input_text = (request.data.get('input') or '').strip()
        stream = str(request.data.get('stream', 'true')).lower() in ('true', '1', 'yes')

        if not run_id or not session_id or continue_from is None:
            return Response(
                {'error': '缺少必要参数: run_id, session_id 或 continue_from'},
                status=status.HTTP_400_BAD_REQUEST,
            )

        try:
            continue_from = int(continue_from)
        except (TypeError, ValueError):
            return Response(
                {'error': 'continue_from 必须为整数'},
                status=status.HTTP_400_BAD_REQUEST,
            )

        get_object_or_404(ChatSession, session_id=session_id)

        base_url = settings.AGNO_BASE_URL.rstrip('/')
        workflow_id = get_agno_run_mode_id()

        logger.info(f"[Checkpoint] continue session_id={session_id}, continue_from={continue_from}, stream={stream}")

        if stream:
            async def event_stream():
                try:
                    async for evt in stream_checkpoint_continue(
                        base_url=base_url,
                        workflow_id=workflow_id,
                        run_id=run_id,
                        session_id=session_id,
                        continue_from=continue_from,
                        input_text=input_text,
                    ):
                        yield f"data: {json.dumps(evt, ensure_ascii=False)}\n\n"
                except Exception as exc:
                    error_event = json.dumps({
                        "event": "CheckpointContinueError",
                        "content": str(exc),
                    }, ensure_ascii=False)
                    yield f"data: {error_event}\n\n"

            response = StreamingHttpResponse(
                event_stream(),
                content_type="text/event-stream",
            )
            response["Cache-Control"] = "no-cache"
            response["X-Accel-Buffering"] = "no"
            return response

        # 非流式模式：复用 stream_checkpoint_continue（Agno 仍 stream=true），
        # 取第一个事件确认触发成功即返回
        import asyncio

        async def _get_first_event():
            async for evt in stream_checkpoint_continue(
                base_url=base_url,
                workflow_id=workflow_id,
                run_id=run_id,
                session_id=session_id,
                continue_from=continue_from,
                input_text=input_text,
            ):
                return evt
            return None

        try:
            first_evt = asyncio.run(_get_first_event())
        except Exception as exc:
            logger.error(f"[Checkpoint] 触发失败: {exc}")
            return Response(
                {'error': f'checkpoint continue 触发失败: {exc}'},
                status=status.HTTP_502_BAD_GATEWAY,
            )

        if first_evt and first_evt.get('_agno_error'):
            return Response(
                {'error': first_evt.get('content', '触发失败')},
                status=status.HTTP_502_BAD_GATEWAY,
            )
        return Response({'status': 'triggered', 'first_event': first_evt})
