import asyncio
import uuid
from decimal import Decimal, InvalidOperation
from django.utils import timezone
import logging
import httpx
import requests
from rest_framework.views import PermissionDenied, status
from agent.consumers.base import WORKER_GROUP_PREFIX
from agent.utils import session_commons
from agent.utils import timeout_session
from django.http import StreamingHttpResponse
from django.db import transaction
from django.views import View
from django.utils.decorators import method_decorator
from django.views.decorators.csrf import csrf_exempt
from asgiref.sync import sync_to_async, async_to_sync
from channels.layers import get_channel_layer
from rest_framework import viewsets
from rest_framework.permissions import AllowAny
from django.http import Http404
from agent.utils.agno import _build_headers
from agent.utils.bm_utils import handle_bm_chat
from agent.utils.session_commons import get_agno_run_mode_id
from agent.utils.common import clean_character_mixed
from agent.filters import (
    ChatSessionFilter, DocsetEnabledFilter, SessionFunctionFilter, SkillEnabledFilter,
    TaskInfoFilter, TaskLogFilter, HitlTimeoutConfigFilter,
)
from agent.utils.session_view_helper import _build_bm_result, _handle_review_runs, _replay_taskinfo_events, update_session_activity, compute_session_stats, get_session_data
from api.models import AdminUser, BmResult, Group, GroupUser
from agent.models import (
    ChatSession, ChatSessionPin, DocsetEnabled, PlatformSigningKey, SessionFunction, SkillEnabled, SkillVersion, TaskLog,
    TaskInfo,
    DigitalWorker, ShareToken, HitlTimeoutConfig, SessionRedmineTicket, AsyncJob,
)
from agent.serializers import (
    AsyncJobSerializer,
    ChatSessionSerializer, DocsetEnabledSerializer, PlatformSigningKeySerializer, SessionFunctionSerializer, SkillEnabledSerializer,
    TaskLogSerializer, TaskInfoSerializer,
    ShareTokenSerializer, HitlTimeoutConfigSerializer,
)
from aiplatform import settings
from api.permissions import GROUP_COMMON_PERMISSIONS, GROUP_COMMON_PERMISSIONS_WITH_ROBOT, GROUP_COMMON_PERMISSIONS_WITHOUT_ROBOT, BugAgentSessionPermission, DepartmentAdminPermission, ShareTokenPermission, TestAgentSessionPermission, SRSRobotPermission, ReadOnlyPermission, SystemAdminPermission, BasePermission as ApiBasePermission
from rest_framework.decorators import action
from rest_framework.pagination import LimitOffsetPagination
from django.shortcuts import get_object_or_404
from rest_framework.response import Response
from api.permissions import InGroupPermission, IsAuthenticated, SystemAdminPermission
from api.storage.common import resolve_access_url
from rest_framework.views import APIView
from django.db.models import F, Q, Exists, OuterRef, Subquery
from django.contrib.auth.decorators import login_required
from django.http import JsonResponse
from django.core.cache import cache
from agent.utils.signing import build_keypair

TITLE_LOCK_CACHE_KEY = "chat_session_title_locked:{session_id}"
TITLE_MAX_LENGTH = 255


logger = logging.getLogger(__name__)

# Agno Workflow 服务地址（由 settings.AGNO_* 提供）


class ChatSessionViewSet(viewsets.ModelViewSet):
    """聊天会话 CRUD 接口"""
    queryset = ChatSession.objects.filter(deleted=False).order_by('-id')
    serializer_class = ChatSessionSerializer
    filterset_class = ChatSessionFilter
    pagination_class = LimitOffsetPagination
    permission_classes = GROUP_COMMON_PERMISSIONS_WITH_ROBOT

    # 前端点击打开会话链接时 group 与 session 所属组可能不一致，这些接口以 session 为准
    SESSION_GROUP_AUTHORITATIVE_ACTIONS = ('runs', 'session_meta', 'skills', 'bm_docsets')

    @property
    def session_group_authoritative(self):
        return getattr(self, 'action', None) in self.SESSION_GROUP_AUTHORITATIVE_ACTIONS
    
    
    def get_queryset(self):
        user = self.request.user
        pin_first = self.request.query_params.get('pin_first', None)
        # IM 讨论群展示信息不再在此预取：改由
        # ChatSessionListSerializer 一次性经 E4 批量取得，核心不触碰 IM related_name。
        queryset = super().get_queryset().filter(deleted=False).annotate(
            is_pinned=Exists(
                ChatSessionPin.objects.filter(user=user, chat_session=OuterRef('pk'))
            ),
            redmine_url=Subquery(
                SessionRedmineTicket.objects.filter(
                    session_id=OuterRef('pk'),
                ).exclude(source_url='').order_by('-created_at').values('source_url')[:1]
            ),
        )
        if pin_first:
            queryset = queryset.order_by('-is_pinned', '-id')
        else:
            queryset = queryset.order_by('-id')
        # 返回用户可见的全量并集：
        # 1) private：自己创建的 + 被显式分享给自己的 + 所在组的组管理员(GA)可见本组全部 private
        # 2) project：自己创建的 / related_person 包含自己 / shared_usernames 包含自己
        # scope 维度的进一步过滤由 ChatSessionFilter 在 filters.py 中完成
        scope = self.request.query_params.get('scope', None)
        if scope == 'all':
            ga_group_ids = GroupUser.objects.filter(
                username=user.username, role='GA').values_list('group_id', flat=True)
            private_q = Q(scope='private') & (
                Q(user=user)
                | Q(shared_usernames__contains=[user.username])
                | Q(group_id__in=ga_group_ids)
            )
            project_q = Q(scope='project')
        else:
            private_q = Q(scope='private') & (
                Q(user=user)
                | Q(shared_usernames__contains=[user.username])
            )
            project_q = Q(scope='project')
        return queryset.filter(private_q | project_q)
    
    def perform_delete(self, instance):
        instance.deleted = True
        instance.save()
        
    @action(detail=False, methods=['post'], url_path='delete')
    def delete(self, request, pk=None):
        session_ids = request.data.get('session_ids', None)
        group_name = request.data.get('group_name', None)
        if not session_ids or not group_name:
            return Response(
                status=status.HTTP_400_BAD_REQUEST,
                data={'error': 'session_ids and group_name are required'})

        base = ApiBasePermission(request)
        is_admin = base.system_admin or base.group_admin

        qs = ChatSession.objects.filter(
            session_id__in=session_ids, group__name=group_name,
            deleted=False,
        )
        # 自己的会话可删；scope=project 的会话仅项目管理员/系统管理员可删
        cond = Q(user=request.user)
        if is_admin:
            cond = cond | Q(scope='project')
        affected = qs.filter(cond).update(deleted=True)

        if affected == 0:
            return Response(
                status=status.HTTP_403_FORBIDDEN,
                data={'error': 'no session deleted; not owner or insufficient permission',
                      'requested': session_ids})
        return Response(status=status.HTTP_200_OK, data={'deleted': affected})

    @action(detail=False, methods=['post'], url_path='timeout-action',
            permission_classes=GROUP_COMMON_PERMISSIONS_WITH_ROBOT)
    def timeout_action(self, request, pk=None):
        """超时会话操作：resume（继续对话）/ terminate（终止，status timeout→cancelled）。

        - resume：委托 timeout_session.resume_timeout_session（与 IM 卡片同套分流逻辑）。
        - terminate：仅把 status='timeout' 的会话条件 update 为 cancelled。
        """
        session_id = request.data.get('session_id')
        action_type = request.data.get('action')
        if not session_id or action_type not in ('resume', 'terminate'):
            return Response(
                status=status.HTTP_400_BAD_REQUEST,
                data={'error': "session_id and action('resume'|'terminate') are required"})

        session = get_object_or_404(ChatSession, session_id=session_id, deleted=False)

        # 鉴权：owner / scope=project / 被显式分享者，与 get_queryset 口径一致
        allowed = (
            session.user_id == request.user.id
            or session.scope == 'project'
            or request.user.username in (session.shared_usernames or [])
        )
        if not allowed:
            return Response(
                status=status.HTTP_403_FORBIDDEN,
                data={'error': 'no permission for this session'})

        if action_type == 'terminate':
            ok = timeout_session.terminate_timeout_session(session_id)
            if not ok:
                return Response(
                    status=status.HTTP_400_BAD_REQUEST,
                    data={'error': '仅超时会话可终止'})
            return Response(status=status.HTTP_200_OK,
                            data={'session_id': session_id, 'status': 'cancelled'})

        result = timeout_session.resume_timeout_session(
            chat_session=session,
            user=request.user,
            agno_fallback_email=getattr(request.user, 'email', '') or '',
            source='api',
            log_tag='chat_session_resume',
        )
        if result.success:
            return Response(status=status.HTTP_200_OK,
                            data={'session_id': session_id, 'detail': result.message})
        return Response(status=status.HTTP_400_BAD_REQUEST,
                        data={'error': result.message})

    # @action(detail=False, methods=['get'], url_path='detail')
    # def session_detail(self, request, pk=None):
    #     group = request.query_params.get('group', None)
    #     session_id = request.query_params.get('session_id', None)
    #     url = f"{settings.AGNO_BASE_URL}/sessions/{session_id}?type={settings.AGNO_MODE[:-1]}"
    #     response = proxy_api_request(request, url, 'GET')
    #     return response
    
    # 注意权限顺序：ShareTokenPermission 必须放前面。DRF 的 OR 短路求值——若
    # IsAuthenticated&组员分支先通过，ShareTokenPermission 不会执行、也就不会挂
    # request._share_token_obj，视图里 is_share 为 False 退回 get_queryset() 按
    # private 归属过滤 ⇒ 组内普通成员打开别人的分享链接会 404。
    @action(detail=False, methods=['get'], url_path='runs',
            permission_classes=[ShareTokenPermission | (IsAuthenticated & (
                InGroupPermission | DepartmentAdminPermission
                | SystemAdminPermission | BugAgentSessionPermission))])
    def runs(self, request, pk=None):
        session_id = request.query_params.get('session_id', None)
        # 加强一下鉴权：系统管理员可访问所有 runs；会话所属组的组管理员(GA)可访问本组
        # 全部会话（含别人的 private），无需 scope=all；其他人只能访问自己有权限的 runs。
        base = ApiBasePermission(request)
        is_admin = base.system_admin or base.group_admin
        is_share = hasattr(request, '_share_token_obj')
        if is_share or is_admin:
            session = get_object_or_404(
                ChatSession, session_id=session_id, deleted=False)
        else:
            # 用户直接复制前端链接进来时，要能区分「会话不存在」和「有会话但没权限」，
            # 否则两者都 404，前端只能提示“会话不存在”。
            session = get_object_or_404(
                ChatSession, session_id=session_id, deleted=False)
            if not self.get_queryset().filter(pk=session.pk).exists():
                return Response(
                    status=status.HTTP_403_FORBIDDEN,
                    data={'error': '无权限访问该会话'})

        # 关联 IM 讨论群精简信息（群号/群名/状态），无关联群为 None。
        # 各返回分支顶层注入群信息字段，供前端直接判断是否已拉群、群号多少。
        # share_token 路径（外部分享链接）一律置 None——不向组外/外部访问者
        # 暴露内部 IM 群号；保留键（null）以与鉴权调用的返回结构保持一致。
        if is_share:
            im_group_info = None
        else:
            im_group_info = session_commons.get_session_im_group_info(session)

        # ── TaskInfo 事件补发 ──
        # 用户重连或刷新页面时会调用 runs，此时若曾经推送过的 TaskInfo
        # start/stop 事件已错过，前端将无法恢复任务进行/结束的 UI 状态。
        # 这里根据数据库里现有 TaskInfo 记录按 (session_id, run_id) 维度
        # 重新推送一次 mode=start / mode=stop 事件，让前端能够补齐状态。
        # 失败仅记录日志，绝不影响 runs 主流程。
        try:
            _replay_taskinfo_events(session, session_id, request.user)
        except Exception as exc:
            logger.warning(
                f"[WS][Replay] TaskInfo 补发失败: session_id={session_id}, error={exc}"
            )

        # 知识库类型：从 BmResult 表获取结果
        if session.session_type == 'bm':
            bm_record = BmResult.objects.filter(session_id=session_id).first()
            if not bm_record:
                return Response(status=status.HTTP_404_NOT_FOUND, data={'error': '结果未找到'})
            results = _build_bm_result(bm_record, im_group_info=im_group_info)
            if not is_share:
                return Response([results])
            else:
                results['title'] = session.title
                results['session_id'] = session_id
                results['group_name'] = session.group.name
                return Response([results])

        # ── Review 类型：从 KnowledgeReview 表获取审核数据 ──
        if session.trigger_source == 'knowledge-review':
            return _handle_review_runs(request, session, session_id,
                                            im_group_info=im_group_info)

        headers = {}
        if session.agent == get_agno_run_mode_id() or not session.agent:
            url = f"{settings.AGNO_BASE_URL}/sessions/{session_id}/runs?type={settings.AGNO_MODE[:-1]}"
            headers = _build_headers()
        else:
            get_worker = DigitalWorker.objects.filter(
                name=session.agent, is_active=True).first()
            if not get_worker:
                return Response(status=status.HTTP_404_NOT_FOUND, data={'error': 'agent not found'})
            base_urls = get_worker.agent_url.split('/')
            session_type = base_urls[-2].rstrip('s')  # "teams" → "team", "agents" → "agent", "workflows" → "workflow"
            base_url = '/'.join(base_urls[0:-2])
            url = f"{base_url}/sessions/{session_id}/runs?type={session_type}"
        
        return self._proxy_runs_response(url, headers=headers)

    def _proxy_runs_response(self, url, headers=None):
        """直接代理 Agno 响应，不做 JSON 解析/注入，避免大响应体内存问题。

        第五份：明确区分**回源失败/无此历史/无权/正常**，前端不得从空列表推断
        "没有内容"或"任务成功"。执行成功与 IM 交付状态在 ``session_meta`` 分开呈现。
        """
        try:
            response = requests.get(url, headers=headers, timeout=30, stream=True)
            if response.status_code == 404:
                logger.info('获取会话运行记录：无此历史或不可回源 (404)')
                return Response({
                    'status': 'unavailable',
                    'error': '运行记录不存在或历史不可回源',
                }, status=status.HTTP_404_NOT_FOUND)
            if response.status_code in (401, 403):
                return Response({
                    'status': 'forbidden',
                    'error': '无权访问该运行记录',
                }, status=response.status_code)
            if response.status_code != 200:
                error_text = response.text[:500] if response.text else ''
                logger.error('获取会话运行记录失败: HTTP %s, %s', response.status_code, error_text)
                return Response({
                    'status': 'source_unavailable',
                    'error': '获取会话运行记录失败: HTTP %s' % response.status_code,
                    'details': error_text,
                }, status=response.status_code)
            content_type = response.headers.get('Content-Type', 'application/json')
            django_resp = StreamingHttpResponse(
                response.iter_content(chunk_size=8192),
                content_type=content_type,
                status=response.status_code,
            )
            django_resp['X-Agent-Runs-Status'] = 'ok'
            return django_resp
        except requests.exceptions.RequestException as exc:
            logger.error('获取会话运行记录失败: %s', exc)
            return Response({
                'status': 'source_unavailable',
                'error': '获取会话运行记录失败: %s' % exc,
            }, status=500)

    @action(detail=False, methods=['get'], url_path='session-meta',
            permission_classes=[ShareTokenPermission | (IsAuthenticated & (
                InGroupPermission | DepartmentAdminPermission
                | SystemAdminPermission | BugAgentSessionPermission))])
    def session_meta(self, request, pk=None):
        """返回 session 元数据，原先注入到 runs 响应中的字段统一由此接口提供。"""
        session_id = request.query_params.get('session_id', None)
        base = ApiBasePermission(request)
        is_admin = base.system_admin or base.group_admin
        is_share = hasattr(request, '_share_token_obj')
        if is_share or is_admin:
            session = get_object_or_404(
                ChatSession, session_id=session_id, deleted=False)
        else:
            # 同 runs：会话不存在 404，存在但无权访问 403。
            session = get_object_or_404(
                ChatSession, session_id=session_id, deleted=False)
            if not self.get_queryset().filter(pk=session.pk).exists():
                return Response(
                    status=status.HTTP_403_FORBIDDEN,
                    data={'error': '无权限访问该会话'})

        im_group_info = None if is_share else session_commons.get_session_im_group_info(session)

        redmine_url = ''
        if not is_share and session.redmine_issue_id:
            ticket = SessionRedmineTicket.objects.filter(
                session=session, issue_id=str(session.redmine_issue_id)
            ).exclude(source_url='').order_by('-created_at').first()
            redmine_url = ticket.source_url if ticket else ''

        async_jobs = AsyncJobSerializer(
            AsyncJob.objects.filter(session_id=session_id), many=True).data

        result = {
            'session_id': session_id,
            'title': session.title,
            'scope': session.scope,
            'group_name': session.group.name,
            'platform_status': session.status,
            'im_group': im_group_info,
            'redmine_issue_id': None if is_share else session.redmine_issue_id,
            'redmine_url': redmine_url,
            'async_jobs': async_jobs,
        }
        if not is_share:
            # 第五份：执行状态与 IM 交付状态分开呈现，不用"未送达"改写执行结果。
            # IM 交付状态属 E4 展示补充；未启用时返回既有 linked=false 兜底结构。
            from agent import extensions
            from agent.extensions import SLOT_DISPLAY
            display = extensions.get(SLOT_DISPLAY)
            if display is None:
                result['im_delivery'] = {'linked': False,
                                           'delivery_state': 'unknown'}
            else:
                try:
                    result['im_delivery'] = display.batch_delivery_status(
                        session_ids=[session_id]).get(session_id, {
                            'linked': False, 'delivery_state': 'unknown'})
                except Exception as exc:  # noqa: BLE001 - 观测失败不影响主流程
                    logger.warning('IM 交付状态查询失败 session=%s err=%s',
                                   session_id, exc)
                    result['im_delivery'] = {'linked': False,
                                               'delivery_state': 'unknown'}
        return Response(result)

    def _get_session_for_agent(self, session_id):
        if self.request.user.username == 'bugagent_robot':
            return get_object_or_404(
                ChatSession,
                session_id=session_id,
                deleted=False,
            )
        return get_object_or_404(
            self.get_queryset(),
            session_id=session_id,
        )

    @action(detail=False, methods=['get'], url_path='skills',
            permission_classes=GROUP_COMMON_PERMISSIONS_WITH_ROBOT)
    def skills(self, request, pk=None):
        session_id = request.query_params.get('session_id', None)
        run_id = request.query_params.get('run_id', None)
        session = self._get_session_for_agent(session_id)
        # 优先从 SessionFunction 读取，未找到时回退 ChatSession
        sf_qs = SessionFunction.objects.filter(session_id=session_id)
        # run_id 可选：传了就只取该 run 的记录，没传则合并整个会话
        if run_id:
            sf_qs = sf_qs.filter(run_id=run_id)
        sf = sf_qs.values_list('skills_file_urls', flat=True)
        results = []
        seen_skill_ids = set()  # 用于记录已经见过的skill_id
        
        for item in sf:
            if item:
                for skill_item in item:
                    skill_id = skill_item.get('skill_id')
                    if skill_id and skill_id not in seen_skill_ids:
                        results.append(skill_item)
                        seen_skill_ids.add(skill_id)
                    elif not skill_id:  # 如果没有skill_id，仍然添加
                        results.append(skill_item)
        
        # url 需要签名
        for result in results:
            if result.get('url'):
                result['url'] = resolve_access_url(result['url'])
        return Response(results)
    
    @action(detail=False, methods=['get'], url_path='bm_docsets',
            permission_classes=GROUP_COMMON_PERMISSIONS_WITH_ROBOT)
    def bm_docsets(self, request, pk=None):
        session_id = request.query_params.get('session_id', None)
        session = self._get_session_for_agent(session_id)
        # 优先从 SessionFunction 读取，未找到时回退 ChatSession
        sf = SessionFunction.objects.filter(
            session_id=session_id).values_list('bm_docsets', flat=True)
        results = []
        seen_docset_ids = set()  # 用于记录已经见过的docset_id
        
        for item in sf:
            if item:
                for docset_item in item:
                    docset_id = docset_item.get('docset_id')
                    if docset_id and docset_id not in seen_docset_ids:
                        results.append(docset_item)
                        seen_docset_ids.add(docset_id)
                    elif not docset_id:  # 如果没有docset_id，仍然添加
                        results.append(docset_item)
        
        return Response(results)
    
    @action(detail=False, methods=['post'], url_path='bm_chat',
            permission_classes=GROUP_COMMON_PERMISSIONS_WITH_ROBOT)
    def bm_chat(self, request, pk=None):
        session_id = request.data.get('session_id', None)
        bm_docset_id = request.data.get('docset_id', [])
        input = request.data.get('input', None)
        session = self._get_session_for_agent(session_id)
        if not input:
            return Response(status=status.HTTP_400_BAD_REQUEST, data={'error': 'input is required'})
        if not isinstance(bm_docset_id, list) or not bm_docset_id:
            return Response(status=status.HTTP_400_BAD_REQUEST, data={'error': 'docset_id must be a list and cannot be empty'})
        return handle_bm_chat(request, session, bm_docset_id, input)
        
    
    @action(detail=False, methods=['post'], url_path='title',
            permission_classes=GROUP_COMMON_PERMISSIONS_WITH_ROBOT)
    def title(self, request, pk=None):
        """更新标题"""
        session_id = request.data.get('session_id', None)
        title = request.data.get('title', None)
        if not session_id or not title:
            return Response(
                status=status.HTTP_400_BAD_REQUEST,
                data={'error': 'session_id and title are required'}
                )
        # 标题字段为 varchar(255)，在写库前统一截断，避免异常输出触发数据库错误。
        title = title[:TITLE_MAX_LENGTH]
        # bugagent robot 不允许覆盖调用方在创建会话时显式传入的标题
        if request.user.username == "bugagent_robot":
            try:
                locked = cache.get(TITLE_LOCK_CACHE_KEY.format(session_id=session_id))
            except Exception as e:
                logger.warning(f"读取 title lock 缓存失败，放行: {e}")
                locked = False
            if locked:
                return Response(
                    status=status.HTTP_403_FORBIDDEN,
                    data={'error': 'title locked by trigger caller, bugagent robot cannot overwrite'}
                )
        self._get_session_for_agent(session_id)
        ChatSession.objects.filter(
            session_id=session_id, deleted=False).update(title=title)
        return Response(status=status.HTTP_200_OK)
    
    # info 接口允许更新的字段白名单
    INFO_ALLOWED_FIELDS = {'notifier', 'title', 'scope', 'shared_usernames', 'related_person'}

    @action(detail=False, methods=['post'], url_path='info',
            permission_classes=GROUP_COMMON_PERMISSIONS_WITH_ROBOT)
    def info(self, request, pk=None):
        """通用 session 信息更新（仅限白名单字段）。

        请求体：
        {
            "session_id": "必填",
            "title": "可选",
            "notifier": "可选",
            "scope": "可选",
            "shared_usernames": "可选",
            "related_person": "可选"
        }
        """
        session_id = request.data.get('session_id', None)
        if not session_id:
            return Response(
                status=status.HTTP_400_BAD_REQUEST,
                data={'error': 'session_id is required'})
        
        related_person = request.data.get('related_person', None)
        if related_person is not None:
            if not isinstance(related_person, list):
                return Response(
                    status=status.HTTP_400_BAD_REQUEST,
                    data={'error': 'related_person must be a list'})
            related_person = [clean_character_mixed(p.split('@')[0]) for p in related_person if p]
        
        notifier = request.data.get('notifier', None)
        if notifier is not None:
            if not isinstance(notifier, list):
                return Response(
                    status=status.HTTP_400_BAD_REQUEST,
                    data={'error': 'notifier must be a list'})

        # 从请求体中提取白名单字段
        update_fields = {
            k: v for k, v in request.data.items()
            if k in self.INFO_ALLOWED_FIELDS and v is not None
        }
        # 用清洗后的值覆盖
        if related_person is not None:
            update_fields['related_person'] = related_person
        if not update_fields:
            return Response(
                status=status.HTTP_400_BAD_REQUEST,
                data={'error': f'at least one field from {sorted(self.INFO_ALLOWED_FIELDS)} is required'})

        self._get_session_for_agent(session_id)
        affected = ChatSession.objects.filter(
            session_id=session_id, deleted=False).update(**update_fields)
        if affected == 0:
            return Response(
                status=status.HTTP_404_NOT_FOUND,
                data={'error': 'session not found'})
        return Response(status=status.HTTP_200_OK)

    @action(detail=False, methods=['post'], url_path='pin')
    def pin(self, request, pk=None):
        """置顶/取消置顶（个人维度）。

        请求体：
        {
            "session_id": "必填",
            "pinned": true/false
        }
        """
        session_id = request.data.get('session_id', None)
        pinned = request.data.get('pinned', True)
        session = self._get_session_for_agent(session_id)
        if pinned:
            ChatSessionPin.objects.get_or_create(user=request.user, chat_session=session)
        else:
            ChatSessionPin.objects.filter(user=request.user, chat_session=session).delete()
        return Response(status=status.HTTP_200_OK)

    @action(detail=False, methods=['post'], url_path='activity',
            permission_classes=(IsAuthenticated, SystemAdminPermission | BugAgentSessionPermission))
    def activity(self, request, pk=None):
        """供 agent 更新 session 状态和/或最近动态，支持单独传某一个值，也支持同时传。

        请求体：
        {
            "session_id": "必填",
            "status": "可选，pending/running/completed/failed/review/cancelled",
            "last_activity": "可选，JSON 对象",
            "timestamp": "可选，数值类型（秒或毫秒，agent 端生成的事件时间戳）。同一 session_id 仅处理比上一次更晚的请求，过期请求直接丢弃。"
        }

        last_activity schema：
        {
            "running_agents": [
                {"name": "VISIONQA AGENT", "message": "正在滚动比对第4段置攻动画的碰撞盒重合率..."}
            ],
            "running_agents_total": 4,
            "agents": [
                {"name": "Orchestrator",      "status": "completed", "order": 1},
                {"name": "CrashAnalyzeAgent", "status": "running",   "order": 2},
                {"name": "JiraAgent",         "status": "error",     "order": 3}
            ],
            "review": {
                "type": "button_action | choice | confirm | input",
                "agent_name": "Crash Agent",
                "title": "Crash Agent请求确认",
                "message": "...",
                "buttons":      [{"label": "...", "value": "..."}],
                "options":      [{"label": "...", "value": "..."}],
                "input_fields": [{"label": "...", "field": "...", "placeholder": ""}],
                "confirm_text": "确认",
                "cancel_text":  "取消",
                "detail_url":   ""
            }
        }
        """
        session_id = request.data.get('session_id', None)
        new_status = request.data.get('status', None)
        new_last_activity = request.data.get('last_activity', None)
        new_timestamp = request.data.get('timestamp', None)
        reason = request.data.get('reason', None)

        # 入口日志：打印原始请求体，便于排查乱序/回退/矛盾态
        logger.info("[activity] recv: %s", request.data)

        # hitl timeout 时 status 为 timeout
        if reason == 'hitl timeout':
            new_status = 'timeout'

        # ── 参数初步核验 ──
        if not session_id:
            return Response(
                status=status.HTTP_400_BAD_REQUEST,
                data={'error': 'session_id is required'})
        if new_status is None and new_last_activity is None:
            return Response(
                status=status.HTTP_400_BAD_REQUEST,
                data={'error': 'at least one of status or last_activity is required'})
        if new_status is not None:
            valid_statuses = [c[0] for c in ChatSession.TASK_STATUS_CHOICES]
            if new_status not in valid_statuses:
                return Response(
                    status=status.HTTP_400_BAD_REQUEST,
                    data={'error': f'status must be one of {valid_statuses}'})
        if new_last_activity is not None and not isinstance(new_last_activity, dict):
            return Response(
                status=status.HTTP_400_BAD_REQUEST,
                data={'error': 'last_activity must be a JSON object'})

        # 解析 timestamp（若提供）
        # 用 Decimal 解析，避免 float 在 19 位纳秒时间戳上的精度丢失（ULP≈256ns）。
        # ts_value=None 时不做 ts 校验，退化为普通更新（兼容旧调用方）。
        ts_value = None
        if new_timestamp is not None:
            try:
                ts_value = Decimal(str(new_timestamp))
            except (InvalidOperation, ValueError, TypeError):
                return Response(
                    status=status.HTTP_400_BAD_REQUEST,
                    data={'error': 'timestamp must be a number'})

        code, data = update_session_activity(
            session_id, new_status, new_last_activity, ts_value, reason)
        if data is not None:
            return Response(status=code, data=data)
        return Response(status=code)
    

    @action(detail=False, methods=['post'], url_path='redmine-ticket',
            permission_classes=GROUP_COMMON_PERMISSIONS_WITH_ROBOT)
    def redmine_ticket(self, request, pk=None):
        """Agent 回调端点：外部 agent 上报 Redmine 工单，复用 upsert + 异步 enrichment。

        请求体：
        {
            "session_id": "必填",
            "host": "必填，Redmine host 或 URL（经 normalize_redmine_host 归一化）",
            "issue_id": "必填，工单号",
            "source": "可选，默认 agent"
        }

        权限由 ``GROUP_COMMON_PERMISSIONS_WITH_ROBOT`` 保证调用方属于 session 所属 group。
        session 不存在/已删除返回 404；缺字段返回 400。新建或升级 ticket 时触发异步
        enrichment；既有完整记录幂等返回 200 不重复触发。
        """
        session_id = request.data.get('session_id')
        host = request.data.get('host')
        issue_id = request.data.get('issue_id')
        source = request.data.get('source') or 'agent'

        if not session_id or not host or not issue_id:
            return Response(
                status=status.HTTP_400_BAD_REQUEST,
                data={'error': 'session_id, host and issue_id are required'})

        session = ChatSession.objects.filter(
            session_id=session_id, deleted=False).first()
        if session is None:
            return Response(
                status=status.HTTP_404_NOT_FOUND,
                data={'error': 'session_not_found'})

        from agent.utils.redmine_capture import (
            normalize_redmine_host, upsert_redmine_ticket)
        from agent.tasks import enrich_session_redmine_ticket

        normalized_host = normalize_redmine_host(host)
        if not normalized_host:
            return Response(
                status=status.HTTP_400_BAD_REQUEST,
                data={'error': 'invalid host'})

        created, ticket = upsert_redmine_ticket(
            session, normalized_host, str(issue_id),
            source=source, resolution_source=SessionRedmineTicket.RESOLUTION_AGENT)
        if created and ticket is not None:
            enrich_session_redmine_ticket.delay(ticket.id)
        return Response(status=status.HTTP_200_OK, data={
            'session_id': session_id,
            'host': normalized_host,
            'issue_id': str(issue_id),
            'ticket_id': getattr(ticket, 'id', None) if ticket else None,
            'created': created,
        })

    @action(detail=False, methods=['get'], url_path='stats',
            permission_classes=GROUP_COMMON_PERMISSIONS_WITHOUT_ROBOT)
    def stats(self, request, pk=None):
        """任务统计聚合接口：返回各状态计数 + 按 related_person 分人统计。

        GET /chat-session/stats/?group_name=xxx&created_after=...&created_before=...&username=...&trigger_in=...
        返回:
        {
            "running": N, "review": N, "completed": N, "total": N,
            "person_stats": [
                {"person": "username", "review": 2, "incomplete": 5, "completed": 10, "completion_rate": 66.67},
                ...
            ]
        }
        """
        queryset = self.filter_queryset(self.get_queryset())
        # 不包括机器人（agent）触发的会话user.username in ["bugagentRobot", "bugagent_robot"]
        queryset = queryset.exclude(user__username__in=[
            "bugagent_robot", "testagent_robot"])
        related_me = request.query_params.get('related_me')
        related_person = request.query_params.get('related_person')
        counts = compute_session_stats(queryset, related_me, related_person, request.user)
        return Response(counts)

    @action(detail=False, methods=['post'], url_path='scope',
            permission_classes=GROUP_COMMON_PERMISSIONS_WITHOUT_ROBOT)
    def scope(self, request, pk=None):
        """切换 session 的可见范围（personal / project）"""
        session_id = request.data.get('session_id', None)
        new_scope = request.data.get('scope', None)
        if not session_id or not new_scope:
            return Response(
                status=status.HTTP_400_BAD_REQUEST,
                data={'error': 'session_id and scope are required'})
        if new_scope not in ('private', 'project'):
            return Response(
                status=status.HTTP_400_BAD_REQUEST,
                data={'error': 'scope must be private or project'})

        # 获取旧的 scope 和 session 信息，用于后续 WebSocket 推送
        current = ChatSession.objects.filter(
            session_id=session_id, user=request.user
        ).values(
            'scope', 'title', 'status', 'trigger', 'trigger_source',
            'last_activity', 'created_at', 'group__name',
            'user__username', 'user__last_name', 'related_person',
        ).first()
        if not current:
            return Response(
                status=status.HTTP_404_NOT_FOUND,
                data={'error': 'session not found or no permission'})

        old_scope = current['scope']

        # 如果 scope 没有变化，直接返回
        if old_scope == new_scope:
            return Response(status=status.HTTP_200_OK)

        ChatSession.objects.filter(
            session_id=session_id, user=request.user
        ).update(scope=new_scope)

        # ── WebSocket 推送 ──
        group_name = current['group__name']

        if old_scope == 'private' and new_scope == 'project':
            # 个人可见 → 组可见：发送 NewTaskStarted 事件
            session_commons.push_new_task_started(
                session_id=session_id,
                group_name=group_name,
                title=current['title'],
                status=current['status'],
                trigger=current['trigger'],
                trigger_source=current['trigger_source'],
                scope=new_scope,
                user_display_name=current['user__last_name'] or current['user__username'],
                created_at=current['created_at'],
                last_activity=current['last_activity'],
                related_person=current['related_person'] or [],
                owner_username=current['user__username'] or '',
            )
        elif old_scope == 'project' and new_scope == 'private':
            # 组可见 → 个人可见：发送 TaskRemoved 事件
            session_commons.push_task_removed(
                session_id=session_id,
                group_name=group_name,
                related_person=current['related_person'] or [],
                owner_username=current['user__username'] or '',
            )

        return Response(status=status.HTTP_200_OK)


class SkillEnabledViewSet(viewsets.ModelViewSet):
    """技能启用 CRUD 接口"""
    queryset = SkillEnabled.objects.all().order_by('-id')
    filterset_class = SkillEnabledFilter
    serializer_class = SkillEnabledSerializer
    permission_classes = GROUP_COMMON_PERMISSIONS_WITHOUT_ROBOT
    
    def _build_response(self, serializer, instance):
        """构建响应，若 default_mount=True 且该组超过 10 个默认挂载则附带 warning"""
        resp = serializer.data
        if instance.default_mount:
            mount_count = SkillEnabled.objects.filter(
                group=instance.group, default_mount=True
            ).count()
            if mount_count > 10:
                resp['warning'] = f"默认挂载的skill目前已有{mount_count}个，建议控制在10个以内" 
        return Response(resp)

    def create(self, request, *args, **kwargs):
        """创建技能启用记录（POST）

        支持传入 default_mount 一步完成启用+设置挂载模式。
        当 default_mount=True 且该组默认挂载数超过 10 个时，响应附带 warning。
        """
        serializer = self.get_serializer(data=request.data)
        serializer.is_valid(raise_exception=True)
        self.perform_create(serializer)
        instance = serializer.instance
        return self._build_response(serializer, instance)

    def update(self, request, *args, **kwargs):
        """更新技能启用记录（PUT/PATCH）

        当 default_mount 被设为 True 后，若该 group 默认挂载数超过 10 个，
        响应中会附带 warning 软提示。
        """
        partial = kwargs.pop('partial', False)
        instance = self.get_object()
        serializer = self.get_serializer(instance, data=request.data, partial=partial)
        serializer.is_valid(raise_exception=True)
        self.perform_update(serializer)
        return self._build_response(serializer, instance)

    @action(detail=False, methods=['post'], url_path='disable')
    def disable(self, request, pk=None):
        group_name = request.data.get('group_name') or request.query_params.get('group_name', None)
        group = request.data.get('group') or request.query_params.get('group', None)
        skill_ids = request.data.get('skill_ids', [])
        if group_name:
            group = get_object_or_404(Group, name=group_name)
        elif group:
            group = get_object_or_404(Group, id=group)
        else:
            raise Http404(f"Group {group_name} or group {group} not found")
        if not isinstance(skill_ids, list):
            return Response({'error': 'skill_ids must be a list'}, status=status.HTTP_400_BAD_REQUEST)
        if skill_ids:
            SkillEnabled.objects.filter(group=group, skill_id__in=skill_ids).delete()
        return Response(status=status.HTTP_200_OK)

    


class DocsetEnabledViewSet(viewsets.ModelViewSet):
    """知识库文档集启用 CRUD 接口"""
    queryset = DocsetEnabled.objects.all().order_by('-id')
    filterset_class = DocsetEnabledFilter
    serializer_class = DocsetEnabledSerializer
    permission_classes = GROUP_COMMON_PERMISSIONS_WITHOUT_ROBOT

    def _build_response(self, serializer, instance):
        resp = serializer.data
        if instance.default_mount:
            mount_count = DocsetEnabled.objects.filter(
                group=instance.group, default_mount=True
            ).count()
            if mount_count > 10:
                resp['warning'] = f"默认挂载的docset目前已有{mount_count}个，建议控制在10个以内"
        return Response(resp)

    def create(self, request, *args, **kwargs):
        serializer = self.get_serializer(data=request.data)
        serializer.is_valid(raise_exception=True)
        self.perform_create(serializer)
        instance = serializer.instance
        return self._build_response(serializer, instance)

    def update(self, request, *args, **kwargs):
        partial = kwargs.pop('partial', False)
        instance = self.get_object()
        serializer = self.get_serializer(instance, data=request.data, partial=partial)
        serializer.is_valid(raise_exception=True)
        self.perform_update(serializer)
        return self._build_response(serializer, instance)

    @action(detail=False, methods=['post'], url_path='disable')
    def disable(self, request, pk=None):
        group_name = request.data.get('group_name') or request.query_params.get('group_name', None)
        group = request.data.get('group') or request.query_params.get('group', None)
        docset_ids = request.data.get('docset_ids', [])
        if group_name:
            group = get_object_or_404(Group, name=group_name)
        elif group:
            group = get_object_or_404(Group, id=group)
        else:
            raise Http404("Group not found")
        if not isinstance(docset_ids, list):
            return Response({'error': 'docset_ids must be a list'}, status=status.HTTP_400_BAD_REQUEST)
        if docset_ids:
            DocsetEnabled.objects.filter(group=group, docset_id__in=docset_ids).delete()
        return Response(status=status.HTTP_200_OK)


class TaskInfoViewSet(viewsets.ModelViewSet):
    """任务信息 CRUD 接口"""
    queryset = TaskInfo.objects.all()
    serializer_class = TaskInfoSerializer
    filterset_class = TaskInfoFilter
    permission_classes = [
        IsAuthenticated, 
        InGroupPermission | DepartmentAdminPermission \
            | SystemAdminPermission | SRSRobotPermission]
    
    @action(detail=False, methods=['post'], url_path='video')
    def video(self, request, pk=None):
        stream = request.data.get('stream', None)
        session_id = request.data.get('session_id', None)
        run_id = request.data.get('run_id', None)
        if not session_id:
            ids = stream.split('_') if stream else []
            if len(ids) != 2:
                return Response(
                    {'error': 'Invalid stream format, expected sessionId_runId'},
                    status=status.HTTP_400_BAD_REQUEST)
            session_id = ids[0]
            run_id = ids[1]
        video_url = request.data.get('video_url') or ''
        TaskInfo.objects.filter(
                session_id=session_id, run_id=run_id, stream=stream
            ).update(video_url=video_url, status=2)
        try:
            group_name = ChatSession.objects.get(session_id=session_id).group.name
        except (ChatSession.DoesNotExist, TaskInfo.DoesNotExist):
            return Response(
                {'error': 'Session Invalid'},
                status=status.HTTP_200_OK)
        consumer_group_name = f"multi_agent_session_{session_id}"
        session_commons.push_task_info(
            consumer_group_name=consumer_group_name,
            session_id=session_id,
            run_id=run_id,
            stream=stream,
            group_name=group_name,
            status=2,
            video_url=video_url,
        )
        return Response(status=status.HTTP_200_OK)
    
    @action(detail=False, methods=['post'], url_path='stop')
    def stop(self, request, pk=None):
        return self.video(request, pk)
    
    @action(detail=False, methods=['post'], url_path='start')
    def start(self, request, pk=None):
        stream = request.data.get('stream', None)
        session_id = request.data.get('session_id', None)
        run_id = request.data.get('run_id', None)
        label = request.data.get('label', '')
        metadata = request.data.get('metadata', None)
        if not session_id:
            ids = stream.split('_') if stream else []
            if len(ids) != 2:
                return Response(
                    {'error': 'Invalid stream format, expected sessionId_runId'},
                    status=status.HTTP_400_BAD_REQUEST)
            session_id = ids[0]
            run_id = ids[1]
        TaskInfo.objects.create(
            session_id=session_id,
            run_id=run_id,
            status=0,
            stream=stream,
            label=label,
            metadata=metadata or {},
        )
        try:
            group_name = ChatSession.objects.get(session_id=session_id).group.name
    
        except (ChatSession.DoesNotExist, TaskInfo.DoesNotExist):
            return Response(
                {'error': 'Session Invalid'},
                status=status.HTTP_200_OK)
        consumer_group_name = f"multi_agent_session_{session_id}"
        session_commons.push_task_info(
            consumer_group_name=consumer_group_name,
            session_id=session_id,
            run_id=run_id,
            stream=stream,
            group_name=group_name,
            status=0,
            label=label,
            metadata=metadata,
        )
        return Response(status=status.HTTP_200_OK)
        

def _visible_session_ids(request):
    """Return a lazy DB subquery; never materialize all visible sessions."""
    token = getattr(request, '_share_token_obj', None)
    if token is not None:
        return ChatSession.objects.filter(
            pk=token.chat_session_id,
            deleted=False,
        ).values('session_id')

    if request.user.username == 'bugagent_robot':
        return ChatSession.objects.filter(
            deleted=False,
        ).values('session_id')

    user = request.user
    # 系统管理员可见全部会话
    if AdminUser.objects.filter(username=user.username).exists():
        return ChatSession.objects.filter(
            deleted=False,
        ).values('session_id')

    private = Q(scope='private', user=user) | Q(
        scope='private', shared_usernames__contains=[user.username])
    if request.query_params.get('scope') == 'all':
        ga_group_ids = GroupUser.objects.filter(
            username=user.username, role='GA').values('group_id')
        private |= Q(scope='private', group_id__in=ga_group_ids)
    return ChatSession.objects.filter(
        deleted=False,
    ).filter(private | Q(scope='project')).values('session_id')
    
    
class SessionAttachmentViewSet(viewsets.ModelViewSet):
    """会话附件 CRUD 接口"""
    queryset = SessionFunction.objects.all().order_by("id")
    serializer_class = SessionFunctionSerializer
    permission_classes = [
        IsAuthenticated,
        ShareTokenPermission | InGroupPermission | DepartmentAdminPermission
        | SystemAdminPermission | BugAgentSessionPermission,
    ]
    filterset_class = SessionFunctionFilter
    # 前端点击打开会话链接时 group 与 session 所属组可能不一致，以 session 为准
    session_group_authoritative = True

    def get_queryset(self):
        queryset = super().get_queryset()
        session_ids = _visible_session_ids(self.request)
        return queryset.filter(session_id__in=session_ids)
    
    def list(self, request, *args, **kwargs):
        queryset = self.filter_queryset(self.get_queryset())
        serializer = self.get_serializer(queryset, many=True)
        data = serializer.data
        attachments = []
        for item in data:
            temp = item.get('files', [])
            if temp:
                for f in temp:
                    if isinstance(f, dict):
                        f['session_id'] = item.get('session_id')
                        f['run_id'] = item.get('run_id')
            attachments.extend(temp)
        return Response(attachments)
    

class SessionFunctionViewSet(viewsets.ModelViewSet):
    """会话函数调用记录 CRUD 接口"""
    queryset = SessionFunction.objects.all().order_by("id")
    serializer_class = SessionFunctionSerializer
    permission_classes = [
        IsAuthenticated,
        ShareTokenPermission | InGroupPermission | DepartmentAdminPermission
        | SystemAdminPermission,
    ]
    filterset_class = SessionFunctionFilter
    # 前端点击打开会话链接时 group 与 session 所属组可能不一致，以 session 为准
    session_group_authoritative = True

    def get_queryset(self):
        queryset = super().get_queryset()
        session_ids = _visible_session_ids(self.request)
        return queryset.filter(session_id__in=session_ids)


# SessionDataView is defined below.
class SessionDataView(APIView):
    """HTTP API 获取 Session 关联数据"""
    
    permission_classes = (IsAuthenticated, SystemAdminPermission | BugAgentSessionPermission)
    # 前端点击打开会话链接时 group 与 session 所属组可能不一致，以 session 为准
    session_group_authoritative = True
    
    def get(self, request):
        """获取 session 的所有关联数据的 HTTP 接口"""
        try:
            session_id = request.query_params.get("session_id", "")
            if not session_id:
                return JsonResponse(
                    {"error": "session_id is required"}, 
                    status=400
                )
            
            # 获取 ChatSession
            try:
                session = ChatSession.objects.get(session_id=session_id)
            except ChatSession.DoesNotExist:
                return JsonResponse(
                    {"error": f"Session {session_id} not found"}, 
                    status=404
                )
            run_id = request.query_params.get("run_id", "")
            response_data = get_session_data(session_id, run_id, session)
            return JsonResponse(response_data, status=200)
        except Exception as e:
            logger.error(f"[SessionData][HTTP] 异常: {e}", exc_info=True)
            return JsonResponse(
                {"error": f"Internal server error: {str(e)}"}, 
                status=500
            )


# ---------------------------------------------------------------------------
# 自动化任务 ViewSet
# ---------------------------------------------------------------------------

from agent.models import AutomatedTask, AutomatedTaskRunLog, TASK_TYPE_SCHEDULED
from agent.serializers import AutomatedTaskSerializer, AutomatedTaskRunLogSerializer
from agent.filters import AutomatedTaskFilter
from agent.all_views.notify_config_views import TaskNotifyInlineListMixin


class AutomatedTaskViewSet(TaskNotifyInlineListMixin, viewsets.ModelViewSet):
    """
    自动化任务 CRUD API。

    所有接口均需通过 ?group_name=xxx 传入所属组名称进行鉴权，缺失时返回 400。

    list     GET    /agent/automated-tasks
    create   POST   /agent/automated-tasks
    retrieve GET    /agent/automated-tasks/{id}
    update   PUT    /agent/automated-tasks/{id}
    destroy  DELETE /agent/automated-tasks/{id}
    pause    POST   /agent/automated-tasks/{id}/pause
    resume   POST   /agent/automated-tasks/{id}/resume
    logs     GET    /agent/automated-tasks/{id}/logs
    recent_logs GET /agent/automated-tasks/{id}/recent-logs
    """
    serializer_class = AutomatedTaskSerializer
    notify_task_type = TASK_TYPE_SCHEDULED
    permission_classes = [IsAuthenticated, InGroupPermission |  DepartmentAdminPermission | BugAgentSessionPermission | SystemAdminPermission]
    pagination_class = LimitOffsetPagination
    filterset_class = AutomatedTaskFilter
    
    def get_queryset(self):
        qs = AutomatedTask.objects.filter(deleted=False).select_related(
            'periodic_task').prefetch_related('digital_worker_refs', 'expert_teams')
        # 可选：按 group_name 过滤（?group_name=xxx）,返回自己创建的和项目组公共的
        group_name = self.request.query_params.get('group_name')
        if group_name:
            qs = qs.filter(group__name=group_name.lower())
        
        # 只返回自己创建的 private 任务 + 项目组公共的 project 任务
        qs = qs.filter(
            Q(scope='private', user=self.request.user) | Q(scope='project')
        )
        
        return qs

    def retrieve(self, request, *args, **kwargs):
        """获取单个任务：动态绑定（目标/发布/外放版本）的版本日任务顺带回源刷新，随对象返回最新 cached_date。"""
        instance = self.get_object()
        if instance.frequency_type == AutomatedTask.FREQ_VERSION_DAY:
            from agent.utils import version_day as vd
            if vd.parse_version_id((instance.vd_config or {}).get('field_key')) in (
                    vd.WEEK_VERSION_ID, vd.CURRENT_RELEASE_VERSION_ID, vd.CURRENT_CUSTOM_VERSION_ID):
                try:
                    vd.refresh_binding(instance, cache=True)
                except Exception:
                    logger.warning('[VersionDay] retrieve refresh task_id=%s failed',
                                   instance.id, exc_info=True)
        serializer = self.get_serializer(instance)
        return Response(serializer.data)

    @action(detail=True, methods=['post'], url_path='pause')
    def pause(self, request, pk=None):
        """暂停任务：版本日任务改 vd_config.enabled，其余禁用 PeriodicTask。"""
        task = self.get_object()
        if task.frequency_type == AutomatedTask.FREQ_VERSION_DAY:
            task.vd_config['enabled'] = False
            task.save(update_fields=['vd_config', 'updated_at'])
        elif task.periodic_task:
            task.periodic_task.enabled = False
            task.periodic_task.save(update_fields=['enabled'])
        return Response({'status': 'paused'})

    @action(detail=True, methods=['post'], url_path='resume')
    def resume(self, request, pk=None):
        """恢复任务：版本日任务改 vd_config.enabled，其余启用 PeriodicTask。"""
        task = self.get_object()
        if task.frequency_type == AutomatedTask.FREQ_VERSION_DAY:
            task.vd_config['enabled'] = True
            task.save(update_fields=['vd_config', 'updated_at'])
        elif task.periodic_task:
            task.periodic_task.enabled = True
            task.periodic_task.save(update_fields=['enabled'])
        return Response({'status': 'resumed'})

    @action(detail=False, methods=['get'], url_path='version-date-fields')
    def version_date_fields(self, request):
        """版本日候选集：本周版本置顶 + 全部 open/locked + 最近 2 个 closed，每项带 effective_date。

        ?group_name=xxx 必填；?refresh=true 强制回源（cache=False）。
        返回 {source_status: ok|empty|unavailable, groups: [...]}。
        """
        from api.models import Redmine
        from api.platforms.internal import RedmineApi
        from agent.utils import version_day as vd

        group_name = request.query_params.get('group_name')
        if not group_name:
            return Response({'msg': '缺少 group_name'}, status=status.HTTP_400_BAD_REQUEST)

        redmine_cfg = Redmine.objects.filter(group__name=group_name.lower()).first()
        if redmine_cfg is None:
            return Response({'source_status': 'empty', 'groups': []})

        refresh = request.query_params.get('refresh') in ('1', 'true', 'True')
        api = RedmineApi(redmine_cfg.host, project=redmine_cfg.project)
        ok, versions = api.list_versions(cache=not refresh)
        if not ok:
            return Response({'source_status': 'unavailable', 'groups': []})

        special_value = None
        if group_name.lower() == getattr(settings, 'VERSION_DAY_SPECIAL_GROUP', ''):
            ok, current = api.get_current_custom_version('外放版本', cache=not refresh)
            if ok:
                special_value = current.get(vd.VD_FIELD)
        else:
            ok, release = api.get_current_release_version(cache=not refresh)
            if ok:
                special_value = release.get(vd.VD_FIELD)

        groups = vd.build_field_options(versions, group_name=group_name, special_value=special_value)
        return Response({'source_status': 'ok' if groups else 'empty', 'groups': groups})

    @action(detail=True, methods=['get'], url_path='logs')
    def logs(self, request, pk=None):
        """获取任务执行历史日志（分页）。"""
        task = self.get_object()
        qs = task.run_logs.select_related('task')
        page = self.paginate_queryset(qs)
        if page is not None:
            serializer = AutomatedTaskRunLogSerializer(page, many=True)
            return self.get_paginated_response(serializer.data)
        serializer = AutomatedTaskRunLogSerializer(qs, many=True)
        return Response(serializer.data)

    @action(detail=True, methods=['get'], url_path='recent-logs')
    def recent_logs(self, request, pk=None):
        """获取该定时任务最近 10 条执行记录（不分页，按触发时间倒序）。"""
        task = self.get_object()
        logs = task.run_logs.select_related('task')[:10]
        return Response(AutomatedTaskRunLogSerializer(logs, many=True).data)


def automated_task_list_page(request):
    """渲染自动化任务列表页面（Django Template）。支持 ?group_name=xxx 过滤。"""
    from django.shortcuts import render as django_render
    from django.middleware.csrf import get_token
    get_token(request)
    group_name = request.GET.get('group_name', '')
    return django_render(request, 'agent/automated_task_list.html', {'group_name': group_name})


class AutomatedTaskViewSetForAgent(AutomatedTaskViewSet):
    """给 Agent 端使用的自动化任务接口，仅支持创建、启用、禁用。

    create   POST   /agent/automated-tasks-api/
    pause    POST   /agent/automated-tasks-api/{id}/pause/
    resume   POST   /agent/automated-tasks-api/{id}/resume/
    """
    http_method_names = ['post', 'head', 'options']

    def perform_create(self, serializer):
        # 允许指定创建人：request.user 可能是机器人账号，
        # 通过请求体 create_user（email）指定真实创建人；未传或找不到时回退 request.user。
        user = self.request.user
        create_email = self.request.data.get('create_user_email')
        if create_email:
            from django.contrib.auth.models import User
            user = User.objects.filter(email=create_email).first() or self.request.user
        serializer.save(source='agent', user=user)
    


class ShareTokenViewSet(viewsets.ModelViewSet):
    """ChatSession 分享令牌管理"""
    serializer_class = ShareTokenSerializer
    permission_classes = [IsAuthenticated]
    http_method_names = ['get', 'post', 'delete']

    def _session_queryset(self):
        view = ChatSessionViewSet()
        view.request = self.request
        return view.get_queryset()

    def get_queryset(self):
        session_id = self.request.query_params.get(
            'session_id') or self.request.data.get("session_id")
        if not session_id:
            return ShareToken.objects.none()
        return ShareToken.objects.filter(
            chat_session__in=self._session_queryset().filter(session_id=session_id)
        ).order_by('-created_at')

    def create(self, request):
        session_id = request.data.get("session_id")
        session = get_object_or_404(
            self._session_queryset(), session_id=session_id)
        serializer = self.get_serializer(data=request.data)
        serializer.is_valid(raise_exception=True)
        serializer.save(chat_session=session, created_by=request.user)
        return Response(serializer.data, status=status.HTTP_201_CREATED)

    def destroy(self, request, session_id=None, pk=None):
        try:
            token_obj = ShareToken.objects.get(
                pk=pk,
                chat_session__session_id=session_id,
                chat_session__user=request.user,
            )
        except ShareToken.DoesNotExist:
            return Response(status=status.HTTP_404_NOT_FOUND)
        token_obj.is_active = False
        token_obj.save(update_fields=['is_active'])
        return Response(status=status.HTTP_204_NO_CONTENT)


class HitlTimeoutConfigViewSet(viewsets.ModelViewSet):
    """HITL 超时自动处理配置 CRUD"""
    queryset = HitlTimeoutConfig.objects.all().order_by('-id')
    serializer_class = HitlTimeoutConfigSerializer
    filterset_class = HitlTimeoutConfigFilter
    permission_classes = GROUP_COMMON_PERMISSIONS_WITHOUT_ROBOT
    pagination_class = LimitOffsetPagination

    def perform_create(self, serializer):
        serializer.save(created_by=self.request.user)

    def perform_update(self, serializer):
        serializer.save()
        
        
class SigningKeyViewSet(viewsets.ModelViewSet):
    """用户级 RS256 签名密钥管理接口。

    仅允许操作当前登录用户 owner=self 的个人密钥；响应不含加密私钥。
    组级/全局密钥不通过本接口暴露。
    """
    permission_classes = [IsAuthenticated]
    serializer_class = PlatformSigningKeySerializer

    def get_queryset(self):
        return PlatformSigningKey.objects.filter(
            owner=self.request.user).prefetch_related('workers').order_by('-created_at')

    def create(self, request, *args, **kwargs):
        """新建密钥对：同 owner 内 name 唯一；新键设 active，其他置 False。"""
        input_ser = self.get_serializer(data=request.data)
        input_ser.is_valid(raise_exception=True)
        name = input_ser.validated_data['name']
        if PlatformSigningKey.objects.filter(
                owner=request.user, name=name).exists():
            return Response(
                {'error': f'密钥名 "{name}" 已存在，请更换名称后重试'},
                status=status.HTTP_400_BAD_REQUEST)
        key = build_keypair(group=None)
        key.owner = request.user
        key.name = name
        key.is_active = True
        key.save()
        return Response(
            PlatformSigningKeySerializer(key).data,
            status=status.HTTP_201_CREATED)

    def update(self, request, *args, **kwargs):
        instance = self.get_object()
        if 'name' in request.data:
            name = request.data['name'].strip()
            if PlatformSigningKey.objects.filter(
                    owner=request.user, name=name).exclude(pk=instance.pk).exists():
                return Response(
                    {'error': f'密钥名 "{name}" 已存在，请更换名称后重试'},
                    status=status.HTTP_400_BAD_REQUEST)
        return super().update(request, *args, **kwargs)

    @action(detail=True, methods=['post'], url_path='unbind-workers')
    def unbind_workers(self, request, *args, **kwargs):
        """一键解绑该密钥关联的所有数字员工（将 signing_key 置空）。"""
        instance = self.get_object()
        updated = instance.workers.filter(is_active=True).update(
            signing_key=None, auth_enabled=False)
        return Response({'unbound_count': updated}, status=status.HTTP_200_OK)

    def destroy(self, request, *args, **kwargs):
        """删除密钥；若仍被数字员工绑定，列出关联的数字员工并拒绝删除。"""
        instance = self.get_object()
        bound_workers = list(
            instance.workers.filter(is_active=True)
            .values('id', 'name', 'display_name')
        )
        if bound_workers:
            return Response(
                {'error': '密钥仍被数字员工绑定，无法删除；请先解绑',
                 'bound_workers': bound_workers},
                status=status.HTTP_400_BAD_REQUEST)
        instance.delete()
        return Response(status=status.HTTP_204_NO_CONTENT)


@login_required
def hitl_timeout_config_page(request):
    """渲染 HITL 超时配置管理页面"""
    from django.shortcuts import render as django_render
    from django.middleware.csrf import get_token
    get_token(request)
    return django_render(request, 'agent/hitl_timeout_config.html')
