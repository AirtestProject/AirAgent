import json as json_module
import asyncio
import uuid
import json
import httpx
import logging
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from rest_framework.views import status
from agent.utils import session_commons
from agent.utils.agno import _build_headers
from agent.utils.delegation import (
    check_delegation_token, sign_delegation_token, DELEGATION_AUTH_SCHEME,
)
from django.contrib.auth.models import User
from django.http import StreamingHttpResponse
from django.views import View
from django.utils.decorators import method_decorator
from django.views.decorators.csrf import csrf_exempt
from asgiref.sync import sync_to_async
from channels.db import database_sync_to_async
from rest_framework.permissions import AllowAny, IsAuthenticated
from agent.utils.common import clean_character_mixed
from agent.utils.expert_team import normalize_team_ids
from agent.utils.redmine_capture import extract_redmine_urls
from agent.utils.hil_pause import save_hil_pause_context
from api.models import AdminUser, CustomSettings, Group, GroupUser
from agent.models import (ChatSession, TestAgentSession, DelegationAuditLog)
from aiplatform import settings
from api.platforms.skills import _process_skills, get_skill_id_by_name
from api.platforms.internal import get_bm_url, resolve_bm_project
from api.platforms.proxy import proxy_api_request, proxy_api_stream_as_json_request
from django.http import JsonResponse
from rest_framework.authentication import TokenAuthentication
from rest_framework.exceptions import AuthenticationFailed
from rest_framework.views import APIView
from rest_framework.response import Response
from django.shortcuts import get_object_or_404
from api.permissions import GROUP_COMMON_PERMISSIONS_WITHOUT_ROBOT, DepartmentAdminPermission, GroupAdminPermission, SystemAdminPermission

from api.storage.common import upload_file as storage_upload_file
RESERVED_STATE_KEY_MEMORY = '_memory'

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Knowledge-Manage Workflow Trigger (HTTP SSE / JSON)
# ---------------------------------------------------------------------------

# 收到这些 event 名称时停止转发（与 sse_backup / consumers 保持一致）
_KNOWLEDGE_TERMINAL_EVENTS = {
    "WorkflowCompleted", "RunError",
    "WorkflowError", "WorkflowRunCompleted",
}


def _trigger_error_status(result) -> int:
    """参数类失败（目前为专家团解析/校验）映射 400，其余内部错误仍 500。"""
    return 400 if getattr(result, 'error_code', '') == 'invalid_params' else 500


def _sse(data: dict) -> str:
    """将字典序列化为标准 SSE 消息格式。"""
    return f"data: {json_module.dumps(data, ensure_ascii=False)}\n\n"


def sanitize_session_state_extra(extra) -> dict:
    """剥离**保留键** `_memory`。

    可信提供信封只能由服务端在进程内注入（见 `trusted_memory_envelope`）。普通 HTTP /
    网页客户端提交的 `session_state_extra` 里出现 `_memory` 一律**移除**——不报错、
    也不「尽量解读」：它永远不是可信来源。
    """
    if not isinstance(extra, dict):
        return {}
    if RESERVED_STATE_KEY_MEMORY in extra:
        logger.warning("[Agno][HTTP] 忽略 extra 中的保留键 _memory（非可信来源）")
        extra = {k: v for k, v in extra.items() if k != RESERVED_STATE_KEY_MEMORY}
    return extra


def trusted_memory_envelope(request) -> dict:
    """取出**服务端持有**的记忆信封（只认进程内挂上的属性，永不读请求参数）。

    真实 HTTP 请求的 `request` 对象不可能带 `_trusted_memory_envelope`，因此外部
    调用方**无法**伪造可信记忆身份；能挂上它的只有同进程的可信启动路径
    （IM 接入层的 `trigger_workflow`）。
    """
    envelope = getattr(request, '_trusted_memory_envelope', None)
    return dict(envelope) if isinstance(envelope, dict) else {}


def trusted_execution_config(request):
    """取出**服务端持有**的冻结执行配置（§4.3）。

    与可信记忆信封同一边界：只认进程内挂上的 ``_trusted_execution_config`` 属性，
    普通 HTTP/actionData/extra **无法**构造可信配置；缺省（未挂属性/显式 None）
    返回 ``None``，走既有公共 trigger 行为。属性存在但不是本进程构造的
    ``EffectiveExecutionConfig`` ⇒ ``ValueError``（由 view 局部捕获转 400）。
    """
    config = getattr(request, '_trusted_execution_config', None)
    if config is None:
        return None
    # 配置类型识别属 IM 域（E6）；核心不做 isinstance，也不 import IM 类型。
    from agent import extensions
    from agent.extensions import SLOT_EXECUTION_CONFIG
    provider = extensions.get(SLOT_EXECUTION_CONFIG)
    if provider is not None and provider.is_config(value=config):
        return config
    raise ValueError('execution_config must be an EffectiveExecutionConfig')


def trusted_execution_attempt_spec(request):
    """取出**服务端持有**的实际输入 attempt spec（仅进程内属性，不可由 HTTP 构造）。

    外部请求体/extra 中即使出现同名键也不会被读取；只有同进程可信启动路径
    （IM 接入层的 ``trigger_workflow``）能挂上该属性。

    缺省（未挂属性/显式 None）返回 ``None``（公共/仅冻结配置路径不变）。属性一旦
    出现即为**显式声明**：``{}``、非 dict、``pcs_id`` 非正整数（bool/str 均拒）一律
    ``ValueError``——不猜测、不做字符串数字兼容，由 view 局部捕获转 400。
    """
    spec = getattr(request, '_trusted_execution_attempt_spec', None)
    if spec is None:
        return None
    if not isinstance(spec, dict):
        raise ValueError('execution_attempt_spec must be a dict')
    pcs_id = spec.get('pcs_id')
    if isinstance(pcs_id, bool) or not isinstance(pcs_id, int) or pcs_id <= 0:
        raise ValueError(
            'execution_attempt_spec requires a positive integer pcs_id')
    return dict(spec)


def _derive_issue_id_from_url(url: str) -> str:
    """从 redmine_url 提取 issue_id：优先 /issues/<id> 路径，兜底取链接最后一段数字。"""
    parsed = extract_redmine_urls(url)
    if parsed:
        return parsed[0]['issue_id']
    last = (url or '').rstrip('/').rsplit('/', 1)[-1]
    return last if last.isdigit() else ''


# ======================== Agno HTTP API Trigger ========================

@method_decorator(csrf_exempt, name='dispatch')
class BaseAgnoTriggerView(View):
    """Agno HTTP API 触发器基类，提供公共的权限检查、WebSocket 连接和消息解析"""
    
    validate_session_group = False

    def check_permissions(self, request, group_name):
        """手动执行 Token 认证 + 权限检查"""

        # 手动做 Token 认证（Django 原生 View 不会自动处理 Token）
        auth = TokenAuthentication()
        try:
            result = auth.authenticate(request)
        except AuthenticationFailed:
            return False

        if result is None:
            return False

        user, token = result
        # 将认证后的用户挂到 request 上，后续逻辑可用
        request.user = user

        # 权限检查
        if user.username in ["testagent_robot"]:
            return True
        request._agno_is_admin = AdminUser.objects.filter(
            username=user.username).exists()
        if request._agno_is_admin:
            return True
        roles = list(GroupUser.objects.filter(
            username=user.username, group__name=group_name
        ).values_list('role', flat=True))
        request._agno_group_name = group_name
        request._agno_is_group_admin = 'GA' in roles
        return bool(roles)

    async def dispatch(self, request, *args, **kwargs):
        # 权限检查（包含 ORM 查询，需要 sync_to_async）
        # 从请求中提取 group_name，兼容 JSON body 和 multipart form-data 两种格式
        group_name = None
        body_data = {}
        # 优先从 POST form data 中读取（multipart/form-data）
        if request.POST.get("group_name"):
            group_name = request.POST.get("group_name").lower()
        else:
            # 尝试从 JSON body 中读取（application/json）
            try:
                body_data = json_module.loads(request.body)
                if 'group_name' in body_data:
                    group_name = body_data['group_name'].lower()
                elif 'project_id' in body_data:
                    group_name = body_data['project_id'].lower()
            except (json_module.JSONDecodeError, ValueError):
                pass
        if not group_name:
            return JsonResponse({"error": "group_name or project_id is required"}, status=400)
        has_perm = await sync_to_async(self.check_permissions)(request, group_name)
        if not has_perm:
            return JsonResponse({"error": "权限不足"}, status=403)
        if self.validate_session_group:
            session_id = request.POST.get('session_id') or body_data.get('session_id')
            if session_id:
                if not isinstance(session_id, str):
                    return JsonResponse({"error": "session_id must be a string"}, status=400)
                session = await sync_to_async(
                    ChatSession.objects.filter(session_id=session_id.strip())
                    .order_by('-id').values('group__name').first
                )()
                if session is not None and (
                    session['group__name'] or ''
                ).lower() != group_name:
                    return JsonResponse({"error": "Session not found"}, status=404)
        return await super().dispatch(request, *args, **kwargs)
    
    async def _start_agno_task(self, agno_msg):
        """启动 Agno 任务并等待启动确认"""
        return await session_commons.start_agno_task(agno_msg)
    
    def _parse_agno_message(self, raw: str) -> dict | None:
        """解析 Agno WebSocket 消息，兼容纯 JSON 和 SSE 两种格式"""
        return session_commons.parse_agno_message(raw)

    @sync_to_async
    def _save_session_function(self, session_id: str, run_id: str,
                               skills_ids: list = None, skills_file_urls: list = None,
                               bm_docsets: list = None,
                               files: list = None,
                               digital_workers: list = None,
                               post_hook: dict = None,
                               created_by=None):
        """将本轮对话保存为一条 SessionFunction（含可选 created_by）。

        变更（project-scope-shared-user-id）：每一轮对话都创建一条记录；
        ``created_by`` 用于在多人协作的项目会话中还原“本轮发起人”。
        """
        return session_commons.save_session_function(
            session_id, run_id,
            skills_ids=skills_ids,
            skills_file_urls=skills_file_urls,
            bm_docsets=bm_docsets,
            files=files,
            digital_workers=digital_workers,
            post_hook=post_hook,
            created_by=created_by,
        )
    
    @sync_to_async
    def _update_function_run_id(self, function_id: int, run_id: str):
        """Agno 返回后，根据 SessionFunction id 精确回填 run_id"""
        session_commons.update_session_function_run_id(function_id, run_id)
        
        
    @sync_to_async
    def _resolve_digital_workers(self, worker_names: list) -> list:
        """根据 DigitalWorker name 列表查询数据库，返回格式化的数字员工信息列表
        
        Args:
            worker_names: DigitalWorker 的 name 列表，如 ["ango-direct-workflow", "testcase-ai"]
        
        Returns:
            格式化的数字员工列表，每项为:
            {"name": "...", "agent_url": "...", "description": "...", "display_name": "..."}
        """
        from agent.models import DigitalWorker
        
        if not worker_names:
            return []
        
        names = [str(n).strip() for n in worker_names if n]
        if not names:
            return []
        
        workers = DigitalWorker.objects.filter(name__in=names, is_active=True)
        result = []
        for w in workers:
            result.append({
                "name": w.name,
                "agent_url": w.agent_url,
                "description": w.description,
                "display_name": w.display_name,
            })
        
        logger.info(f"[Agno][HTTP] 从 digital_workers 解析到 {len(result)}/{len(names)} 个有效数字员工")
        return result


class BugAgentAgnoTriggerView(BaseAgnoTriggerView):
    """HTTP API 触发 Bug Agent Agno 任务（继承自 BaseAgnoTriggerView）"""
    
    async def post(self, request):
        """触发 Agno 任务的 HTTP 接口
        
        Payload 示例:
        {
            "event": "session.finished",
            "session_id": "a1b2c3d4",
            "title": "",
            "status": "finished",
            "project_id": "demo",
            "client_id": "agent-01",
            "hostname": "test-machine-01",
            "workflow_run_id": "",
            "start_time": "2026-03-24T10:00:00",
            "end_time": "2026-03-24T10:15:30",
            "duration_seconds": 930.0,
            "log_count": 42,
            "error_count": 2,
            "warning_count": 5,
            "video_url": "",
            "dashboard_url": "",
            "version": "2.0",
        }
        """
        try:
            # 解析请求数据
            data = json_module.loads(request.body)
            
            # 从新的 payload 格式中提取必需参数
            # session_id -> test_agent_session_id
            # project_id -> group_name
            test_agent_session_id = data.get("session_id", None)
            group_name = (data.get("project_id") or "").lower()
            version = data.get("version", "1.0")
            source = data.get("source", None)
            bug_agent_enabled = data.get("bug_agent_enabled", True)
            
            if not test_agent_session_id or not group_name:
                return JsonResponse(
                    {"error": "session_id and project_id are required"}, 
                    status=400
                )
                
            # 只放行允许项目的 session_id
            bugagent_settings = await sync_to_async(list)(
                CustomSettings.objects.filter(
                    set_type='BugAgent').values_list('settings', flat=True)
            )
            
            # 不处理 mtl 发起的任务 和 bug_agent_enabled 为 False 的任务
            if (source and source.lower() == 'mtl') or not bug_agent_enabled:
                return JsonResponse(
                    {"error": "MTL 发起的任务 或 bug_agent_enabled false 的任务已忽略"}, 
                    status=400
                ) 
            
            allowed_groups = []
            for setting in bugagent_settings:
                if setting:
                    allowed_groups.extend(setting.split(','))
            if group_name not in allowed_groups:
                return JsonResponse(
                    data={"message": "项目未接入 bug agent，已忽略"},
                    status=200
                )
            
            # 每次都新建一个 ChatSession
            new_session_id = str(uuid.uuid4())
            task_description = f"使用`bug-detector-workflow`，对TestAgent测试任务{test_agent_session_id}产生的日志和测试用例进行判定"
            
            # 创建新的 ChatSession，并将整个 payload 存入 test_agent_info
            # 锚定 agno_user_id：会话级别的发往 Agno user_id，与 scope 解耦。
            owner_email = request.user.email if request.user.is_authenticated else 'anonymous'
            agno_user_id = session_commons.build_agno_user_id_for_new_session(
                group_name, owner_email)
            try:
                await self._create_chat_session(request, new_session_id, data, task_description, version, agno_user_id)
            except Exception as e:
                logger.warning(f"[Agno][HTTP] 创建 ChatSession 失败: {e}")
                return JsonResponse(
                {"error": f"Internal server error: {str(e)}"}, 
                status=500)
            
            # 处理默认技能：按 {group_name}-func-bug 命名约定查找并附加
            default_skill_id = None
            session_function_id = None
            skill_file_urls = []
            try:
                default_skill_name = f"{group_name}-func-bug"
                default_skill_id = await sync_to_async(get_skill_id_by_name)(request, default_skill_name)
                if default_skill_id:
                    skill_file_urls = await _process_skills(request, [default_skill_id], group_name=group_name)
                    logger.info(f"[Agno][HTTP] BugAgent 已附加默认技能: {default_skill_name} ({default_skill_id})")
                else:
                    logger.warning(f"[Agno][HTTP] BugAgent 未找到默认技能: {default_skill_name}")
            except Exception as e:
                logger.warning(f"[Agno][HTTP] BugAgent 处理默认技能失败，跳过: {e}")
                default_skill_id = None

            # 即便没有 default_skill_id，也要为本轮对话创建一条 SessionFunction，
            # 以便项目会话按 created_by 还原“本轮发起人”（每轮一条）。
            # 默认指定 '["bug-detector-workflow"]'
            session_function_id = await self._save_session_function(
                    session_id=new_session_id, run_id='',
                    skills_ids=[default_skill_id] if default_skill_id else [],
                    skills_file_urls=skill_file_urls if skill_file_urls else [],
                    digital_workers = [{"name": "bug-detector-workflow", "display_name": "BUG检测专家"}],
                    created_by=(request.user if request.user.is_authenticated else None),
                )
            
            # 构造 Agno 消息
            final_session_id = new_session_id
            agno_msg = {
                "action": "start-workflow",
                "workflow_id": session_commons.get_agno_run_mode_id(),
                "message": task_description,
                "session_id": final_session_id,
                "user_id": agno_user_id,
                "session_state": await sync_to_async(
                    session_commons.build_agno_session_state)(
                    group_name, owner_email,
                    user_name=request.user.last_name if request.user.is_authenticated else '',
                    extra={"trigger": "api"},
                    session_id=final_session_id),
            }
            
            # 启动 Agno 任务
            success, result = await self._start_agno_task(agno_msg)
            
            if success:
                run_id = result.get("run_id", "") if isinstance(result, dict) else ""
                
                # Agno 返回后，用 run_id 更新之前保存的附件
                if session_function_id and run_id:
                    try:
                        await self._update_function_run_id(session_function_id, run_id)
                    except Exception as e:
                        logger.warning(f"[Agno][HTTP] 更新 SessionAttachment run_id 失败: {e}")
                response_data = {
                    "message": "Agno task started successfully",
                    "session_id": final_session_id,
                    "task_started": True
                }
                if "run_id" in result:
                    response_data["run_id"] = result["run_id"]
                
                return JsonResponse(response_data, status=201)
            else:
                return JsonResponse(
                    {"error": f"Failed to start Agno task: {result}"}, 
                    status=500
                )
                
        except json_module.JSONDecodeError:
            return JsonResponse(
                {"error": "Invalid JSON format"}, 
                status=400
            )
        except Exception as e:
            logger.error(f"[Agno][HTTP] 异常: {e}", exc_info=True)
            return JsonResponse(
                {"error": f"Internal server error: {str(e)}"}, 
                status=500
            )
    
    @sync_to_async
    def _create_chat_session(self, request, session_id: str, payload: dict, task_description: str, version: str, agno_user_id: str) -> ChatSession:
        """创建新的 ChatSession
        
        Args:
            session_id: 新建 ChatSession 的 session_id
            payload: 完整的请求 payload，从中提取所需字段，并存入 TestAgentSession.test_agent_info
            agno_user_id: Agno 用户 ID
        """
        from django.contrib.auth.models import User
        
        group_name = (payload.get("project_id") or "").lower()
        test_agent_session_id = payload.get("session_id", "")
        title = payload.get("title", test_agent_session_id) or test_agent_session_id
        # task_description = f"使用`bug-detector-workflow`，对TestAgent测试任务「{title}」({test_agent_session_id})产生的日志和测试用例进行判定"
        
        group = Group.objects.get(name=group_name)
        user = request.user if request.user.is_authenticated else User.objects.get(id=1)
        chat_session = ChatSession.objects.create(
                user=user,
                group=group,
                session_id=session_id,
                agno_user_id=agno_user_id,
                first_message=task_description,
                title=title,
                trigger='api',
                task_type='bug-agent',
                trigger_source='test-agent',
                scope=ChatSession.SCOPE_PROJECT,
                status='running',
            )
        
        # 保存映射关系，同时将完整 payload 存入 test_agent_info
        TestAgentSession.objects.create(
            group=group,
            test_agent_session_id=test_agent_session_id,
            test_agent_info=payload,
            session_id=chat_session.session_id,
            version=version,
        )
        logger.info(f"[Agno][HTTP] 创建新 ChatSession id={chat_session.id}, session_id={session_id}, test_agent_session_id={test_agent_session_id}")
        return chat_session


class DelegationTokenView(APIView):
    """组管理员为组内其他成员签发「代发委托」JWT（RS256，固定 5 分钟）。

    仅 GenericAgnoTriggerView 消费该 token：持有者以 ``on_behalf_of`` 目标用户
    的身份发起 Agno 任务。其它接口不认此 token，天然无法全站冒充。

    Authorization 头方案：``JWT-Token <jwt>``。
    """
    permission_classes = [
        IsAuthenticated,
        GroupAdminPermission | DepartmentAdminPermission | SystemAdminPermission]

    def post(self, request):
        group_name = (request.data.get('group_name') or '').strip().lower()
        target_email = (request.data.get('on_behalf_of') or '').strip()
        if not group_name or not target_email:
            return Response(
                {'error': 'group_name and on_behalf_of are required'}, status=400)

        group = get_object_or_404(Group, name=group_name)
        admin = request.user

        # 校验调用者是该组管理员（GA）或平台管理员
        is_ga = GroupUser.objects.filter(
            username=admin.username, group=group, role='GA').exists()
        is_admin = AdminUser.objects.filter(username=admin.username).exists()
        if not (is_ga or is_admin):
            return Response({'error': '仅组管理员可代发'}, status=403)

        # 解析被代替人（邮箱优先，回退邮箱前缀作用户名）
        target_user = User.objects.filter(email=target_email).first()
        if target_user is None:
            target_user = User.objects.filter(
                username=target_email.split('@')[0]).first()
        if target_user is None:
            return Response({'error': f'未找到用户 {target_email}'}, status=404)

        # 被代替人须是该组成员
        if not GroupUser.objects.filter(
                username=target_user.username, group=group).exists():
            return Response({'error': '目标用户不是该组成员'}, status=400)

        token, ttl = sign_delegation_token(admin.username, target_email, group)
        return Response({
            'token': token,
            'expires_in': ttl,
            'auth_scheme': DELEGATION_AUTH_SCHEME,
            'on_behalf_of': target_user.username,
        })


class GenericAgnoTriggerView(BaseAgnoTriggerView):
    """通用 HTTP API 触发 Agno 任务，支持 multipart/form-data 文件上传、skills、bm_docsets

    业务逻辑委托给 agent.services.agno_trigger_service，
    此 view 仅负责 HTTP 请求解析、文件上传和响应格式化。
    """

    validate_session_group = True

    def check_permissions(self, request, group_name):
        """先尝试「代发委托」JWT（Authorization: JWT-Token），否则回退普通 Token 认证。

        仅本接口消费委托 token，故组管理员代发能力天然限定于此。
        """
        delegated = self._try_delegation_auth(request, group_name)
        if delegated is not None:
            return delegated
        return super().check_permissions(request, group_name)

    def _try_delegation_auth(self, request, group_name):
        """处理 Authorization: JWT-Token <委托 JWT>。

        校验逻辑委托给 ``agent.utils.delegation.check_delegation_token``。
        返回 None 表示非委托请求（交回普通 Token 认证）；True 表示校验通过且已把
        request.user 切换为被代替人；False 表示委托 token 非法/越权，拒绝并落审计。
        """
        check = check_delegation_token(request, group_name)
        if check.status == 'none':
            return None
        if check.status == 'reject':
            logger.warning(f"[Delegation] 拒绝: {check.reason}")
            DelegationAuditLog.record(
                admin_username=check.admin_username, group_name=group_name,
                target_email=check.target_email, success=False,
                detail=check.reason)
            return False

        request.user = check.target_user
        # 暂存委托上下文，post 成功后带 session_id 落库审计
        request._delegation_ctx = {
            'admin_username': check.admin_username,
            'target_username': check.target_user.username,
            'target_email': check.target_email,
            'group_name': group_name,
        }
        logger.info(
            f"[Delegation] {check.admin_username} 代 {check.target_user.username} "
            f"在 {group_name} 发起")
        return True

    @sync_to_async
    def _audit_delegation(self, request, session_id: str):
        """代发成功后落库审计（非委托请求则跳过）。"""
        ctx = getattr(request, '_delegation_ctx', None)
        if not ctx:
            return
        DelegationAuditLog.record(
            session_id=session_id or '', success=True, **ctx)

    async def post(self, request):
        from agent.services.agno_trigger_service import (
            TriggerParams, trigger_agno_task, prepare_agno_task,
            report_l3_after_prepare,
        )
        try:
            # 解析表单字段
            group_name = (request.POST.get("group_name") or "").strip()
            message = (request.POST.get("message") or "").strip()
            
            if not group_name or not message:
                return JsonResponse(
                    {"error": "group_name and message are required"}, 
                    status=400
                )
            
            # 可选字段
            task_type = (request.POST.get("task_type") or "").strip()
            title = (request.POST.get("title") or "").strip()
            session_id = (request.POST.get("session_id") or "").strip()
            workflow_id = (request.POST.get("workflow_id") or "").strip()
            skills_raw = (request.POST.get("skills_id") or "").strip()
            bm_docsets_raw = (request.POST.get("bm_docsets") or "").strip()
            file_urls_raw = (request.POST.get("file_urls") or "").strip()
            digital_workers_raw = (request.POST.get("digital_workers") or "").strip()
            # 专家团 team_id（可选，可多个）：空串视为未指定；JSON 数组或逗号分隔均可，
            # 解析/校验在 service 统一完成
            expert_team = (request.POST.get("expert_team") or "").strip()
            related_person_raw = (request.POST.get("related_person") or "").strip()
            notifier_raw = (request.POST.get("notifier") or "").strip()
            session_state_extra_raw = (request.POST.get("session_state_extra") or "").strip()
            model = request.POST.get("model") or settings.DEFAULT_LLM_MODEL
            redmine_issue_id = request.POST.get("redmine_issue_id")
            redmine_url = (request.POST.get("redmine_url") or "").strip()
            l3_raw = (request.POST.get("l3_config") or "").strip()
            # 显式 redmine_url 优先：redmine_issue_id 取链接最后一段
            if redmine_url:
                derived_issue_id = _derive_issue_id_from_url(redmine_url)
                if derived_issue_id:
                    redmine_issue_id = derived_issue_id
            source = request.POST.get("source") or "api"
            trigger = request.POST.get("trigger") or "api"
            scope = (request.POST.get("scope") or ChatSession.SCOPE_PROJECT).strip()
            post_hook_raw = (request.POST.get("post_hook") or "").strip()
            if scope not in dict(ChatSession.SCOPE_CHOICES):
                if scope:
                    logger.warning(f"[Agno][HTTP] 非法 scope '{scope}'，回落 {ChatSession.SCOPE_PROJECT}")
                scope = ChatSession.SCOPE_PROJECT
            
            if redmine_issue_id and not str(redmine_issue_id).isdigit():
                return JsonResponse(
                    {"error": "redmine_issue_id must be an integer"}, 
                    status=400
                )
                
            # 如果使用 delegation token，且 notifier 为空，则默认添加被代替人作为 notifier
            if hasattr(request, '_delegation_ctx') and not notifier_raw:
                target_username = request._delegation_ctx.get('target_username')
                if target_username:
                    notifier_raw = f'["{target_username}"]'

            # 解析 stream 参数
            stream_raw = request.POST.get("stream")
            if stream_raw is None:
                stream_mode = False
            elif isinstance(stream_raw, bool):
                stream_mode = stream_raw
            else:
                stream_mode = str(stream_raw).strip().lower() not in ("", "false", "0", "no")
            logger.info(f"[Agno][HTTP] GenericTrigger stream mode: {stream_mode}")
            
            # 解析 JSON 字段
            try:
                skills_id = self._parse_json_field(skills_raw, "skills_id")
                bm_docsets = self._parse_json_field(bm_docsets_raw, "bm_docsets")
                digital_worker_ids = self._parse_json_field(digital_workers_raw, "digital_workers")
                related_person = [p.split('@')[0] for p in self._parse_json_field(related_person_raw, "related_person") if p]
                notifier = [p.split('@')[0] for p in self._parse_json_field(notifier_raw, "notifier") if p]
            except ValueError as e:
                return JsonResponse({"error": str(e)}, status=400)
            
            # 清洗 related_person
            try:
                related_person = [clean_character_mixed(p) for p in related_person if p]
            except Exception as e:
                logger.warning(f"[Agno][HTTP] 清洗 related_person 失败: {e}, {related_person}")

            # 解析 post_hook：{digital_worker, prompt, when([on_success,on_failed,always])}
            post_hook = {}
            if post_hook_raw:
                try:
                    post_hook = json_module.loads(post_hook_raw)
                except (ValueError, json_module.JSONDecodeError) as e:
                    return JsonResponse({"error": f"post_hook 格式错误: {e}"}, status=400)
                if not isinstance(post_hook, dict):
                    return JsonResponse({"error": "post_hook 必须是 JSON 对象"}, status=400)
                if not (post_hook.get("digital_worker") or "").strip():
                    return JsonResponse({"error": "post_hook.digital_worker 必填"}, status=400)
                when = post_hook.get("when") or ["always"]
                if isinstance(when, str):
                    when = [when]
                when = [w.lower() for w in when if isinstance(w, str)]
                _VALID_WHEN = {"on_success", "on_failed", "always"}
                if not when or not all(w in _VALID_WHEN for w in when):
                    return JsonResponse(
                        {"error": "post_hook.when 允许 on_success/on_failed/always"}, status=400)
                post_hook["when"] = when

            # 解析 notify_config（统一入口）
            notify_config = {}
            notify_config_raw = (request.POST.get("notify_config") or "").strip()
            if notify_config_raw:
                from agent.utils.task_notify_config import normalize_notify_payload
                from rest_framework import serializers as drf_serializers
                try:
                    parsed = json_module.loads(notify_config_raw)
                    if not isinstance(parsed, dict):
                        return JsonResponse({"error": "notify_config 必须是 JSON 对象"}, status=400)
                    timeout_val = parsed.pop('timeout_minutes', None)
                    if timeout_val is not None:
                        timeout_val = int(timeout_val)
                    # 保留内部透传字段
                    extra_keys = {k: parsed.pop(k) for k in ('task_type', 'task_id', 'config_source')
                                  if k in parsed}
                    notify_config = normalize_notify_payload(parsed, timeout_val)
                    notify_config.update(extra_keys)
                except (ValueError, json_module.JSONDecodeError):
                    return JsonResponse({"error": "notify_config 格式错误"}, status=400)
                except drf_serializers.ValidationError as e:
                    return JsonResponse({"error": str(e.detail)}, status=400)
            elif notifier:
                # 兼容：旧 notifier 参数转为 notify_config（on_hitl targets）
                notify_config = {
                    'mode': 'custom',
                    'events': ['on_hitl'],
                    'targets': [{'target_type': 'related_person', 'target_id': '',
                                 'display_name': '关联人'}],
                    'timeout_minutes': None,
                }
            
            # 解析 session_state_extra
            session_state_extra = {}
            if session_state_extra_raw:
                try:
                    parsed_extra = json_module.loads(session_state_extra_raw)
                    if isinstance(parsed_extra, dict):
                        session_state_extra = parsed_extra
                    else:
                        logger.warning(f"[Agno][HTTP] session_state_extra 不是字典: {type(parsed_extra)}")
                except json_module.JSONDecodeError:
                    logger.warning(f"[Agno][HTTP] session_state_extra JSON 解析失败: {session_state_extra_raw[:200]}")
            # 保留键 `_memory`：普通 HTTP / 网页客户端提交的 extra 里出现它一律**剥离**
            # ——可信提供信封只能由服务端在进程内注入（见 `trusted_memory_envelope`），
            # 不认任何外部自报。
            session_state_extra = sanitize_session_state_extra(session_state_extra)
            memory_envelope = trusted_memory_envelope(request)
            # 可信进程内属性：缺省为 None；非法类型/形状在 helper 内抛 ValueError，
            # 此处局部捕获转 400（不得落进外层兜底变成 500），且尚未做任何准备/外发。
            try:
                execution_config = trusted_execution_config(request)
                execution_attempt_spec = trusted_execution_attempt_spec(request)
            except ValueError as exc:
                logger.warning(
                    '[Agno][HTTP] 拒绝不可信 execution 属性: %s', exc)
                return JsonResponse({"error": str(exc)}, status=400)

            # 解析 l3（L3 管线评测上报参数，可选）
            l3_config = None
            if l3_raw:
                try:
                    l3_config = json_module.loads(l3_raw)
                except json_module.JSONDecodeError:
                    logger.warning(f"[Agno][HTTP] l3 JSON 解析失败: {l3_raw[:200]}")

            # 处理文件上传（HTTP 层职责）
            uploaded_files = await self._upload_files_to_file(request)
            
            # 解析 file_urls
            file_url_list = []
            if file_urls_raw:
                file_url_list = await self._parse_file_urls(file_urls_raw)

            # 构造 TriggerParams
            params = TriggerParams(
                group_name=group_name,
                message=message,
                user=request.user,
                skills_id=skills_id,
                bm_docsets=bm_docsets,
                files=uploaded_files,
                digital_workers=digital_worker_ids,
                expert_team_ids=normalize_team_ids(expert_team),
                task_type=task_type,
                title=title,
                session_id=session_id,
                workflow_id=workflow_id,
                model=model,
                source=source,
                trigger=trigger,
                scope=scope,
                related_person=related_person,
                notifier=notifier,
                notify_config=notify_config,
                session_state_extra=session_state_extra,
                memory_envelope=memory_envelope,
                execution_config=execution_config,
                execution_attempt_spec=execution_attempt_spec,
                redmine_issue_id=redmine_issue_id or None,
                redmine_url=redmine_url,
                file_urls=file_url_list,
                request=request,
                l3_config=l3_config,
                post_hook=post_hook,
            )

            # 流式分支：准备但不启动，view 层管理 SSE 流
            if stream_mode:
                result = await prepare_agno_task(params)
                if not result.success:
                    return JsonResponse(
                        {"error": result.error},
                        status=_trigger_error_status(result))
                _sid = result.agno_msg.get('session_id', '')
                await self._audit_delegation(request, _sid)
                await report_l3_after_prepare(params, _sid)
                return self._stream_agno_workflow(
                    agno_msg=result.agno_msg,
                    session_function_id=result.session_function_id,
                    execution_send=result.execution_send,
                )

            # 非流式分支：service 完成全部流程（含 L3 上报）
            result = await trigger_agno_task(params)
            
            if result.success:
                await self._audit_delegation(request, result.session_id)
                response_data = {
                    "message": "Agno task started successfully",
                    "session_id": result.session_id,
                    "task_started": True
                }
                if result.run_id:
                    response_data["run_id"] = result.run_id
                if result.uploaded_files_count:
                    response_data["uploaded_files"] = result.uploaded_files_count
                if result.skills_processed_count:
                    response_data["skills_processed"] = result.skills_processed_count
                if result.digital_workers_count:
                    response_data["digital_workers"] = result.digital_workers_count
                
                return JsonResponse(response_data, status=201)
            else:
                return JsonResponse(
                    {"error": result.error},
                    status=_trigger_error_status(result)
                )
                
        except Exception as e:
            logger.error(f"[Agno][HTTP] GenericTrigger 异常: {e}", exc_info=True)
            return JsonResponse(
                {"error": f"Internal server error: {str(e)}"}, 
                status=500
            )


    def _stream_agno_workflow(self, agno_msg: dict,
                              session_function_id: int | None,
                              execution_send=None) -> StreamingHttpResponse:
        """stream=true 模式下，把 Agno 的事件按 SSE 协议原样转发给客户端。

        view 层只负责一件副作用：在收到首个带 `run_id` 的事件（通常是
        `WorkflowStarted`）时回填 `SessionFunction.run_id`。其余事件不重新包装、
        不主动结束流——`session_commons.iter_agno_sse_events` 自身遇到终止事件
        或异常会停止 yield，生成器耗尽后 `StreamingHttpResponse` 自动关闭连接。

        ``execution_send`` 非空时（可信 attempt 通道，6.2），SSE 源改由
        ``agent.services.agno_trigger_service.stream_with_send_claim`` 包装：只有
        本次一次性发送权仍被持有才会真正打开网络，并按可信顶层证据绑定 run /
        保留 unknown；默认路径（None）行为不变。
        """

        async def event_stream():
            import time as _time
            run_id_updated = False
            _session_id = agno_msg.get('session_id', '')
            _event_count = 0
            _last_event_name = ''
            _start_ts = _time.time()
            logger.info(
                '[Agno][Stream] started session_id=%s', _session_id)
            try:
                if execution_send is None:
                    _event_iter = session_commons.iter_agno_sse_events(agno_msg)
                else:
                    from agent.services.agno_trigger_service import (
                        stream_with_send_claim)
                    _event_iter = stream_with_send_claim(
                        agno_msg, execution_send)
                async for obj in _event_iter:
                    _event_count += 1
                    _last_event_name = obj.get('event') or obj.get('type') or ''
                    # 副作用：首个带 run_id 的事件 → 回填 SessionFunction.run_id
                    if not run_id_updated and session_function_id:
                        obj_run_id = obj.get("run_id", "")
                        if obj_run_id:
                            try:
                                await self._update_function_run_id(session_function_id, obj_run_id)
                            except Exception as e:
                                logger.warning(
                                    f"[Agno][HTTP] 流式分支更新 SessionFunction run_id 失败: {e}"
                                )
                            run_id_updated = True  # 即使更新失败也只尝试一次

                    # 副作用：检测 HITL 暂停事件 → 持久化暂停上下文，供 create-im-group
                    # 发卡片读取（API 触发路径无前端触发 fetch-hil-requirements，故在此直接落盘）。
                    # 与 consumers._consume_agno_stream 口径一致，错误仅 log 不阻断流转发。
                    _event_name = obj.get('event') or obj.get('type') or ''
                    if _event_name == 'CustomEvent' and obj.get('custom_event'):
                        _event_name = obj['custom_event']
                    if _event_name in ('StepExecutorPaused', 'RemoteAgentHITLRequest') and _session_id:
                        _hitl_id = obj.get('hitl_id') or obj.get('hil_id') or ''
                        # 优先 workflow_run_id（顶层 workflow run）：子 agent 远程 HITL 事件体的
                        # run_id 是子 agent 内部 run，GET 顶层 workflow runs 接口必 404。与
                        # consumers/agno.py 同口径（实测 44e83ea4）。
                        _pause_run_id = obj.get('workflow_run_id') or obj.get('run_id') or ''
                        _pause_workflow_id = obj.get('workflow_id') or ''
                        # 仅 RemoteAgentHITLRequest 事件体直接携带两字段；取不到视为空。
                        _confirmation_reqs = (
                            obj.get('confirmation_requests')
                            or obj.get('confirmationRequests') or []
                        )
                        _output_review_reqs = (
                            obj.get('output_review_requests')
                            or obj.get('outputReviewRequests') or []
                        )
                        # user_feedback_schema / user_input_schema：子 agent 远程 HITL（A 分支）
                        # 事件体直接携带顶层 schema，事件体不带 step_requirements 且暂停态 GET
                        # 顶层 run 也不返回（实测 7b93b2cc）。渲染侧 A 分支读 review.
                        # user_feedback_schema 取选项，故必须落盘。与 consumers/agno.py 同口径。
                        _user_feedback_schema = (
                            obj.get('user_feedback_schema')
                            or obj.get('userFeedbackSchema') or []
                        )
                        _user_input_schema = (
                            obj.get('user_input_schema')
                            or obj.get('userInputSchema') or []
                        )
                        if _hitl_id or _pause_run_id:
                            try:
                                await database_sync_to_async(save_hil_pause_context)(
                                    _session_id,
                                    hitl_id=_hitl_id,
                                    pause_run_id=_pause_run_id,
                                    pause_workflow_id=_pause_workflow_id,
                                    confirmation_requests=_confirmation_reqs or None,
                                    output_review_requests=_output_review_reqs or None,
                                    user_feedback_schema=_user_feedback_schema or None,
                                    user_input_schema=_user_input_schema or None,
                                )
                            except Exception as exc:
                                logger.warning(
                                    '[Agno][HTTP] save_hil_pause_context failed session=%s: %s',
                                    _session_id, exc)

                    # 原样转发原始事件字典（包含 event/run_id/session_id/content 等所有字段）
                    yield _sse(obj)
            except GeneratorExit:
                _elapsed = _time.time() - _start_ts
                logger.warning(
                    '[Agno][Stream] client disconnected session_id=%s, '
                    'events_sent=%d, last_event=%s, elapsed=%.1fs',
                    _session_id, _event_count, _last_event_name, _elapsed)
                return
            except Exception as exc:
                _elapsed = _time.time() - _start_ts
                logger.error(
                    '[Agno][Stream] error session_id=%s, '
                    'events_sent=%d, last_event=%s, elapsed=%.1fs, error=%s',
                    _session_id, _event_count, _last_event_name, _elapsed, exc)
                yield _sse({"event": "RunError", "content": f"stream error: {exc}"})
                return
            _elapsed = _time.time() - _start_ts
            logger.info(
                '[Agno][Stream] finished session_id=%s, '
                'events_sent=%d, last_event=%s, elapsed=%.1fs',
                _session_id, _event_count, _last_event_name, _elapsed)

        response = StreamingHttpResponse(
            event_stream(),
            content_type="text/event-stream; charset=utf-8",
        )
        response["Cache-Control"] = "no-cache, no-transform"
        response["X-Accel-Buffering"] = "no"
        response["Access-Control-Allow-Origin"] = "*"
        response["X-Content-Type-Options"] = "nosniff"
        return response

    
    async def _parse_file_urls(self, raw: str) -> list:
        """解析 file_urls JSON 字符串，返回规范化的文件字典列表
        
        每项必须包含 url 字段，name 和 file_type 可选（有默认值）。
        对未提供 size 的项，并发 HEAD 请求获取文件大小。
        
        Args:
            raw: JSON 数组字符串，如 [{"url": "...", "name": "a.pdf", "file_type": "application/pdf", "size": 1024}]
        
        Returns:
            规范化的文件字典列表，每项为 {url, name, file_type, size}
        """
        if not raw:
            return []
        try:
            parsed = json_module.loads(raw)
            if not isinstance(parsed, list):
                logger.warning(f"[Agno][HTTP] file_urls 字段不是数组: {type(parsed)}")
                return []
        except json_module.JSONDecodeError:
            logger.warning(f"[Agno][HTTP] file_urls 字段 JSON 解析失败: {raw[:200]}")
            return []
        
        # 先收集有效项，记录需要查询 size 的 url
        items_need_size = []  # (index_in_result, url)
        result = []
        for idx, item in enumerate(parsed):
            if not isinstance(item, dict):
                logger.warning(f"[Agno][HTTP] file_urls[{idx}] 不是字典，已跳过: {item}")
                continue
            url = (item.get("url") or "").strip()
            if not url:
                logger.warning(f"[Agno][HTTP] file_urls[{idx}] 缺少 url 字段，已跳过")
                continue
            size = item.get("size")
            entry = {
                "url": url,
                "name": (item.get("name") or self._extract_filename_from_url(url)).strip(),
                "file_type": (item.get("file_type") or "application/octet-stream").strip(),
                "size": size or 0,
            }
            if not size:
                items_need_size.append((len(result), url))
            result.append(entry)
        
        # 并发 HEAD 请求获取缺失的 size（失败不影响主流程）
        if items_need_size:
            try:
                sizes = await asyncio.gather(
                    *[self._get_file_size_from_url(url) for _, url in items_need_size],
                    return_exceptions=True,
                )
                for (res_idx, _), sz in zip(items_need_size, sizes):
                    result[res_idx]["size"] = sz if isinstance(sz, int) else 0
            except Exception as e:
                logger.warning(f"[Agno][HTTP] 批量获取文件 size 失败，已跳过: {e}")
        
        logger.info(f"[Agno][HTTP] 从 file_urls 解析到 {len(result)}/{len(parsed)} 个有效文件URL")
        return result
    
    @staticmethod
    async def _get_file_size_from_url(url: str) -> int:
        """通过 HEAD 请求获取文件大小（字节），失败返回 0"""
        try:
            async with httpx.AsyncClient(timeout=10) as client:
                resp = await client.head(url, follow_redirects=True)
                return int(resp.headers.get("Content-Length", 0))
        except Exception:
            return 0

    @staticmethod
    def _extract_filename_from_url(url: str) -> str:
        """从 URL 中提取文件名，兼容带签名参数的情况
        
        例如:
            https://cdn.example.com/path/file.pdf?X-Amz-Signature=abc -> file.pdf
            https://cdn.example.com/path/file.pdf                     -> file.pdf
            https://cdn.example.com/                                  -> unknown
        """
        from urllib.parse import urlparse, unquote
        try:
            parsed = urlparse(url)
            # 取 path 部分，去掉查询参数和片段
            path = unquote(parsed.path).rstrip("/")
            filename = path.rsplit("/", 1)[-1] if path else ""
            return filename or "unknown"
        except Exception:
            return "unknown"
    
    def _parse_json_field(self, raw: str, field_name: str) -> list:
        """安全解析表单中的 JSON 字符串字段，格式错误时抛出 ValueError"""
        if not raw:
            return []
        try:
            parsed = json_module.loads(raw)
        except json_module.JSONDecodeError:
            raise ValueError(f"{field_name} 字段 JSON 解析失败，请传入合法的 JSON 数组字符串")
        if not isinstance(parsed, list):
            raise ValueError(f"{field_name} 字段必须是 JSON 数组，当前类型: {type(parsed).__name__}")
        return parsed
    
    async def _upload_files_to_file(self, request) -> list:
        """将 request.FILES 中的文件上传到文件存储
        
        Returns:
            成功上传的文件信息列表，每个元素为 {url, name, file_type}
        """
        files = request.FILES.getlist('files')
        if not files:
            return []
        
        logger.info(f"[Agno][HTTP] 收到 {len(files)} 个文件，准备上传到文件存储")
        
        async def upload_single(uploaded_file):
            """上传单个文件到文件存储"""
            try:
                content = uploaded_file.read()
                success, result = await sync_to_async(storage_upload_file)(
                    content, expireAfterDays=30
                )
                if success:
                    url = result.get('url', '') if isinstance(result, dict) else str(result)
                    file_type = result.get('mime', '') if isinstance(result, dict) else ''
                    logger.info(f"[Agno][HTTP] 文件 {uploaded_file.name} 上传成功: {url}, file_type: {file_type}")
                    return {
                        "url": url,
                        "name": uploaded_file.name,
                        'size': uploaded_file.size,
                        "file_type": file_type or "application/octet-stream",
                    }
                else:
                    logger.warning(f"[Agno][HTTP] 文件 {uploaded_file.name} 上传失败: {result}")
                    return None
            except Exception as e:
                logger.error(f"[Agno][HTTP] 文件 {uploaded_file.name} 上传异常: {e}")
                return None
        
        tasks = [upload_single(f) for f in files]
        results = await asyncio.gather(*tasks, return_exceptions=True)
        
        uploaded = []
        for r in results:
            if isinstance(r, Exception):
                logger.error(f"[Agno][HTTP] 文件上传异常: {r}")
            elif r is not None:
                uploaded.append(r)
        
        logger.info(f"[Agno][HTTP] 成功上传 {len(uploaded)}/{len(files)} 个文件到文件存储")
        return uploaded


class GenericAgnoResumeView(BaseAgnoTriggerView):
    """GenericAgnoTriggerView stream=True SSE 断线重连接口。

    当客户端在 stream 模式下 SSE 连接断开时，调用此接口从断点处恢复事件流。
    Agno 后端以 ``background=true`` 运行 workflow，客户端断连不会中止任务，
    因此可通过 Agno ``/resume`` 端点补发遗漏事件并继续实时推送。

    POST /agent/trigger/resume
    Content-Type: application/x-www-form-urlencoded | multipart/form-data | application/json

    参数:
        session_id       (str, 必填): 会话 ID
        run_id           (str, 必填): 工作流 run ID（首次 stream 响应事件中携带）
        group_name       (str, 必填): 项目组名称（权限校验用，与 trigger 一致）
        last_event_index (int, 可选): 客户端最后收到的 event_index，服务端从此之后恢复；
                                      不提供则由 Agno 决定回放起点
        workflow_id      (str, 可选): 工作流 ID，默认使用系统配置的默认 workflow

    Agno /resume 三条路径:
      1. Run 仍活跃 → 先补发遗漏事件，再实时推送
      2. Run 已完成（仍在内存 buffer）→ 补发遗漏事件
      3. Run 已完成（落库）→ 从数据库回放
    """

    validate_session_group = True

    async def post(self, request):
        # ── 1. 解析参数（form-data 优先，回退 JSON body）──────────────────
        session_id = (request.POST.get("session_id") or "").strip()
        run_id = (request.POST.get("run_id") or "").strip()
        workflow_id = (request.POST.get("workflow_id") or "").strip()
        last_event_index_raw = request.POST.get("last_event_index")

        if not session_id or not run_id:
            try:
                body = json_module.loads(request.body or b"{}")
                session_id = session_id or (body.get("session_id") or "").strip()
                run_id = run_id or (body.get("run_id") or "").strip()
                workflow_id = workflow_id or (body.get("workflow_id") or "").strip()
                if last_event_index_raw is None:
                    last_event_index_raw = body.get("last_event_index")
            except (json_module.JSONDecodeError, ValueError):
                pass

        if not session_id or not run_id:
            return JsonResponse(
                {"error": "session_id and run_id are required"}, status=400)

        # ── 2. 解析 last_event_index ─────────────────────────────────────
        last_event_index = None
        if last_event_index_raw is not None:
            try:
                last_event_index = int(last_event_index_raw)
            except (TypeError, ValueError):
                return JsonResponse(
                    {"error": "last_event_index must be an integer"}, status=400)

        # ── 3. 校验 ChatSession 存在 ─────────────────────────────────────
        try:
            await sync_to_async(ChatSession.objects.get)(session_id=session_id)
        except ChatSession.DoesNotExist:
            return JsonResponse(
                {"error": f"Session not found: {session_id}"}, status=404)

        # ── 4. 构建 Agno agent_url ───────────────────────────────────────
        if not workflow_id:
            workflow_id = session_commons.get_agno_run_mode_id()
        base_url = getattr(settings, 'AGNO_BASE_URL', '')
        agent_url = f"{base_url.rstrip('/')}/workflows/{workflow_id}"

        logger.info(
            '[Agno][Resume] session_id=%s, run_id=%s, workflow_id=%s, '
            'last_event_index=%s, user=%s',
            session_id, run_id, workflow_id, last_event_index,
            getattr(request.user, 'username', '?'))

        # ── 5. 返回 SSE 流 ──────────────────────────────────────────────
        return self._stream_resume(
            agent_url=agent_url,
            run_id=run_id,
            session_id=session_id,
            last_event_index=last_event_index,
        )

    def _stream_resume(self, *, agent_url: str, run_id: str,
                       session_id: str,
                       last_event_index: int | None) -> StreamingHttpResponse:
        """调用 Agno /resume，逐条透传事件，不做额外副作用。"""
        from agent.utils.agno import stream_sse_resume

        async def event_stream():
            _count = 0
            logger.info('[Agno][Resume] event_stream started session_id=%s', session_id)
            try:
                async for obj in stream_sse_resume(
                    agent_url=agent_url,
                    run_id=run_id,
                    last_event_index=last_event_index,
                    session_id=session_id,
                    log_tag="Agno-GenericResume",
                ):
                    _count += 1
                    _evt = obj.get('event') or obj.get('type') or ''
                    # logger.info('[Agno][Resume] yield #%d event=%s ei=%s',
                    #             _count, _evt, obj.get('event_index'))
                    obj.pop('_agno_error', None)
                    yield _sse(obj)
            except Exception as exc:
                logger.error(
                    '[Agno][Resume] error session_id=%s run_id=%s: %s',
                    session_id, run_id, exc, exc_info=True)
                yield _sse({"event": "ResumeError",
                            "content": f"resume error: {exc}"})
            logger.info('[Agno][Resume] event_stream ended, total=%d', _count)

        response = StreamingHttpResponse(
            event_stream(),
            content_type="text/event-stream; charset=utf-8",
        )
        response["Cache-Control"] = "no-cache, no-transform"
        response["X-Accel-Buffering"] = "no"
        response["Access-Control-Allow-Origin"] = "*"
        response["X-Content-Type-Options"] = "nosniff"
        return response

    async def options(self, request, *args, **kwargs):
        response = StreamingHttpResponse(b"", content_type="text/plain")
        response["Access-Control-Allow-Origin"] = "*"
        response["Access-Control-Allow-Methods"] = "POST, OPTIONS"
        response["Access-Control-Allow-Headers"] = "Content-Type, Authorization"
        return response


class KnowledgeWorkflowTriggerView(BaseAgnoTriggerView):
    """
    知识管理工作流触发接口（HTTP SSE 流式推送 / JSON 整体返回）

    POST /agent/knowledge-workflow/trigger
    Body (JSON):
    {
        "keyword":    "搜索关键词",          # 必填
        "skills":     ["skill_id_1", ...],   # 可选，技能 ID 列表
        "group_name": "项目组名称",          # 必填
        "username":   "用户名",              # 可选
        "path":       "/some/path",          # 可选
        "scope":      "all",                 # 可选，搜索范围: "all"(默认) / "personal" / "group"
        "stream":     true                   # 可选，默认 true
    }

    流程：
      1. 校验参数，查找 Group / User
      2. 创建 ChatSession + SessionFunction
      3. 以 httpx 异步流式 POST 调用 Agno 知识管理工作流 HTTP 端点
      4. stream=true  → SSE 逐行转发给客户端
         stream=false → 收集完整内容后 JSON 一次性返回
    """
    

    # ── async POST ─────────────────────────────────────────────────────────
    async def post(self, request):
        started_at = time.monotonic()
        # ---------- 1. 解析请求体 ----------
        try:
            body = json_module.loads(request.body or b"{}")
        except json_module.JSONDecodeError:
            body = {}

        keyword = body.get("keyword", "").strip()
        skills = body.get("skills", [])
        group_name = body.get("group_name", "").strip()
        username = body.get("username", "").strip()
        path_param = body.get("path", "").strip()
        stream = body.get("stream", False)
        scope = body.get("scope", "")
        source = body.get("source", "knowledgeworkflow").strip().lower()
        bm_docsets = body.get("bm_docsets", [])
        bm_params = body.get("bm_params", {})
        # 兼容字符串 "false"
        if isinstance(stream, str):
            stream = stream.lower() not in ("false", "0", "no")

        # ---------- 2. 参数校验 ----------
        missing = []
        if not keyword:
            missing.append("keyword")
        if not group_name:
            missing.append("group_name")
        if source == "bm":
            if not isinstance(bm_docsets, list) or not bm_docsets:
                return self._json_error(
                    "当 source=" + source + " 时，bm_docsets 必须为非空列表，格式: [{\"docset_id\": \"xxx\", \"env\": \"office\"}]",
                    status_code=400,
                )
        if missing:
            return self._json_error(f"缺少必填参数: {', '.join(missing)}", status_code=400)
        if source == 'bm' and not getattr(settings, 'INTERNAL', False):
            return self._json_error('Knowledge base integration is not enabled', status_code=503)

        # ---------- 3. 查找 Group ----------
        try:
            group = await sync_to_async(Group.objects.get)(name=group_name)
        except Group.DoesNotExist:
            return self._json_error(f"Group not found: {group_name}", status_code=404)

        # ---------- 4. 查找 User（可选） ----------
        from django.contrib.auth.models import User
        user = None
        if username:
            try:
                user = await sync_to_async(User.objects.get)(username=username.split("@")[0])
            except User.DoesNotExist:
                return self._json_error(f"User not found: {username}", status_code=404)
        else:
            user = self.request.user if self.request.user.is_authenticated else None
        username = user.email if user else "anonymous"

        # ---------- 5. 创建 ChatSession + 6. 创建 SessionFunction ----------
        session_id = str(uuid.uuid4())
        _skills = list(skills) if skills else []
        skill_file_urls = await _process_skills(request, _skills, group_name=group_name)

        @sync_to_async
        def _create_session_and_function():
            owner_email = (user.email or user.username) if user else 'anonymous'
            agno_user_id = session_commons.build_agno_user_id_for_new_session(
                group_name, owner_email)
            session = ChatSession.objects.create(
                user=user,
                group=group,
                session_id=session_id,
                agno_user_id=agno_user_id,
                first_message=keyword,
                title=keyword[:20] if keyword else "knowledge-manage",
                agent="knowledge-search-agent",
                task_type="knowledge-search",
                session_type="bm" if source == "bm" else "workflow",
                trigger="ask",
                scope=ChatSession.SCOPE_PRIVATE,
            )
            sf_id = session_commons.save_session_function(
                session_id=session_id,
                run_id="",
                skills_ids=_skills,
                skills_file_urls=skill_file_urls,
                created_by=user,
            )
            return session, sf_id

        session, sf_id = await _create_session_and_function()

        # ---------- 7. 根据 source 分流 ----------
        if source == "bm":
            # ── 知识库模式：并发请求知识库 chat 接口 ──
            return await self._bm_chat(request, keyword, bm_docsets, group_name, session_id, bm_params, started_at)
        
        # ── KnowledgeWorkflow 模式（默认）：走 Agno 知识管理工作流 ──
        # 构造 Agno 请求 payload
        if not path_param or path_param == '/':
            path_param = "/ 即根目录"
            
        if scope == "personal":
            message = f"帮我在个人目录里，搜索关于【{keyword}】的内容，目录路径：{path_param}。注意：直接返回搜索到的内容，若没有搜索到，请返回：未找到相关内容。"
        elif scope == "group":
            message = f"帮我在组目录里，搜索关于【{keyword}】的内容，目录路径：{path_param}。注意：直接返回搜索到的内容，若没有搜索到，请返回：未找到相关内容。"
        else:
            message = f"帮我在个人目录和组目录里，分别搜索关于【{keyword}】的内容，目录路径：{path_param}。注意：直接返回搜索到的内容，若没有搜索到，请返回：未找到相关内容。"

        # user_id：按 session_id 反查 ChatSession.agno_user_id 锚点
        # （此处 ChatSession 已在上方 _create_session_and_function 中创建并写入）。
        # session_state：始终透传 real_user_id；form/multipart 风格 payload 需 JSON 序列化。
        # 注意 Agno workflows router 消费的字段名是 session_state，不是 session_data。
        _agno_user_id = await sync_to_async(
            session_commons.get_agno_user_id_for_session)(
                session_id,
                fallback_group=group_name,
                fallback_email=username,
            )
        _ss = await sync_to_async(
            session_commons.build_agno_session_state)(group_name, username,
            session_id=session_id)
        payload = {
            "message": json_module.dumps(message, ensure_ascii=False),
            "stream": "true",
            "session_id": session_id,
            "background": "true",
            "user_id": _agno_user_id,
            "session_state": json_module.dumps(_ss, ensure_ascii=False),
        }

        agno_url = settings.AGNO_KNOWLEDGE_WORKFLOW_URL

        # ---------- 8. 流式 or 非流式 ----------
        if stream:
            return self._streaming_response(agno_url, payload, session_id, sf_id, started_at)
        else:
            return await self._non_streaming_response(agno_url, payload, session_id, sf_id, started_at)

    # ── 知识库 chat 模式 ──────────────────────────────────────────────────
    async def _bm_chat(self, request, keyword: str, bm_docsets: list,
                       group_name: str, session_id: str, bm_params: dict = None,
                       started_at: float = None):
        """
        当 source 为知识库来源时，并发请求知识库的 chat 接口。

        bm_docsets 格式: [{"docset_id": "xxx", "env": "office"}, ...]
        """
        # 构建 docset_id -> env 映射
        docset_env_map = {}
        docset_ids = []
        for item in bm_docsets:
            doc_id = item.get("docset_id", "").strip() if isinstance(item, dict) else ""
            if not doc_id:
                continue
            env = item.get("env", "office") if isinstance(item, dict) else "office"
            docset_env_map[doc_id] = env
            docset_ids.append(doc_id)

        if not docset_ids:
            return self._json_error("bm_docsets 中未找到有效的 docset_id", status_code=400)

        input_text = keyword

        # silent=True 时知识库返回非流式响应，使用普通代理
        is_silent = bm_params.get('silent', False) if bm_params and isinstance(bm_params, dict) else False
        project_code = await sync_to_async(resolve_bm_project)(group_name)

        def fetch_docset_response(doc_id):
            """为单个 docset_id 获取知识库回复"""
            env = docset_env_map.get(doc_id, 'office')
            bm_base_url = get_bm_url(env)
            chat_url = f"{bm_base_url}/@{doc_id}:chat"

            # 构造请求体：input + 用户自定义的 bm_params 原样转发
            req_data = {'input': input_text}
            if bm_params and isinstance(bm_params, dict):
                req_data.update(bm_params)

            if is_silent:
                response = proxy_api_request(
                    request,
                    url=chat_url,
                    method='POST',
                    json_data=req_data,
                    project=project_code,
                    timeout=60,
                    force_config_token=True,
                )
            else:
                response = proxy_api_stream_as_json_request(
                    request,
                    url=chat_url,
                    method='POST',
                    json_data=req_data,
                    project=project_code,
                    timeout=60,
                )
            return response.data

        # 并发请求
        max_workers = min(len(docset_ids), 10)
        results = []

        def _run_bm_concurrent():
            with ThreadPoolExecutor(max_workers=max_workers) as executor:
                future_to_docset = {
                    executor.submit(fetch_docset_response, doc_id): doc_id
                    for doc_id in docset_ids
                }
                for future in as_completed(future_to_docset):
                    doc_id = future_to_docset[future]
                    try:
                        result = future.result()
                        if isinstance(result, dict):
                            result.update({'docset_id': doc_id})
                        else:
                            result = {'docset_id': doc_id, 'content': result}
                        results.append(result)
                    except Exception as e:
                        logger.error(f"[KnowledgeWorkflow][BM] 获取 docset {doc_id} 回复失败: {str(e)}")
                        results.append({'docset_id': doc_id, 'error': str(e)})

        try:
            await sync_to_async(_run_bm_concurrent)()
        except Exception as e:
            logger.error(f"[KnowledgeWorkflow][BM] 并发请求异常: {str(e)}")
            return JsonResponse({"error": str(e)}, status=500)

        # 将查询结果保存到知识库查询结果表（BmResult）
        await self._save_bm_results(session_id, input_text, docset_env_map, results)

        # 知识库模式始终 JSON 一次性返回（多个并行查询）
        return JsonResponse({
            "session_id": session_id,
            "source": "bm",
            "results": results,
            "duration_seconds": round(time.monotonic() - started_at, 2) if started_at else None,
        })

    @sync_to_async
    def _save_bm_results(self, session_id: str, input_text: str, docset_env_map: dict, results: list):
        """将知识库查询结果保存到数据库（每个 session_id 一条记录）"""
        from api.models import BmResult

        # 为每个结果补充 env 信息
        save_results = []
        for item in results:
            doc_id = item.get('docset_id', '')
            entry = dict(item)
            entry['env'] = docset_env_map.get(doc_id, 'office')
            save_results.append(entry)

        BmResult.objects.create(
            session_id=session_id,
            input_text=input_text,
            results=save_results,
        )
        logger.info(f"[KnowledgeWorkflow][BM] 已保存查询结果到 BmResult, session_id={session_id}, docsets={len(save_results)}")

    # ── SSE 流式返回 ──────────────────────────────────────────────────────
    def _streaming_response(self, agno_url: str, payload: dict, session_id: str,
                            session_function_id: int | None = None,
                            started_at: float = None):
        """返回 StreamingHttpResponse（SSE）。

        Args:
            session_function_id: 上游创建的 SessionFunction id；非空时，在收到
                首个带 ``run_id`` 的事件时回填 ``SessionFunction.run_id``。
        """

        async def event_stream():
            run_id_updated = False
            try:
                async with httpx.AsyncClient(timeout=600.0, headers=_build_headers()) as client:
                    async with client.stream(
                        "POST",
                        agno_url,
                        data=payload,
                        headers={"Accept": "text/event-stream"},
                    ) as resp:
                        if resp.status_code != 200:
                            await resp.aread()
                            yield _sse({
                                "event": "RunError",
                                "content": f"触发 workflow 失败: HTTP {resp.status_code}",
                            })
                            return

                        async for raw_line in resp.aiter_lines():
                            if not raw_line.startswith("data: "):
                                continue

                            data_str = raw_line[6:].strip()
                            if not data_str or data_str == "[DONE]":
                                continue

                            try:
                                obj = json_module.loads(data_str)
                            except json_module.JSONDecodeError:
                                continue

                            event_name = obj.get("event") or obj.get("type") or ""

                            # 副作用：首个带 run_id 的事件 → 回填 SessionFunction.run_id
                            if not run_id_updated and session_function_id:
                                obj_run_id = obj.get("run_id", "")
                                if obj_run_id:
                                    try:
                                        await self._update_function_run_id(
                                            session_function_id, obj_run_id)
                                    except Exception as e:
                                        logger.warning(
                                            f"[Agno][HTTP] KnowledgeWorkflow 流式分支回填 "
                                            f"SessionFunction run_id 失败: {e}"
                                        )
                                    run_id_updated = True  # 即使更新失败也只尝试一次

                            # 终止事件检测
                            if event_name in _KNOWLEDGE_TERMINAL_EVENTS:
                                yield _sse({
                                    "session_id": session_id,
                                    "event": event_name,
                                    "content": obj.get("content", ""),
                                    "duration_seconds": round(time.monotonic() - started_at, 2) if started_at else None,
                                })
                                return

                            # 只转发 RunContent / RunResponse 的 content 文本
                            if event_name in ("RunContent", "RunResponse"):
                                content = obj.get("content", "")
                                if content:
                                    yield _sse({"session_id": session_id, "content": content, "event": event_name})
                                    await asyncio.sleep(0)

            except Exception as exc:
                yield _sse({
                    "event": "RunError",
                    "content": f"HTTP 请求异常: {exc}",
                    "duration_seconds": round(time.monotonic() - started_at, 2) if started_at else None,
                })

        response = StreamingHttpResponse(
            event_stream(),
            content_type="text/event-stream; charset=utf-8",
        )
        response["Cache-Control"] = "no-cache, no-transform"
        response["X-Accel-Buffering"] = "no"
        response["Access-Control-Allow-Origin"] = "*"
        response["X-Content-Type-Options"] = "nosniff"
        return response

    # ── JSON 非流式返回 ───────────────────────────────────────────────────
    async def _non_streaming_response(self, agno_url: str, payload: dict, session_id: str,
                                      session_function_id: int | None = None,
                                      started_at: float = None):
        """等待工作流完成后，一次性返回完整内容。

        优化点（去除二次 GET）：
          - 直接在转发 Agno SSE 的过程中累加 ``RunContent`` / ``RunResponse``
            等事件携带的 content 文本片段；
          - 收到终止事件（``WorkflowCompleted`` / ``WorkflowRunCompleted`` 等）
            时，若该事件自带完整 content（上游已拼好的权威快照），优先采用；
            否则使用累加得到的内容。
          - 不再额外发起 ``GET /sessions/{session_id}/runs?type=workflow``，
            为非流式响应节省一次 HTTP RTT 与一次完整查询。

        Args:
            session_function_id: 上游创建的 SessionFunction id；非空时，在解析到
                第一个 ``run_id`` 后立即回填 ``SessionFunction.run_id``，避免等到
                工作流完成才落库。该回填走 ``asyncio.create_task`` 后台执行，
                不阻塞 SSE 主循环。
        """
        from django.http import JsonResponse

        run_id = ""
        # 累加流式片段；终止事件自带 content 时会覆盖该值
        content_parts: list[str] = []
        final_content: str | None = None

        # 1. 触发工作流并消费 SSE，直到终止事件
        try:
            async with httpx.AsyncClient(timeout=600.0, headers=_build_headers()) as client:
                async with client.stream(
                    "POST",
                    agno_url,
                    data=payload,
                    headers={"Accept": "text/event-stream"},
                ) as resp:
                    if resp.status_code != 200:
                        await resp.aread()
                        return JsonResponse(
                            {"error": f"触发 workflow 失败: HTTP {resp.status_code}"},
                            status=resp.status_code,
                        )

                    async for raw_line in resp.aiter_lines():
                        if not raw_line.startswith("data: "):
                            continue

                        data_str = raw_line[6:].strip()
                        if not data_str or data_str == "[DONE]":
                            continue

                        try:
                            obj = json_module.loads(data_str)
                        except json_module.JSONDecodeError:
                            continue

                        event_name = obj.get("event") or obj.get("type") or ""

                        # 收集 run_id（首次出现即后台回填到 SessionFunction，
                        # 不阻塞 SSE 主循环）
                        if obj.get("run_id") and not run_id:
                            run_id = obj["run_id"]
                            if session_function_id:
                                _sf_id = session_function_id
                                _rid = run_id

                                async def _bg_update_run_id():
                                    try:
                                        await self._update_function_run_id(_sf_id, _rid)
                                    except Exception as e:
                                        logger.warning(
                                            f"[Agno][HTTP] KnowledgeWorkflow 非流式分支回填 "
                                            f"SessionFunction run_id 失败: {e}"
                                        )

                                asyncio.create_task(_bg_update_run_id())

                        # 终止事件 → 工作流已完成
                        if event_name in _KNOWLEDGE_TERMINAL_EVENTS:
                            # 终止事件若自带完整 content，优先采用（上游权威快照）
                            term_content = obj.get("content")
                            if isinstance(term_content, str) and term_content:
                                final_content = term_content
                            elif term_content is not None and not isinstance(term_content, str):
                                # 兼容 content 为非字符串（如 list/dict）的情形
                                try:
                                    final_content = json_module.dumps(
                                        term_content, ensure_ascii=False)
                                except Exception:
                                    final_content = str(term_content)
                            break

                        # 内容事件：累加 content 片段
                        # 兼容 RunContent / RunResponse 等所有携带 content 的事件
                        chunk = obj.get("content")
                        if isinstance(chunk, str) and chunk:
                            content_parts.append(chunk)

        except Exception as exc:
            logger.error(
                f"[Agno][HTTP] KnowledgeWorkflow 非流式分支 HTTP 请求异常: {exc}",
                exc_info=True,
            )
            return JsonResponse({"error": f"HTTP 请求异常: {exc}"}, status=500)

        # 2. 组装最终 content：终止事件 > 累加片段
        if final_content is None:
            final_content = "".join(content_parts)

        return JsonResponse({
            "session_id": session_id,
            "run_id": run_id,
            "content": final_content,
            "duration_seconds": round(time.monotonic() - started_at, 2) if started_at else None,
        })

    # ── CORS OPTIONS ──────────────────────────────────────────────────────
    async def options(self, request, *args, **kwargs):
        response = StreamingHttpResponse(b"", content_type="text/plain")
        response["Access-Control-Allow-Origin"] = "*"
        response["Access-Control-Allow-Methods"] = "POST, OPTIONS"
        response["Access-Control-Allow-Headers"] = "Content-Type, Authorization"
        return response

    # ── helpers ────────────────────────────────────────────────────────────
    @staticmethod
    def _json_error(msg: str, status_code: int = 400):
        from django.http import JsonResponse
        return JsonResponse({"error": msg}, status=status_code)
    
    
class GenericAgnoCancelView(BaseAgnoTriggerView):
    """POST /agent/trigger/cancel：run_id 可选，默认使用最新 SessionFunction 的非空 run_id。"""

    validate_session_group = True

    async def post(self, request):
        from urllib.parse import quote, urlencode
        from django.utils import timezone
        from agent.models import DigitalWorker, SessionFunction
        from agent.utils.agno import cancel_run

        try:
            data = request.POST or json_module.loads(request.body or b"{}")
        except (json_module.JSONDecodeError, ValueError):
            return JsonResponse({"error": "Invalid JSON format"}, status=400)
        if not isinstance(data, dict):
            return JsonResponse({"error": "Request body must be an object"}, status=400)
        values = [data.get(key) for key in ('group_name', 'session_id')]
        if any(not isinstance(value, str) or not value.strip() for value in values):
            return JsonResponse(
                {"error": "group_name and session_id are required"}, status=400)
        group_name, session_id = [value.strip() for value in values]
        group_name = group_name.lower()
        run_id = data.get('run_id', '')
        if not isinstance(run_id, str):
            return JsonResponse({"error": "run_id must be a string"}, status=400)
        run_id = run_id.strip()

        session = await sync_to_async(
            ChatSession.objects.filter(
                session_id=session_id, group__name=group_name, deleted=False).first
        )()
        if session is None:
            return JsonResponse({"error": "Session not found"}, status=404)
        is_admin = getattr(request, '_agno_is_admin', None)
        if is_admin is None:
            is_admin = await sync_to_async(
                AdminUser.objects.filter(username=request.user.username).exists
            )()
        is_group_admin = False
        if not is_admin:
            if getattr(request, '_agno_group_name', None) == group_name:
                is_group_admin = request._agno_is_group_admin
            else:
                is_group_admin = await sync_to_async(
                    GroupUser.objects.filter(
                        username=request.user.username, group_id=session.group_id, role='GA').exists
                )()
        if not (
            is_admin or is_group_admin
            or session.user_id == request.user.id
            or session.scope == ChatSession.SCOPE_PROJECT
            or request.user.username in (session.shared_usernames or [])
        ):
            return JsonResponse({"error": "无权操作此会话"}, status=403)
        if not run_id:
            run_id = await sync_to_async(
                SessionFunction.objects.filter(session_id=session_id)
                .exclude(run_id__isnull=True).exclude(run_id='')
                .order_by('-created_at', '-id').values_list('run_id', flat=True).first
            )()
            if not run_id:
                return JsonResponse({"error": "Run not found in this session"}, status=404)

        worker = None
        if session.agent and session.agent != settings.AGNO_WORKFLOW_ID:
            worker = await sync_to_async(
                DigitalWorker.objects.filter(name=session.agent, is_active=True).first
            )()
        if worker and worker.agent_url:
            agent_url = worker.agent_url.rstrip('/')
        else:
            resource_id = session_commons.get_agno_run_mode_id()
            agent_url = f"{settings.AGNO_BASE_URL.rstrip('/')}/{settings.AGNO_MODE}/{resource_id}"
        query = urlencode({
            'session_id': session_id,
            'user_id': await sync_to_async(
                session_commons.get_agno_user_id_for_session)(session_id),
            'user_display_name': request.user.last_name,
        })
        result = await cancel_run(
            f"{agent_url}/runs/{quote(run_id, safe='')}/cancel?{query}")
        if not result['ok']:
            return JsonResponse({"error": result['error']}, status=502)
        await sync_to_async(
            ChatSession.objects.filter(
                pk=session.pk, status__in=['pending', 'running', 'review', 'timeout']).update
        )(status='cancelled', end_at=timezone.now())
        return JsonResponse({
            "message": "Agno task cancellation requested successfully",
            "session_id": session_id,
            "run_id": run_id,
            "result": result['result'],
        })
