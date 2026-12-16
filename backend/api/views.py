import datetime
import time

from jose import jwt as jose_jwt
from django.shortcuts import render, get_object_or_404
from django.http import Http404
from django.template.exceptions import TemplateDoesNotExist
from django.db import IntegrityError, transaction
from asgiref.sync import async_to_sync
from rest_framework import viewsets
from rest_framework.permissions import AllowAny, IsAuthenticated, SAFE_METHODS
from api.filters import AllUserFilter, GroupFilter, GroupSettingsFilter, GroupUserFilter, ModelPricingFilter, RedmineFilter, ReleaseNoteFilter, WebPluginFilter
from api.models import AdminUser, DepartmentAdmin, Group, GroupSettings, GroupUser, LLMModel, ModelPricing, Redmine, ReleaseNote, UserAccessToken, UserPreference, UserSettings, WebPlugin
from api.permissions import GROUP_COMMON_PERMISSIONS, GROUP_COMMON_PERMISSIONS_WITH_ROBOT, GROUP_COMMON_PERMISSIONS_WITHOUT_ROBOT, BugAgentSessionPermission, DepartmentAdminExistsPermission, DepartmentAdminPermission, ReadOnlyPermission, SystemAdminPermission, InGroupPermission
from api.constants.preferences import is_known_category
from api.platforms.internal import LLMAPIClient, RedmineApi
from api.serializers import AdminUserSerializer, AllUserSerializer, DepartmentAdminSerializer, GroupSerializer, GroupSettingsSerializer, GroupUserSerializer, ModelPricingSerializer, RedmineSerializer, ReleaseNoteSerializer, UserSerializer, TokenSerializer, LLMModelSerializer, UserPreferenceBatchSerializer, UserSettingsSerializer, WebPluginSerializer
from rest_framework.mixins import CreateModelMixin, DestroyModelMixin, ListModelMixin
from rest_framework.viewsets import GenericViewSet
from rest_framework.response import Response
from django.contrib.auth.models import User
from rest_framework import mixins
from rest_framework.authtoken.models import Token
from rest_framework.views import APIView
from rest_framework.generics import RetrieveUpdateAPIView
from agent.utils.signing import get_or_create_active_key, _decrypt_private_key, public_key_to_jwks
from api.utils.user_preference import apply_batch, find_unknown_keys, merge_category
from aiplatform import settings
from rest_framework.views import status
from rest_framework.pagination import LimitOffsetPagination
from rest_framework.decorators import action
from django.db.models import Q, Exists, OuterRef, Case, When, Value, IntegerField
import logging
import pydash
from collections import defaultdict
from rest_framework.exceptions import ValidationError

logger = logging.getLogger(__name__)

# Create your views here.
def index(request):
    try:
        return render(request, 'index.html')
    except TemplateDoesNotExist:
        raise Http404(f"页面不存在: {request.path}")

def test_bm_chat(request):
    """知识库流式聊天测试页面"""
    from django.middleware.csrf import get_token
    # 确保 CSRF token 被设置到 cookie 中
    get_token(request)
    return render(request, 'test_bm_chat.html')


def test_chat_run(request):
    """Agno Workflow SSE 测试页面"""
    return render(request, 'test_chat_ws.html')

def test_chat_sse(request):
    """Agno Workflow WebSocket 测试页面"""
    return render(request, 'test_chat_run.html')


def test_user_preferences(request):
    """UserPreference API 前端联调测试页面"""
    from django.middleware.csrf import get_token
    get_token(request)
    return render(request, 'test_user_preferences.html')


class GroupViewSet(ListModelMixin, CreateModelMixin, GenericViewSet):
    """Group 视图集 - 提供完整的 CRUD 操作"""
    serializer_class = GroupSerializer
    filterset_class = GroupFilter
    permission_classes = [IsAuthenticated, ReadOnlyPermission | SystemAdminPermission]
    
    def get_queryset(self):
        if AdminUser.objects.filter(
            username=self.request.user.username).exists():
            return Group.objects.all()
        # 二级部门管理员可见所属部门的组
        elif DepartmentAdmin.filter_by_email(
            self.request.user.email).exists():
            departments = DepartmentAdmin.filter_by_email(
                self.request.user.email).values_list('department', flat=True)
            return Group.objects.filter(Q(department__in=departments) | Q(
                groupuser__username=self.request.user.username)).distinct()
        return Group.objects.filter(groupuser__username=self.request.user.username)
    
    @action(detail=False, methods=['get'], url_path='all')
    def all(self, request):
        queryset = self.get_queryset()
        search = request.query_params.get('search', None)
        if search:
            queryset = queryset.filter(name__icontains=search)
        serializer = self.get_serializer(queryset, many=True)
        return Response(serializer.data)
    

class GroupUserViewSet(viewsets.ModelViewSet):
    """GroupUser 视图集 - 提供完整的 CRUD 操作"""
    serializer_class = GroupUserSerializer
    filterset_class = GroupUserFilter
    permission_classes = GROUP_COMMON_PERMISSIONS
    pagination_class = LimitOffsetPagination
    queryset = GroupUser.objects.all().order_by('role', '-id')

    def get_serializer_context(self):
        context = super().get_serializer_context()
        # 列表接口：批量预查询用户，注入 users_map 避免 N+1
        if self.action == 'list':
            queryset = self.filter_queryset(self.get_queryset())
            usernames = queryset.values_list('username', flat=True)
            context['users_map'] = {
                u.username: u
                for u in User.objects.filter(username__in=usernames)
            }
        return context
    
    # def get_queryset(self):
    #     """只返回当前用户所属的项目组用户"""
    #     user = self.request.user
    #     if not user or not user.is_authenticated:
    #         return GroupUser.objects.none()
        
    #     # 通过 GroupUser 关联查询当前用户所属的项目组用户
    #     return GroupUser.objects.filter(username=user.username)
    
    def create(self, request, *args, **kwargs):
        username = (request.data.get('username') or '').strip()
        group = request.data.get('group')
        # 开源版不再约定 username = 邮箱前缀：带 @ 按邮箱匹配，否则按 username 匹配。
        # 例外：USER_EMAIL_DOMAIN 的内部邮箱沿用旧规则，直接取前缀（endswith，含子域）。
        # 匹配不到说明对方还没登录过（User 在首次登录时才创建），先按输入原样占位，
        # 等其注册登录后由 post_save 信号把占位改写成真实 username。
        internal_domain = (getattr(settings, 'USER_EMAIL_DOMAIN', '') or '').strip().lower()
        if '@' in username:
            if internal_domain and username.lower().endswith(internal_domain):
                username = username.split('@')[0]
            else:
                user = User.objects.filter(email__iexact=username).first()
                if user:
                    username = user.username
        else:
            user = User.objects.filter(username=username).first()
            if user:
                username = user.username
        request.data.update(username=username)

        if GroupUser.objects.filter(
            username=username, group=group).exists():
            return Response('group_user_exists, 用户已存在', status=status.HTTP_400_BAD_REQUEST)

        return super().create(request, *args, **kwargs)

    @action(detail=False, methods=['get'], url_path='sync_from')
    def sync_from(self, request):
        """从外部系统同步成员到 GroupUser（GET 方式触发）。

        参数（query string）：
        - group: Group id（必填）
        - through: 同步来源，默认 'redmine'，预留扩展位

        返回：
        - 201 Created: 同步成功
        - 404 Not Found: group 不存在
        - 406 Not Acceptable: Redmine 未配置 / Redmine 接口失败
        """
        group_name = request.query_params.get('group_name')
        through = request.query_params.get('through') or 'redmine'
        group = get_object_or_404(Group, name=group_name)

        if through != 'redmine':
            return Response(
                {'msg': f'不支持的同步来源: {through}'},
                status=status.HTTP_400_BAD_REQUEST,
            )

        try:
            ok, info = self._sync_from_redmine(group)
        except Exception as exc:  # 兜底：任何未预期异常不要 500
            logger.exception('sync_from_redmine unexpected error: %s', exc)
            return Response(
                {'msg': '从redmine获取用户信息失败'},
                status=status.HTTP_406_NOT_ACCEPTABLE,
            )

        if not ok:
            return Response({'msg': info}, status=status.HTTP_406_NOT_ACCEPTABLE)
        return Response('ok', status=status.HTTP_201_CREATED)

    def _sync_from_redmine(self, group):
        """对齐 AIManager 实现：邮箱前缀解析 + bulk_create(ignore_conflicts) + 只新增不删除。

        返回 (ok: bool, info: str)
        """
        try:
            redmine_config = group.redmine
        except Redmine.DoesNotExist:
            return False, '未配置redmine相关接口信息'

        api = RedmineApi(redmine_config.host, project=redmine_config.project)
        try:
            success, data = api.api_request('user', 'get')
        except Exception as exc:
            logger.error('Redmine user.get failed: %s', exc)
            return False, '从redmine获取用户信息失败'
        if not success or not isinstance(data, dict):
            return False, '从redmine获取用户信息失败'

        members = []
        for item in data.get('data', []) or []:
            mail = (item or {}).get('mail') or ''
            if not mail:
                continue
            members.append(mail.split('@')[0])

        existing = set(
            GroupUser.objects.filter(group=group).values_list('username', flat=True)
        )
        new_objs = [
            GroupUser(username=username, group=group, role='GP')
            for username in members
            if username and username not in existing
        ]
        if new_objs:
            with transaction.atomic():
                GroupUser.objects.bulk_create(new_objs, ignore_conflicts=True)
        return True, ''
    
    
class UserViewSet(ListModelMixin, GenericViewSet):
    queryset = User.objects.all()
    serializer_class = UserSerializer
    permission_classes = (IsAuthenticated, )
    
    def get_queryset(self):
        """Get queryset."""
        queryset = User.objects.filter(id=self.request.user.id)
        return queryset

    def list(self, request, *args, **kwargs):
        queryset = self.get_queryset()
        serializer = self.get_serializer(queryset, many=True)
        return Response(serializer.data[0])
    
    @action(detail=False, methods=['get'], url_path='all')
    def all(self, request):
        search = request.query_params.get('search', None)
        if not search:
            return Response(status=status.HTTP_400_BAD_REQUEST, data="search is required")
        # 只搜索有权限的用户
        # 1、 如果是系统管理员，搜索所有用户
        if AdminUser.objects.filter(username=self.request.user.username).exists():
            queryset = User.objects.all()
        # 2、 如果是部门管理员，搜索本部门的用户
        elif DepartmentAdmin.filter_by_email(self.request.user.email).exists():
            departments = DepartmentAdmin.filter_by_email(
                self.request.user.email).values_list('department', flat=True)
            usernames = GroupUser.objects.filter(
                group__department__in=departments).values_list('username', flat=True)
            queryset = User.objects.filter(username__in=usernames)
        # 3、 否则只搜索自己所有组的用户
        else:
            user_groups = GroupUser.objects.filter(
                username=self.request.user.username).values_list('group', flat=True)
            group_usernames = GroupUser.objects.filter(
                group__in=user_groups).values_list('username', flat=True)
            queryset = User.objects.filter(username__in=group_usernames)
        queryset = queryset.filter(Q(username__icontains=search) | Q(last_name__icontains=search))
        data = queryset.values('id', 'username', 'last_name', 'email')
        return Response(data)
    
    
class AllUserViewSet(ListModelMixin, GenericViewSet, DestroyModelMixin):
    queryset = User.objects.filter(is_active=True)
    filterset_class = AllUserFilter
    serializer_class = AllUserSerializer
    pagination_class = LimitOffsetPagination
    permission_classes = (IsAuthenticated, SystemAdminPermission | DepartmentAdminExistsPermission)

    def get_queryset(self):
        email_dept_map = self.get_serializer_context().get('email_dept_map', {})
        dept_admin_emails = set(email_dept_map.keys())
        departments = email_dept_map.get(self.request.user.email, [])

        if AdminUser.objects.filter(username=self.request.user.username).exists():
            qs = User.objects.filter(is_active=True)
            return qs.annotate(
            is_admin=Exists(AdminUser.objects.filter(username=OuterRef('username'))),
                ).order_by(
                    Case(
                        When(is_admin=True, then=Value(0)),
                        When(email__in=dept_admin_emails, then=Value(1)),
                        default=Value(2),
                        output_field=IntegerField(),
                    ),
                    'id',
                )
        elif departments:
            usernames = GroupUser.objects.filter(
                group__department__in=departments).values_list('username', flat=True)
            qs = User.objects.filter(username__in=usernames)
            return qs.order_by(
                    Case(
                        When(email__in=dept_admin_emails, then=Value(1)),
                        default=Value(2),
                        output_field=IntegerField(),
                    ),
                    'id',
                )
        else:
            return User.objects.none()
        
    def perform_destroy(self, instance):
        instance.is_active = False
        instance.save()

    def get_serializer_context(self):
        if hasattr(self, '_serializer_context_cache'):
            return self._serializer_context_cache
        context = super().get_serializer_context()
        all_depts = DepartmentAdmin.objects.all()
        email_dept_map = {}
        for da in all_depts:
            for admin_email in da.admins:
                if admin_email:
                    email_dept_map.setdefault(admin_email, []).append(da.department)
        context['email_dept_map'] = email_dept_map
        self._serializer_context_cache = context
        return context

    @action(detail=False, methods=['post'], url_path='set_permission')
    def set_permission(self, request):
        email = request.data.get('email')
        username = email.split('@')[0] if email else None
        is_admin = request.data.get('is_admin')
        if not email:
            return Response({'detail': '需要提供 email'}, status=400)

        department_admin = request.data.get('department_admin')
        ADMIN_ALIASES = {'一级管理员', '一级部门管理员', '一级部门 管理员'}
        is_requester_admin = AdminUser.objects.filter(
            username=request.user.username).exists()
        
        if is_admin and is_requester_admin:
            AdminUser.objects.get_or_create(username=username)
        elif is_admin is not None and not is_admin and is_requester_admin:
            AdminUser.objects.filter(username=username).delete()

        if department_admin is not None:
            if not isinstance(department_admin, dict):
                return Response({'detail': 'department_admin 必须为对象，如 {"add": [...], "remove": [...]}'}, status=400)
            add_depts = department_admin.get('add', [])
            remove_depts = department_admin.get('remove', [])
            # 兼容"一级部门管理员"放在 add/remove 中的情况
            if set(add_depts) & ADMIN_ALIASES and is_requester_admin:
                AdminUser.objects.get_or_create(username=username)
            if set(remove_depts) & ADMIN_ALIASES and is_requester_admin:
                AdminUser.objects.filter(username=username).delete()
            add_depts = [d for d in add_depts if d not in ADMIN_ALIASES]
            remove_depts = [d for d in remove_depts if d not in ADMIN_ALIASES]
            all_depts = set(add_depts + remove_depts)
            if all_depts:
                all_da = {da.department: da for da in DepartmentAdmin.objects.filter(
                    Q(admins__contains=email) | Q(department__in=all_depts)
                )}
                # 移除
                for dept in remove_depts:
                    da = all_da.get(dept)
                    if da:
                        da.admins = [a for a in da.admins if a != email]
                # 添加
                for dept in add_depts:
                    da = all_da.get(dept)
                    if da and email not in da.admins:
                        da.admins.append(email)
                if all_da:
                    DepartmentAdmin.objects.bulk_update(all_da.values(), ['admins'])

        return Response({'detail': 'ok'})
    
    
class DepartmentAdminViewSet(viewsets.ModelViewSet):
    queryset = DepartmentAdmin.objects.all().order_by('-id')
    serializer_class = DepartmentAdminSerializer
    permission_classes = (IsAuthenticated, SystemAdminPermission | DepartmentAdminExistsPermission)

    def _is_sys_admin(self):
        if not hasattr(self, '_cached_is_sys_admin'):
            self._cached_is_sys_admin = AdminUser.objects.filter(
                username=self.request.user.username).exists()
        return self._cached_is_sys_admin

    def get_queryset(self):
        user = self.request.user
        if self._is_sys_admin():
            return DepartmentAdmin.objects.all().order_by('-id')
        return  DepartmentAdmin.objects.filter(
            admins__contains=user.email).order_by('-id')
        
    def perform_destroy(self, instance):
        department = instance.department
        if Group.objects.filter(department=department).exists():
            raise ValidationError("该部门下存在组，无法删除")
        if instance.admins:
            raise ValidationError("该部门下存在管理员，无法删除")
        super().perform_destroy(instance)

    def list(self, request, *args, **kwargs):
        queryset = self.filter_queryset(self.get_queryset())
        serializer = self.get_serializer(queryset, many=True)
        data = serializer.data

        # 管理员处理
        all_emails = set()
        for item in data:
            for email in (item.get('admins') or []):
                if email:
                    all_emails.add(email)

        users_map = {}
        if all_emails:
            for u in User.objects.filter(email__in=all_emails):
                users_map[u.email] = u.last_name

        # 处理关联的项目
        groups = Group.objects.values('name', 'department')
        dep_groups = defaultdict(list)
        for item in groups:
            dep_groups[item['department']].append(item['name'])
        
        for item in data:
            emails = item.get('admins') or []
            item['admins'] = [
                {'email': e, 'username': users_map.get(e, '') or e.split('@')[0]}
                for e in emails if e
            ]
            item['groups'] = dep_groups.get(item['department'], [])

        extra = self._is_sys_admin() and request.query_params.get('extra', '').lower() == 'true'
        if extra:
            assigned_departments = {item['department'] for item in data}
            ungrouped = [
                g['name'] for g in groups
                if not g['department'] or g['department'] not in assigned_departments
                if '_demo' not in g['name'] and g['name'] != 'top'
            ]
            if ungrouped:
                data.append({
                    'id': None,
                    'department': '未分配部门',
                    'admins': [],
                    'groups': ungrouped,
                })

        return Response(data)
     

class AdminUserViewSet(viewsets.ModelViewSet):
    queryset = AdminUser.objects.all()
    serializer_class = AdminUserSerializer
    permission_classes = (IsAuthenticated, SystemAdminPermission)
    
    
class TokenViewSet(GenericViewSet,
                   mixins.ListModelMixin):
    queryset = Token.objects.all()
    serializer_class = TokenSerializer
    permission_classes = (IsAuthenticated, )
    
    def get_queryset(self):
        return Token.objects.filter(user=self.request.user)
    
    def list(self, request, *args, **kwargs):
        queryset = self.get_queryset()
        serializer = self.get_serializer(queryset, many=True)
        return Response(serializer.data[0])
    
    
    
class FileTokenViewSet(APIView):
    """统一存储上传凭证接口。

    根据 settings.STORAGE_TYPE 返回对应的上传凭证：
    - 's3':   { url } — presigned PUT URL，前端直接 PUT 文件
    - 'none': 返回 storage_type='none'，上传入口不可用

    后端调度逻辑见 api.storage.common，扩展新存储只需在该模块注册即可。
    """
    permission_classes = (IsAuthenticated,)

    def get(self, request):
        from api.storage.common import get_upload_credentials
        creds = get_upload_credentials(
            user_id=request.user.id,
            filename=request.query_params.get('filename', 'file'),
            content_type=request.query_params.get('content_type', 'application/octet-stream'),
        )
        return Response(creds)


class FileUrlViewSet(APIView):
    """统一存储 URL 签名接口。

    将原始 URL（或 S3 key）转换为可访问的签名 URL。
    后端调度逻辑见 api.storage.common，扩展新存储只需在该模块注册即可。
    """
    permission_classes = (IsAuthenticated,)

    def post(self, request):
        url = request.data.get('url')
        if not url:
            return Response('url is required', status=status.HTTP_400_BAD_REQUEST)

        from api.storage.common import resolve_access_url
        return Response(resolve_access_url(url))

class JWTTokenView(APIView):
    """为当前已认证用户签发 RS256 JWT，按用户所属组选择密钥对。"""
    permission_classes = GROUP_COMMON_PERMISSIONS_WITHOUT_ROBOT

    def get(self, request):
        user = request.user
        group_name = request.query_params.get('group_name')
        group = None
        if group_name:
            group = get_object_or_404(Group, name=group_name)
        else:
            return Response({'error': 'group_name is required'}, status=400)
        key = get_or_create_active_key(group)
        private_pem = _decrypt_private_key(key.private_key_encrypted)
        now = int(time.time())
        ttl = 3600 * 24  # 1 day
        claims = {
            'iss': getattr(settings, 'TOKEN_ISSUER', 'ai-platform'),
            'sub': user.username,
            'email': user.email,
            'group_name': group.name if group else '',
            'iat': now,
            'exp': now + ttl,
        }
        token = jose_jwt.encode(
            claims, private_pem.decode('utf-8'), algorithm='RS256',
            headers={'kid': key.kid},
        )
        return Response({'token': token, 'expires_in': ttl})


class JWTPublicKeyView(APIView):
    """公钥接口，根据传入的项目组返回公钥 PEM 和 JWKS。需登录。"""
    permission_classes = GROUP_COMMON_PERMISSIONS_WITHOUT_ROBOT

    def get(self, request):
        group_name = request.query_params.get('group_name')
        group = None
        if group_name:
            group = get_object_or_404(Group, name=group_name)
        else:
            return Response({'error': 'group_name is required'}, status=400)
        key = get_or_create_active_key(group)
        jwk = public_key_to_jwks(key)
        return Response({
            'public_key_pem': key.public_key_pem,
            'jwks': {'keys': [jwk]},
        })


class LLMModelViewSet(viewsets.ModelViewSet):
    """LLM 模型列表接口 - 只读，返回所有启用的模型"""
    serializer_class = LLMModelSerializer
    permission_classes = (IsAuthenticated,)
    queryset = LLMModel.objects.filter(is_active=True).order_by('sort_order')


class ModelPricingViewSet(viewsets.ModelViewSet):
    """模型价格配置接口 - 所有人可读，仅 admin 可写"""
    serializer_class = ModelPricingSerializer
    permission_classes = (IsAuthenticated, SystemAdminPermission | BugAgentSessionPermission)
    queryset = ModelPricing.objects.filter(deleted=False).order_by('-id')
    filterset_class = ModelPricingFilter
    pagination_class = LimitOffsetPagination
    
    def perform_destroy(self, instance):
        instance.deleted = True
        # 重命名模型名称，避免冲突
        instance.model_name = f"{instance.model_name}_deprecated_{instance.id}"
        instance.save()

    @action(detail=False, methods=['get'], url_path='sync', url_name='sync')
    def sync_from_llm(self, request):
        """从 LLM 接口获取模型价格并存入数据库。

        GET 请求，query 参数 ``model_name`` 指定要同步的模型。
        """
        model_name = request.query_params.get('model_name')
        if not model_name:
            return Response({'error': 'model_name is required'}, status=400)

        client = LLMAPIClient()
        try:
            pricing = async_to_sync(client.get_llm_price)(model_name)
        except Exception as e:
            return Response({'error': f'Failed to fetch pricing from LLM API: {e}'}, status=502)

        obj, created = ModelPricing.objects.update_or_create(
            model_name=model_name,
            defaults={'pricing': pricing, 'is_active': True},
        )
        serializer = self.get_serializer(obj)
        return Response(serializer.data, status=201 if created else 200)


class UserSettingsView(RetrieveUpdateAPIView):
    """用户个性化设置接口 - GET 获取（自动创建）/ PUT|PATCH 更新"""
    serializer_class = UserSettingsSerializer
    permission_classes = (IsAuthenticated,)

    def get_object(self):
        obj, _ = UserSettings.objects.get_or_create(user=self.request.user)
        return obj


class UserPreferenceViewSet(GenericViewSet):
    """用户偏好设置视图集（首期承载全局快捷键，可扩展）。

    - `GET  /api/user-preferences?category=<category>`  拉取该分类下合并默认值后的完整清单（每项附带 `defaults`）
    - `PUT  /api/user-preferences/<category>`           按分类批量 upsert：一次可保存一到多项

    未知 `(category, key)` 一律返回 400，防止表被脏数据污染。
    合并 / upsert 细节抽在 `api/utils/user_preference.py`。
    """
    serializer_class = UserPreferenceBatchSerializer
    permission_classes = (IsAuthenticated,)
    # 该 ViewSet 不做 queryset 检索，占位以满足 DRF router 要求
    queryset = UserPreference.objects.none()

    def list(self, request):
        """GET /api/user-preferences?category=<category>"""
        category = request.query_params.get('category')
        if not category:
            return Response({'error': 'category is required'}, status=status.HTTP_400_BAD_REQUEST)
        if not is_known_category(category):
            return Response({'error': f'unknown category: {category}'}, status=status.HTTP_400_BAD_REQUEST)
        return Response({
            'category': category,
            'items': merge_category(request.user, category),
        })

    @action(detail=False, methods=['put'], url_path=r'(?P<category>[^/.]+)')
    def batch(self, request, category=None):
        """PUT /api/user-preferences/<category>

        body: `{"items": [{"key": "new_chat", "value": {...}, "enabled": true}, ...]}`

        - 未提供 `value` / `enabled` 的项：沿用已有 DB 值或默认清单值。
        - `items` 允许为空数组（幂等）；重复 key 以最后一次为准。
        - 分类或任一 key 不在默认清单 → 400，整体不写入（原子）。
        """
        if not is_known_category(category):
            return Response(
                {'error': f'unknown category: {category}'},
                status=status.HTTP_400_BAD_REQUEST,
            )
        serializer = self.get_serializer(data=request.data)
        serializer.is_valid(raise_exception=True)
        items = serializer.validated_data['items']

        unknown = find_unknown_keys(category, [it['key'] for it in items])
        if unknown:
            return Response(
                {'error': f'unknown preference keys: {unknown}'},
                status=status.HTTP_400_BAD_REQUEST,
            )

        apply_batch(request.user, category, items)
        return Response({
            'category': category,
            'items': merge_category(request.user, category),
        })
    

class AccessTokenValidityView(APIView):
    """校验指定邮箱用户的 ACCESS_TOKEN 是否有效（存在且未过期）"""
    permission_classes = (IsAuthenticated, SystemAdminPermission | InGroupPermission)

    def post(self, request):
        email = request.data.get('email')
        group_name = request.data.get('group_name')
        if not email:
            return Response({'error': 'email is required'}, status=400)
        user = User.objects.filter(email=email).first()
        if not user:
            return Response({'email': email, 'exists': False, 'valid': False}, status=404)
        group_user = GroupUser.objects.filter(username=user.username, group__name=group_name).first()
        if not group_user:
            return Response({'email': email, 'exists': True, 'valid': False}, status=403)
        token_obj = UserAccessToken.objects.filter(user=user).first()
        valid = bool(token_obj and token_obj.is_valid)
        return Response({
            'email': email,
            'exists': True,
            'valid': valid,
            'expires_at': token_obj.expires_at if token_obj else None,
        })


class ReleaseNoteViewSet(viewsets.ModelViewSet):
    """版本日志（Release Notes）视图集。

    设计要点：
    - 所有登录用户均可访问 list / retrieve（读）；只有系统管理员（``SystemAdminPermission``）
      可执行 create / update / partial_update / destroy（写）。
    - URL 使用默认主键 ``id`` 作为路径参数，例如 ``/api/release-notes/12``；
      ``version`` 字段仍保持 ``unique=True`` 用于业务展示与重复校验，但不再出现在路径中。
    - ``perform_create`` / ``perform_update`` 自动注入当前用户到 ``created_by`` / ``updated_by``。
    - **软删除**：``destroy`` 不真正删除记录，只把 ``deleted`` 置 True；删除后对所有人不可见。
    - **可见性**：``deleted=True`` 一律不返回；普通用户只看到 ``released=True``；
      系统管理员默认还能看到 ``released=False`` 的草稿（无需额外查询参数）。
    """

    queryset = ReleaseNote.objects.all()
    serializer_class = ReleaseNoteSerializer
    pagination_class = LimitOffsetPagination
    filterset_class = ReleaseNoteFilter
    permission_classes = (IsAuthenticated, SystemAdminPermission | ReadOnlyPermission)

    def _is_system_admin(self):
        """判断当前请求用户是否为系统管理员。

        读接口未挂 ``SystemAdminPermission``，因此这里独立判断，用于决定列表/详情
        是否包含 ``released=False`` 的草稿记录。
        """
        user = getattr(self.request, 'user', None)
        if not user or not user.is_authenticated:
            return False
        return AdminUser.objects.filter(username=user.username).exists()

    def get_queryset(self):
        """可见性规则：

        - **任何人**：``deleted=True`` 一律不可见（无开关，硬性规则）。
        - **普通用户**：仅返回 ``released=True && deleted=False`` 的记录。
        - **系统管理员**：返回 ``deleted=False`` 的全部记录（含 ``released=True`` 与
          ``released=False`` 的草稿），用于在管理端默认看到所有可编辑内容。
        """
        qs = ReleaseNote.objects.filter(deleted=False)
        if not self._is_system_admin():
            qs = qs.filter(released=True)
        return qs.order_by('-id')

    def create(self, request, *args, **kwargs):
        # 提前判一次唯一性，给出更友好的中文提示；底层 unique=True 兜底。
        # 注意：唯一性判断要覆盖软删除记录，避免出现"看似可用却冲突 unique 约束"。
        version_raw = request.data.get('version')
        if version_raw:
            normalized = str(version_raw).strip()
            if normalized and normalized[0] in ('v', 'V'):
                normalized = 'V' + normalized[1:]
            if ReleaseNote.objects.filter(version=normalized).exists():
                return Response(
                    {'msg': f'版本号 {normalized} 已存在'},
                    status=status.HTTP_400_BAD_REQUEST,
                )
        try:
            return super().create(request, *args, **kwargs)
        except IntegrityError:
            return Response(
                {'msg': '版本号已存在'},
                status=status.HTTP_400_BAD_REQUEST,
            )

    def perform_create(self, serializer):
        user = self.request.user if self.request.user.is_authenticated else None
        serializer.save(created_by=user, updated_by=user)

    def perform_update(self, serializer):
        user = self.request.user if self.request.user.is_authenticated else None
        serializer.save(updated_by=user)

    def perform_destroy(self, instance):
        """软删除：只置 deleted=True，并记录 updated_by/updated_at。"""
        user = self.request.user if self.request.user.is_authenticated else None
        instance.deleted = True
        instance.version = instance.version + '_deleted' + str(
            datetime.datetime.now().timestamp())  # 避免未来版本号冲突，已删除记录版本号后缀加 _deleted
        instance.updated_by = user
        instance.save(update_fields=['deleted', 'updated_by', 'updated_at', 'version'])


class RedmineViewSet(viewsets.ModelViewSet):
    """Redmine（redmine）配置 + 通用提单接口。

    - CRUD：按 GROUP_COMMON_PERMISSIONS（组成员只读，组管理员/系统管理员可写）
    - issue_fields: 拉取并处理 Redmine 工单字段，合并 extras 中的默认值
    - create_issue: 通用提单接口，不绑定具体业务对象
    - 所有 RedmineApi 调用统一使用 settings.REDMINE_TOKEN
    """

    serializer_class = RedmineSerializer
    queryset = Redmine.objects.all()
    filterset_class = RedmineFilter
    permission_classes = GROUP_COMMON_PERMISSIONS

    def create(self, request, *args, **kwargs):
        # 依赖 OneToOneField 唯一约束兜底，同时做一次前置判断给出更友好的提示
        group_name = request.data.get('group_name')
        if group_name and Redmine.objects.filter(group__name=group_name).exists():
            return Response(
                {'msg': '该 Group 已存在 Redmine 配置'},
                status=status.HTTP_400_BAD_REQUEST,
            )
        try:
            return super().create(request, *args, **kwargs)
        except IntegrityError:
            return Response(
                {'msg': '该 Group 已存在 Redmine 配置'},
                status=status.HTTP_400_BAD_REQUEST,
            )

    @staticmethod
    def _set_default_value(fields, extras):
        """把 extras 中的默认值合并到 fields 列表里。"""
        if not fields or not extras:
            return
        for item in fields:
            item_id = item.get('id')
            if item_id in extras and extras.get(item_id):
                item['default'] = extras.get(item_id)

    @action(detail=False, methods=['post'], url_path='issue-fields',
            permission_classes=GROUP_COMMON_PERMISSIONS_WITHOUT_ROBOT)
    def issue_fields(self, request):
        """拉取 Redmine 创建 issue 时的字段定义（合并 extras 默认值）。"""
        group_name = self.request.data.get('group_name')
        host = request.data.get('host')
        project = request.data.get('project')
        tracker = request.data.get('tracker')
        if not group_name:
            return Response(
                {'msg': '参数不全，缺少 group_name'},
                status=status.HTTP_400_BAD_REQUEST,
            )

        if not host or not project or not tracker:
            return Response(
                {'msg': '未配置 Redmine 相关参数'},
                status=status.HTTP_400_BAD_REQUEST,
            )

        api = RedmineApi(host, project=project)
        try:
            success, res = api.api_request(
                'issue_fields_options', 'get', tracker=tracker
            )
        except Exception as exc:
            logger.exception('Redmine issue_fields_options failed: %s', exc)
            return Response(
                {'msg': '调用 Redmine 字段接口失败'},
                status=status.HTTP_400_BAD_REQUEST,
            )
        if not success or not isinstance(res, dict) or not res.get('success'):
            return Response({'msg': res}, status=status.HTTP_400_BAD_REQUEST)

        # process_issue_fields 返回 (extras_dict, fields_list)；以列表为最终展示
        try:
            processed = api.process_issue_fields(res)
            fields = processed[1] if isinstance(processed, (list, tuple)) and len(processed) > 1 else processed
        except Exception as exc:
            logger.exception('process_issue_fields failed: %s', exc)
            return Response({'msg': '处理 Redmine 字段失败'}, status=status.HTTP_400_BAD_REQUEST)

        redmine_config = Redmine.objects.filter(group__name=group_name).first()
        if redmine_config:
            # 多项目配置：优先用 bug_projects 中匹配 project(+tracker) 条目的 extras，
            # 未命中回退单份 extras，保持旧行为。
            extras = redmine_config.extras
            for m in (redmine_config.bug_projects or []):
                if isinstance(m, dict) and m.get('project') == project and (
                        not m.get('tracker') or m.get('tracker') == tracker):
                    extras = m.get('extras') or {}
                    break
            if extras:
                self._set_default_value(fields, extras)
        return Response(fields, status=status.HTTP_200_OK)

    @action(detail=False, methods=['post'], url_path='create_issue')
    def create_issue(self, request):
        """通用提单接口：调用方传入 group + extras（issue 字段集合）。"""
        data = request.data or {}
        group_id = data.get('group')
        if not group_id:
            return Response(
                {'msg': '参数不全，缺少 group'},
                status=status.HTTP_400_BAD_REQUEST,
            )

        redmine_config = Redmine.objects.filter(group_id=group_id).first()
        if redmine_config is None:
            return Response(
                {'msg': '未配置redmine相关参数'},
                status=status.HTTP_400_BAD_REQUEST,
            )

        fields = dict(data.get('extras') or {})
        fields.update({
            'tracker': redmine_config.tracker,
            'project': redmine_config.project,
        })

        api = RedmineApi(redmine_config.host, project=redmine_config.project)

        # 处理 fixed_version_id == -1：用「本周版本」接口的 name 填充 version 字段
        version_id = fields.get('fixed_version_id', None)
        if version_id is not None:
            try:
                if version_id in [-1, '-1']:
                    _, this_week = api.api_request('week_version', 'get', show_all=1)
                    fields['version'] = (
                        (this_week or {}).get('data', {}).get('name', '')
                    )
                else:
                    _, versions = api.api_request('version', 'get', show_all=1)
                    versions_map = pydash.collections.key_by(
                        (versions or {}).get('data', []) or [], 'id'
                    )
                    fields['version'] = (versions_map.get(version_id) or {}).get('name', '')
            except Exception as exc:
                logger.exception('Redmine version lookup failed: %s', exc)
                # 版本解析失败不阻断提单，由 Redmine 侧返回校验失败给调用方
                fields.setdefault('version', '')

        try:
            success, res = api.api_request('create_issue', 'post', **fields)
        except Exception as exc:
            logger.exception('Redmine create_issue failed: %s', exc)
            return Response(
                {'msg': '调用 Redmine 提单接口失败'},
                status=status.HTTP_400_BAD_REQUEST,
            )

        if not success or not isinstance(res, dict) or not res.get('success'):
            logger.error('Redmine create_issue business failed: %s', res)
            return Response({'msg': res}, status=status.HTTP_400_BAD_REQUEST)

        issue_id = (res.get('data') or {}).get('id')
        issue_url = f"https://{redmine_config.host}/v6/issues/{issue_id}"
        return Response(
            {'issue_id': issue_id, 'issue_url': issue_url},
            status=status.HTTP_200_OK,
        )

    @action(detail=False, methods=['get'], url_path='trackers')
    def trackers(self, request):
        """获取 Redmine 实例的所有跟踪标签。host/project 由查询参数传入。"""
        host = request.query_params.get('host')
        project = request.query_params.get('project')
        if not host or not project:
            return Response(
                {'msg': '参数不全，缺少 host 或 project'},
                status=status.HTTP_400_BAD_REQUEST,
            )

        api = RedmineApi(host, project=project)
        try:
            success, res = api.get_trackers()
        except Exception as exc:
            logger.exception('Redmine tracker failed: %s', exc)
            return Response(
                {'msg': '调用 Redmine 跟踪标签接口失败'},
                status=status.HTTP_400_BAD_REQUEST,
            )
        if not success:
            return Response({'msg': res}, status=status.HTTP_400_BAD_REQUEST)
        return Response(res, status=status.HTTP_200_OK)
    
    @action(detail=False, methods=['get'], url_path='projects')
    def projects(self, request):
        """获取 Redmine 实例的所有项目（供前端选择）。host 由查询参数传入。"""
        host = request.query_params.get('host')
        no_bug = request.query_params.get('no_bug', False)
        if not host:
            return Response(
                {'msg': '参数不全，缺少 host'},
                status=status.HTTP_400_BAD_REQUEST,
            )

        api = RedmineApi(host)
        try:
            success, res = api.get_projects()
            if no_bug:
                res = [p for p in res if not 'bugs' in p['identifier']]
        except Exception as exc:
            logger.exception('Redmine projects failed: %s', exc)
            return Response(
                {'msg': '调用 Redmine 项目接口失败'},
                status=status.HTTP_400_BAD_REQUEST,
            )
        if not success:
            return Response({'msg': res}, status=status.HTTP_400_BAD_REQUEST)
        return Response(res, status=status.HTTP_200_OK)

        
        
class GroupSettingsViewSet(viewsets.ModelViewSet):
    """Group 配置接口 - 按组管理个性化设置"""
    serializer_class = GroupSettingsSerializer
    queryset = GroupSettings.objects.all()
    filterset_class = GroupSettingsFilter
    permission_classes = GROUP_COMMON_PERMISSIONS

    def perform_create(self, serializer):
        serializer.save(updated_by=self.request.user)

    def perform_update(self, serializer):
        serializer.save(updated_by=self.request.user)


class InactiveUsersView(APIView):
    """返回 N 天未登录且未在 ChatSession 中触发过任务的用户列表。

    Query Params:
        days (int, 必填): 未登录天数阈值
    """
    permission_classes = (IsAuthenticated, SystemAdminPermission | BugAgentSessionPermission)

    def get(self, request):
        from agent.models import ChatSession

        days = request.query_params.get('days', 7)
        if not days:
            return Response({'msg': '参数 days 必填'}, status=status.HTTP_400_BAD_REQUEST)
        try:
            days = int(days)
        except (ValueError, TypeError):
            return Response({'msg': 'days 必须为整数'}, status=status.HTTP_400_BAD_REQUEST)

        from zoneinfo import ZoneInfo
        cutoff = datetime.datetime.now(tz=ZoneInfo('Asia/Shanghai')) - datetime.timedelta(days=days)

        # 最近 N 天内在 ChatSession 中触发过任务的用户 id 集合
        active_user_ids = ChatSession.objects.filter(
            created_at__gte=cutoff
        ).values_list('user_id', flat=True).distinct()

        # N 天未登录：last_login 为空 或 last_login < cutoff
        users = User.objects.filter(
            Q(last_login__isnull=True) | Q(last_login__lt=cutoff)
        ).exclude(
            id__in=active_user_ids
        ).values('id', 'username', 'email', 'last_name', 'last_login')
        
        # remove robot
        users = [u for u in users if not '_robot' in u['username']]

        return Response(list(users))


class QdcPushView(APIView):
    """接收 QDC 产品信息推送，同步到 Group 表。

    QDC 推送数据格式：
    {
        "data": [
            {
                "code": "demo",
                "name": "示例项目",
                "two_dep": "xxx部门",
                "three_dep": "yyy部门",
                "primary_qa_name": "张三",
                "primary_qa_email": "qa@example.com",
                "qdc_product_id": 990,
                ...
            }
        ]
    }

    字段映射：
    - code (小写) → Group.name
    - name → Group.app_name
    - two_dep → Group.department
    - three_dep → Group.dep4
    - primary_qa_name → Group.primary_qa_name
    - primary_qa_email → Group.primary_qa_email

    注意：只更新已存在的 Group，不创建新记录。
    """
    permission_classes = (IsAuthenticated,)

    # QDC code → 项目 Group.name 的特殊映射（内部配置见 settings_internal.QDC_CODE_MAPPING）
    CODE_MAPPING = getattr(settings, 'QDC_CODE_MAPPING', {})

    def post(self, request):
        data_list = request.data.get('data')
        if not data_list or not isinstance(data_list, list):
            return Response(
                {'msg': '参数错误，缺少 data 列表'},
                status=status.HTTP_400_BAD_REQUEST,
            )

        # 记录原始推送数据
        logger.info('QDC push raw data: %s', data_list)

        skipped = []
        errors = []

        # 解析 code → group_name 映射
        code_to_item = {}
        for item in data_list:
            code = (item.get('code') or '').strip().lower()
            if not code:
                errors.append({'item': item, 'error': '缺少 code 字段'})
                continue
            group_name = self.CODE_MAPPING.get(code, code)
            code_to_item[group_name] = item

        # 批量查询已存在的 Group
        existing_groups = Group.objects.filter(name__in=code_to_item.keys())
        groups_map = {g.name: g for g in existing_groups}

        # 记录不存在的
        for group_name in code_to_item:
            if group_name not in groups_map:
                skipped.append({'group_name': group_name, 'reason': 'Group 不存在'})

        # 批量更新
        to_update = []
        update_fields = ['app_name', 'department', 'dep4', 'primary_qa_name', 'primary_qa_email']
        for group_name, group in groups_map.items():
            item = code_to_item[group_name]
            group.app_name = item.get('name', '') or group.app_name
            group.department = item.get('two_dep', '') or group.department
            group.dep4 = item.get('three_dep', '') or group.dep4
            group.primary_qa_name = item.get('primary_qa_name', '') or group.primary_qa_name
            group.primary_qa_email = item.get('primary_qa_email', '') or group.primary_qa_email
            to_update.append(group)

        if to_update:
            try:
                Group.objects.bulk_update(to_update, update_fields)
            except Exception as exc:
                logger.exception('QDC push bulk_update failed: %s', exc)
                errors.append({'error': f'批量更新失败: {exc}'})

        result = {
            'updated': len(to_update) if not errors else 0,
            'skipped': skipped,
            'errors': errors,
        }
        logger.info('QDC push result: %s', result)
        return Response({"success": True,"msg": "success"}, status=status.HTTP_200_OK)


class WebPluginViewSet(viewsets.ModelViewSet):
    """前端 Web 插件增删改查接口"""
    serializer_class = WebPluginSerializer
    queryset = WebPlugin.objects.all()
    filterset_class = WebPluginFilter
    permission_classes = (
        IsAuthenticated,
        InGroupPermission | DepartmentAdminPermission | SystemAdminPermission)

    def get_queryset(self):
        user = self.request.user
        group_name = self.request.query_params.get(
            'group_name') or self.request.data.get('group_name')
        return WebPlugin.objects.filter(
            Q(visibility='private', created_by=user, group__name=group_name) |
            Q(visibility='group', group__name=group_name)
        )

    def perform_create(self, serializer):
        serializer.save(created_by=self.request.user, updated_by=self.request.user)

    def perform_update(self, serializer):
        serializer.save(updated_by=self.request.user)
