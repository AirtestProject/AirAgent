import logging

from aiplatform import settings

logger = logging.getLogger(__name__)

from agent.models import (
    ChatSession, SessionFunction, SkillEnabled, DocsetEnabled, TaskLog, TaskInfo,
    SessionReport, SessionReportResult, DigitalWorkerCategory, DigitalWorker,
    DigitalWorkerFavorite, SessionDigitalWorker,
    AutomatedTask, AutomatedTaskRunLog,
    ExpertTeam, ExpertTeamMember,
    ShareToken, TestAgentExecution,
    ConnectorCategory, ConnectorEnabled,
    SessionContextMessage, HitlTimeoutConfig,
    WebhookRule,
    DigitalWorkerMonitorConfig,
    PlatformSigningKey,
    SessionNotifyConfig, SessionNotifyLog,
    TaskResultNotifyConfig,
    UserFeedback,
    AsyncJob,
    TASK_TYPE_SCHEDULED, TASK_TYPE_WEBHOOK,
)
from django.contrib.auth.models import User
from django.db import IntegrityError, transaction
from rest_framework import serializers
from agent.utils.common import username2email
from agent.utils.dw_permissions import user_can_access_worker, user_group_names
from agent.utils.expert_team import MAX_TEAM_MEMBERS
from agent.utils import signing, result_notify
from api.models import AdminUser, Group, GroupUser
from api.storage.common import resolve_access_url
from agent.utils.test_agent_s3 import resign_detail_images
from api.serializers import GroupNameMixin


# bound_robot 绑定状态四态（面向前端展示，后端聚合好）
BIND_STATUS_SUCCESS = 'success'    # 绑定成功在用
BIND_STATUS_BINDING = 'binding'    # 绑定进行中（已扫码，发布审核中）
BIND_STATUS_FAILED = 'failed'      # 绑定失败（发布驳回/链上错误；二维码过期未扫归未绑定）
BIND_STATUS_UNBOUND = 'unbound'    # 未绑定（从未扫码/仅发起扫码未扫或过期/已解绑）

# 扫码绑定中间态（未成功未失败）。不含 PENDING_SCAN——仅发起扫码未扫（无活跃
# profile）按「未绑定」处理（owner 决策 2026-08-17）；已扫码（回调 CREATED）才算真「绑定中」。



class ChatSessionListSerializer(serializers.ListSerializer):
    """列表批量补充 IM 群信息（E4），一次查询覆盖整页，避免逐行回查。

    核心不再用 ``Prefetch`` 预取 IM 群关联，
    改为把页面内 session_id 集合交给 E4 的 ``batch_session_groups``；未注册时映射为空，
    序列化器按既有空态输出 None。
    """

    def to_representation(self, data):
        objs = list(data)
        from agent import extensions
        from agent.extensions import SLOT_DISPLAY
        provider = extensions.get(SLOT_DISPLAY)
        if provider is not None and objs:
            try:
                self.child.context['im_group_map'] = provider.batch_session_groups(
                    session_ids=[o.session_id for o in objs])
            except Exception:
                self.child.context['im_group_map'] = {}
        else:
            self.child.context['im_group_map'] = {}
        return super().to_representation(objs)


class ChatSessionSerializer(serializers.ModelSerializer):
    user_display_name = serializers.SerializerMethodField()
    is_pinned = serializers.SerializerMethodField()
    is_editable = serializers.SerializerMethodField()
    im_group = serializers.SerializerMethodField(method_name='get_im_group')
    redmine_url = serializers.SerializerMethodField()

    class Meta:
        model = ChatSession
        exclude = ['notify_config']  # 运行期内部配置，不返回给前端
        list_serializer_class = ChatSessionListSerializer

    def get_user_display_name(self, obj):
        """返回发起人展示名：优先 last_name，其次 username"""
        if obj.user:
            return obj.user.last_name or obj.user.username
        return ''

    def get_is_pinned(self, obj):
        return getattr(obj, 'is_pinned', False)

    def get_is_editable(self, obj):
        request = self.context.get('request')
        if not request or not request.user:
            return False
        user = request.user
        if obj.user_id and obj.user_id == user.pk:
            return True
        related = obj.related_person or []
        if related:
            if user.username in related or user.last_name in related:
                return True
            else:
                return False
        return True

    def get_im_group(self, obj):
        """返回关联 IM 讨论群精简信息（群号、群名、状态），无则 None。

        列表场景由 :class:`ChatSessionListSerializer` 一次性批量取映射放进
        ``context['im_group_map']``，避免 N+1；单对象序列化回退
        :func:`get_session_im_group_info`（内部走 E4）。IM 未启用时恒为 None，
        字段本身保留。
        """
        group_map = self.context.get('im_group_map')
        if group_map is not None:
            return group_map.get(obj.session_id)
        from agent.utils.session_commons import get_session_im_group_info
        return get_session_im_group_info(obj)

    def get_redmine_url(self, obj):
        if obj.redmine_issue_id:
            return getattr(obj, 'redmine_url', '') or ''
        return ''
        
        
class SkillEnabledSerializer(GroupNameMixin, serializers.ModelSerializer):
    class Meta:
        model = SkillEnabled
        fields = '__all__'
        
    def create(self, validated_data):
        validated_data['created_by'] = self.context['request'].user
        return super().create(validated_data)


class DocsetEnabledSerializer(GroupNameMixin, serializers.ModelSerializer):
    class Meta:
        model = DocsetEnabled
        fields = '__all__'

    def create(self, validated_data):
        validated_data['created_by'] = self.context['request'].user
        return super().create(validated_data)


class TestAgentExecutionListSerializer(serializers.ModelSerializer):
    """列表序列化器，排除 xmind（数据量大）"""
    class Meta:
        model = TestAgentExecution
        exclude = ['xmind']


class TestAgentExecutionDetailSerializer(serializers.ModelSerializer):
    """详情序列化器，包含全部字段"""
    class Meta:
        model = TestAgentExecution
        fields = '__all__'


class ShareTokenSerializer(serializers.ModelSerializer):
    """ShareToken 序列化器"""
    expires_in_days = serializers.IntegerField(write_only=True, default=7, required=False)
    session_id = serializers.CharField(source='chat_session.session_id', read_only=True)

    class Meta:
        model = ShareToken
        fields = ['id', 'token', 'session_id', 'created_at', 'expires_at', 'is_active', 'expires_in_days']
        read_only_fields = ['id', 'token', 'created_at', 'expires_at', 'is_active']

    def create(self, validated_data):
        from datetime import timedelta
        from django.utils import timezone
        expires_in_days = validated_data.pop('expires_in_days', 30)
        validated_data['expires_at'] = timezone.now() + timedelta(days=expires_in_days)
        return super().create(validated_data)
    
    
    
class TaskLogSerializer(serializers.ModelSerializer):
    class Meta:
        model = TaskLog
        fields = '__all__'
        
        
class TaskInfoSerializer(serializers.ModelSerializer):
    class Meta:
        model = TaskInfo
        fields = '__all__'
        
    def to_representation(self, instance):
        data = super().to_representation(instance)
        data['video_url'] = resolve_access_url(instance.video_url)
        return data    

class SessionReportSerializer(GroupNameMixin, serializers.ModelSerializer):
    class Meta:
        model = SessionReport
        fields = '__all__'

    def create(self, validated_data):
        # 未显式传 group 时，从 session_id 反查 ChatSession.group 冗余进来
        if not validated_data.get('group_name'):
            session_id = validated_data.get('session_id') or ''
            if session_id:
                cs = ChatSession.objects.filter(
                    session_id=session_id).only('group_id').first()
                if cs:
                    validated_data['group_id'] = cs.group_id
        report = super().create(validated_data)
        SessionReportResult.bulk_create_from_results(report)
        return report

    def update(self, instance, validated_data):
        validated_data['updated_by'] = self.context['request'].user
        return super().update(instance, validated_data)


class SessionReportResultSerializer(GroupNameMixin, serializers.ModelSerializer):
    session_title = serializers.SerializerMethodField()
    # 只写字段：patch 时传 images，写入 detail['images']
    images = serializers.ListField(write_only=True, required=False)

    class Meta:
        model = SessionReportResult
        fields = '__all__'

    def get_session_title(self, obj):
        titles = self.context.get('session_titles') or {}
        report_title = getattr(obj, 'report_title', None)
        if report_title is None:
            report_title = obj.report.title
        return report_title or titles.get(obj.session_id, '')

    def update(self, instance, validated_data):
        images = validated_data.pop('images', None)
        if images is not None:
            detail = dict(validated_data.get('detail') or instance.detail or {})
            detail['images'] = images
            validated_data['detail'] = detail
        validated_data['source'] = 'manual'
        validated_data['updated_by'] = self.context['request'].user
        return super().update(instance, validated_data)

    def to_representation(self, instance):
        data = super().to_representation(instance)
        resign_detail_images(data.get('detail'))
        return data
    

class SessionFunctionSerializer(serializers.ModelSerializer):
    class Meta:
        model = SessionFunction
        fields = '__all__'
        # 专家团快照是触发时刻写入的审计数据，接口侧只读
        read_only_fields = ['expert_team_snapshot']
        
    def to_representation(self, instance):
        data = super().to_representation(instance)
        skill_file_urls = data.get('skills_file_urls', [])
        data['created_by_username'] = instance.created_by.last_name if instance.created_by else None
        for item in skill_file_urls:
            item['url'] = resolve_access_url(item.get('url'))
        files = data.get('files', [])
        for item in files:
            item['url'] = resolve_access_url(item.get('url'))
        return data


class DigitalWorkerCategorySerializer(serializers.ModelSerializer):
    worker_count = serializers.IntegerField(read_only=True, default=0)

    class Meta:
        model = DigitalWorkerCategory
        fields = '__all__'


class DigitalWorkerListSerializer(serializers.ModelSerializer):
    favorite_count = serializers.IntegerField(read_only=True, default=0)
    is_favorited = serializers.BooleanField(read_only=True, default=False)
    is_available = serializers.BooleanField(read_only=True, default=False)
    is_online = serializers.BooleanField(read_only=True, default=False)
    is_callable = serializers.BooleanField(read_only=True, default=False)
    is_in_group = serializers.BooleanField(read_only=True, default=False)
    is_editable = serializers.SerializerMethodField()
    category_name = serializers.SerializerMethodField()
    group_name = serializers.SerializerMethodField()
    created_by_username = serializers.SerializerMethodField()
    visibility_display = serializers.SerializerMethodField()
    scope = serializers.SerializerMethodField()
    scope_usernames = serializers.SerializerMethodField()
    editable_usernames = serializers.SerializerMethodField()
    agent_url = serializers.SerializerMethodField()
    # agent_token = serializers.SerializerMethodField()
    public_key = serializers.SerializerMethodField()
    jwt = serializers.SerializerMethodField()
    signing_key_name = serializers.SerializerMethodField()
    bound_robot = serializers.SerializerMethodField()
    eval_current_score = serializers.SerializerMethodField()
    skills = serializers.SerializerMethodField()
    agent_detail = serializers.SerializerMethodField()

    class Meta:
        model = DigitalWorker
        exclude = ['suggested_prompts_fingerprint', 'sandbox_id']  
        
    def get_skills(self, obj):
        if self.get_is_editable(obj):
            return obj.skills
        return []
    
    def get_agent_detail(self, obj):
        if getattr(obj, 'is_callable', False) or self._is_bug_agent_user():
            return obj.agent_detail
        return {}

    def get_eval_current_score(self, obj):
        """进行中周评测得分（批量注入，无数据返回 None）。趋势 hover 时另调 trend 接口。"""
        m = self.context.get('eval_map') or {}
        return m.get(obj.id)

    def get_public_key(self, obj):
        """有编辑权限且 auth_enabled 时可见组公钥 PEM，其余返回空串。"""
        if not obj.auth_enabled or not self.get_is_editable(obj):
            return ''
        key = self._get_active_key(obj)
        return key.public_key_pem if key else ''

    def get_jwt(self, obj):
        """有编辑权限且 auth_enabled 时返回组公钥 JWKS，其余返回空。"""
        if not obj.auth_enabled or not self.get_is_editable(obj):
            return {'keys': []}
        key = self._get_active_key(obj)
        if key is None:
            return {'keys': []}
        return {'keys': [signing.public_key_to_jwks(key)]}

    def _get_active_key(self, obj):
        return obj.signing_key
    
    def get_signing_key_name(self, obj):
        """有编辑权限且 auth_enabled 时返回组公钥名称，其余返回空串。"""
        if not obj.auth_enabled or not self.get_is_editable(obj):
            return ''
        key = self._get_active_key(obj)
        return key.name if key else ''

    def get_bound_robot(self, obj):
        """数字员工绑定状态四态聚合，面向前端展示。

        status ∈ success（绑定成功在用）/binding（扫码或发布审核进行中）/
        failed（绑定失败，fail_reason 有值）/unbound（未绑定，含主动解绑）。

        四态判定实现属于 IM 展示补充，由 E4
        （``SLOT_DISPLAY``）提供；未注册时恒为 ``unbound`` 空态，字段结构不变。

        列表路径：context['latest_onboarding_map'] 为 DigitalWorkerViewSet.list
        批量预取的最新扫码记录（worker_id → record），由 E4 一次批量取得；
        单对象路径（retrieve）注入同一 map，口径一致。
        """
        from agent import extensions
        from agent.extensions import SLOT_DISPLAY
        profiles = getattr(obj, '_active_robot_profiles', None) or []
        rec = (self.context.get('latest_onboarding_map') or {}).get(obj.id)
        provider = extensions.get(SLOT_DISPLAY)
        if provider is None:
            return self._bind_result(BIND_STATUS_UNBOUND, '', None)
        return provider.bound_robot(
            worker=obj, active_profiles=profiles, latest_record=rec)

    @staticmethod
    def _bind_result(status, fail_reason, rp):
        """组装 bound_robot 响应体；robot_id/robot_uid/nickname 仅 success 时有值。"""
        return {
            'status': status,
            'fail_reason': fail_reason,
            'robot_id': rp.id if rp else None,
            'robot_uid': rp.robot_uid if rp else '',
            'robot_nickname': rp.nickname if rp else '',
        }

    def get_is_editable(self, obj):
        """判定当前用户是否可编辑该数字员工。

        规则（短路逻辑）：
        1. 系统管理员 → True
        2. 创建者本人 → True
        3. 项目组管理员且 group 匹配 → True
        4. editable_by='all' 且用户在所属项目组 → True
        5. editable_by='specified' 且 username 在 editable_usernames → True
        6. 其他 → False

        口径与 ``agent.utils.dw_permissions.user_can_edit_worker`` 一致；此处用
        context 预查的批量数据（is_sys_admin/admin_group_ids/user_group_ids）避免
        列表 N+1，单对象路径用该函数。改口径时两处同步。
        """
        ctx = self.context
        is_sys_admin = ctx.get('is_sys_admin', False)
        if is_sys_admin:
            return True
        user = ctx.get('request')
        if user:
            user = user.user
        if not user:
            return False
        if obj.created_by_id and obj.created_by_id == user.pk:
            return True
        admin_group_ids = ctx.get('admin_group_ids', set())
        if obj.group_id and obj.group_id in admin_group_ids:
            return True
        # 额外可编辑人员判断
        editable_by = getattr(obj, 'editable_by', 'specified')
        if editable_by == 'project':
            user_group_ids = ctx.get('user_group_ids', set())
            if obj.group_id and obj.group_id in user_group_ids:
                return True
        elif editable_by == 'specified':
            editable_usernames = getattr(obj, 'editable_usernames', None) or []
            if editable_usernames and user.username in editable_usernames:
                return True
        return False

    def get_category_name(self, obj):
        return obj.category.name if obj.category else None

    def get_visibility_display(self, obj):
        DISPLAY_MAP = {'private': '指定范围', 'project': '指定范围', 'global': '全平台所有人'}
        return DISPLAY_MAP.get(obj.visibility, obj.visibility or '')

    def get_group_name(self, obj):
        return obj.group.name if obj.group else None

    def get_created_by_username(self, obj):
        return obj.created_by.last_name if obj.created_by else None
    
    def get_scope(self, obj):
        if obj.visibility == 'global':
            return ['public']
        scope = []
        if obj.scope_group_names:
            scope.extend(obj.scope_group_names)
        if obj.scope_usernames:
            scope.extend([username2email(username) for username in obj.scope_usernames])
        return scope

    def _is_bug_agent_user(self):
        """判定当前请求是否来自 BugAgent 机器人用户。"""
        request = self.context.get('request')
        if request and hasattr(request, 'user') and request.user:
            return request.user.username == "bugagent_robot"
        return False

    def get_agent_url(self, obj):
        """系统管理员、BugAgent 机器人用户或数字员工所属项目组成员可见真实 agent_url，其余返回 '****'。"""
        if self.context.get('is_sys_admin', False) or self._is_bug_agent_user():
            return obj.agent_url
        user_group_ids = self.context.get('user_group_ids', set())
        if obj.group_id and obj.group_id in user_group_ids:
            return obj.agent_url
        return '************'

    # def get_agent_token(self, obj):
    #     return '*****' if obj.agent_token else ''

    def get_scope_usernames(self, obj):
        """将 scope_usernames 展开为 [{username, last_name}] 方便前端展示。"""
        if not obj.scope_usernames:
            return []
        user_map = self.context.get('user_display_map')
        if user_map is None:
            users = User.objects.filter(
                username__in=obj.scope_usernames
            ).values('username', 'last_name')
            user_map = {u['username']: u['last_name'] for u in users}
        return [
            {'username': uname, 'last_name': user_map.get(uname, '')}
            for uname in obj.scope_usernames
        ]

    def get_editable_usernames(self, obj):
        """仅编辑者可见完整 editable_usernames 列表，展开为 [{username, last_name}]。"""
        editable_usernames = getattr(obj, 'editable_usernames', None) or []
        if not editable_usernames:
            return []
        user_map = self.context.get('user_display_map')
        if user_map is None:
            users = User.objects.filter(
                username__in=editable_usernames
            ).values('username', 'last_name')
            user_map = {u['username']: u['last_name'] for u in users}
        return [
            {'username': uname, 'last_name': user_map.get(uname, '')}
            for uname in editable_usernames
        ]

    def to_representation(self, instance):
        data = super().to_representation(instance)
        if data.get('visibility') == 'project':
            data['visibility'] = 'private'
        return data


class DigitalWorkerRetriveSerializer(DigitalWorkerListSerializer):
    """详情接口专用：在列表字段基础上附加员工评测配置 eval_config。"""
    eval_config = serializers.SerializerMethodField()

    def get_eval_config(self, obj):
        from evaluate.models import DigitalWorkerEvalConfig
        from evaluate.serializers import DigitalWorkerEvalConfigSerializer
        # 是否是可编辑权限
        is_editable = self.get_is_editable(obj)
        cfg = DigitalWorkerEvalConfig.objects.filter(worker_id=obj.id).first()
        if not cfg or not is_editable:
            return {'worker': obj.id, 'config_snapshot': [], 'updated_at': None}
        return DigitalWorkerEvalConfigSerializer(cfg).data


class DigitalWorkerCreateUpdateSerializer(GroupNameMixin, serializers.ModelSerializer):
    group_name = serializers.CharField(write_only=True, required=False, allow_blank=True)
    created_by_email = serializers.EmailField(write_only=True, required=False, allow_blank=True)
    review_status = serializers.CharField(required=False, allow_blank=True)
    public_key = serializers.SerializerMethodField()
    jwt = serializers.SerializerMethodField()
    eval_config = serializers.SerializerMethodField()
    # 前端可能显式传 null（非 skills 类型时无 cli），需兼容，写入时归一为 ''
    cli = serializers.CharField(required=False, allow_blank=True, allow_null=True)

    class Meta:
        model = DigitalWorker
        fields = '__all__'
        read_only_fields = ['reviewed_by', 'reviewed_at',
                            'suggested_prompts', 'suggested_prompts_fingerprint']

    def _get_active_key(self, obj):
        return obj.signing_key

    def get_public_key(self, obj):
        if not obj.auth_enabled:
            return ''
        key = self._get_active_key(obj)
        return key.public_key_pem if key else ''

    def get_jwt(self, obj):
        if not obj.auth_enabled:
            return {'keys': []}
        key = self._get_active_key(obj)
        if key is None:
            return {'keys': []}
        return {'keys': [signing.public_key_to_jwks(key)]}

    def get_eval_config(self, obj):
        from evaluate.models import DigitalWorkerEvalConfig
        from evaluate.serializers import DigitalWorkerEvalConfigSerializer
        cfg = DigitalWorkerEvalConfig.objects.filter(worker_id=obj.id).first()
        if not cfg:
            return {'worker': obj.id, 'config_snapshot': [], 'updated_at': None}
        return DigitalWorkerEvalConfigSerializer(cfg).data

    @staticmethod
    def _normalize_usernames(name_list):
        """将列表中的 email 转为 username，非 email 项保持不变。"""
        if not name_list:
            return name_list
        emails = [n for n in name_list if '@' in n]
        if not emails:
            return name_list
        email_to_user = dict(
            User.objects.filter(email__in=emails).values_list('email', 'username'))
        return [
            email_to_user.get(n, n) if '@' in n else n
            for n in name_list
        ]

    def validate(self, attrs):
        # # agent_token 脱敏值回传时不覆盖原值
        # if attrs.get('agent_token') == '*****':
        #     attrs.pop('agent_token')
        # group_name 是额外字段，不是模型字段，需要移除
        group_name = attrs.pop('group_name', None)
        # 通过邮箱指定创建者：查找对应用户并赋值给 created_by
        created_by_email = attrs.pop('created_by_email', None)
        if created_by_email:
            try:
                attrs['created_by'] = User.objects.get(email=created_by_email)
            except User.DoesNotExist:
                raise serializers.ValidationError(
                    {'created_by_email': f'未找到邮箱为 {created_by_email} 的用户'})
        # 处理 created_by：仅系统管理员和项目管理员可指定创建者（传 user id）
        if 'created_by' in attrs and attrs['created_by'] and not created_by_email:
            request = self.context.get('request')
            is_sys_admin = request and AdminUser.objects.filter(username=request.user.username).exists()
            is_group_admin = request and GroupUser.objects.filter(
                username=request.user.username, role='GA', group__name=group_name).exists()
            if not (is_sys_admin or is_group_admin):
                raise serializers.ValidationError(
                    {'created_by': '仅系统管理员和项目管理员可指定创建者'})
        # # 创建时必须指定所属项目组；更新时不允许覆盖 group
        # if not self.instance:
        #     if not attrs.get('group'):
        #         raise serializers.ValidationError(
        #             {'group': '创建数字员工时必须指定所属项目组（group_name）'})
        # else:
        #     attrs.pop('group', None)
        visibility = attrs.get('visibility', self.instance.visibility if self.instance else 'global')
        # 兼容旧值：project 映射为 private
        if visibility == 'project':
            visibility = 'private'
            attrs['visibility'] = 'private'
        # 自动设置 review_status
        if visibility == 'global':
            if AdminUser.objects.filter(
                username=self.context['request'].user.username).exists():
                attrs['review_status'] = 'approved'
            else:
                attrs['review_status'] = 'pending'
        else:
            attrs['review_status'] = ''
        # scope 字段校验：非 global 时至少一个 scope 非空
        scope_group_names = attrs.get(
            'scope_group_names',
            self.instance.scope_group_names if self.instance else [])
        scope_usernames = attrs.get(
            'scope_usernames',
            self.instance.scope_usernames if self.instance else [])
        # email → username 兼容处理
        scope_usernames = self._normalize_usernames(scope_usernames)
        attrs['scope_usernames'] = scope_usernames
        if 'editable_usernames' in attrs:
            attrs['editable_usernames'] = self._normalize_usernames(attrs['editable_usernames'])
        if visibility == 'private' and not scope_group_names and not scope_usernames:
            raise serializers.ValidationError(
                {'scope': 'visibility 为 private 时，scope_group_names 和 scope_usernames 至少需要指定一个'})
        # global 时清空 scope 字段
        if visibility == 'global':
            attrs['scope_group_names'] = []
            attrs['scope_usernames'] = []
        # auth_enabled 时必须绑定 signing_key（回退当前实例值以兼容 partial update）
        auth_enabled = attrs.get(
            'auth_enabled',
            self.instance.auth_enabled if self.instance else False)
        if auth_enabled:
            signing_key = attrs.get(
                'signing_key',
                self.instance.signing_key if self.instance else None)
            if signing_key is None:
                raise serializers.ValidationError(
                    {'signing_key': 'auth_enabled=True 时必须绑定 signing_key'})
        # cli 仅 skills 类型数字员工可用，取值见 CLI_CHOICES
        worker_type = attrs.get(
            'worker_type', self.instance.worker_type if self.instance else 'default')
        cli = attrs.get('cli', self.instance.cli if self.instance else '')
        if cli is None:
            cli = ''
        if worker_type != 'skills':
            attrs['cli'] = ''
        elif cli and cli not in dict(DigitalWorker.CLI_CHOICES):
            raise serializers.ValidationError(
                {'cli': 'cli 必须是 ClaudeCode'})
        return attrs

    def create(self, validated_data):
        instance = super().create(validated_data)
        if instance.auth_enabled:
            signing.get_or_create_active_key(instance.group)
        return instance

    def update(self, instance, validated_data):
        instance = super().update(instance, validated_data)
        if instance.auth_enabled:
            signing.get_or_create_active_key(instance.group)
        return instance


class DigitalWorkerFavoriteSerializer(serializers.ModelSerializer):
    class Meta:
        model = DigitalWorkerFavorite
        fields = '__all__'


class SessionDigitalWorkerSerializer(serializers.ModelSerializer):
    class Meta:
        model = SessionDigitalWorker
        fields = '__all__'

    def to_representation(self, instance):
        data = super().to_representation(instance)
        worker = instance.digital_worker
        data['worker_name'] = worker.name
        data['worker_display_name'] = worker.display_name
        data['worker_description'] = worker.description
        data['worker_avatar'] = worker.avatar
        data['worker_sample_prompt'] = worker.sample_prompt
        data['worker_agent_url'] = worker.agent_url
        return data


# ---------------------------------------------------------------------------
# 自动化任务 Serializers
# ---------------------------------------------------------------------------

class AutomatedTaskRunLogSerializer(serializers.ModelSerializer):
    task_name = serializers.CharField(source='task.name', read_only=True)
    session_id = serializers.SerializerMethodField()
    run_id = serializers.SerializerMethodField()

    class Meta:
        model = AutomatedTaskRunLog
        fields = [
            'id', 'task_name', 'triggered_at', 'finished_at',
            'status', 'session_id', 'run_id', 'error_message',
        ]
        read_only_fields = fields

    def get_session_id(self, obj):
        # result 里存的是 {"session_id": ..., "run_id": ...} 等启动信息
        return self._result_payload(obj).get('session_id') or obj.agent_session_id

    def get_run_id(self, obj):
        return self._result_payload(obj).get('run_id', '')

    @staticmethod
    def _result_payload(obj):
        import json
        try:
            return json.loads(obj.result or '{}') or {}
        except (ValueError, TypeError):
            return {}


class ExpertTeamSerializer(GroupNameMixin, serializers.ModelSerializer):
    """专家团 CRUD 序列化器：成员全量替换，`sort_order` 缺省按数组下标。"""
    group_name = serializers.SerializerMethodField()
    is_editable = serializers.SerializerMethodField()
    created_by_username = serializers.CharField(
        source='created_by.last_name', read_only=True)
    # 写：name 字符串或 {"name": ...} 列表；读：to_representation 另行输出成员明细
    members = serializers.ListField(write_only=True, required=False)

    class Meta:
        model = ExpertTeam
        fields = ['id', 'team_id', 'title', 'description', 'group', 'group_name',
                  'is_active', 'is_editable', 'created_by', 'created_by_username',
                  'members', 'created_at', 'updated_at']
        # team_id 由后端生成（team_ + 6 位随机数），不接受客户端提交
        read_only_fields = ['team_id', 'is_active', 'created_by',
                            'created_at', 'updated_at']

    def get_is_editable(self, obj):
        """当前用户是否可编辑/删除该专家团。

        口径与 ``agent.utils.dw_permissions.user_can_edit_expert_team`` 一致；此处用
        context 预查的批量数据（is_sys_admin/ga_group_ids）避免列表 N+1，
        ``ExpertTeamViewSet._check_editable`` 走该函数。改口径时两处同步。
        """
        ctx = self.context
        if ctx.get('is_sys_admin', False):
            return True
        request = ctx.get('request')
        user = getattr(request, 'user', None) if request else None
        if not user or not getattr(user, 'is_authenticated', False):
            return False
        if obj.created_by_id and obj.created_by_id == user.pk:
            return True
        return bool(obj.group_id and obj.group_id in ctx.get('ga_group_ids', set()))

    def to_representation(self, instance):
        ret = super().to_representation(instance)
        ret['members'] = [
            {'id': m.digital_worker_id, 'name': m.digital_worker.name,
             'display_name': m.digital_worker.display_name,
             'sort_order': m.sort_order}
            # 复用 ViewSet 的 prefetch_related('members__digital_worker')，不再逐团队查库
            for m in instance.members.all()
        ]
        return ret

    def validate(self, attrs):
        # team_id 是只读字段，这里显式拦住「改 team_id」的请求：静默忽略会让
        # 调用方以为改成功了，而已有定时任务/外部引用仍指向旧值。
        raw = (self.initial_data or {}).get('team_id')             if isinstance(self.initial_data, dict) else None
        if self.instance and raw and raw != self.instance.team_id:
            raise serializers.ValidationError(
                {'team_id': 'team_id 由后端生成且创建后不可修改'})
        return attrs

    def validate_members(self, value):
        names, seen = [], set()
        for item in value or []:
            name = item.get('name') if isinstance(item, dict) else item
            name = str(name or '').strip()
            if not name or name in seen:
                continue
            seen.add(name)
            names.append(name)
        if not names:
            raise serializers.ValidationError('专家团至少需要一名成员')
        if len(names) > MAX_TEAM_MEMBERS:
            raise serializers.ValidationError(
                f'专家团成员不能超过 {MAX_TEAM_MEMBERS} 个')

        workers = {w.name: w for w in DigitalWorker.objects.filter(
            name__in=names, is_active=True)}
        user = self.context['request'].user
        # 所属组只取一次注入，避免 user_can_access_worker 逐员工查 GroupUser
        belong = user_group_names(user)
        missing = [n for n in names
                   if n not in workers
                   or not user_can_access_worker(
                       user, workers[n], user_group_names=belong)]
        if missing:
            raise serializers.ValidationError(
                '以下数字员工不存在或不可访问：' + '、'.join(missing))
        return [workers[n] for n in names]

    def _sync_members(self, instance, workers):
        """成员全量替换；sort_order 按数组下标。"""
        instance.members.all().delete()
        ExpertTeamMember.objects.bulk_create([
            ExpertTeamMember(team=instance, digital_worker=w, sort_order=i)
            for i, w in enumerate(workers)
        ])

    def _require_members(self, validated_data):
        workers = validated_data.pop('members', None)
        if not workers:
            raise serializers.ValidationError(
                {'members': '专家团至少需要一名成员'})
        return workers

    def create(self, validated_data):
        workers = self._require_members(validated_data)
        validated_data['created_by'] = self.context['request'].user
        # team_id 后端生成；并发撞号由唯一约束拦下，重试几次即可
        for _ in range(5):
            validated_data['team_id'] = ExpertTeam.generate_team_id()
            try:
                with transaction.atomic():
                    instance = super().create(validated_data)
                    self._sync_members(instance, workers)
                return instance
            except IntegrityError:
                continue
        raise serializers.ValidationError({'team_id': 'team_id 生成冲突，请重试'})

    def update(self, instance, validated_data):
        workers = self._require_members(validated_data)
        validated_data.pop('team_id', None)  # 创建后不可修改
        with transaction.atomic():
            instance = super().update(instance, validated_data)
            self._sync_members(instance, workers)
        return instance


class AutomatedTaskSerializer(GroupNameMixin, serializers.ModelSerializer):
    """自动化任务序列化器，支持读写。"""
    # 只读展示字段
    user_username = serializers.CharField(source='user.username', read_only=True)
    # 可选写入字段：agent 通过 session_id 创建任务时推导 user/group
    session_id = serializers.CharField(write_only=True, required=False, allow_blank=True)
    is_enabled = serializers.SerializerMethodField()
    last_run_at = serializers.SerializerMethodField()
    next_run_at = serializers.SerializerMethodField()
    frequency_display = serializers.SerializerMethodField()
    # digital_workers: 前端传 JSON list（如 [{"name":"xxx",...}]），
    # 写入时同步到 M2M digital_worker_refs；读取时从 M2M 生成返回
    digital_workers = serializers.JSONField(required=False, default=list)
    # 消息提醒+超时配置（读时内联完整配置，写时保存到 SessionNotifyConfig）
    notify_config = serializers.JSONField(required=False, default=dict)
    # 结果推送配置（独立表 TaskResultNotifyConfig；读时内联，写时落独立行；向后兼容可选）
    result_notify_config = serializers.JSONField(required=False)
    # 来源会话（09-22 决策）：写=ChatSession.session_id 字符串（查无 400），读=回显该字符串。
    # 键名 snake_case 对齐仓库惯例；前端 HttpClientService 自动做 camel↔snake 转换。
    source_session_id = serializers.CharField(write_only=True, required=False, allow_blank=True)
    # HITL 偏好：写=显式值（含显式 null=恢复未设置，键缺失不动原值）；读侧在
    # to_representation 输出 get_effective_disable_hitl() 生效值（FR-006）
    disable_hitl = serializers.BooleanField(allow_null=True, required=False)
    # 专家团（可多个，M2M）：写 = team_id 字符串/字符串数组/逗号分隔（空=清空），
    # 读 = expert_teams_info
    expert_teams = serializers.JSONField(
        write_only=True, required=False, allow_null=True)
    expert_teams_info = serializers.SerializerMethodField()

    class Meta:
        model = AutomatedTask
        fields = '__all__'
        read_only_fields = ['user', 'user_username', 'created_at', 'updated_at',
                            'is_enabled', 'last_run_at', 'next_run_at', 'frequency_display',
                            'source_session']

    def get_expert_teams_info(self, obj):
        return [{'id': t.id, 'team_id': t.team_id, 'title': t.title}
                for t in obj.expert_teams.all()]

    def _resolve_expert_teams(self, value, group):
        """保存期校验：逐个存在、启用、可访问、与任务同组；不满足 400。"""
        from agent.utils.expert_team import ExpertTeamError, resolve_teams
        # 批量解析：团队 1 条查询，权限上下文只算一次，循环内不再访问数据库
        try:
            teams = resolve_teams(value, self.context['request'].user)
        except ExpertTeamError as exc:
            raise serializers.ValidationError({'expert_teams': str(exc)})
        if group:
            foreign = [t.team_id for t in teams if t.group_id != group.id]
            if foreign:
                raise serializers.ValidationError({
                    'expert_teams': '专家团与定时任务必须属于同一项目组: '
                                    + ','.join(foreign)})
        return teams

    def to_representation(self, instance):
        ret = super().to_representation(instance)
        ret.pop('source_session', None)
        sess = getattr(instance, 'source_session', None)
        ret['source_session_id'] = sess.session_id if sess else ''
        ret['disable_hitl'] = instance.get_effective_disable_hitl()
        ret['notify_config'] = inline_notify_config_representation(
            TASK_TYPE_SCHEDULED, instance.id, instance.group_id, self.context)
        ret['result_notify_config'] = inline_result_notify_config_representation(instance)
        refs = instance.digital_worker_refs.all()
        if refs:
            ret['digital_workers'] = [
                {"id": w.id, "name": w.name, "agent_url": w.agent_url,
                 "description": w.description, "display_name": w.display_name}
                for w in refs
            ]
        return ret

    def get_is_enabled(self, obj):
        if obj.frequency_type == AutomatedTask.FREQ_VERSION_DAY:
            return (obj.vd_config or {}).get('enabled', True)
        if obj.periodic_task:
            return obj.periodic_task.enabled
        return False

    def get_last_run_at(self, obj):
        last_log = obj.run_logs.first()  # ordering: -triggered_at
        return last_log.triggered_at if last_log else None

    def get_next_run_at(self, obj):
        if obj.frequency_type == AutomatedTask.FREQ_VERSION_DAY:
            from agent.utils import version_day as vd
            return vd.preview(obj.vd_config or {}).get('next_run_at')
        if obj.periodic_task:
            return obj.periodic_task.last_run_at  # beat 维护的下次运行时间近似
        return None

    def get_frequency_display(self, obj):
        """生成人类可读的频率摘要，如「每天 08:30 周一至周五」"""
        if obj.frequency_type == AutomatedTask.FREQ_DAILY:
            weekday_names = {1: '周一', 2: '周二', 3: '周三', 4: '周四',
                             5: '周五', 6: '周六', 7: '周日'}
            days = '、'.join(weekday_names[d] for d in sorted(obj.weekdays)
                            if d in weekday_names) if obj.weekdays else '每天'
            return f'每天 {obj.exec_time} {days}'
        elif obj.frequency_type == AutomatedTask.FREQ_INTERVAL:
            unit_map = {
                AutomatedTask.INTERVAL_MINUTES: '分钟',
                AutomatedTask.INTERVAL_HOURS: '小时',
                AutomatedTask.INTERVAL_DAYS: '天',
            }
            unit = unit_map.get(obj.interval_unit, '小时')
            return f'每 {obj.interval_value} {unit}'
        elif obj.frequency_type == AutomatedTask.FREQ_ONCE:
            return f'单次 {obj.exec_time}'
        elif obj.frequency_type == AutomatedTask.FREQ_VERSION_DAY:
            from agent.utils import version_day as vd
            triggers = (obj.vd_config or {}).get('triggers') or []
            if not triggers:
                return '版本日（未配置触发点）'
            return '版本日：' + '、'.join(vd.describe_trigger(t) for t in triggers)
        return obj.get_frequency_type_display()

    def _sync_digital_worker_refs(self, instance, digital_workers_data):
        if digital_workers_data is None:
            return
        names = [
            w['name'] if isinstance(w, dict) else str(w).strip()
            for w in digital_workers_data
            if (isinstance(w, dict) and w.get('name')) or (isinstance(w, str) and w.strip())
        ]
        if names:
            workers = DigitalWorker.objects.filter(name__in=names, is_active=True)
            instance.digital_worker_refs.set(workers)
        else:
            instance.digital_worker_refs.clear()

    def _resolve_source_session(self, session_id):
        sess = ChatSession.objects.filter(session_id=session_id).order_by('-id').first()
        if not sess:
            raise serializers.ValidationError({'source_session_id': f'会话 {session_id} 不存在'})
        return sess

    @staticmethod
    def _has_explicit_robot(rnc_data):
        return isinstance(rnc_data, dict) and bool(rnc_data.get('robot'))

    def _auto_bind_result_notify(self, instance, rnc_data, clear_on_miss=False):
        """尝试自动绑定定时任务的来源 IM 会话所指定的机器人；绑定成功时返回 True。"""
        try:
            if not instance.source_session or self._has_explicit_robot(rnc_data):
                if self._has_explicit_robot(rnc_data):
                    logger.info('[notify_robot_autobind] explicit robot preserved task_id=%s',
                                instance.id)
                elif clear_on_miss:
                    TaskResultNotifyConfig.objects.filter(task=instance).update(robot='')
                    logger.info('[notify_robot_autobind] source cleared; robot reset task_id=%s',
                                instance.id)
                return False

            robot_uid = result_notify.resolve_robot_uid_for_session(instance.source_session)
            if not robot_uid:
                if clear_on_miss:
                    TaskResultNotifyConfig.objects.filter(task=instance).update(robot='')
                logger.info('[notify_robot_autobind] no active robot resolved task_id=%s '
                            'robot_reset=%s', instance.id, clear_on_miss)
                return False

            config = dict(rnc_data) if isinstance(rnc_data, dict) else {}
            config['robot'] = robot_uid
            config['enabled'] = True
            if not config.get('targets'):
                config['targets'] = result_notify.resolve_default_target(
                    instance.source_session)
                logger.info('[notify_robot_autobind] default targets resolved task_id=%s '
                            'has_targets=%s', instance.id, bool(config['targets']))
            _save_task_result_notify_config(instance, config)
            logger.info('[notify_robot_autobind] robot bound task_id=%s', instance.id)
            return True
        except Exception:
            logger.warning('[notify_robot_autobind] auto-bind failed task_id=%s',
                           instance.id, exc_info=True)
            return False

    def create(self, validated_data):
        validated_data.setdefault('user', self.context['request'].user)
        validated_data.setdefault('source', 'manual')
        source_sid = validated_data.pop('source_session_id', '')
        if source_sid:
            validated_data['source_session'] = self._resolve_source_session(source_sid)
        digital_workers_data = validated_data.get('digital_workers')
        nc_data = validated_data.pop('notify_config', None)
        rnc_data = validated_data.pop('result_notify_config', None)
        expert_teams = self._resolve_expert_teams(
            validated_data.pop('expert_teams', None), validated_data.get('group'))             if 'expert_teams' in validated_data else None
        # notify_config 等附属写入的校验异常需回滚任务行，避免“返回 400 但任务已创建”
        with transaction.atomic():
            instance = super().create(validated_data)
            self._sync_digital_worker_refs(instance, digital_workers_data)
            if expert_teams is not None:
                instance.expert_teams.set(expert_teams)
            if nc_data:
                _save_task_notify_config(TASK_TYPE_SCHEDULED, instance.id, nc_data,
                                         self.context['request'].user)
            auto_bound = self._auto_bind_result_notify(instance, rnc_data)
            if rnc_data is not None and not auto_bound:
                _save_task_result_notify_config(instance, rnc_data)
            self._maybe_refresh_vd_binding(instance)
        return instance

    def update(self, instance, validated_data):
        source_sid_supplied = 'source_session_id' in validated_data
        source_sid = validated_data.pop('source_session_id', '')
        old_source_session_id = instance.source_session_id
        if source_sid:
            validated_data['source_session'] = self._resolve_source_session(source_sid)
        # 显式传空字符串表示清除来源会话；未传该字段则保持原值
        elif source_sid_supplied:
            validated_data['source_session'] = None
        digital_workers_data = validated_data.get('digital_workers')
        nc_data = validated_data.pop('notify_config', None)
        rnc_data = validated_data.pop('result_notify_config', None)
        expert_teams = self._resolve_expert_teams(
            validated_data.pop('expert_teams', None),
            validated_data.get('group') or instance.group)             if 'expert_teams' in validated_data else None
        with transaction.atomic():
            instance = super().update(instance, validated_data)
            self._sync_digital_worker_refs(instance, digital_workers_data)
            if expert_teams is not None:
                instance.expert_teams.set(expert_teams)
            if nc_data:
                _save_task_notify_config(TASK_TYPE_SCHEDULED, instance.id, nc_data,
                                         self.context['request'].user)
            if rnc_data is not None:
                _save_task_result_notify_config(instance, rnc_data)
            source_changed = (source_sid_supplied and
                              instance.source_session_id != old_source_session_id)
            if source_changed:
                self._auto_bind_result_notify(instance, rnc_data, clear_on_miss=True)
            self._maybe_refresh_vd_binding(instance)
        return instance

    def _maybe_refresh_vd_binding(self, instance):
        if instance.frequency_type != AutomatedTask.FREQ_VERSION_DAY:
            return
        cfg = instance.vd_config or {}
        if not cfg.get('field_key'):
            return
        try:
            from agent.utils import version_day as vd
            vd.refresh_binding(instance, cache=True)
        except Exception:
            logger.warning('[AutomatedTask] refresh_binding on save failed task_id=%s',
                           instance.id, exc_info=True)


# ---------------------------------------------------------------------------
# 连接器 Serializers
# ---------------------------------------------------------------------------

class ConnectorCategorySerializer(serializers.ModelSerializer):
    class Meta:
        model = ConnectorCategory
        fields = '__all__'


class ConnectorEnabledSerializer(serializers.ModelSerializer):
    category_name = serializers.CharField(source='category.display_name', read_only=True)

    class Meta:
        model = ConnectorEnabled
        fields = '__all__'
        read_only_fields = ['created_by']

    def create(self, validated_data):
        validated_data['created_by'] = self.context['request'].user
        if validated_data.get('scope') == 'private':
            validated_data['user'] = self.context['request'].user
        return super().create(validated_data)


class SessionContextMessageSerializer(serializers.ModelSerializer):
    created_by_username = serializers.CharField(source='created_by.last_name', read_only=True)
    # 提案 4 D5a：本次 create/update 的 steer 通知结果（True/False/None）。
    # 只读附加字段；旧客户端忽略即可，不改变既有字段语义。
    steer_accepted = serializers.SerializerMethodField()

    def get_steer_accepted(self, obj):
        return getattr(obj, '_steer_accepted', None)

    class Meta:
        model = SessionContextMessage
        fields = '__all__'
        read_only_fields = [
            'status', 'created_by', 'created_at', 'updated_by',
            'updated_at', 'consumed_at']


class HitlTimeoutConfigSerializer(GroupNameMixin, serializers.ModelSerializer):
    class Meta:
        model = HitlTimeoutConfig
        fields = '__all__'
        read_only_fields = ['created_by', 'created_at', 'updated_at']

    def validate(self, attrs):
        has_choice = bool(attrs.get('match_option_values') or
                          (self.instance and self.instance.match_option_values
                           and 'match_option_values' not in attrs))
        has_input = bool(attrs.get('match_input_defaults') or
                         (self.instance and self.instance.match_input_defaults
                          and 'match_input_defaults' not in attrs))
        # partial update: 检查最终态
        if self.instance:
            if 'match_option_values' in attrs:
                has_choice = bool(attrs['match_option_values'])
            else:
                has_choice = bool(self.instance.match_option_values)
            if 'match_input_defaults' in attrs:
                has_input = bool(attrs['match_input_defaults'])
            else:
                has_input = bool(self.instance.match_input_defaults)
        if has_choice and has_input:
            raise serializers.ValidationError('一条配置只能配置选择题或填空题其中一种，不能同时配置')
        return attrs


class WebhookRuleSerializer(GroupNameMixin, serializers.ModelSerializer):
    # 消息提醒+超时配置（读时内联完整配置，写时保存到 SessionNotifyConfig）
    notify_config = serializers.JSONField(required=False, default=dict)

    class Meta:
        model = WebhookRule
        fields = '__all__'
        read_only_fields = ['creator', 'created_at', 'updated_at']

    def to_representation(self, instance):
        ret = super().to_representation(instance)
        ret['notify_config'] = inline_notify_config_representation(
            TASK_TYPE_WEBHOOK, instance.id, instance.group_id, self.context)
        return ret

    def get_notify_config(self, obj):
        return inline_notify_config_representation(
            TASK_TYPE_WEBHOOK, obj.id, obj.group_id, self.context)

    def create(self, validated_data):
        nc_data = validated_data.pop('notify_config', None)
        instance = super().create(validated_data)
        if nc_data:
            _save_task_notify_config(TASK_TYPE_WEBHOOK, instance.id, nc_data,
                                     getattr(self.context.get('request'), 'user', None))
        return instance

    def update(self, instance, validated_data):
        nc_data = validated_data.pop('notify_config', None)
        instance = super().update(instance, validated_data)
        if nc_data:
            _save_task_notify_config(TASK_TYPE_WEBHOOK, instance.id, nc_data,
                                     getattr(self.context.get('request'), 'user', None))
        return instance

    def validate_name(self, value):
        value = value.strip()
        if not value:
            raise serializers.ValidationError('请输入规则名称')
        if len(value) > 50:
            raise serializers.ValidationError('规则名称不超过 50 字符')
        return value

    def validate(self, attrs):
        condition_tree = attrs.get('condition_tree', self.instance.condition_tree if self.instance else {})
        nature_rule = attrs.get('nature_rule', self.instance.nature_rule if self.instance else '')

        has_condition = bool(condition_tree and condition_tree != {})
        has_nature = bool(nature_rule and nature_rule.strip())

        if has_condition and has_nature:
            raise serializers.ValidationError('condition_tree 和 nature_rule 只能配置其中一个')

        if has_condition:
            from agent.utils.webhooks import _validate_condition_tree
            if not _validate_condition_tree(condition_tree):
                raise serializers.ValidationError({'condition_tree': '请至少配置一条有效条件'})

        if 'expert_targets' in attrs:
            group = attrs.get('group') or (self.instance.group if self.instance else None)
            attrs['expert_targets'] = self._validate_expert_targets(attrs['expert_targets'], group)

        return attrs

    @staticmethod
    def _validate_expert_targets(targets, group):
        """保存期校验：专家团必须存在（启用）且与规则同组。

        team_id / id 任一均可标识团队（team_id 优先）；落库时两者都写成 team_id 值。
        """
        from agent.utils.webhooks import expert_target_team_id
        if not isinstance(targets, list):
            raise serializers.ValidationError({'expert_targets': 'expert_targets 必须是数组'})
        normalized, ids = [], []
        for t in targets:
            team_id = expert_target_team_id(t)
            if not team_id:
                raise serializers.ValidationError({'expert_targets': '专家团目标缺少 team_id 或 id'})
            ids.append(team_id)
            normalized.append({**t, 'id': team_id, 'team_id': team_id})
        if not ids:
            return normalized
        from agent.models import ExpertTeam
        by_id = {t.team_id: t for t in ExpertTeam.objects.filter(team_id__in=ids, is_active=True)}
        missing = [i for i in dict.fromkeys(ids) if i not in by_id]
        if missing:
            raise serializers.ValidationError(
                {'expert_targets': '专家团不存在或已停用: ' + ','.join(missing)})
        foreign = [i for i in dict.fromkeys(ids)
                   if not group or by_id[i].group_id != group.id]
        if foreign:
            raise serializers.ValidationError(
                {'expert_targets': '专家团不属于当前规则所在组: ' + ','.join(foreign)})
        return normalized

    # def validate_targets(self, value):
    #     if not value:
    #         raise serializers.ValidationError('请至少选择一个触发目标')
    #     return value

    def validate_sample_json(self, value):
        if value:
            import json
            try:
                json.loads(value)
            except (json.JSONDecodeError, TypeError):
                raise serializers.ValidationError('JSON 格式不正确')
        return value


# ═══ 数字员工离线告警 ═══════════════════════════════════════════════
# ── IM 渠道是否可用 ─────────────────────────────────────────────────────────
IM_CHANNEL_DISABLED_MSG = '该渠道未启用'


def _im_channel_enabled() -> bool:
    """核心形态（未注册 E3 投递器）时 IM 目标/渠道写配置一律拒绝。"""
    from agent import extensions
    from agent.extensions import SLOT_NOTIFICATION
    return extensions.get(SLOT_NOTIFICATION) is not None


def _reject_im_targets(targets, im_target_types):
    """显式提交的 IM 目标在渠道未启用时返回校验错误；未提交/无 IM 目标放行。"""
    if _im_channel_enabled() or not isinstance(targets, list):
        return
    for t in targets:
        if isinstance(t, dict) and t.get('target_type') in im_target_types:
            raise serializers.ValidationError(IM_CHANNEL_DISABLED_MSG)

CHANNEL_TYPES = ('im_dm', 'im_group', 'webhook')
REPEAT_ALLOWED = (0, 30, 60, 240, 1440)


class DigitalWorkerMonitorConfigSerializer(serializers.ModelSerializer):
    """监控配置读写序列化（含 channels 校验）。"""
    channels = serializers.JSONField(default=list)

    class Meta:
        model = DigitalWorkerMonitorConfig
        fields = [
            'enabled', 'alert_type', 'cooldown_minutes', 'repeat_minutes',
            'channels', 'last_offline_at', 'last_alert_sent_at',
            'updated_by', 'updated_at',
        ]
        read_only_fields = ['last_offline_at', 'last_alert_sent_at',
                            'updated_by', 'updated_at']

    def validate_cooldown_minutes(self, value):
        if value is None or value < 0 or value > 1440:
            raise serializers.ValidationError('cooldown_minutes 必须在 0-1440 之间')
        return value

    def validate_repeat_minutes(self, value):
        if value not in REPEAT_ALLOWED:
            raise serializers.ValidationError(
                f'repeat_minutes 必须是 {REPEAT_ALLOWED} 之一')
        return value

    def validate_channels(self, value):
        if not isinstance(value, list):
            raise serializers.ValidationError('channels 必须是数组')
        if not _im_channel_enabled():
            for ch in value:
                if isinstance(ch, dict) and ch.get('channel_type') in (
                        'im_dm', 'im_group'):
                    raise serializers.ValidationError(IM_CHANNEL_DISABLED_MSG)
        # seen = set()
        for ch in value:
            ct = ch.get('channel_type')
            target = (ch.get('target') or '').strip()
            if ct not in CHANNEL_TYPES:
                raise serializers.ValidationError(f'无效 channel_type: {ct}')
            if not target:
                raise serializers.ValidationError('target 不能为空')
            if ct == 'im_group' and not target.isdigit():
                raise serializers.ValidationError('IM 群号必须是纯数字')
            if ct == 'webhook' and not target.startswith(('http://', 'https://')):
                raise serializers.ValidationError('Webhook URL 必须以 http(s):// 开头')
            # key = (ct, target)
            # if key in seen:
            #     raise serializers.ValidationError(f'渠道重复：{ct} {target}')
            # seen.add(key)
            ch['target'] = target
        return value


class OrchestrationDigitalWorkerSerializer(serializers.ModelSerializer):
    group_name = serializers.CharField(source='group.name', default='')
    is_online = serializers.BooleanField(read_only=True)
    scope = serializers.SerializerMethodField()
    signing_key = serializers.SerializerMethodField()
    category_name = serializers.CharField(source='category.name', default='')
    input_schema = serializers.SerializerMethodField()

    class Meta:
        model = DigitalWorker
        fields = ['agent_url', 'group_name', 'name', 'display_name', 'description', 'scope',
                  'is_online', 'auth_enabled', 'signing_key', 'skills', 
                  'worker_type', 'sandbox_id', 'cli', 'category', 'category_name',
                  'input_schema']

    def get_scope(self, obj):
        if obj.visibility == 'global':
            return ['public']
        scope = []
        if obj.scope_group_names:
            scope.extend(obj.scope_group_names)
        if obj.scope_usernames:
            scope.extend([username2email(username) for username in obj.scope_usernames])
        return scope

    def get_signing_key(self, obj):
        """返回绑定的加密私钥+公钥，交由编排 Agent 自行 Fernet 解密。

        未绑定时返回 null；不做二次解密，明文私钥不出库。
        """
        if obj.auth_enabled is not True:
            return None
        key = obj.signing_key
        if key is None:
            return None
        return {
            'kid': key.kid,
            'private_key_encrypted': key.private_key_encrypted,
            'public_key_pem': key.public_key_pem,
        }
    
    def get_input_schema(self, obj):
        input_schema = None
        agent_detail = obj.agent_detail
        if agent_detail and isinstance(agent_detail, dict):
            input_schema = agent_detail.get('input_schema')
        return input_schema


class PlatformSigningKeySerializer(serializers.ModelSerializer):
    """用户级密钥序列化：仅 name 可写；不含加密私钥。"""
    jwks = serializers.SerializerMethodField()
    linked_workers = serializers.SerializerMethodField()

    class Meta:
        model = PlatformSigningKey
        fields = ['id', 'kid', 'name', 'is_active', 'public_key_pem', 'jwks', 'linked_workers', 'created_at']
        read_only_fields = ['id', 'kid', 'is_active', 'public_key_pem', 'jwks', 'linked_workers', 'created_at']

    def get_linked_workers(self, obj):
        return list(obj.workers.values('id', 'name', 'display_name'))

    def get_jwks(self, obj):
        """标准 JWKS 结构，供用户下载/配置到验签方：{"keys": [{kty, use, alg, kid, n, e}]}。"""
        return {'keys': [signing.public_key_to_jwks(obj)]}

    def validate_name(self, value):
        value = value.strip()
        if not value:
            raise serializers.ValidationError('name 不能为空')
        return value


# ═══ 自动化任务消息通知配置 ══════════════════════════════════════════

from agent.utils.task_notify_config import (  # noqa: E402
    TIMEOUT_MIN, TIMEOUT_MAX, TIMEOUT_RANGE_MSG, NOTIFY_TARGET_MAX,
    validate_notify_targets, has_any_event, mask_webhook_url,
    normalize_notify_payload, pick_timeout_by_priority,
    inline_notify_config_representation,
    default_task_notify_dict, default_global_notify_dict,
    NOTIFY_TARGET_WEBHOOK,
)


def _save_task_notify_config(task_type, task_id, nc_data, user=None):
    """从任务 create/update 请求中保存 notify_config 到 SessionNotifyConfig。

    nc_data 结构：{notify_mode, on_start, ..., targets, timeout_minutes, ...}
    """
    if not nc_data or not isinstance(nc_data, dict):
        return
    row, _ = SessionNotifyConfig.objects.get_or_create(
        level=SessionNotifyConfig.LEVEL_TASK,
        task_type=task_type, task_id=task_id,
        defaults={'created_by': user})
    ser = SessionNotifyConfigSerializer(row, data=nc_data, context={'level': 'task'})
    ser.is_valid(raise_exception=True)
    ser.save(updated_by=user)


# ---------------------------------------------------------------------------
# 定时任务执行结果推送配置（独立表 TaskResultNotifyConfig；与超时提醒物理隔离）
# ---------------------------------------------------------------------------

import re as _re  # noqa: E402
from agent.utils.result_notify import MAX_RESULT_NOTIFY_TARGETS  # noqa: E402

_GROUP_ID_RE = _re.compile(r'^\d+$')
_EMAIL_RE = _re.compile(r'^[^@\s]+@[^@\s]+\.[^@\s]+$')
# 每种目标类型的 target_id 校验规则：(正则, 报错文案)；无规则=不校验
_TARGET_ID_RULES = {
    'im_group': (_GROUP_ID_RE, 'IM 群号只能包含数字'),
    'im_user': (_EMAIL_RE, '个人目标需为可解析邮箱'),
    'task_creator': None,
    'related_person': None,
}
_RESULT_TARGET_TYPES = set(_TARGET_ID_RULES)


class ResultNotifyConfigSerializer(serializers.ModelSerializer):
    """结果推送配置读写（落 TaskResultNotifyConfig 行），实现 FR-014 保存期校验。"""

    class Meta:
        model = TaskResultNotifyConfig
        fields = ['enabled', 'robot', 'targets', 'at_all', 'at_uids']
        extra_kwargs = {
            'enabled': {'required': False},
            'robot': {'required': False, 'allow_blank': True},  # ''=默认 qa-agent（result_notify._resolve_client 语义）
            'targets': {'required': False},
            'at_all': {'required': False},
            'at_uids': {'required': False},
        }

    def validate_targets(self, value):
        if value in (None, ''):
            return []
        if not isinstance(value, list):
            raise serializers.ValidationError('targets 需为列表')
        if len(value) > MAX_RESULT_NOTIFY_TARGETS:
            raise serializers.ValidationError(
                f'结果推送通知目标最多 {MAX_RESULT_NOTIFY_TARGETS} 个')
        _reject_im_targets(value, {'im_user', 'im_group'})
        return [self._clean_target(t) for t in value]

    @staticmethod
    def _clean_target(t):
        if not isinstance(t, dict):
            raise serializers.ValidationError('每个通知目标需为对象')
        tt = t.get('target_type')
        tid = (t.get('target_id') or '').strip()
        rule = _TARGET_ID_RULES.get(tt, ...)
        if rule is ...:
            raise serializers.ValidationError(f'非法目标类型：{tt}')
        if rule is not None and not rule[0].match(tid):
            raise serializers.ValidationError(rule[1])
        return {
            'target_type': tt,
            'target_id': tid,
            'display_name': t.get('display_name') or '',
        }

    def validate_at_uids(self, value):
        if not value:
            return []
        if not isinstance(value, list):
            raise serializers.ValidationError('at_uids 需为列表')
        return list(dict.fromkeys([str(u).strip() for u in value if str(u).strip()]))

    def validate(self, attrs):
        enabled = attrs.get('enabled', getattr(self.instance, 'enabled', False))
        targets = attrs.get('targets', getattr(self.instance, 'targets', []) or [])
        if enabled and not targets:
            raise serializers.ValidationError('开启结果推送时至少需要一个通知目标')
        # @ 仅对群聊生效；@所有人时忽略 @指定人员
        if attrs.get('at_all'):
            attrs['at_uids'] = []
        return attrs


def _save_task_result_notify_config(task, rnc_data):
    """从任务 create/update 请求保存结果推送配置到独立表 TaskResultNotifyConfig。

    rnc_data 结构：{enabled, robot, targets, at_all, at_uids}。非法整体拒绝（不部分生效）。
    """
    if not isinstance(rnc_data, dict):
        raise serializers.ValidationError({'result_notify_config': '格式非法'})
    row, _ = TaskResultNotifyConfig.objects.get_or_create(task=task)
    ser = ResultNotifyConfigSerializer(row, data=rnc_data)
    ser.is_valid(raise_exception=True)
    ser.save()


def inline_result_notify_config_representation(instance):
    """读取时内联结果推送配置；缺行返回默认体（enabled=False）。"""
    try:
        row = instance.result_notify_config
    except TaskResultNotifyConfig.DoesNotExist:
        row = None
    if row is None:
        return {'enabled': False, 'robot': '', 'targets': [], 'at_all': False, 'at_uids': []}
    return {
        'enabled': row.enabled,
        'robot': row.robot,
        'targets': row.targets or [],
        'at_all': row.at_all,
        'at_uids': row.at_uids or [],
    }


class SessionNotifyConfigSerializer(serializers.ModelSerializer):
    """任务提醒配置（task + global 合一）。

    level=task：notify_mode 三态 + timeout_input_source。
    level=global：enabled 总开关。targets 映射 model.channels。
    """
    targets = serializers.JSONField(source='channels', default=list, required=False)

    class Meta:
        model = SessionNotifyConfig
        fields = [
            'notify_mode', 'enabled',
            'on_start', 'on_success', 'on_failure', 'on_timeout', 'on_hitl',
            'targets', 'timeout_minutes', 'timeout_input_source',
            'updated_by', 'updated_at',
        ]
        read_only_fields = ['updated_by', 'updated_at']
        extra_kwargs = {
            'notify_mode': {'required': False},
            'enabled': {'required': False},
            'timeout_input_source': {'required': False},
        }

    def validate_targets(self, value):
        _reject_im_targets(
            value, {'im_user', 'im_group', 'task_creator', 'related_person'})
        return validate_notify_targets(value)

    def validate_timeout_minutes(self, value):
        if value is not None and (value < TIMEOUT_MIN or value > TIMEOUT_MAX):
            raise serializers.ValidationError(TIMEOUT_RANGE_MSG)
        return value

    def validate(self, attrs):
        level = getattr(self.instance, 'level', None) or self.context.get('level', 'task')
        if level == SessionNotifyConfig.LEVEL_GLOBAL:
            enabled = attrs.get('enabled', getattr(self.instance, 'enabled', False))
            if enabled:
                if not has_any_event(attrs, self.instance):
                    raise serializers.ValidationError('开启全局提醒时请至少选择一个触发事件')
                targets = attrs.get('channels', getattr(self.instance, 'channels', []) or [])
                if not (1 <= len(targets) <= NOTIFY_TARGET_MAX):
                    raise serializers.ValidationError(
                        f'开启全局提醒时通知目标需为 1–{NOTIFY_TARGET_MAX} 个')
        else:
            mode = attrs.get('notify_mode') or getattr(
                self.instance, 'notify_mode', SessionNotifyConfig.NOTIFY_MODE_OFF)
            if mode == SessionNotifyConfig.NOTIFY_MODE_CUSTOM:
                if not has_any_event(attrs, self.instance):
                    raise serializers.ValidationError('请至少选择一个触发事件')
                targets = attrs.get('channels', getattr(self.instance, 'channels', []) or [])
                if not targets:
                    raise serializers.ValidationError('请至少配置一个通知目标')
            elif mode in (SessionNotifyConfig.NOTIFY_MODE_OFF,
                          SessionNotifyConfig.NOTIFY_MODE_FOLLOW_GLOBAL):
                # off/follow_global 清空任务级细节，运行期从全局读取
                attrs['timeout_minutes'] = None
                attrs['channels'] = []
                for e in ('on_start', 'on_success', 'on_failure', 'on_timeout', 'on_hitl'):
                    attrs[e] = False
        return attrs

    def to_representation(self, instance):
        data = super().to_representation(instance)
        if instance and instance.level == SessionNotifyConfig.LEVEL_GLOBAL:
            data.pop('notify_mode', None)
            data.pop('timeout_input_source', None)
        else:
            data.pop('enabled', None)
            if data.get('notify_mode') == SessionNotifyConfig.NOTIFY_MODE_OFF:
                # off 只返回 notify_mode
                for k in ('on_start', 'on_success', 'on_failure', 'on_timeout', 'on_hitl',
                          'targets', 'timeout_minutes', 'timeout_input_source'):
                    data.pop(k, None)
        return data


class SessionNotifyLogSerializer(serializers.ModelSerializer):
    """提醒发送流水（只读），Webhook 目标脱敏展示。"""
    target = serializers.SerializerMethodField()

    class Meta:
        model = SessionNotifyLog
        fields = [
            'id', 'execution_id', 'event_type', 'target_type', 'target',
            'config_source', 'status', 'error_message', 'sent_at',
        ]

    def get_target(self, obj):
        if obj.target_type == NOTIFY_TARGET_WEBHOOK:
            return mask_webhook_url(obj.target_display)
        return obj.target_display or obj.target_key


class UserFeedbackSerializer(serializers.ModelSerializer):
    username = serializers.CharField(source='user.username', read_only=True, default='')
    page_url = serializers.SerializerMethodField()

    class Meta:
        model = UserFeedback
        fields = [
            'id', 'user', 'username', 'chat_session', 'session_id', 'group_name',
            'feedback_type', 'content', 'extra_data', 'created_at', 'page_url',
        ]
        read_only_fields = ['id', 'user', 'username', 'chat_session',
                            'session_id', 'group_name', 'created_at']

    def get_page_url(self, obj):
        if obj.session_id:
            return f'{settings.LOCAL_HOST}/?session={obj.session_id}'
        return ''


class AsyncJobSerializer(serializers.ModelSerializer):
    """异步任务全量字段。

    含 auto 时间字段（created_at / updated_at）供前端计算运行时长；
    job_id 序列化为字符串。
    """

    class Meta:
        model = AsyncJob
        fields = '__all__'
