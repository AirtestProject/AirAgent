from rest_framework import serializers
from api.models import Group, GroupSettings, GroupUser, AdminUser, DepartmentAdmin, LLMModel, ModelPricing, Redmine, ReleaseNote, UserSettings, WebPlugin
from django.contrib.auth.models import User
from rest_framework.authtoken.models import Token
from api.storage.common import resolve_access_url

class GroupNameMixin:
    """Mixin 类：处理 group_name 转换为 group 的公共逻辑"""
    
    def get_group_name(self, obj):
        """获取只读的 group_name"""
        return obj.group.name if obj.group else None
    
    def to_internal_value(self, data):
        """在字段验证之前处理 group_name"""
        # 如果提供了 group_name，转换为 group
        if 'group_name' in data and 'group' not in data:
            group_name = data.get('group_name')
            if group_name:
                try:
                    group = Group.objects.get(name=group_name.lower())
                    data = data.copy()  # 创建副本避免修改原始数据
                    data['group'] = group.id
                except Group.DoesNotExist:
                    raise serializers.ValidationError({'group_name': f'Group with name "{group_name.lower()}" not found'})
        return super().to_internal_value(data)
    
    # def validate(self, attrs):
    #     """验证 group 字段"""
    #     # 如果既没有 group_name 也没有 group，则报错
    #     if 'group' not in attrs or attrs.get('group') is None:
    #         raise serializers.ValidationError({'group': 'Either group or group_name is required'})
    #     return attrs

class GroupSerializer(serializers.ModelSerializer):
    """Group 序列化器"""
    
    class Meta:
        model = Group
        fields = '__all__'
        
        
class GroupUserSerializer(GroupNameMixin, serializers.ModelSerializer):
    role_display = serializers.CharField(source='get_role_display', read_only=True)
    group_name = serializers.CharField(source='group.name', read_only=True)

    class Meta:
        model = GroupUser
        fields = '__all__'

    def to_representation(self, instance):
        data = super().to_representation(instance)

        # 从 ViewSet 预注入的 users_map 中查找，避免 N+1
        # 若 context 中没有（如单条场景），则回退到单次查询
        users_map = self.context.get('users_map')
        user = users_map.get(instance.username) if users_map is not None \
            else User.objects.filter(username=instance.username).first()

        if user:
            data['user'] = {
                "id": user.id,
                "username": user.username,
                "first_name": user.first_name,
                "last_name": user.last_name,
                "email": user.email,
            }
        else:
            data['user'] = {
                "id": None,
                "username": instance.username,
                "first_name": None,
                "last_name": instance.username,
                "email": None,
            }

        return data


class UserSerializer(serializers.ModelSerializer):
    user_group = serializers.SerializerMethodField()
    avatar = serializers.SerializerMethodField()

    class Meta:
        model = User
        fields = (
            'id', 'username', 'first_name', 'last_name', 'email', 'user_group', 'avatar')
        
    def to_representation(self, instance):
        """自定义返回格式，添加 is_admin、is_department_admin、department_name 字段"""
        representation = super().to_representation(instance)
        representation['is_admin'] = AdminUser.objects.filter(
            username=instance.username).exists()

        # 检查是否是二级部门管理员
        dept_admins = DepartmentAdmin.filter_by_email(instance.email)
        if dept_admins.exists():
            representation['is_department_admin'] = True
            representation['department_name'] = [da.department for da in dept_admins]
        else:
            representation['is_department_admin'] = False
            representation['department_name'] = []

        return representation

    def get_avatar(self, obj):
        """获取用户头像 URL；任何异常都降级为 None，避免影响主响应。

        头像 provider 属 IM 集成（E7）；未注册时返回 None
        （前端落默认头像），字段名不变。
        """
        from agent import extensions
        from agent.extensions import SLOT_AVATAR
        provider = extensions.get(SLOT_AVATAR)
        if provider is None:
            return None
        try:
            return provider.avatar_url(user=obj)
        except Exception:
            return None
    
    def get_user_group(self, obj):  
        user_group = GroupUser.objects.filter(
            username=obj.username)
        data = GroupUserSerializer(user_group, many=True).data   
        # 兼容管理员返回所有的项目
        if AdminUser.objects.filter(username=obj.username).exists():
            group_ids = [item['group'] for item in data]
            groups = Group.objects.exclude(id__in=group_ids)
            for group in groups:
                data.append({
                    'group': {
                        'id': group.id,
                        'name': group.name,
                    },
                })
        # 兼容二级部门管理员返回所属部门的项目
        elif DepartmentAdmin.filter_by_email(obj.email).exists():
            departments = DepartmentAdmin.filter_by_email(obj.email).values_list('department', flat=True)
            group_ids = [item['group'] for item in data]
            groups = Group.objects.filter(department__in=departments).exclude(id__in=group_ids)
            for group in groups:
                data.append({
                    'group': {
                        'id': group.id,
                        'name': group.name,
                    },
                })
            
        return data
    
class AllUserSerializer(serializers.ModelSerializer):
    class Meta:
        model = User
        fields = (
            'id', 'username', 'first_name', 'last_name', 'email', 'date_joined', 'last_login')
        
    def to_representation(self, instance):
        representation = super().to_representation(instance)
        permissions = []
        if getattr(instance, 'is_admin', False):
            permissions.append('一级管理员')

        # 使用预加载的映射，避免逐条查库
        email_dept_map = self.context.get('email_dept_map', {})
        depts = email_dept_map.get(instance.email, [])
        for dept in depts:
            permissions.append(f'{dept} 管理员')

        representation['permissions'] = permissions
        return representation
    
    
class DepartmentAdminSerializer(serializers.ModelSerializer):
    class Meta:
        model = DepartmentAdmin
        fields = '__all__'
        read_only_fields = ('external_department_id',)

    def update(self, instance, validated_data):
        for attr, value in validated_data.items():
            setattr(instance, attr, value)
        if validated_data:
            instance.save(update_fields=list(validated_data))
        return instance
    
    
class AdminUserSerializer(serializers.ModelSerializer):
    class Meta:
        model = AdminUser
        fields = '__all__'
        
        
    def validate(self, validated_data):
        if 'username' in validated_data:
            username = validated_data['username'].split('@')[0]
            validated_data['username'] = username
        return validated_data
    
    def to_representation(self, instance):
        user = User.objects.filter(username=instance.username).first()
        if user:
            data = super().to_representation(instance)
            data['user'] = {
                "id": user.id,
                "username": user.username,
                "first_name": user.first_name,
                "last_name": user.last_name
            }
        else:
            data = super().to_representation(instance)
            data['user'] = {
                "id": None,
                "username": instance.username,
                "first_name": None,
                "last_name": instance.username
            }
        return data
        
        
class TokenSerializer(serializers.ModelSerializer):
    class Meta:
        model = Token
        fields = '__all__'


class LLMModelSerializer(serializers.ModelSerializer):
    class Meta:
        model = LLMModel
        fields = ('id', 'name', 'display_name')


class SkillEnabledItemSerializer(serializers.Serializer):
    """技能列表项序列化器（本地已启用技能返回格式）
    
    使用方式:
        serializer = SkillEnabledItemSerializer(
            queryset, many=True, context={'version_map': version_map}
        )
    """
    id = serializers.CharField(source='skill_id', help_text="技能ID")
    name = serializers.CharField(source='skill_name', help_text="技能名称")
    display_name = serializers.CharField(allow_null=True, help_text="展示名称")
    description = serializers.CharField(allow_null=True, help_text="技能描述")
    enabled = serializers.SerializerMethodField(help_text="是否已启用")
    default_mount = serializers.BooleanField(allow_null=True, help_text="是否默认挂载")
    skill_enabled_id = serializers.IntegerField(source='id', help_text="SkillEnabled 记录ID")
    mount_label = serializers.SerializerMethodField(help_text="挂载模式标签")
    created_at = serializers.SerializerMethodField(help_text="创建时间")
    current_version = serializers.SerializerMethodField(help_text="当前版本号（来自 SkillVersion）")
    skill_enabled_id = serializers.IntegerField(source='id', help_text="SkillEnabled 记录ID")
    category = serializers.CharField(allow_null=True, help_text="技能分类")

    def get_enabled(self, obj):
        return True

    def get_mount_label(self, obj):
        return '默认挂载' if obj.default_mount else '斜杠调用'

    def get_created_at(self, obj):
        return obj.created_at.isoformat() if obj.created_at else None

    def get_current_version(self, obj):
        version_map = self.context.get('version_map', {})
        return version_map.get(obj.skill_id) or obj.current_version


class UserSettingsSerializer(serializers.ModelSerializer):
    """用户个性化设置序列化器"""

    class Meta:
        model = UserSettings
        fields = '__all__'
        # avatar_url 是后端从 IM 拉取并持久化的派生数据，前端只读
        read_only_fields = ('created_at', 'updated_at', 'avatar_url')


class UserPreferenceItemSerializer(serializers.Serializer):
    """UserPreference 批量写入的单项校验。

    - `key` 必填：定位要写入的偏好项
    - `value` / `enabled` 均可选；未提供的字段沿用已有 DB 值或默认清单值。
    - `value` 允许任意 JSON 可序列化结构，具体形状契约由默认清单约定，服务端不再强校验。
    """
    key = serializers.CharField(max_length=64)
    value = serializers.JSONField(required=False)
    enabled = serializers.BooleanField(required=False)


class UserPreferenceBatchSerializer(serializers.Serializer):
    """UserPreference 分类批量更新的整体请求体校验。

    body 形如 `{"items": [{"key": "new_chat", "value": {...}, "enabled": true}, ...]}`。
    允许 `items` 为空数组：等价于"什么都不改"，接口保持幂等。
    """
    items = UserPreferenceItemSerializer(many=True)


class GroupSettingsSerializer(GroupNameMixin, serializers.ModelSerializer):
    """Group 配置序列化器"""
    group_name = serializers.SerializerMethodField(read_only=True)

    class Meta:
        model = GroupSettings
        fields = '__all__'
        read_only_fields = ('updated_at',)


class RedmineSerializer(GroupNameMixin, serializers.ModelSerializer):
    """Redmine 配置序列化器。

    严格不暴露任何 token 字段：token 仅由 settings.REDMINE_TOKEN 管理。
    通过 GroupNameMixin 支持入参用 `group_name` 代替 `group` PK；
    响应中也回带只读的 `group_name` 字段，便于前端展示。
    """

    group_name = serializers.SerializerMethodField(read_only=True)

    class Meta:
        model = Redmine
        fields = '__all__'

    def validate(self, attrs):
        """兜底：bug_projects 有值但生效的 project/tracker 为空时，用第一个条目填充。

        创建和更新都走这里；更新时未传的字段按实例现值判断，避免只改 host 的 PATCH
        把已有 project 误覆盖。
        """
        bug_projects = attrs.get('bug_projects')
        if bug_projects is None and self.instance is not None:
            bug_projects = self.instance.bug_projects
        if (isinstance(bug_projects, list) and bug_projects
                and isinstance(bug_projects[0], dict)):
            first = bug_projects[0]
            for key in ('project', 'tracker'):
                current = attrs[key] if key in attrs else (
                    getattr(self.instance, key, '') if self.instance else '')
                if first.get(key):
                    attrs[key] = first[key]
        return attrs


class ReleaseNoteSerializer(serializers.ModelSerializer):
    """版本日志（Release Notes）序列化器。

    设计要点：
    - ``created_by`` / ``updated_by`` 输出用户名（来源于 ``User.username``），且为只读字段，
      由后端在 ``perform_create`` / ``perform_update`` 中根据 ``request.user`` 注入。
    - ``validate_version`` 做基本规范化：去除前后空白，并将首字母 ``v`` 自动大写为 ``V``，
      减少因大小写不一致带来的"重复版本号"误报；底层 ``unique=True`` 兜底唯一性。
    """

    created_by = serializers.SlugRelatedField(slug_field='last_name', read_only=True)
    updated_by = serializers.SlugRelatedField(slug_field='last_name', read_only=True)

    class Meta:
        model = ReleaseNote
        fields = (
            'id', 'version', 'release_date', 'platform', 'content',
            'deleted', 'released',
            'created_by', 'updated_by', 'created_at', 'updated_at',
        )
        read_only_fields = ('id', 'created_by', 'updated_by', 'created_at', 'updated_at')

    def validate_version(self, value):
        if value is None:
            raise serializers.ValidationError('version is required')
        value = str(value).strip()
        if not value:
            raise serializers.ValidationError('version cannot be empty')
        # 规范化：以 v / V 开头时统一大写为 V
        if value[0] in ('v', 'V'):
            value = 'V' + value[1:]
        return value


class ModelPricingSerializer(serializers.ModelSerializer):
    class Meta:
        model = ModelPricing
        fields = '__all__'
        read_only_fields = ('created_at', 'updated_at')

    def validate_pricing(self, value):
        if not isinstance(value, dict):
            raise serializers.ValidationError('pricing must be a JSON object')
        if 'type' not in value:
            raise serializers.ValidationError('pricing must contain a "type" field')
        if value['type'] not in ('fixed', 'tiered'):
            raise serializers.ValidationError('pricing.type must be "fixed" or "tiered"')
        return value


class WebPluginSerializer(GroupNameMixin, serializers.ModelSerializer):
    
    group_name = serializers.SerializerMethodField(read_only=True)
    created_by_username = serializers.CharField(source='cerated_by.last_name', read_only=True)
    token = serializers.SerializerMethodField()
    url = serializers.SerializerMethodField()
    
    class Meta:
        model = WebPlugin
        fields = '__all__'
        extra_kwargs = {'token_encrypted': {'write_only': True}}

    def _fernet(self):
        from agent.utils.signing import _fernet
        return _fernet()

    def get_url(self, obj):
        if not obj.url:
            return ''
        return resolve_access_url(obj.url)

    def get_token(self, obj):
        if not obj.token_encrypted:
            return ''
        try:
            return self._fernet().decrypt(obj.token_encrypted.encode('utf-8')).decode('utf-8')
        except Exception:
            return ''

    def to_internal_value(self, data):
        ret = super().to_internal_value(data)
        if 'token' in data:
            ret['_plain_token'] = data.get('token') or ''
        if 'url' in data:
            ret['url'] = data.get('url') or ''
        return ret

    def create(self, validated_data):
        plain = validated_data.pop('_plain_token', '')
        if plain:
            validated_data['token_encrypted'] = self._fernet().encrypt(plain.encode('utf-8')).decode('utf-8')
        return super().create(validated_data)

    def update(self, instance, validated_data):
        plain = validated_data.pop('_plain_token', None)
        if plain is not None:
            validated_data['token_encrypted'] = self._fernet().encrypt(plain.encode('utf-8')).decode('utf-8') if plain else ''
        return super().update(instance, validated_data)
