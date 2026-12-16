from django.db import models
from django.contrib.auth.models import User
from django.db.models import Q


class Group(models.Model):
    """Group table."""
    name = models.CharField(max_length=32, unique=True)  # 组名(游戏代号)
    department = models.CharField(max_length=64, default='', null=True, blank=True)  # 所在二级部门
    dep4 = models.CharField(max_length=64, default='', null=True, blank=True)  # 所在三级部门
    app_name = models.CharField(max_length=64, null=True, blank=True)  # app(游戏)名称
    app_icon = models.TextField(default='', null=True, blank=True)  # app(游戏)图标
    primary_qa_name = models.CharField(max_length=64, default='', null=True, blank=True)  # 主QA姓名
    primary_qa_email = models.EmailField(max_length=128, default='', null=True, blank=True)  # 主QA邮箱
    in_statistics = models.BooleanField(default=False, blank=True)  # 是否纳入统计
    
class GroupUser(models.Model):
    """Group user role table."""
    ROLE_CHOICES = (
        ('GA', '管理员'), # 管理员
        ('GP', '普通成员'), # 普通成员
    )
    username = models.CharField(max_length=64, db_index=True)  # 这里填写用户名
    group = models.ForeignKey(Group, on_delete=models.CASCADE)
    role = models.CharField(max_length=2, choices=ROLE_CHOICES, default='GP')

    class Meta:
        unique_together = ('group', 'username')
        
        
class AdminUser(models.Model):
    """Admin user table."""
    username = models.CharField(max_length=64)
    
    
class CustomSettings(models.Model):
    """Custom settings for a group."""
    set_type = models.CharField(max_length=32, blank=True, db_index=True)  # 设置类型，例如 'chat'、'agent' 等
    settings = models.TextField(default='', blank=True)  
    
    
class LLMModel(models.Model):
    """LLM 大模型注册表"""
    name = models.CharField(max_length=128, unique=True)  # 模型标识名，如 claude-sonnet-4-5-20250929
    display_name = models.CharField(max_length=128)  # 前端展示名称，如 "Claude Sonnet 4.5"
    is_active = models.BooleanField(default=True)  # 是否启用
    sort_order = models.IntegerField(default=0)  # 排序权重，越小越靠前
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ['sort_order']

    def __str__(self):
        return self.display_name


class UserAccessToken(models.Model):
    """用户 ACCESS_TOKEN 存储表，每个用户仅保留最新一条 Token"""
    user = models.OneToOneField(User, on_delete=models.CASCADE, related_name='access_token')
    token = models.TextField()
    expires_at = models.DateTimeField()
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    @property
    def is_valid(self):
        """判断 Token 是否有效（非空且未过期）"""
        from django.utils import timezone
        return bool(self.token) and self.expires_at > timezone.now()

    def __str__(self):
        return f"{self.user.username} (expires: {self.expires_at})"


class UserSettings(models.Model):
    """用户个性化设置表，每个用户一条记录"""
    user = models.OneToOneField(User, on_delete=models.CASCADE, related_name='settings')
    agent_reply_summary = models.BooleanField(default=True, blank=True)  # agent 回复是否总结
    ango_direct_mode = models.BooleanField(default=False, blank=True)  # ango 数字员工是否使用直连模式
    avatar_url = models.URLField(max_length=512, blank=True, default='')  # IM 头像 URL，懒加载持久化（URL 不过期，空串表示尚未拉取）
    dep1 = models.CharField(max_length=64, blank=True, default='')  
    dep2 = models.CharField(max_length=64, blank=True, default='') 
    dep3 = models.CharField(max_length=64, blank=True, default='')  
    dep4 = models.CharField(max_length=64, blank=True, default='')  
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    def __str__(self):
        return f"UserSettings({self.user.username})"


class Webhook(models.Model):
    """Webhook table."""
    group = models.ForeignKey(Group, on_delete=models.CASCADE)
    subscrib = models.CharField(max_length=64)  # 订阅类型，如 bug-agent,xxx-agent等
    name = models.CharField(max_length=64, blank=True, default='')  # Webhook 名称
    url = models.URLField()  # Webhook URL
    token = models.CharField(max_length=128, blank=True, default='')  # Webhook Token
    description = models.TextField(blank=True)  # 可选的描述信息
    created_at = models.DateTimeField(auto_now_add=True, blank=True)
    created_by = models.ForeignKey(User, on_delete=models.SET_NULL, blank=True, null=True)  # 创建者


class BmResult(models.Model):
    """知识库查询结果存储模型（每个 session_id 一条记录）"""
    session_id = models.CharField(max_length=128, unique=True, db_index=True)
    input_text = models.TextField(blank=True, default='')  # 用户查询内容
    results = models.JSONField(blank=True, default=list)  # 查询结果列表，每项含 docset_id, env, content/error 等
    created_at = models.DateTimeField(auto_now_add=True, db_index=True)

    class Meta:
        ordering = ['-created_at']


class ReleaseNote(models.Model):
    """版本日志（Release Notes）。

    设计要点：
    - 以 ``version``（如 ``V1.0.2``）作为对外唯一标识，写入接口路径，便于业务记忆与检索。
    - ``content`` 存 Markdown 原文，前端自行渲染【新功能】【优化】【修复】等分组。
    - ``created_by`` / ``updated_by`` 在用户被删除时置空，避免历史日志因人员变动丢失。
    - 默认按 ``release_date`` 倒序，相同日期再按创建时间倒序，最新版本永远在最上方。
    """

    version = models.CharField(max_length=32, unique=True)  # 版本号，如 V1.0.2
    release_date = models.DateField()  # 发布日期
    platform = models.CharField(max_length=128, blank=True, default='')  # 平台/产品名称，如 "QA Agent 平台 1.0.2"
    content = models.TextField()  # Markdown 正文
    created_by = models.ForeignKey(
        User, on_delete=models.SET_NULL, null=True, blank=True,
        related_name='created_release_notes',
    )
    updated_by = models.ForeignKey(
        User, on_delete=models.SET_NULL, null=True, blank=True,
        related_name='updated_release_notes',
    )
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)
    deleted = models.BooleanField(default=False, blank=True)  # 软删除标记
    released = models.BooleanField(default=False, blank=True)  # 是否发布

    class Meta:
        ordering = ['-release_date', '-created_at']
        verbose_name = '版本日志'
        verbose_name_plural = '版本日志'

    def __str__(self):
        return f"{self.version} ({self.release_date})"


class Redmine(models.Model):
    """Redmine 按 Group 维度的接入配置。

    设计要点：
    - 一对一绑定 Group：从模型层就保证「一个组只能有一份配置」，避免应用层判重的并发问题。
    - **不存储 token**：所有 RedmineApi 调用统一使用 settings.REDMINE_TOKEN，敏感信息只存在于服务端环境变量。
    - extras 用于保存创建 issue 时的字段默认值（如 fixed_version_id）。
    """

    group = models.OneToOneField(
        Group, on_delete=models.CASCADE, related_name='redmine'
    )
    host = models.CharField(max_length=128, default='')  # 例如 redmine.example.com
    project = models.CharField(max_length=128, default='', blank=True)  # Redmine 项目标识
    tracker = models.CharField(max_length=32, default='', blank=True)  # 跟踪类型，如 BUG
    extras = models.JSONField(default=dict, blank=True)  # issue 字段默认值
    pipeline_project = models.CharField(max_length=128, default='', blank=True)  # 管线项目标识（旧，已迁移到 pipeline_projects）
    pipeline_name = models.CharField(max_length=64, default='管线', blank=True)  # 管线名称（旧，已迁移到 pipeline_projects）
    pipeline_projects = models.JSONField(default=list, blank=True)  # [{"project": "xxx", "pipeline_name": "yyy"}, ...]
    # 多 bug 单项目映射：按需求单归属项目路由到对应 bug 单项目。
    # [{"issue_project": "xxx", "project": "xxx-缺陷跟踪", "tracker": "缺陷跟踪标签", "extras": {}}, ...]
    # issue_project 对齐 Redmine issue 的 project.identifier；未命中时回退到上面的单份 project/tracker/extras。
    bug_projects = models.JSONField(default=list, blank=True)

    def __str__(self):
        return f"Redmine({self.group_id}, {self.project})"


class DepartmentAdmin(models.Model):
    """部门管理员表"""
    department = models.CharField(max_length=64, unique=True)  # 部门名称
    name = models.CharField(max_length=64, blank=True)  # 总监姓名
    email = models.EmailField(max_length=128, blank=True)  # 总监邮箱
    admins = models.JSONField(default=list)  # 二级部门的管理员邮箱列表
    external_department_id = models.CharField(max_length=20, blank=True, default='')

    @classmethod
    def filter_by_email(cls, email):
        """查询该 email 作为总监或 admins 成员所管理的部门"""
        return cls.objects.filter(admins__contains=email)
    

class GroupSettings(models.Model):
    """Group 配置表，存储各 Group 的个性化设置。"""
    group = models.OneToOneField(Group, on_delete=models.CASCADE)
    agent_timeout = models.IntegerField(default=30)  # 任务超时时间（min）
    updated_by = models.ForeignKey(User, on_delete=models.SET_NULL, null=True, blank=True)
    updated_at = models.DateTimeField(auto_now=True)
    
    
class ModelPricing(models.Model):
    """模型价格配置表，存储各 LLM 模型的计费信息。

    pricing 字段存储完整定价结构（JSON），支持 fixed 和 tiered 两种类型。
    """
    model_name = models.CharField(max_length=128, unique=True)  # 模型标识名
    pricing = models.JSONField(default=dict)  # 完整定价结构
    is_active = models.BooleanField(default=True)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)
    created_by = models.ForeignKey(User, on_delete=models.SET_NULL, null=True, blank=True)
    deleted = models.BooleanField(default=False)

    class Meta:
        ordering = ['model_name']

    def __str__(self):
        return self.model_name


class UserGroupMatch(models.Model):
    """用户组匹配表"""
    username = models.CharField(max_length=64, db_index=True)  # 这里填写用户名
    group_name = models.CharField(max_length=64, db_index=True)  # 这里填写组名


class UserPreference(models.Model):
    """用户个人偏好设置（键值型，可扩展）。

    以 (user, category, key) 为业务唯一键，`value` 用 JSON 存任意结构；
    `enabled` 表达"关闭该项但保留自定义值"。默认清单由后端常量
    `api/constants/preferences.py` 提供，本表仅存放"用户改过的项"。
    """
    user = models.ForeignKey(User, on_delete=models.CASCADE, related_name='preferences')
    category = models.CharField(max_length=32)
    key = models.CharField(max_length=64)
    label = models.CharField(max_length=128, default='', blank=True)  # 可选的前端展示标签
    description = models.TextField(default='', blank=True)  # 可选的前端展示描述
    value = models.JSONField(default=dict, blank=True)
    enabled = models.BooleanField(default=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        unique_together = ('user', 'category', 'key')
        indexes = [
            models.Index(fields=['user', 'category']),
        ]

    def __str__(self):
        return f"UserPreference({self.user.username}, {self.category}.{self.key})"


class WebPlugin(models.Model):
    """前端 Web 插件注册表"""
    VISIBILITY_CHOICES = [
        ('group', '组可见'),
        ('private', '个人可见'),
    ]
    ACCESS_TYPE_CHOICES = [
        ('sdk', 'SDK'),
        ('web_url', 'Web URL'),
    ]
    url = models.TextField(default='')
    access_type = models.CharField(max_length=16, choices=ACCESS_TYPE_CHOICES, default='web_url')
    name = models.CharField(max_length=128)
    group = models.ForeignKey(Group, on_delete=models.CASCADE, null=True, blank=True, related_name='web_plugins')
    meta = models.JSONField(default=dict, blank=True)
    visibility = models.CharField(max_length=16, choices=VISIBILITY_CHOICES, default='group')
    enabled = models.BooleanField(default=True)
    token_encrypted = models.TextField(blank=True, default='')
    created_by = models.ForeignKey(User, on_delete=models.SET_NULL, null=True, blank=True, related_name='created_web_plugins')
    updated_by = models.ForeignKey(User, on_delete=models.SET_NULL, null=True, blank=True, related_name='updated_web_plugins')
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    def __str__(self):
        return self.name  
    
    
class OtherPlatformGroupMapping(models.Model):
    """其他平台的 group 映射表，用于将其他平台的 group 映射到本系统的 Group"""
    group_name = models.CharField(max_length=64, db_index=True)  # 本系统的 group 名称
    other_platform = models.CharField(max_length=64, db_index=True)  #
    other_platform_group_name = models.CharField(max_length=64, db_index=True)  # 其他平台的 group ID
