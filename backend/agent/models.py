import json
import secrets
import string
import uuid
from datetime import timedelta

from django.core.validators import RegexValidator
from django.db import models
from django.db.models import Q
from django.contrib.postgres.indexes import GinIndex
from django.utils import timezone
from aiplatform import settings
from api.models import Group
from django.contrib.auth.models import User

# Create your models here.


class ChatSession(models.Model):
    """聊天会话模型"""
    SCOPE_PRIVATE = 'private'
    SCOPE_PROJECT = 'project'
    SCOPE_CHOICES = [
        (SCOPE_PRIVATE, '个人可见'),
        (SCOPE_PROJECT, '项目可见'),
    ]

    TASK_STATUS_CHOICES = [
        ('pending', '等待中'),
        ('running', '运行中'),
        ('completed', '已完成'),
        ('failed', '失败'),
        ('review', '待人工干预'),
        ('cancelled', '已取消'),
        ('timeout', '超时'),
        
    ]

    user = models.ForeignKey(User, on_delete=models.CASCADE)
    group = models.ForeignKey(Group, on_delete=models.CASCADE)
    session_id = models.CharField(max_length=255, blank=True, db_index=True)
    run_id = models.CharField(max_length=255, blank=True, null=True, db_index=True)
    # 发往 Agno 的 user_id 锚点：在 ChatSession 创建时按 f"{group_name}_{owner_email}"
    # 计算并持久化一次。后续所有发 Agno 的请求 MUST 通过 session_id 反查本字段，
    # 不再现场拼装、不随 scope 切换变化。空字符串表示历史数据未 backfill，由
    # session_commons.get_agno_user_id_for_session 自愈写回。
    agno_user_id = models.CharField(max_length=255, blank=True, default='')
    first_message = models.TextField(blank=True, null=True)
    title = models.CharField(max_length=255, blank=True, null=True)
    agent = models.CharField(max_length=255, blank=True, null=True)
    created_at = models.DateTimeField(auto_now_add=True, db_index=True)
    updated_at = models.DateTimeField(auto_now=True, db_index=True)
    deleted = models.BooleanField(default=False, db_index=True)
    task_type = models.CharField(max_length=64, blank=True, null=True, db_index=True, default='')  
    session_type = models.CharField(max_length=8, blank=True, db_index=True, default='workflow')  # workflow or team
    trigger = models.CharField(max_length=20, blank=True, db_index=True, default='manual')  # manual / api / IM 渠道
    model = models.CharField(max_length=128, blank=True, default=settings.DEFAULT_LLM_MODEL)  # 选用的 LLM 模型名称
    # --- 新增字段 ---
    scope = models.CharField(max_length=16, choices=SCOPE_CHOICES, default=SCOPE_PRIVATE, db_index=True)  # 个人可见 / 项目可见
    # 额外可见用户白名单（username 列表）。仅在 scope=private 时生效，
    # 列表中的用户除创建者外也能在 private 列表中看到该会话。
    shared_usernames = models.JSONField(blank=True, default=list)
    status = models.CharField(max_length=16, choices=TASK_STATUS_CHOICES, blank=True, default='', db_index=True)  # 任务状态，供 agent 更新
    last_activity = models.JSONField(blank=True, default=dict)  # 最近一次动态，供 agent 更新
    agent_names = models.JSONField(blank=True, default=list, help_text='从 last_activity.agents 提取的 name 列表，用于高效筛选')  # GIN 索引加速
    # agent 生成的 activity 事件时间戳（通常为纳秒整数）。用于 activity 接口的
    # DB 层条件更新：只有本次 ts 严格大于本字段时才写入，彻底防止乱序覆盖。
    # 用 Decimal 以支持任意精度整数/小数且避免 float 精度损失。
    status_ts = models.DecimalField(
        max_digits=30, decimal_places=0, null=True, blank=True)
    trigger_source = models.CharField(max_length=128, blank=True, default='')  # api trigger 来源标识
    related_person = models.JSONField(blank=True, default=list, help_text='关联人列表（username）')
    notifier = models.JSONField(blank=True, default=list, help_text='通知人列表（username）')
    # 本次执行的生效消息提醒配置（运行期载体，含 API 内联注入）。
    # 结构：{"mode", "events": [...], "targets": [{target_type,target_id,display_name}],
    #        "timeout_minutes": <int|None>}。list 序列化器屏蔽此字段、不返回给前端。
    notify_config = models.JSONField(blank=True, default=dict)
    end_at = models.DateTimeField(null=True, blank=True)  # 任务结束时间
    # 去重标记：最近一次已发送 IM 卡片时对应的 status_ts。
    # 同一次 review 的 status_ts 不变（只有 activity 接口写 status 时才更新），
    # 相等则跳过发送；status 离开 review 后再次进入时 status_ts 必然更大，自然放行。
    last_notified_review_ts = models.DecimalField(
        max_digits=30, decimal_places=0, null=True, blank=True)
    
    # redmine issue
    redmine_issue_id = models.IntegerField(null=True, blank=True, db_index=True)

    # fork 来源
    forked_from_session_id = models.CharField(max_length=255, blank=True, null=True, db_index=True)

    class Meta:
        indexes = [
            GinIndex(fields=['agent_names'], name='agent_chat_agent_names_gin'),
        ]


class SessionRedmineTicket(models.Model):
    """会话中捕获到的 Redmine（redmine）工单。

    P1：在普通对话消息（WebSocket start-workflow / API 触发）中静默捕获用户粘贴的
    完整 Redmine issue URL，按会话幂等入库；Celery 异步拉取工单详情（标题、关联人员），
    供一键拉 IM 讨论群复用。

    设计要点：
    - ``session`` 用 ForeignKey + ``UniqueConstraint(session, host, issue_id)``，为 P2
      多单号扩展预留（P1 捕获逻辑仅处理首条 URL，但模型层不阻止同会话多条不同 issue）。
    - ``members`` 统一存所有关联人员（assigned_to、author、自定义字段中 user 类型），
      结构 ``[{email, name, field}]``，``field`` 为来源字段的中文名（如「指派给」「创建者」
      「策划」）；不去重，同一 email 出现在多个字段时各保留一条。
    - ``host`` 允许 blank，为 P2 隐式单号引用（无 URL）预留。
    - ``source`` 为 P2 多来源（url / implicit / agent / user_confirm）预留。
    - ``resolution_source`` 记录 host 解析来源（P2）：''（URL 自带）、
      ``group_config`` / ``history`` / ``agent`` / ``user_confirm``。
    """
    ENRICHMENT_PENDING = 'pending'
    ENRICHMENT_ENRICHED = 'enriched'
    ENRICHMENT_FAILED = 'failed'
    ENRICHMENT_STATUS_CHOICES = [
        (ENRICHMENT_PENDING, '待拉取'),
        (ENRICHMENT_ENRICHED, '已拉取'),
        (ENRICHMENT_FAILED, '失败'),
    ]

    # host 解析来源（P2）。空串=URL 自带 host（P1 既有记录默认值），向后兼容。
    RESOLUTION_URL = ''              # URL 自带，无需推断
    RESOLUTION_GROUP_CONFIG = 'group_config'
    RESOLUTION_HISTORY = 'history'
    RESOLUTION_AGENT = 'agent'
    RESOLUTION_USER_CONFIRM = 'user_confirm'

    session = models.ForeignKey(
        ChatSession, on_delete=models.CASCADE, related_name='redmine_tickets')
    host = models.CharField(max_length=128, blank=True, default='')  # 归一化后的 hostname[:port]
    issue_id = models.CharField(max_length=32)  # Redmine 工单号
    source = models.CharField(max_length=16, default='url')  # 来源：url / implicit / agent / user_confirm
    source_url = models.URLField(blank=True, default='')  # 捕获到的完整 URL
    resolution_source = models.CharField(
        max_length=16, blank=True, default='',
        help_text='host 解析来源：空=URL自带；group_config/history/agent/user_confirm')
    title = models.CharField(max_length=255, blank=True, default='')  # enrichment 后的工单标题
    members = models.JSONField(default=list)  # [{email, name, field}]
    enrichment_status = models.CharField(
        max_length=16, choices=ENRICHMENT_STATUS_CHOICES, default=ENRICHMENT_PENDING)
    enrichment_error = models.TextField(blank=True, default='')
    version = models.CharField(max_length=128, blank=True, default='', help_text='版本')
    version_id = models.CharField(max_length=64, blank=True, default='', db_index=True, help_text='版本ID')
    root_id = models.CharField(max_length=64, blank=True, default='', db_index=True, help_text='总单ID')
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        db_table = 'agent_session_redmine_ticket'
        constraints = [
            models.UniqueConstraint(
                fields=['session', 'host', 'issue_id'],
                name='unique_ticket_per_session'),
        ]

    def __str__(self):
        return f'SessionRedmineTicket(#{self.issue_id} @ {self.host or "?"}, {self.enrichment_status})'


class ChatSessionPin(models.Model):
    """个人置顶关系表"""
    user = models.ForeignKey(User, on_delete=models.CASCADE)
    chat_session = models.ForeignKey(ChatSession, on_delete=models.CASCADE, related_name='pins')
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        unique_together = ('user', 'chat_session')


class ShareToken(models.Model):
    """ChatSession 分享令牌模型"""
    token = models.CharField(max_length=128, unique=True, db_index=True)
    chat_session = models.ForeignKey(ChatSession, on_delete=models.CASCADE, related_name='share_tokens')
    created_by = models.ForeignKey(User, on_delete=models.CASCADE)
    created_at = models.DateTimeField(auto_now_add=True)
    expires_at = models.DateTimeField()
    is_active = models.BooleanField(default=True)

    def save(self, *args, **kwargs):
        if not self.token:
            self.token = str(uuid.uuid4())
        if not self.expires_at:
            self.expires_at = timezone.now() + timedelta(days=30)
        super().save(*args, **kwargs)

    @property
    def is_valid(self):
        """检查令牌是否有效：激活、未过期、关联会话未删除"""
        return (
            self.is_active
            and self.expires_at > timezone.now()
            and not self.chat_session.deleted
        )

    def __str__(self):
        return f'ShareToken({self.token[:8]}...) for session {self.chat_session_id}'


class SkillVersion(models.Model):
    """技能版本模型"""
    skill_id = models.CharField(max_length=128, blank=True, null=True, db_index=True)
    skill_name = models.CharField(max_length=128, blank=True, null=True)
    skill_version = models.CharField(max_length=16, blank=True, null=True)
    skill_file_url = models.CharField(max_length=255, blank=True, null=True)
    
    

class SkillEnabled(models.Model):
    """技能启用模型"""
    group = models.ForeignKey(Group, on_delete=models.CASCADE)
    skill_id = models.CharField(max_length=128, blank=True, null=True, db_index=True)
    skill_name = models.CharField(max_length=128, blank=True, null=True)
    display_name = models.CharField(max_length=128, blank=True, null=True)
    category = models.CharField(max_length=128, blank=True, null=True, default='')
    description = models.TextField(default='')  # 技能描述
    default_mount = models.BooleanField(default=False, db_index=True, blank=True)  # True=默认挂载, False=斜杠调用
    created_by = models.ForeignKey(User, on_delete=models.CASCADE, blank=True, null=True)
    created_at = models.DateTimeField(auto_now_add=True, blank=True, null=True)
    current_version = models.CharField(max_length=16, blank=True, null=True, default='1.0.0')  # 当前版本
    
    class Meta:
        unique_together = ('group', 'skill_id')
        
        
class DocsetEnabled(models.Model):
    """知识库文档集启用模型"""
    group = models.ForeignKey(Group, on_delete=models.CASCADE)
    docset_id = models.CharField(max_length=128, blank=True, null=True, db_index=True)
    name = models.CharField(max_length=128, blank=True, null=True)
    description = models.TextField(default='')  # 知识库描述
    hierarchical_labels = models.JSONField(blank=True, default=list)
    env = models.CharField(max_length=32, blank=True, default='office')
    default_mount = models.BooleanField(default=False, db_index=True, blank=True)  # True=默认挂载, False=斜杠调用
    created_by = models.ForeignKey(User, on_delete=models.CASCADE, blank=True, null=True)
    created_at = models.DateTimeField(auto_now_add=True, blank=True, null=True)

    class Meta:
        unique_together = ('group', 'docset_id')


class TaskLog(models.Model):
    """任务日志模型"""
    session_id = models.CharField(max_length=128, blank=True, null=True, db_index=True)
    run_id = models.CharField(max_length=128, blank=True, null=True, db_index=True)
    content = models.TextField(blank=True, default='')
    timestamp = models.TextField(blank=True)
    metadata = models.JSONField(blank=True, default=dict)
    created_at = models.DateTimeField(auto_now_add=True, blank=True)
    

class TaskInfo(models.Model):
    status_choices = [
        (0, 'Running'),
        (1, 'Analyzing'),
        (2, 'Completed'),
        (3, 'Failed'),
    ]
    session_id = models.CharField(max_length=128, blank=True, null=True, db_index=True)
    run_id = models.CharField(max_length=128, blank=True, null=True, db_index=True)
    stream = models.TextField(default='')
    status = models.IntegerField(choices=status_choices, default=0)
    video_url = models.TextField(blank=True, default='')
    label = models.CharField(max_length=256, blank=True, default='')
    metadata = models.JSONField(blank=True, null=True, default=dict)
    results =  models.TextField(blank=True, default='')
    

class SessionFunction(models.Model):
    """会话函数调用记录模型"""
    session_id = models.CharField(max_length=128, blank=True, null=True, db_index=True)
    run_id = models.CharField(max_length=128, blank=True, null=True, db_index=True)
    skills_ids = models.JSONField(blank=True, null=True, default=list)
    skills_file_urls = models.JSONField(blank=True, null=True, default=list)
    bm_docsets = models.JSONField(blank=True, null=True, default=list)
    files = models.JSONField(blank=True, null=True, default=list)
    digital_workers = models.JSONField(blank=True, null=True, default=list)  # 数字员工 name 列表
    # 本轮触发实际透传的专家团载荷列表（与 session_state.session_data.expert_teams 同文），未指定时为 []
    expert_team_snapshot = models.JSONField(blank=True, default=list)  # 本轮透传的专家团列表
    post_hook = models.JSONField(blank=True, null=True, default=dict)
    created_at = models.DateTimeField(auto_now=True, blank=True)
    created_by = models.ForeignKey(User, on_delete=models.SET_NULL, blank=True, null=True)
    

class SessionReport(models.Model):
    """会话报告模型"""
    title = models.CharField(max_length=512, blank=True, default='')
    session_id = models.CharField(max_length=128, blank=True, null=True, db_index=True)
    issue_id = models.CharField(max_length=32, blank=True, default='', db_index=True)  # 关联redmine单号
    # 冗余项目组外键，避免 list 接口通过 ChatSession 反查造成大表 join
    group = models.ForeignKey(Group, on_delete=models.CASCADE, null=True, blank=True)
    report = models.TextField(blank=True, default='')
    created_at = models.DateTimeField(auto_now_add=True, blank=True)
    results =  models.JSONField(blank=True, default=list)
    overview = models.JSONField(blank=True, default=dict)
    updated_by = models.ForeignKey(User, on_delete=models.SET_NULL, blank=True, null=True)
    updated_at = models.DateTimeField(auto_now=True, blank=True)
    video_url = models.TextField(blank=True, default='')  # 支持外部上报自定义的 video_url
    

class SessionReportIssue(models.Model):
    """报告中单个 bug 的提单记录。

    bug 存于 SessionReport.results 的 JSON 数组中，本身无唯一 ID。
    bug_index 定位数组下标；bug_hash（内容指纹）作双保险，防极端情况错位。
    同一 bug 可多次提单，故唯一约束含 issue_id（同单幂等，不同单并存）。
    """
    report = models.ForeignKey(
        SessionReport, on_delete=models.CASCADE, related_name='issues')
    bug_index = models.IntegerField()
    bug_hash = models.CharField(max_length=64, db_index=True)
    issue_id = models.CharField(max_length=32, blank=True, default='')
    ticket_url = models.URLField(max_length=512, blank=True, default='')
    created_by = models.ForeignKey(User, on_delete=models.SET_NULL, null=True, blank=True)
    created_at = models.DateTimeField(auto_now_add=True)


class SessionReportResult(models.Model):
    """SessionReport.results 中每条记录（test case / bug）的关系型镜像。

    与 SessionReport.results JSON 保持双写：results 仍是权威快照，
    本表用于支持分页、按 confidence/type/level/source 等 DB 层筛选/排序。
    is_bug 字段区分是否为 bug；tickets 承载提单历史。
    """
    report = models.ForeignKey(
        SessionReport, on_delete=models.CASCADE, related_name='items')
    # 从 SessionReport 冗余，避免每次查询都跳 report → chatsession → group
    session_id = models.CharField(max_length=128, blank=True, default='', db_index=True)
    group = models.ForeignKey(Group, on_delete=models.CASCADE, null=True, blank=True)
    bug = models.TextField(blank=True, default='')
    reason = models.TextField(blank=True, default='')
    operation_step = models.TextField(blank=True, default='')
    type = models.CharField(max_length=32, blank=True, default='', db_index=True)
    level = models.CharField(max_length=16, blank=True, default='', db_index=True)
    source = models.CharField(max_length=16, blank=True, default='', db_index=True)
    duration = models.JSONField(default=dict, blank=True)
    is_bug = models.BooleanField(null=True, blank=True, db_index=True)
    confidence = models.FloatField(null=True, blank=True, db_index=True)
    tickets = models.JSONField(default=list, blank=True)
    detail = models.JSONField(default=dict, blank=True)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)
    updated_by = models.ForeignKey(User, on_delete=models.SET_NULL, null=True, blank=True)

    class Meta:
        indexes = [
            models.Index(fields=['group', 'confidence']),
            models.Index(fields=['group', 'is_bug']),
            models.Index(fields=['report', 'confidence']),
            models.Index(fields=['report', 'is_bug']),
        ]

    @classmethod
    def _flatten(cls, bug):
        v = bug.get('is_bug')
        return {
            'bug': bug.get('bug', '') or '',
            'reason': bug.get('reason', '') or '',
            'operation_step': bug.get('operation_step', '') or '',
            'type': bug.get('type', '') or '',
            'level': bug.get('level', '') or '',
            'source': bug.get('source', '') or '',
            'duration': bug.get('duration') or {},
            'is_bug': None if v is None else bool(v),
            'confidence': bug.get('confidence'),
            'tickets': bug.get('tickets') or [],
            'detail': bug.get('detail') or {},
        }

    @classmethod
    def bulk_create_from_results(cls, report):
        """SessionReport 创建时批量落库 bug 列表。"""
        results = report.results or []
        objs = [
            cls(
                report=report,
                session_id=report.session_id or '',
                group_id=report.group_id,
                **cls._flatten(bug),
            )
            for bug in results if isinstance(bug, dict)
        ]
        if objs:
            cls.objects.bulk_create(objs)


class TestAgentSession(models.Model):
    """测试用的 Agent 会话模型"""
    group = models.ForeignKey(Group, on_delete=models.CASCADE)
    test_agent_session_id = models.CharField(max_length=128, blank=True, null=True, db_index=True)
    test_agent_info = models.JSONField(blank=True, default=dict)
    session_id = models.CharField(max_length=128, blank=True, null=True, db_index=True)
    created_at = models.DateTimeField(auto_now_add=True, blank=True)
    version = models.CharField(max_length=8, blank=True, null=True, default='1.0')


class TestAgentExecution(models.Model):
    """TestAgent 测试执行记录，存储 xmind 用例树及步骤执行状态"""
    STATUS_CHOICES = [
        ('running', '运行中'),
        ('completed', '已完成'),
        ('failed', '失败'),
    ]
    
    session_id = models.CharField(max_length=128, db_index=True)           # 消息中的 qa_agent_session_id，与 ChatSession.session_id 一致
    group = models.ForeignKey(Group, on_delete=models.CASCADE, null=True, blank=True)
    testagent_session_id = models.CharField(max_length=128, blank=True, default='', db_index=True)  # 消息中的 session_id
    timestamp = models.FloatField(default=0.0)                                          # 消息中的 timestamp
    case_name = models.CharField(max_length=255, blank=True, default='')
    dev_info = models.JSONField(blank=True, default=dict)
    xmind = models.JSONField(blank=True, default=list)
    md5 = models.CharField(max_length=64, blank=True, default='')
    report_id = models.CharField(max_length=128, blank=True, default='')
    status = models.CharField(max_length=16, choices=STATUS_CHOICES, default='running')
    statistics = models.JSONField(blank=True, default=dict)
    started_at = models.DateTimeField(auto_now_add=True)
    ended_at = models.DateTimeField(null=True, blank=True)
    pod_id = models.CharField(max_length=128, blank=True, default='')
    parent_task_id = models.CharField(max_length=128, blank=True, default='')
    platform = models.CharField(max_length=64, blank=True, default='')
    device_id = models.CharField(max_length=128, blank=True, default='')
    updated_at = models.DateTimeField(auto_now=True)
    
    class Meta:
        db_table = 'agent_testagentexecution'

    def __str__(self):
        return f'TestAgentExecution({self.session_id}, {self.status})'


class DigitalWorkerCategory(models.Model):
    """数字员工分类表"""
    name = models.CharField(max_length=64, unique=True)  # 分类标识名，如 test-design
    display_name = models.CharField(max_length=128, blank=True, default='')  # 展示名称，如 "测试设计"
    sort_order = models.IntegerField(default=0)  # 排序权重，越小越靠前
    is_active = models.BooleanField(default=True)
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ['sort_order']

class DigitalWorker(models.Model):
    """数字员工（专家）主表"""
    VISIBILITY_CHOICES = [
        ('private', '指定范围'),
        # project 已不再使用，保留以兼容历史数据，创建时传 project 会自动替换成 private
        ('project', '项目组可用'),
        ('global', '全平台所有人'),
    ]
    REVIEW_STATUS_CHOICES = [
        ('', '无需审核'),
        ('pending', '待审核'),
        ('approved', '已通过'),
        ('rejected', '已拒绝'),
    ]
        # --- 可编辑人员配置 ---
    EDITABLE_BY_CHOICES = [
        ('project', '全项目组成员'),
        ('specified', '指定人员'),
    ]
    WORKER_TYPE_CHOICES = [
        ('default', '默认'),
        ('skills', 'skills 挂载'),
    ]
    CLI_CHOICES = [
        ('claudecode', 'ClaudeCode'),
    ]

    name = models.CharField(max_length=128, unique=True, db_index=True)  # 唯一标识名
    display_name = models.CharField(max_length=128)  # 展示名称
    description = models.TextField(blank=True, default='')  # 简述
    manual = models.TextField(blank=True, default='')  # 说明书（AI 可生成，独立于简述）
    avatar = models.TextField(blank=True, default='')  # 头像/图标 URL
    category = models.ForeignKey(
        DigitalWorkerCategory, on_delete=models.SET_NULL,
        null=True, blank=True, related_name='workers')
    sample_prompt = models.TextField(blank=True, default='')  # 示例提示词
    # 场景 A：LLM 生成的对话开场建议 prompt（主线/支线两条），随员工缓存
    suggested_prompts = models.JSONField(blank=True, default=list)  # [主线, 支线]
    suggested_prompts_fingerprint = models.CharField(
        max_length=64, blank=True, default='', db_index=True)  # 上次成功生成的输入指纹
    sort_order = models.IntegerField(default=0)
    is_active = models.BooleanField(default=True, db_index=True)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)
    # --- 新增字段 ---
    agent_url = models.CharField(max_length=512, blank=True, default='')  # Agent 服务地址
    agent_detail = models.JSONField(blank=True, default=dict, help_text='GET agent_url 返回的完整数据（含 input_schema 等）')
    visibility = models.CharField(
        max_length=16, choices=VISIBILITY_CHOICES, default='global', db_index=True, blank=True)
    group = models.ForeignKey(
        Group, on_delete=models.SET_NULL, null=True, blank=True,
        related_name='digital_workers')  # 所属项目组（visibility=project 时使用）
    created_by = models.ForeignKey(
        User, on_delete=models.SET_NULL, null=True, blank=True,
        related_name='created_digital_workers')
    is_official = models.BooleanField(default=False, db_index=True, help_text='官方数字员工标识', blank=True)
    
    # --- 可用范围字段 ---
    scope_group_names = models.JSONField(
        default=list, blank=True,
        help_text='visibility=private 时，指定可见的项目组 group_name 列表')
    scope_usernames = models.JSONField(
        default=list, blank=True,
        help_text='visibility=private 时，指定可见人员的 username 列表')
    review_status = models.CharField(
        max_length=16, choices=REVIEW_STATUS_CHOICES, default='approved',
        blank=True, db_index=True)
    reviewed_by = models.ForeignKey(
        User, on_delete=models.SET_NULL, null=True, blank=True,
        related_name='reviewed_digital_workers')
    reviewed_at = models.DateTimeField(null=True, blank=True)
    
    git_repo = models.CharField(max_length=512, blank=True, default='')  # 关联的 Git 仓库 URL（可选）
    # agent_token = models.CharField(max_length=512, blank=True, default='')  # 访问 agent_url 的 Bearer Token
    auth_enabled = models.BooleanField(default=False, db_index=True)  # 是否开启平台令牌鉴权（RS256 JWT）
    editable_by = models.CharField(
        max_length=16, choices=EDITABLE_BY_CHOICES, default='specified',
        help_text='额外可编辑人员模式：project=全项目组成员, specified=指定人员列表')
    editable_usernames = models.JSONField(
        default=list, blank=True,
        help_text='editable_by=specified 时，额外可编辑人员的 username 列表')
    signing_key = models.ForeignKey(
        'PlatformSigningKey', on_delete=models.PROTECT, null=True, blank=True,
        related_name='workers',
        help_text='显式绑定用于签发下发 JWT 的密钥对；未绑定时按 group→global 回退')
    
    # skills 类型挂载的数字员工
    worker_type = models.CharField(
        max_length=16, choices=WORKER_TYPE_CHOICES, default='default', db_index=True)
    sandbox_id = models.CharField(max_length=128, blank=True, default='')
    skills = models.JSONField(default=list, blank=True, help_text='hosted 类型的技能配置列表')
    cli = models.CharField(
        max_length=128, blank=True, default='', choices=CLI_CHOICES,
        help_text='skills 类型数字员工的 CLI 启动方式：ClaudeCode')
    sandbox_status = models.CharField(
        max_length=16, blank=True, default='',
        help_text='hosted 沙箱创建状态：creating/running/failed')
    sandbox_error = models.TextField(blank=True, default='', help_text='hosted 沙箱创建失败原因')

    class Meta:
        ordering = ['sort_order']

    def __str__(self):
        return self.display_name


class PlatformSigningKey(models.Model):
    """平台任务下发令牌的 RS256 签名密钥对。

    支持三种所有权：
      - 个人密钥：``owner`` 非空，同一 owner 下 ``name`` 唯一，可有多对。
      - 项目组密钥：``owner`` 为空，``group`` 非空，按组隔离（历史行为）。
      - 全局默认：``owner`` 与 ``group`` 均为空，供无归属的数字员工回退使用。

    数字员工可通过 ``DigitalWorker.signing_key`` 显式绑定某一对密钥用于签发；
    未绑定时按 ``group`` → 全局的顺序回退（见 ``agent/utils/signing.sign_task_token``）。

    私钥以 Fernet 加密后存储在 ``private_key_encrypted``（明文私钥绝不落库），
    公钥明文存于 ``public_key_pem``。``is_active`` 标识该 owner/group 当前用于签发
    的密钥对；轮换时旧密钥对置 False 保留，供过渡期验签与 JWKS 暴露。
    """
    kid = models.CharField(max_length=64, unique=True, db_index=True)
    owner = models.ForeignKey(
        User, on_delete=models.SET_NULL, null=True, blank=True,
        related_name='signing_keys')  # null=非个人密钥（组级 / 全局）
    name = models.CharField(max_length=64, blank=True, default='')  # 个人内唯一名
    group = models.ForeignKey(
        Group, on_delete=models.CASCADE, null=True, blank=True,
        related_name='signing_keys')  # null=全局默认密钥对
    private_key_encrypted = models.TextField()
    public_key_pem = models.TextField()
    is_active = models.BooleanField(default=True, db_index=True)
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ['-created_at']
        constraints = [
            models.UniqueConstraint(
                fields=['owner', 'name'],
                condition=Q(owner__isnull=False),
                name='uniq_signing_key_owner_name',
            ),
        ]

    def __str__(self):
        if self.owner_id:
            scope = f'user:{self.owner.username}/{self.name or "-"}'
        elif self.group_id:
            scope = f'group:{self.group.name}'
        else:
            scope = 'global'
        return f'PlatformSigningKey({self.kid}, {scope}, active={self.is_active})'


class DigitalWorkerFavorite(models.Model):
    """数字员工收藏关系表"""
    user = models.ForeignKey(User, on_delete=models.CASCADE)
    digital_worker = models.ForeignKey(
        DigitalWorker, on_delete=models.CASCADE, related_name='favorites')
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        unique_together = ('user', 'digital_worker')

    def __str__(self):
        return f'{self.user.username} → {self.digital_worker.display_name}'


class SessionDigitalWorker(models.Model):
    """会话中召唤的数字员工记录"""
    digital_worker = models.ForeignKey(DigitalWorker, on_delete=models.CASCADE)
    updated_at = models.DateTimeField(auto_now=True)  # 每次 save 自动刷新，用于"最近召唤"排序
    created_by = models.ForeignKey(
        User, on_delete=models.SET_NULL, null=True, blank=True)

    class Meta:
        unique_together = ('created_by', 'digital_worker')

class ExpertTeam(models.Model):
    """专家团：一组数字员工的命名集合，可被三个触发入口按 team_id 稳定引用。"""
    # 全局唯一（不按组隔离），创建后不可修改——定时任务与外部调用方按它引用
    # 由后端生成（team_ + 6 位随机数），不接受客户端提交，创建后不可修改
    team_id = models.CharField(
        max_length=64, unique=True, db_index=True,
        validators=[RegexValidator(
            regex=r'^[a-z][a-z0-9_-]{2,63}$',
            message='team_id 必须匹配 ^[a-z][a-z0-9_-]{2,63}$')])
    title = models.CharField(max_length=128)
    description = models.TextField(blank=True, default='')
    group = models.ForeignKey(
        Group, on_delete=models.SET_NULL, null=True, blank=True,
        related_name='expert_teams')
    created_by = models.ForeignKey(
        User, on_delete=models.SET_NULL, null=True, blank=True,
        related_name='created_expert_teams')
    is_active = models.BooleanField(default=True)  # 软删除开关
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ['-created_at']

    TEAM_ID_ALPHABET = string.ascii_lowercase + string.digits
    TEAM_ID_RANDOM_LEN = 12

    @classmethod
    def generate_team_id(cls) -> str:
        """生成 ``team_{12位数字字母混合}``。

        只做一次性候选；唯一性由数据库约束兜底，调用方（序列化器）捕获
        ``IntegrityError`` 重试，避免 check-then-create 的竞态。
        首字符固定为 ``t``，恒满足 ``^[a-z][a-z0-9_-]{2,63}$``。
        """
        body = ''.join(secrets.choice(cls.TEAM_ID_ALPHABET)
                       for _ in range(cls.TEAM_ID_RANDOM_LEN))
        return f'team_{body}'

    def __str__(self):
        return f'{self.team_id}({self.title})'


class ExpertTeamMember(models.Model):
    """专家团成员（through 表）。

    用 through 表而非 JSON：员工删除时 CASCADE 自动清理成员行，删除不被团队阻止；
    团队因此可能暂时为空，该空状态允许存在（触发时按零团队成员继续）。
    """
    team = models.ForeignKey(
        ExpertTeam, on_delete=models.CASCADE, related_name='members')
    digital_worker = models.ForeignKey(DigitalWorker, on_delete=models.CASCADE)
    sort_order = models.IntegerField(default=0)  # 决定透传列表顺序
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        unique_together = ('team', 'digital_worker')
        ordering = ('sort_order', 'id')


class AutomatedTask(models.Model):
    """自动化任务模型"""
    FREQ_DAILY = 'daily'
    FREQ_INTERVAL = 'interval'
    FREQ_ONCE = 'once'
    FREQ_VERSION_DAY = 'version_day'
    FREQUENCY_CHOICES = [
        (FREQ_DAILY, '每天'),
        (FREQ_INTERVAL, '按间隔'),
        (FREQ_ONCE, '单次'),
        (FREQ_VERSION_DAY, '版本日'),
    ]

    # 版本日绑定状态
    VD_STATUS_OK = 'ok'
    VD_STATUS_WAITING_VALUE = 'waiting_value'      # 字段存在但无值
    VD_STATUS_FIELD_MISSING = 'field_missing'      # version 从列表消失
    VD_STATUS_SOURCE_UNAVAILABLE = 'source_unavailable'  # 接口不可用
    VD_STATUS_PENDING = 'pending'                  # 保存时无法即时校验，待后台首解析
    VD_BINDING_STATUS_CHOICES = [
        (VD_STATUS_OK, '正常'),
        (VD_STATUS_WAITING_VALUE, '等待版本日'),
        (VD_STATUS_FIELD_MISSING, '版本日字段已失效'),
        (VD_STATUS_SOURCE_UNAVAILABLE, 'redmine暂不可用'),
        (VD_STATUS_PENDING, '待解析'),
    ]

    INTERVAL_MINUTES = 'minutes'
    INTERVAL_HOURS = 'hours'
    INTERVAL_DAYS = 'days'
    INTERVAL_UNIT_CHOICES = [
        (INTERVAL_MINUTES, '分钟'),
        (INTERVAL_HOURS, '小时'),
        (INTERVAL_DAYS, '天'),
    ]

    name = models.CharField(max_length=128, db_index=True)
    prompt = models.TextField()
    frequency_type = models.CharField(max_length=16, choices=FREQUENCY_CHOICES, default=FREQ_DAILY)

    # 每天 / 单次 使用：执行时间，格式 "HH:MM" 或完整 datetime（单次）
    exec_time = models.CharField(max_length=32, blank=True, default='')

    # 按间隔 使用
    interval_value = models.PositiveIntegerField(null=True, blank=True)
    interval_unit = models.CharField(max_length=16, choices=INTERVAL_UNIT_CHOICES, blank=True, default='')

    # 每天 使用：星期列表，如 [1,2,3,4,5]（1=周一，7=周日），空表示每天
    weekdays = models.JSONField(default=list, blank=True)

    # 生效日期区间（可选）
    start_date = models.DateField(null=True, blank=True)
    end_date = models.DateField(null=True, blank=True)

    # 关联的资源 ID 列表
    skills = models.JSONField(default=list, blank=True)
    docsets = models.JSONField(default=list, blank=True)
    digital_workers = models.JSONField(default=list, blank=True)  # 旧字段，JSON 快照，保留兼容
    digital_worker_refs = models.ManyToManyField(                 # 新字段，M2M 外键，实时同步
        'DigitalWorker', blank=True, related_name='automated_tasks',
    )
    # 专家团（可多个，M2M）：与 digital_worker_refs 并存，触发时各自原样透传
    expert_teams = models.ManyToManyField(
        'ExpertTeam', blank=True, related_name='automated_tasks',
    )

    # 大模型名称（可选，默认 kimi-k2.5），与 ChatSession.model 保持一致
    model = models.CharField(max_length=128, blank=True, default='auto')

    # 创建来源：manual=用户手动创建，agent=通过 agent 自动创建
    source = models.CharField(max_length=16, blank=True, default='manual')

    # 可见范围：private=个人可见，project=项目可见（触发的 ChatSession 继承此值）
    scope = models.CharField(max_length=16, choices=ChatSession.SCOPE_CHOICES, default=ChatSession.SCOPE_PRIVATE, db_index=True)

    # ── 版本日（version_day）配置，单 JSON 收敛 ──
    # {
    #   "field_key": "<prefix>:version:{id}:effective_date", "field_name": "effective_date",
    #   "scope_name": "版本名", "scope_status": "open|locked|closed",
    #   "binding_status": ok|waiting_value|field_missing|source_unavailable|pending,
    #   "cached_date": "YYYY-MM-DD", "cached_synced_at": ISO8601,
    #   "system_paused": false, "enabled": true,
    #   "triggers": [{"offset_direction": before/on/after, "offset_days": 0-90, "run_time": "HH:MM"}]
    # }
    vd_config = models.JSONField(default=dict, blank=True)

    # 关联的 django-celery-beat PeriodicTask（OneToOne）
    periodic_task = models.OneToOneField(
        'django_celery_beat.PeriodicTask',
        null=True, blank=True,
        on_delete=models.SET_NULL,
        related_name='automated_task',
    )

    group = models.ForeignKey(Group, on_delete=models.CASCADE, related_name='automated_tasks', blank=True)  # 可选关联项目组
    user = models.ForeignKey(User, on_delete=models.CASCADE, related_name='automated_tasks')
    deleted = models.BooleanField(default=False, db_index=True)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    # ── 来源会话（09-22 决策：原来源三要素收敛为 FK）──
    # 原 trigger / trigger_source 与 ChatSession 同名列冗余已删，经 source_session 反查会话即可；
    # 主Agent 通过自然语言意图创建定时任务时记录来源会话；会话删除时置 NULL，任务不受影响。
    source_session = models.ForeignKey(
        ChatSession, null=True, blank=True, on_delete=models.SET_NULL,
        related_name='automated_tasks', db_column='source_session_id',
    )

    # 用户显式 HITL 偏好：NULL=未设置（按来源派生），True=显式禁用，False=显式启用
    disable_hitl = models.BooleanField(null=True, blank=True, default=None)

    class Meta:
        ordering = ['-created_at']

    def __str__(self):
        return self.name

    # HITL 生效值派生（真值表见 specs/015-task-hitl-toggle/data-model.md §2）：
    # 显式值优先；NULL 时来源为 IM 渠道 → 禁用，其余（含来源缺失/读取异常）→ 启用
    IM_TRIGGER = 'im_chat'

    def get_effective_disable_hitl(self) -> bool:
        if self.disable_hitl is not None:
            return bool(self.disable_hitl)
        try:
            if self.source_session and self.source_session.trigger == self.IM_TRIGGER:
                return True
        except Exception:
            pass
        return False

    # ------------------------------------------------------------------
    # 内部辅助：根据 frequency_type 创建或更新对应的 Beat Schedule
    # ------------------------------------------------------------------
    def _sync_periodic_task(self):
        from django_celery_beat.models import (
            PeriodicTask, CrontabSchedule, IntervalSchedule, ClockedSchedule,
        )
        import json
        from datetime import datetime

        task_name = f'automated_task_{self.pk}'

        if self.frequency_type == self.FREQ_VERSION_DAY:
            # 版本日不使用固定 Beat schedule，由全局扫描任务 scan_version_day_tasks 驱动；
            # 若历史上曾创建过 PeriodicTask（如从其它频率切过来），禁用它避免重复触发。
            if self.periodic_task:
                self.periodic_task.enabled = False
                self.periodic_task.save(update_fields=['enabled'])
            return

        if self.frequency_type == self.FREQ_DAILY:
            # 解析 exec_time "HH:MM"
            try:
                h, m = self.exec_time.split(':')
            except (ValueError, AttributeError):
                h, m = '8', '0'
            # 构建 day_of_week crontab 表达式
            if self.weekdays:
                # weekdays 存储 1-7（周一=1，周日=7），crontab 0=周日，1=周一...6=周六
                dow_map = {1: '1', 2: '2', 3: '3', 4: '4', 5: '5', 6: '6', 7: '0'}
                dow = ','.join(dow_map[d] for d in sorted(self.weekdays) if d in dow_map)
            else:
                dow = '*'
            schedule, _ = CrontabSchedule.objects.get_or_create(
                minute=m, hour=h, day_of_week=dow,
                day_of_month='*', month_of_year='*',
            )
            pt, _ = PeriodicTask.objects.update_or_create(
                name=task_name,
                defaults={
                    'task': 'agent.tasks.run_automated_task',
                    'crontab': schedule,
                    'interval': None,
                    'clocked': None,
                    'one_off': False,
                    'args': json.dumps([self.pk]),
                    'enabled': True,
                },
            )

        elif self.frequency_type == self.FREQ_INTERVAL:
            period_map = {
                self.INTERVAL_MINUTES: IntervalSchedule.MINUTES,
                self.INTERVAL_HOURS: IntervalSchedule.HOURS,
                self.INTERVAL_DAYS: IntervalSchedule.DAYS,
            }
            period = period_map.get(self.interval_unit, IntervalSchedule.HOURS)
            schedule, _ = IntervalSchedule.objects.get_or_create(
                every=self.interval_value or 30,
                period=period,
            )
            pt, _ = PeriodicTask.objects.update_or_create(
                name=task_name,
                defaults={
                    'task': 'agent.tasks.run_automated_task',
                    'interval': schedule,
                    'crontab': None,
                    'clocked': None,
                    'one_off': False,
                    'args': json.dumps([self.pk]),
                    'enabled': True,
                },
            )

        elif self.frequency_type == self.FREQ_ONCE:
            # exec_time 格式: "YYYY-MM-DD HH:MM" 或 "HH:MM"（当天）
            try:
                clocked_time = datetime.strptime(self.exec_time, '%Y-%m-%d %H:%M')
            except (ValueError, TypeError):
                from django.utils import timezone
                clocked_time = timezone.now()
            from django.utils import timezone as tz
            import pytz
            if clocked_time.tzinfo is None:
                clocked_time = pytz.timezone('Asia/Shanghai').localize(clocked_time)
            schedule, _ = ClockedSchedule.objects.get_or_create(clocked_time=clocked_time)
            pt, _ = PeriodicTask.objects.update_or_create(
                name=task_name,
                defaults={
                    'task': 'agent.tasks.run_automated_task',
                    'clocked': schedule,
                    'crontab': None,
                    'interval': None,
                    'one_off': True,
                    'args': json.dumps([self.pk]),
                    'enabled': True,
                },
            )
        else:
            return

        # 关联 PeriodicTask
        if self.periodic_task_id != pt.pk:
            AutomatedTask.objects.filter(pk=self.pk).update(periodic_task=pt)
            self.periodic_task = pt

    def save(self, *args, **kwargs):
        is_new = self.pk is None
        super().save(*args, **kwargs)
        # 软删除状态下不同步调度
        if not self.deleted:
            self._sync_periodic_task()

    def delete(self, using=None, keep_parents=False):
        """软删除：标记 deleted=True，同时禁用 Celery Beat 调度，不物理删除数据。"""
        self.deleted = True
        self.save(update_fields=['deleted', 'updated_at'])
        # 禁用 PeriodicTask（不删除，保留历史记录）
        if self.periodic_task:
            self.periodic_task.enabled = False
            self.periodic_task.save(update_fields=['enabled'])
        # 级联清理提醒模板配置（保留已产生的发送流水至过期）
        SessionNotifyConfig.objects.filter(
            level=SessionNotifyConfig.LEVEL_TASK,
            task_type=TASK_TYPE_SCHEDULED, task_id=self.id).delete()

    def hard_delete(self, *args, **kwargs):
        """物理删除（内部维护使用）。"""
        if self.periodic_task:
            self.periodic_task.delete()
        super().delete(*args, **kwargs)


class AutomatedTaskRunLog(models.Model):
    """自动化任务执行日志"""
    STATUS_PENDING = 'pending'
    STATUS_RUNNING = 'running'
    STATUS_SUCCESS = 'success'
    STATUS_FAILED = 'failed'
    STATUS_SKIPPED = 'skipped'
    STATUS_CHOICES = [
        (STATUS_PENDING, 'Pending'),
        (STATUS_RUNNING, 'Running'),
        (STATUS_SUCCESS, 'Success'),
        (STATUS_FAILED, 'Failed'),
        (STATUS_SKIPPED, 'Skipped'),
    ]

    # ── 结果推送投递状态（独立于 status；仅配了 TaskResultNotifyConfig.enabled 的任务需投递）──
    # not_required：无需投递（未配/未启用）；pending：待投递（Agno 未终态或尚未投递）；
    # delivered：已投递（幂等由本表 notify_status 的 CAS 兜底）；failed：投递失败且已停止重试。
    NOTIFY_NOT_REQUIRED = 'not_required'
    NOTIFY_PENDING = 'pending'
    NOTIFY_DELIVERED = 'delivered'
    NOTIFY_FAILED = 'failed'
    NOTIFY_STATUS_CHOICES = [
        (NOTIFY_NOT_REQUIRED, 'NotRequired'),
        (NOTIFY_PENDING, 'Pending'),
        (NOTIFY_DELIVERED, 'Delivered'),
        (NOTIFY_FAILED, 'Failed'),
    ]

    task = models.ForeignKey(AutomatedTask, on_delete=models.CASCADE, related_name='run_logs')
    triggered_at = models.DateTimeField(auto_now_add=True, db_index=True)
    finished_at = models.DateTimeField(null=True, blank=True)
    status = models.CharField(max_length=16, choices=STATUS_CHOICES, default=STATUS_PENDING, db_index=True)
    agent_session_id = models.CharField(max_length=128, blank=True, default='', db_index=True)
    result = models.TextField(blank=True, default='')
    error_message = models.TextField(blank=True, default='')

    # 触发成功后由 _run_agno_and_record 置 pending/not_required；即时轮询任务优先投递，
    # 周期扫描器 _scan_pending_result_notify 兜底遗留 pending，成功后翻 delivered。
    notify_status = models.CharField(
        max_length=16, choices=NOTIFY_STATUS_CHOICES,
        default=NOTIFY_NOT_REQUIRED, db_index=True)
    notify_attempts = models.PositiveIntegerField(default=0)  # 投递尝试次数（防无限重试）；_claim 抢到租约时 +1，超 MAX_NOTIFY_ATTEMPTS → failed
    notify_at = models.DateTimeField(null=True, blank=True)   # 投递租约时间戳（_claim 抢占刷新 / 过期判重捞），非末次投递完成时间
    # per-target 幂等账本：已成功送达目标的稳定 key → 发送时间（ISO 字符串）映射，
    # key 形如 "{target_type}:{target_key}"（目标类型 + 目标标识）。
    # 投递只补「不在账本」的目标、每成功一个落一次账（附发送时间供排查漏发），差集为空才
    # 收敛 delivered——崩溃/并发重投不重复推送。
    notify_delivered_targets = models.JSONField(default=dict, blank=True)

    # ── 版本日专用（其余频率留空）──
    # 幂等闸门：单列 vd_dedup_key = "{trigger_key}@{planned_run_at_iso}"，与 task 条件唯一；
    # get_or_create(task, vd_dedup_key) 建 runlog 即占位，防同一计划时间点重复触发（跳过批次同样占键）。
    # 采用的版本日 / 来源(live|cache) / 跳过原因均写入既有 result / error_message，不再单开列。
    vd_dedup_key = models.CharField(max_length=96, blank=True, default='', db_index=True)

    class Meta:
        ordering = ['-triggered_at']
        constraints = [
            models.UniqueConstraint(
                fields=['task', 'vd_dedup_key'],
                condition=~models.Q(vd_dedup_key=''),
                name='uniq_vd_run_log',
            ),
            models.UniqueConstraint(
                fields=['agent_session_id'],
                condition=~models.Q(agent_session_id=''),
                name='uniq_task_run_agent_session',
            ),
        ]

    def __str__(self):
        return f'{self.task.name} [{self.status}] @ {self.triggered_at}'


class TaskResultNotifyConfig(models.Model):
    """自动化任务「结果推送」配置（独立于超时提醒 SessionNotifyConfig，一任务一行）。

    语义与超时提醒的「事件提醒」不同：本表在每次调度执行终态后，把该 run 最终一条
    Agent 文本以纯文本经 IM 机器人推送到所选目标；不复用 SessionNotifyConfig，
    避免污染其事件模型（on_success/on_timeout…）与运行期读取路径。

    结构对标 SessionNotifyConfig：标量/布尔摊平成列（可筛选/索引），仅变长目标列表
    用 JSON。渠道无关——`targets[].target_type` 为多态判别器，后续加邮箱等新渠道
    只需新增 target_type，无需迁移。

    `targets` 元素结构：
        {"target_type": "IM 群 | IM 用户",  # 后续可扩展 email 等
         "target_id": "<群号|邮箱>",
         "display_name": "<展示名>"}
    目标去重、上限、格式校验在 serializer 层完成。
    """
    task = models.OneToOneField(
        AutomatedTask, on_delete=models.CASCADE, related_name='result_notify_config')
    enabled = models.BooleanField(default=False)          # 结果推送总开关
    robot = models.CharField(max_length=128, default='')  # ''=默认 qa-agent；否则数字员工机器人标识
    targets = models.JSONField(default=list, blank=True)  # 通知目标列表
    at_all = models.BooleanField(default=False)           # @所有人（isAtAll），仅群聊生效
    at_uids = models.JSONField(default=list, blank=True)  # @指定人员/机器人（atUids，邮箱或 appId），仅群聊生效
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        db_table = 'agent_task_result_notify_config'

    def __str__(self):
        return f'TaskResultNotifyConfig(task#{self.task_id} enabled={self.enabled})'


class ExternalSessionReport(models.Model):
    """外部项目组上报的 session 统计数据"""
    session_id = models.CharField(max_length=128, unique=True, db_index=True)
    group_name = models.CharField(max_length=128, db_index=True)
    agent_name = models.CharField(max_length=128)
    user_email = models.CharField(max_length=255, blank=True, default='')
    status = models.CharField(max_length=16)
    dialogue_rounds = models.PositiveIntegerField(default=1)
    created_at = models.DateTimeField(db_index=True)
    reported_at = models.DateTimeField(auto_now=True)


class ConnectorCategory(models.Model):
    """连接器类别表"""
    name = models.CharField(max_length=64, unique=True)
    display_name = models.CharField(max_length=128)
    description = models.TextField(blank=True, default='')
    icon = models.CharField(max_length=512, blank=True, default='')
    sort_order = models.IntegerField(default=0)
    is_active = models.BooleanField(default=True)
    metadata = models.JSONField(blank=True, default=dict)
    created_at = models.DateTimeField(auto_now_add=True)
    example = models.TextField(blank=True, default="")

    class Meta:
        ordering = ['sort_order']

    def __str__(self):
        return self.display_name


class ConnectorEnabled(models.Model):
    """连接器启用情况表（区分项目组和个人）"""
    SCOPE_PROJECT = 'project'
    SCOPE_PRIVATE = 'private'
    SCOPE_CHOICES = [
        (SCOPE_PROJECT, '项目组'),
        (SCOPE_PRIVATE, '个人'),
    ]

    category = models.ForeignKey(ConnectorCategory, on_delete=models.CASCADE, related_name='enabled_records')
    scope = models.CharField(max_length=16, choices=SCOPE_CHOICES, db_index=True)
    group = models.ForeignKey(Group, on_delete=models.CASCADE, null=True, blank=True)
    user = models.ForeignKey(User, on_delete=models.CASCADE, null=True, blank=True)
    is_active = models.BooleanField(default=True)
    metadata = models.JSONField(blank=True, default=dict)
    created_at = models.DateTimeField(auto_now_add=True)
    created_by = models.ForeignKey(User, on_delete=models.SET_NULL, null=True, blank=True, related_name='created_connectors')


class SessionContextMessage(models.Model):
    """会话动态上下文消息"""
    STATUS_PENDING = 'pending'
    STATUS_CONSUMED = 'consumed'
    STATUS_CHOICES = [
        (STATUS_PENDING, '待消费'),
        (STATUS_CONSUMED, '已消费'),
    ]
    MESSAGE_TYPE_CHOICES = [
        ('text', '文本'),
        ('json', 'JSON'),
        ('event', '事件'),
    ]

    session_id = models.CharField(max_length=255, db_index=True)
    run_id = models.CharField(max_length=255, blank=True, default='')
    content = models.TextField()
    message_type = models.CharField(max_length=32, choices=MESSAGE_TYPE_CHOICES, default='text')
    status = models.CharField(max_length=16, choices=STATUS_CHOICES, default=STATUS_PENDING, db_index=True)
    created_by = models.ForeignKey(User, on_delete=models.SET_NULL, null=True, blank=True, related_name='+')
    created_at = models.DateTimeField(auto_now_add=True)
    updated_by = models.ForeignKey(User, on_delete=models.SET_NULL, null=True, blank=True, related_name='+')
    updated_at = models.DateTimeField(auto_now=True)
    consumed_at = models.DateTimeField(null=True, blank=True)
    consumed_by = models.JSONField(blank=True, default=list)
    deleted = models.BooleanField(default=False, db_index=True)


class DailySessionPeak(models.Model):
    """每日会话并发峰值（持久化存储，替代 Redis 过期 key）"""
    SCOPE_TYPE_CHOICES = [
        ('group', '项目组'),
        ('department', '二级部门'),
        ('platform', '平台'),
    ]

    date = models.DateField(db_index=True)
    scope_type = models.CharField(max_length=16, choices=SCOPE_TYPE_CHOICES, db_index=True)
    scope_name = models.CharField(max_length=128, db_index=True)
    peak_sessions = models.PositiveIntegerField(default=0)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        unique_together = ('date', 'scope_type', 'scope_name')
        indexes = [
            models.Index(fields=['scope_type', 'scope_name', 'date']),
        ]

    def __str__(self):
        return f'{self.date} {self.scope_type}:{self.scope_name} peak={self.peak_sessions}'


class DeviceSession(models.Model):
    """设备与 Session 占用关联"""
    serialno = models.CharField(max_length=255, db_index=True)
    session_id = models.CharField(max_length=255, db_index=True)
    created_at = models.DateTimeField(auto_now_add=True)


class WebhookRule(models.Model):
    SOURCE_TEMPLATE = 'template'
    SOURCE_CUSTOM_JSON = 'custom_json'
    SOURCE_TYPE_CHOICES = [
        (SOURCE_TEMPLATE, '预置模板'),
        (SOURCE_CUSTOM_JSON, '自定义 JSON'),
    ]

    name = models.CharField(max_length=50, db_index=True)
    source_type = models.CharField(max_length=16, choices=SOURCE_TYPE_CHOICES, default=SOURCE_TEMPLATE)
    source_template_key = models.CharField(max_length=64, blank=True, default='')
    sample_json = models.TextField(blank=True, default='')
    condition_tree = models.JSONField(default=dict)
    targets = models.JSONField(default=list)  # 数字员工目标
    expert_targets = models.JSONField(default=list, blank=True)  # 专家团目标
    enabled = models.BooleanField(default=True, db_index=True)
    group = models.ForeignKey(Group, on_delete=models.CASCADE, related_name='webhook_rules')
    creator = models.ForeignKey(User, on_delete=models.SET_NULL, null=True, blank=True, related_name='webhook_rules')
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)
    nature_rule = models.TextField(blank=True, default='')  # 自然语言分配规则
    

    class Meta:
        ordering = ['-id']
        # constraints = [
        #     models.UniqueConstraint(fields=['group', 'name'], name='unique_webhook_rule_name_per_group'),
        # ]

    def delete(self, using=None, keep_parents=False):
        """删除规则时级联清理其提醒模板配置（保留已产生的发送流水至过期）。"""
        rule_id = self.id
        SessionNotifyConfig.objects.filter(
            level=SessionNotifyConfig.LEVEL_TASK,
            task_type=TASK_TYPE_WEBHOOK, task_id=rule_id).delete()
        return super().delete(using=using, keep_parents=keep_parents)
    def __str__(self):
        return f"WebhookRule({self.name})"


class HitlTimeoutConfig(models.Model):
    """HITL 超时自动处理配置（按项目组粒度，一个项目可多条，按匹配规则命中）

    每条记录只允许配置选择题或填空题其中一种：
      - 选择题：match_option_values + default_option_values
      - 填空题：match_input_defaults（支持多个字段，如 {"field1": "val1", "field2": "val2"}）
    """
    group = models.ForeignKey(Group, on_delete=models.CASCADE, related_name='hitl_timeout_configs')
    enabled = models.BooleanField(default=True)
    timeout_hours = models.FloatField(default=2)
    title = models.CharField(max_length=255, blank=True, default='')
    # 选择题匹配：review.options/buttons 中存在任一 value 在此列表中 → 命中
    match_option_values = models.JSONField(blank=True, default=list)
    # 选择题默认值：超时后自动选中的 option value 列表
    default_option_values = models.JSONField(blank=True, default=list)
    # 填空题匹配+默认值：review.input_fields 中存在任一 field 在此 dict 的 key 中 → 命中
    # 超时后用 dict 的 value 作为自动填充值，格式: {"field_name": "default_value"}
    # 支持多个字段同时填写
    match_input_defaults = models.JSONField(blank=True, default=dict)
    match_users = models.JSONField(blank=True, default=list, help_text='仅对指定用户生效，空表示所有人')
    created_by = models.ForeignKey(User, on_delete=models.SET_NULL, null=True, blank=True)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)


class DigitalWorkerMonitorConfig(models.Model):
    """数字员工离线告警配置（一对一挂在 DigitalWorker）。

    channels 存储渠道列表，元素结构:
        {"channel_type": "IM 单聊 | IM 群 | webhook",
         "target": "<账号|群号|URL>",
         "enabled": True}
    """
    ALERT_TYPE_CHOICES = [
        ('offline', '离线'),
    ]

    # group = models.ForeignKey(Group, on_delete=models.CASCADE, related_name='digital_worker_monitor_configs')
    digital_worker = models.OneToOneField(
        DigitalWorker, on_delete=models.CASCADE, related_name='monitor_config')
    enabled = models.BooleanField(default=False, db_index=True)
    alert_type = models.CharField(max_length=16, choices=ALERT_TYPE_CHOICES, default='offline')
    cooldown_minutes = models.IntegerField(default=5, help_text='离线冷却期分钟数，0-1440')
    repeat_minutes = models.IntegerField(default=60, help_text='重复通知间隔分钟数：0/30/60/240/1440')
    channels = models.JSONField(default=list, blank=True)
    last_offline_at = models.DateTimeField(null=True, blank=True)
    last_alert_sent_at = models.DateTimeField(null=True, blank=True)
    updated_by = models.ForeignKey(
        User, on_delete=models.SET_NULL, null=True, blank=True,
        related_name='updated_dw_monitor_configs')
    updated_at = models.DateTimeField(auto_now=True)

    def __str__(self):
        return f"MonitorConfig({self.digital_worker_id})"


class DelegationAuditLog(models.Model):
    """组管理员「代发委托」触发审计日志。

    仅记录用委托 token 在 GenericAgnoTriggerView 发起代发的事件（含失败尝试），
    便于安全追溯"谁代谁发起"。签发环节不落库。
    """
    admin_username = models.CharField(max_length=64)  # 签发者/操作管理员
    target_username = models.CharField(max_length=64, blank=True, default='')  # 被代替人
    target_email = models.CharField(max_length=128, blank=True, default='')
    group_name = models.CharField(max_length=64, db_index=True)
    session_id = models.CharField(max_length=128, blank=True, default='', db_index=True)
    success = models.BooleanField(default=True)
    detail = models.TextField(blank=True, default='')  # 失败原因或补充信息
    created_at = models.DateTimeField(auto_now_add=True, db_index=True)

    class Meta:
        ordering = ['-created_at']

    def __str__(self):
        return f"Delegation({self.admin_username}->{self.target_username} {self.group_name})"

    @classmethod
    def record(cls, *, admin_username, group_name,
               target_username='', target_email='', session_id='',
               success=True, detail=''):
        """写入一条审计记录，永不抛异常（审计失败不阻断主流程）。"""
        try:
            cls.objects.create(
                admin_username=admin_username or '',
                group_name=group_name or '',
                target_username=target_username or '',
                target_email=target_email or '',
                session_id=session_id or '',
                success=success,
                detail=detail or '',
            )
        except Exception as e:
            import logging
            logging.getLogger(__name__).warning(
                f"[DelegationAudit] 审计写入失败: {e}")


# ═══ 自动化任务消息通知 & 单任务超时配置 ══════════════════════════════
# 两类无人值守任务共用一套「全局兜底 + 单任务覆盖」配置模型。task_type +
# task_id 为逻辑外键，指向 AutomatedTask（scheduled）或 WebhookRule
# （webhook_triggered）。详见 openspec/changes/add-task-timeout-notification。

# 任务类型判别（逻辑外键）
TASK_TYPE_SCHEDULED = 'scheduled'          # -> AutomatedTask
TASK_TYPE_WEBHOOK = 'webhook_triggered'    # -> WebhookRule
NOTIFY_TASK_TYPE_CHOICES = [
    (TASK_TYPE_SCHEDULED, '定时任务'),
    (TASK_TYPE_WEBHOOK, 'Webhook 触发任务'),
]

# 四类触发事件
NOTIFY_EVENT_CHOICES = [
    ('on_start', '任务开始'),
    ('on_success', '任务成功'),
    ('on_failure', '任务失败'),
    ('on_timeout', '任务超时'),
    ('on_hitl', '人工介入'),
]

# 通知目标类型（channels[].target_type）
NOTIFY_TARGET_IM_USER = 'im_user'
NOTIFY_TARGET_IM_GROUP = 'im_group'
NOTIFY_TARGET_WEBHOOK = 'webhook'
NOTIFY_TARGET_TASK_CREATOR = 'task_creator'
NOTIFY_TARGET_RELATED_PERSON = 'related_person'
NOTIFY_TARGET_TYPES = (
    NOTIFY_TARGET_IM_USER, NOTIFY_TARGET_IM_GROUP,
    NOTIFY_TARGET_WEBHOOK, NOTIFY_TARGET_TASK_CREATOR,
    NOTIFY_TARGET_RELATED_PERSON,
)


class SessionNotifyConfig(models.Model):
    """自动化任务消息提醒配置（单任务级 + 项目组全局级共用一张表）。

    level=task  行：按 (task_type, task_id) 唯一，`notify_mode` 三态生效。
    level=global 行：按 team_group 唯一，`enabled` 为全局总开关，并承载
                     `fallback_timeout_minutes` 全局超时兜底值。

    `channels` 内联通知目标，元素结构：
        {"target_type": "IM 用户 | IM 群 | webhook | task_creator | related_person",
         "target_id": "<账号|群号|URL|空>",
         "display_name": "<展示名>"}
    目标去重、上限 20、格式校验在 serializer 层完成（复用 channels 既有做法）。
    """
    LEVEL_TASK = 'task'
    LEVEL_GLOBAL = 'global'
    LEVEL_CHOICES = [
        (LEVEL_TASK, '单任务'),
        (LEVEL_GLOBAL, '项目组全局'),
    ]

    NOTIFY_MODE_OFF = 'off'
    NOTIFY_MODE_FOLLOW_GLOBAL = 'follow_global'
    NOTIFY_MODE_CUSTOM = 'custom'
    NOTIFY_MODE_CHOICES = [
        (NOTIFY_MODE_OFF, '不提醒'),
        (NOTIFY_MODE_FOLLOW_GLOBAL, '跟随全局'),
        (NOTIFY_MODE_CUSTOM, '自定义'),
    ]

    INPUT_SOURCE_MANUAL = 'manual'
    INPUT_SOURCE_PROMPT_PARAM = 'prompt_param'
    INPUT_SOURCE_AI = 'ai'
    INPUT_SOURCE_CHOICES = [
        (INPUT_SOURCE_MANUAL, '弹窗手动'),
        (INPUT_SOURCE_PROMPT_PARAM, '提示词参数'),
        (INPUT_SOURCE_AI, 'AI 推断'),
    ]

    level = models.CharField(max_length=8, choices=LEVEL_CHOICES, db_index=True)
    # --- level=task ---
    task_type = models.CharField(
        max_length=20, choices=NOTIFY_TASK_TYPE_CHOICES, blank=True, default='', db_index=True)
    task_id = models.PositiveIntegerField(null=True, blank=True, db_index=True)
    notify_mode = models.CharField(
        max_length=16, choices=NOTIFY_MODE_CHOICES, default=NOTIFY_MODE_FOLLOW_GLOBAL)
    # 单任务超时阈值（分钟），NULL=留空走全局兜底（level=task）/ 系统默认（level=global）
    timeout_minutes = models.PositiveIntegerField(null=True, blank=True)
    timeout_input_source = models.CharField(
        max_length=16, choices=INPUT_SOURCE_CHOICES, default=INPUT_SOURCE_MANUAL)
    # --- level=global ---
    team_group = models.ForeignKey(
        Group, on_delete=models.CASCADE, null=True, blank=True,
        related_name='session_notify_configs')
    enabled = models.BooleanField(default=False)  # 全局总开关
    # --- 共有 ---
    on_start = models.BooleanField(default=False)
    on_success = models.BooleanField(default=False)
    on_failure = models.BooleanField(default=False)
    on_timeout = models.BooleanField(default=False)
    on_hitl = models.BooleanField(default=False)  # 人工介入
    channels = models.JSONField(default=list, blank=True)
    created_by = models.ForeignKey(
        User, on_delete=models.SET_NULL, null=True, blank=True,
        related_name='created_session_notify_configs')
    updated_by = models.ForeignKey(
        User, on_delete=models.SET_NULL, null=True, blank=True,
        related_name='updated_session_notify_configs')
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        db_table = 'agent_session_notify_config'
        constraints = [
            models.UniqueConstraint(
                fields=['task_type', 'task_id'],
                condition=Q(level='task'),
                name='uniq_notify_config_per_task'),
            models.UniqueConstraint(
                fields=['team_group'],
                condition=Q(level='global'),
                name='uniq_notify_config_per_group'),
        ]

    def __str__(self):
        if self.level == self.LEVEL_GLOBAL:
            return f'SessionNotifyConfig(global, group={self.team_group_id}, enabled={self.enabled})'
        return f'SessionNotifyConfig({self.task_type}#{self.task_id}, {self.notify_mode})'


class SessionNotifyLog(models.Model):
    """提醒发送流水，每个通知目标一条。幂等键防扫描重跑/事件重放重复投递。"""
    STATUS_SUCCESS = 'success'
    STATUS_FAILED = 'failed'
    STATUS_CHOICES = [
        (STATUS_SUCCESS, '成功'),
        (STATUS_FAILED, '失败'),
    ]
    CONFIG_SOURCE_TASK = 'task'
    CONFIG_SOURCE_GLOBAL = 'global'
    CONFIG_SOURCE_CHOICES = [
        (CONFIG_SOURCE_TASK, '单任务'),
        (CONFIG_SOURCE_GLOBAL, '全局'),
    ]

    task_type = models.CharField(
        max_length=20, choices=NOTIFY_TASK_TYPE_CHOICES, db_index=True)
    task_id = models.PositiveIntegerField(db_index=True)
    # 冗余组归属（快照语义，流水按组筛选不依赖 task/execution 反查）
    group = models.ForeignKey(
        Group, on_delete=models.SET_NULL, null=True, blank=True,
        db_index=True, related_name='session_notify_logs')
    execution_id = models.CharField(max_length=128, db_index=True)  # 单次执行标识
    event_type = models.CharField(max_length=16, choices=NOTIFY_EVENT_CHOICES)
    target_type = models.CharField(max_length=16)
    # IM 用户/群目标存原值；webhook 存 URL 的 SHA-256 摘要
    target_key = models.CharField(max_length=128)
    target_display = models.CharField(max_length=512, blank=True, default='')  # 原文，供脱敏展示
    config_source = models.CharField(max_length=8, choices=CONFIG_SOURCE_CHOICES)
    status = models.CharField(max_length=8, choices=STATUS_CHOICES)
    error_message = models.TextField(blank=True, default='')
    sent_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = 'agent_session_notify_log'
        constraints = [
            models.UniqueConstraint(
                fields=['task_type', 'task_id', 'execution_id',
                        'event_type', 'target_type', 'target_key'],
                name='uniq_notify_log_idempotent'),
        ]
        indexes = [
            models.Index(fields=['task_type', 'task_id', 'sent_at'],
                         name='notify_log_task_sent_idx'),
        ]

    def __str__(self):
        return f'SessionNotifyLog({self.task_type}#{self.task_id} {self.event_type} {self.target_type} {self.status})'


class UserFeedback(models.Model):
    TYPE_BUG = 'bug'
    TYPE_SUGGESTION = 'suggestion'
    TYPE_OTHER = 'other'
    FEEDBACK_TYPE_CHOICES = [
        (TYPE_BUG, 'Bug'),
        (TYPE_SUGGESTION, '建议'),
        (TYPE_OTHER, '其他'),
    ]

    user = models.ForeignKey(
        User, on_delete=models.SET_NULL, null=True, blank=True,
        related_name='feedbacks')
    chat_session = models.ForeignKey(
        ChatSession, on_delete=models.SET_NULL, null=True, blank=True,
        related_name='feedbacks')
    session_id = models.CharField(max_length=255, blank=True, default='', db_index=True)
    group_name = models.CharField(max_length=64, blank=True, default='', db_index=True)
    feedback_type = models.CharField(
        max_length=20, choices=FEEDBACK_TYPE_CHOICES, db_index=True, default=TYPE_BUG, blank=True)
    content = models.TextField(blank=True, default='无')
    extra_data = models.JSONField(blank=True, default=dict)
    created_at = models.DateTimeField(auto_now_add=True, db_index=True)

    class Meta:
        ordering = ['-id']

    def __str__(self):
        return f'UserFeedback(user={self.user_id} type={self.feedback_type})'


class AsyncJob(models.Model):
    """数字员工异步任务。

    数字员工注册耗时任务后立即释放会话，任务由数字员工独立执行；
    终态后由 QA Agent 投递 mailbox 信封通知主 Agent，主 Agent 回源
    拉取结果并确认。``idempotency_key`` 防重复注册（返回已有 job）。
    """
    STATUS_REGISTERED = 'registered'
    STATUS_RUNNING = 'running'
    STATUS_SUCCEEDED = 'succeeded'
    STATUS_FAILED = 'failed'
    STATUS_CHOICES = [
        (STATUS_REGISTERED, '已注册'),
        (STATUS_RUNNING, '执行中'),
        (STATUS_SUCCEEDED, '成功'),
        (STATUS_FAILED, '失败'),
    ]
    # 合法状态迁移：registered→running→succeeded/failed（允许跳过 running）
    STATUS_TRANSITIONS = {
        STATUS_REGISTERED: {STATUS_RUNNING, STATUS_SUCCEEDED, STATUS_FAILED},
        STATUS_RUNNING: {STATUS_SUCCEEDED, STATUS_FAILED, STATUS_RUNNING},
        STATUS_SUCCEEDED: {STATUS_SUCCEEDED},
    }

    NOTIFY_PENDING = 'pending'
    NOTIFY_NOTIFIED = 'notified'
    NOTIFY_CONFIRMED = 'confirmed'
    NOTIFY_STATE_CHOICES = [
        (NOTIFY_PENDING, '待通知'),
        (NOTIFY_NOTIFIED, '已通知'),
        (NOTIFY_CONFIRMED, '已确认'),
    ]
    NOTIFY_STATE_TRANSITIONS = {
        NOTIFY_PENDING: {NOTIFY_NOTIFIED},
        NOTIFY_NOTIFIED: {NOTIFY_CONFIRMED},
    }

    job_id = models.UUIDField(primary_key=True, default=uuid.uuid4)
    session_id = models.CharField(max_length=255, db_index=True)
    group = models.ForeignKey(
        Group, on_delete=models.SET_NULL, null=True, blank=True,
        db_index=True, related_name='async_jobs')
    created_by = models.ForeignKey(
        User, on_delete=models.SET_NULL, null=True, blank=True,
        related_name='created_async_jobs')
    idempotency_key = models.CharField(max_length=255, unique=True)
    worker_name = models.CharField(max_length=255, blank=True, default='')
    description = models.TextField(blank=True, default='')
    # False 时仅上报进度，终态不投递 mailbox 通知主 Agent（结果不加入上下文）
    join_context = models.BooleanField(default=True, blank=True)
    status = models.CharField(
        max_length=16, choices=STATUS_CHOICES, default=STATUS_REGISTERED, db_index=True)
    progress = models.JSONField(null=True, blank=True)
    result_content = models.TextField(blank=True, default='')
    result_artifacts = models.JSONField(default=list, blank=True)
    result_version = models.IntegerField(default=0)
    notify_state = models.CharField(
        max_length=16, choices=NOTIFY_STATE_CHOICES, default=NOTIFY_PENDING, db_index=True)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        db_table = 'agent_async_job'
        ordering = ['-created_at']

    def __str__(self):
        return f'AsyncJob({self.job_id} {self.status} notify={self.notify_state})'

    def transition_status(self, new_status: str):
        """校验并迁移任务状态，非法迁移抛 ValueError。"""
        allowed = self.STATUS_TRANSITIONS.get(self.status, set())
        if new_status not in allowed:
            raise ValueError(f'非法状态迁移: {self.status} -> {new_status}')
        self.status = new_status

    def transition_notify_state(self, new_state: str):
        """校验并迁移通知状态，非法迁移抛 ValueError。"""
        allowed = self.NOTIFY_STATE_TRANSITIONS.get(self.notify_state, set())
        if new_state not in allowed:
            raise ValueError(f'非法通知状态迁移: {self.notify_state} -> {new_state}')
        self.notify_state = new_state
