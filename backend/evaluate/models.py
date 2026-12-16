from django.db import models
from django.contrib.auth.models import User

from agent.models import DigitalWorker


class EvalTemplate(models.Model):
    TYPE_CHOICES = [
        ('platform', '平台模板'),
        ('mine', '我的模板'),
        ('agent', 'agent 智能生成草稿'),
    ]
    type = models.CharField(max_length=16, choices=TYPE_CHOICES, db_index=True, blank=True, default='mine')
    name = models.CharField(max_length=128)
    desc = models.TextField(blank=True, default='', help_text='模板描述')
    items = models.JSONField(default=list, blank=True, help_text='[{name, weight, rules: [str]}]')
    created_by = models.ForeignKey(
        User, on_delete=models.SET_NULL, null=True, blank=True,
        related_name='eval_templates')
    session_id = models.CharField(
        max_length=128, blank=True, default='', db_index=True,
        help_text='type=agent 时关联的会话 ID')
    digital_worker_name = models.CharField(
        max_length=128, blank=True, default='', db_index=True,
        help_text='type=agent 时关联的数字员工 name')
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ['-created_at']
        constraints = [
            models.UniqueConstraint(
                fields=['name'], condition=models.Q(type='platform'),
                name='uniq_eval_template_platform_name'),
            models.UniqueConstraint(
                fields=['created_by', 'name'], condition=models.Q(type='mine'),
                name='uniq_eval_template_mine_owner_name'),
        ]

    def __str__(self):
        return f'{self.type}:{self.name}'


class DigitalWorkerEvalConfig(models.Model):
    worker = models.OneToOneField(
        DigitalWorker, on_delete=models.CASCADE, related_name='eval_config')
    config_snapshot = models.JSONField(
        default=list, blank=True, help_text='[{name, weight, rules: [str]}] 快照')
    template = models.ForeignKey(EvalTemplate, on_delete=models.SET_NULL, null=True, blank=True)
    langfuse_public_key = models.CharField(
        max_length=256, blank=True, default='',
        help_text='Langfuse Public Key，用于拉取该员工 trace')
    langfuse_secret_key_encrypted = models.TextField(
        blank=True, default='',
        help_text='Langfuse Secret Key（Fernet 加密存储），用于拉取该员工 trace')
    updated_at = models.DateTimeField(auto_now=True)
    updated_by = models.ForeignKey(
        User, on_delete=models.SET_NULL, null=True, blank=True,
        related_name='updated_eval_configs')

    def __str__(self):
        return f'EvalConfig(worker={self.worker_id})'


class EvalConfigChangeLog(models.Model):
    worker = models.ForeignKey(
        DigitalWorker, on_delete=models.CASCADE, related_name='eval_change_logs')
    operator = models.ForeignKey(
        User, on_delete=models.SET_NULL, null=True, blank=True,
        related_name='operated_eval_changes')
    before_snapshot = models.JSONField(default=list, blank=True)
    after_snapshot = models.JSONField(default=list, blank=True)
    operated_at = models.DateTimeField(auto_now_add=True, db_index=True)

    class Meta:
        ordering = ['-operated_at']

    def __str__(self):
        return f'ChangeLog(worker={self.worker_id}, at={self.operated_at})'


class EvalOptimizationReport(models.Model):
    STATUS_CHOICES = [
        ('pending', '评测中'),
        ('ok', '成功'),
        ('failed', '失败'),
    ]
    PERIOD_TYPE_CHOICES = [
        ('week', '周报告'),
        ('month', '月报告'),
        ('day', '日报告'),
    ]
    worker = models.ForeignKey(
        DigitalWorker, on_delete=models.CASCADE, related_name='eval_reports')
    period_type = models.CharField(
        max_length=8, choices=PERIOD_TYPE_CHOICES, default='week', db_index=True)
    period_key = models.IntegerField(
        db_index=True, help_text='week 时为 week_index；month 时为 YYYYMM')
    report_html = models.TextField(blank=True, default='')
    score = models.FloatField(
        null=True, blank=True, db_index=True,
        help_text='该周期总分，供数字员工列表趋势直接读取')
    report_data = models.JSONField(
        default=dict, blank=True,
        help_text='结构化结果，如 {total_score, item_scores: [{name, weight, score}]}')
    status = models.CharField(max_length=16, choices=STATUS_CHOICES, default='ok')
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)
    period_start = models.DateTimeField(null=True, blank=True, db_index=True)
    period_end = models.DateTimeField(null=True, blank=True, db_index=True)

    class Meta:
        ordering = ['-period_key']
        constraints = [
            models.UniqueConstraint(
                fields=['worker', 'period_type', 'period_key'],
                name='uniq_eval_report_worker_period'),
        ]

    def __str__(self):
        return f'Report(worker={self.worker_id}, {self.period_type}={self.period_key}, {self.status})'


class L3InvocationRecord(models.Model):
    TYPE_CHOICES = [
        ('internal', '平台内部'),
        ('external', '外部上报'),
        ('agent', 'Agent上报'),
    ]
    STAGE_CHOICES = [
        ('doc_analysis', '文档分析'),
        ('case_generation', '用例生成'),
        ('test_execution', '测试执行'),
        ('result_judgment', '结果判定'),
    ]
    TRIGGER_TYPE_CHOICES = [
        ('auto', '自动触发'),
        ('manual', '人工启动'),
    ]
    redmine_id = models.CharField(max_length=64, db_index=True, help_text='redmine需求单号')
    redmine_url = models.CharField(max_length=512, blank=True, default='', help_text='需求单链接')
    redmine_title = models.CharField(max_length=256, blank=True, default='', help_text='需求单标题')
    type = models.CharField(max_length=16, choices=TYPE_CHOICES, db_index=True, help_text='来源类型')
    group_name = models.CharField(max_length=64, blank=True, default='', db_index=True, help_text='项目组名称')
    pipeline_name = models.CharField(max_length=128, blank=True, default='', db_index=True, help_text='管线名称')
    related_user = models.JSONField(default=list, blank=True, help_text='关联人 [{email, name}]')
    stage = models.CharField(max_length=20, choices=STAGE_CHOICES, db_index=True, help_text='环节')
    session_id = models.CharField(max_length=128, db_index=True, help_text='调用 session 标识')
    session_link = models.CharField(max_length=512, blank=True, default='', help_text='会话链接，供前端跳转到外部平台 session')
    invoke_time = models.DateTimeField(db_index=True, help_text='调用时间')
    trigger_type = models.CharField(max_length=10, choices=TRIGGER_TYPE_CHOICES, help_text='触发类型')
    trigger_event = models.CharField(max_length=64, blank=True, default='', help_text='触发事件（auto 时必填）')
    trigger_source_ref = models.CharField(max_length=512, blank=True, default='', help_text='触发源证据指针（auto 时必填）')
    agent_name = models.JSONField(default=list, blank=True, help_text='执行 Agent 名称列表')
    output_count = models.IntegerField(default=0, help_text='产出次数')
    interaction_rounds = models.IntegerField(default=1, help_text='session 内交互轮次')
    # 去 qa_studio 取执行率
    execution_ratio = models.FloatField(null=True, blank=True, help_text='执行率（执行用例数 / 生成用例数）')
    qastudio_requested = models.BooleanField(default=False, blank=True, help_text='是否已请求过 qastudio 接口')
    qastudio_response = models.JSONField(default=dict, blank=True, help_text='qastudio 接口返回结果')
    
    artifact_ref = models.JSONField(default=list, blank=True, help_text='产出工件指针列表')
    consumed_upstream = models.BooleanField(default=False, help_text='是否使用了上层产物')
    consumed_artifact_ref = models.JSONField(default=list, blank=True, help_text='使用的上层产物列表')
    duration_ms = models.IntegerField(null=True, blank=True, help_text='session 时长（ms）')
    platform = models.CharField(max_length=32, blank=True, default='', db_index=True, help_text='上报平台标识')
    reported_by = models.ForeignKey(
        User, on_delete=models.SET_NULL, null=True, blank=True,
        related_name='l3_invocation_records')
    created_at = models.DateTimeField(auto_now_add=True)
    reported_at = models.DateTimeField(null=True, blank=True, db_index=True, help_text='记录上报时间')
    updated_at = models.DateTimeField(auto_now=True, help_text='记录最后修改时间')
    # redmine信息
    version = models.CharField(max_length=128, blank=True, default='', help_text='版本')
    version_id = models.CharField(max_length=64, blank=True, default='', db_index=True, help_text='版本ID')
    root_id = models.CharField(max_length=64, blank=True, default='', db_index=True, help_text='总单ID')
    redmine_status = models.CharField(max_length=16, blank=True, default='', db_index=True, help_text='执行状态：success / failed / timeout / canceled')
    redmine_is_closed = models.BooleanField(default=False, db_index=True, help_text='redmine是否已关闭', blank=True)
    redmine_closed_on = models.DateTimeField(null=True, blank=True, db_index=True, help_text='redmine关闭时间')
    redmine_status_synced = models.BooleanField(default=False, db_index=True, help_text='是否已同步过redmine关单状态', blank=True)

    class Meta:
        ordering = ['-invoke_time']
        constraints = [
            models.UniqueConstraint(
                fields=['redmine_id', 'group_name', 'stage', 'session_id'],
                name='uniq_l3_invocation_redmine_group_stage'),
        ]

    def __str__(self):
        return f'L3Invocation({self.redmine_id}, {self.stage}, {self.session_id})'


class L3JudgmentResult(models.Model):
    redmine_id = models.CharField(max_length=64, db_index=True, help_text='redmine需求单号')
    redmine_url = models.CharField(max_length=512, blank=True, default='', help_text='需求单链接')
    redmine_title = models.CharField(max_length=256, blank=True, default='', help_text='需求单标题')
    group_name = models.CharField(max_length=64, blank=True, default='', db_index=True, help_text='项目组名称')
    pipeline_name = models.CharField(max_length=128, blank=True, default='', db_index=True, help_text='管线名称')
    related_user = models.JSONField(default=list, blank=True, help_text='关联人 [{email, name}]')
    stage_results = models.JSONField(
        default=dict, blank=True,
        help_text='各环节判定 {stage: {level, agent_name, output_count, execution_ratio, signal_1, signal_2, signal_3}}')
    reason = models.JSONField(
        default=dict, blank=True,
        help_text='判定理由 {condition_1: {met, execution_ratio, detail}, condition_2: {met, stages, detail}, summary}')
    is_agent_led = models.BooleanField(default=False, db_index=True, help_text='该需求是否 Agent 主导')
    last_invocation_at = models.DateTimeField(null=True, blank=True, help_text='该单最新调用记录的 invoke_time')
    last_updated_at = models.DateTimeField(null=True, blank=True, help_text='该单最新上报的 updated_at')
    computed_at = models.DateTimeField(auto_now=True, help_text='判定计算时间')
    version = models.CharField(max_length=128, blank=True, default='', help_text='版本')
    version_id = models.CharField(max_length=64, blank=True, default='', db_index=True, help_text='版本ID')
    root_id = models.CharField(max_length=64, blank=True, default='', db_index=True, help_text='总单ID')
    redmine_status = models.CharField(max_length=32, blank=True, default='', db_index=True, help_text='redmine状态')
    redmine_is_closed = models.BooleanField(default=False, db_index=True, help_text='redmine是否已关闭')
    redmine_closed_on = models.DateTimeField(null=True, blank=True, db_index=True, help_text='redmine关闭时间')
    visible = models.BooleanField(default=True, db_index=True, help_text='是否在看板中可见', blank=True)
    visible_on_report = models.BooleanField(default=False, help_text='再次上报后是否恢复看板显示')
    hidden_at = models.DateTimeField(null=True, blank=True, help_text='最近隐藏时间')
    updated_by = models.CharField(max_length=128, blank=True, default='', help_text='最后修改人')

    class Meta:
        ordering = ['-id']
        constraints = [
            models.UniqueConstraint(
                fields=['redmine_id', 'group_name'],
                name='uniq_l3_judgment_redmine_group'),
        ]

    def __str__(self):
        return f'L3Judgment({self.redmine_id}, led={self.is_agent_led})'


class L3DataDeleteLog(models.Model):
    group_name = models.CharField(max_length=64, blank=True, default='', db_index=True, help_text='项目组名称')
    redmine_ids = models.JSONField(default=list, blank=True, help_text='操作涉及的redmine需求单号')
    action = models.CharField(max_length=16, default='hide', db_index=True, help_text='操作类型：hide 隐藏 / restore 恢复')
    visible_on_report = models.BooleanField(null=True, blank=True, help_text='再次上报后是否恢复显示，历史日志未知')
    clear_records = models.BooleanField(null=True, blank=True, help_text='是否清除调用记录，历史日志未知')
    payload = models.JSONField(default=dict, blank=True, help_text='原始请求体')
    query_params = models.JSONField(default=dict, blank=True, help_text='原始查询参数')
    deleted_by = models.ForeignKey(
        User, on_delete=models.SET_NULL, null=True, blank=True,
        related_name='l3_data_delete_logs')
    deleted_by_username = models.CharField(max_length=128, blank=True, default='', help_text='删除人')
    deleted_at = models.DateTimeField(auto_now_add=True, db_index=True, help_text='删除时间')

    def __str__(self):
        return f'L3DataDeleteLog({self.group_name}, {self.redmine_ids})'


class L3GroupPipeline(models.Model):
    group_name = models.CharField(max_length=64, db_index=True, help_text='项目组名称')
    pipeline_name = models.CharField(max_length=128, help_text='管线名称')
    pipeline_key = models.IntegerField(help_text='Redmine 自定义字段 key，如 2006')
    period = models.CharField(max_length=16, default='0', db_index=True, help_text='统计周期：YYYYMM 单月 或 YYYYMM-YYYYMM 范围，0 表示历史总量')
    issue_count = models.IntegerField(default=0, help_text='该月关联总单数量')
    issue_ids = models.JSONField(default=list, blank=True, help_text='统计期内的redmine issue id 列表')
    reported_issue_ids = models.JSONField(default=list, blank=True, help_text='用户原始上报 issue id 列表')
    source = models.CharField(max_length=32, default='redmine', db_index=True, help_text='数据来源：redmine / feishu / user_uploaded')
    synced_at = models.DateTimeField(auto_now=True, help_text='最后同步时间')
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(
                fields=['group_name', 'pipeline_name', 'period'],
                name='uniq_l3_group_pipeline'),
        ]

    def __str__(self):
        return f'L3GroupPipeline({self.group_name}, {self.pipeline_name}, {self.period})'


class L3MonthlyRequirementTotal(models.Model):
    group_name = models.CharField(max_length=64, db_index=True)
    period = models.CharField(max_length=6, db_index=True)
    total_count = models.PositiveIntegerField(default=0)
    source = models.CharField(
        max_length=16, blank=True, default='',
        choices=[('', '未知'), ('qdc', 'QDC'), ('redmine', 'Redmine'), ('feishu', '飞书')],
        help_text='月度总量同步来源')
    synced_at = models.DateTimeField(auto_now=True)
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(
                fields=['group_name', 'period'], name='uniq_l3_monthly_requirement'),
        ]


class L3PipelineIssueDetail(models.Model):
    pipeline_name = models.CharField(max_length=128, blank=True, default='')
    group_name = models.CharField(max_length=64, db_index=True, help_text='项目组名称')
    redmine_id = models.CharField(max_length=64, db_index=True, help_text='redmine需求单号')
    title = models.CharField(max_length=256, blank=True, default='', help_text='需求单标题')
    version_id = models.CharField(max_length=64, blank=True, default='', db_index=True, help_text='版本ID')
    version_name = models.CharField(max_length=128, blank=True, default='', help_text='版本名称')
    cf_19 = models.JSONField(default=list, blank=True, help_text='关联人 [{mail, name}]')
    status = models.CharField(max_length=32, blank=True, default='', db_index=True, help_text='redmine状态')
    is_closed = models.BooleanField(default=False, db_index=True, help_text='redmine是否已关闭')
    closed_on = models.DateTimeField(null=True, blank=True, db_index=True, help_text='redmine关闭时间')
    synced_at = models.DateTimeField(auto_now=True, help_text='最后同步时间')

    class Meta:
        constraints = [
            models.UniqueConstraint(
                fields=['group_name', 'redmine_id'],
                name='uniq_pipeline_issue_detail_group_redmine'),
        ]

    def __str__(self):
        return f'L3PipelineIssueDetail({self.group_name}, {self.redmine_id})'


class L3CertifiedPipeline(models.Model):
    department = models.CharField(max_length=64, db_index=True, help_text='二级部门')
    project_name = models.CharField(max_length=128, db_index=True, help_text='项目')
    group_name = models.CharField(max_length=64, blank=True, default='', db_index=True, help_text='项目代号')
    pipeline_name = models.CharField(max_length=128, db_index=True, help_text='管线')
    pipeline_definition = models.TextField(blank=True, default='', help_text='管线定义')
    owner = models.CharField(max_length=256, blank=True, default='', help_text='负责人')
    core_stages = models.CharField(max_length=256, blank=True, default='', help_text='核心环节，原文存储')
    cert_no = models.CharField(max_length=64, unique=True, help_text='认证编号')
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ['-id']

    def __str__(self):
        return f'L3CertifiedPipeline({self.cert_no}, {self.pipeline_name})'
