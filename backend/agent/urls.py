from django.urls import path
from agent.all_views import session_views
from agent.all_views import s3_views
from agent.all_views import agno_trigger_views
from agent.all_views.external_session import ExternalSessionReportView
from agent.all_views.stastics.stastics_views import DashboardOverviewView, ProjectUsageView
from agent.all_views.stastics.agent_usage_views import AgentUsageView
from agent.all_views.test_agent_views import TestAgentExecutionViewSet
from agent.all_views.connector_views import ConnectorCategoryViewSet, ConnectorEnabledViewSet
from agent.all_views.context_message_views import SessionContextMessageViewSet
from agent.all_views.webhook_views import WebhookRuleViewSet, WebhookIngestView, webhook_rule_page
from agent.all_views.notify_config_views import (
    GlobalNotifyConfigView, TaskNotifyLogView,
)
from agent.all_views import dw_views
from agent.all_views.checkpoint_views import CheckpointListView, CheckpointContinueView
from agent.all_views.session_report_views import SessionReportViewSet, SessionReportResultViewSet
from agent.all_views.user_feedback_views import UserFeedbackViewSet
from agent.all_views.async_job_views import AsyncJobViewSet
from agent.all_views.expert_team_views import ExpertTeamViewSet
from agent.all_views.new_run_notify_views import NewRunNotifyView
from rest_framework.routers import DefaultRouter

router = DefaultRouter(trailing_slash=False)
router.register(r'chat-session', session_views.ChatSessionViewSet, basename='chat-session')
router.register(r'skills-enabled', session_views.SkillEnabledViewSet, basename='skill-enabled')
router.register(r'docsets-enabled', session_views.DocsetEnabledViewSet, basename='docset-enabled')
# router.register(r'task-log', views.TaskLogViewSet, basename='task-log')
router.register(r'task-info', session_views.TaskInfoViewSet, basename='task-info')
router.register(r'session-attachment', session_views.SessionAttachmentViewSet, basename='session-attachment')
router.register(r'session-function', session_views.SessionFunctionViewSet, basename='session-function')
router.register(r'session-report', SessionReportViewSet, basename='session-report')
router.register(r'session-report-result', SessionReportResultViewSet, basename='session-report-result')
router.register(r'dw-category', dw_views.DigitalWorkerCategoryViewSet, basename='digital-worker-category')
router.register(r'digital-worker', dw_views.DigitalWorkerViewSet, basename='digital-worker')
# router.register(r'session-dw', dw_views.SessionDigitalWorkerViewSet, basename='session-digital-worker')
router.register(r'automated-tasks', session_views.AutomatedTaskViewSet, basename='automated-task')
router.register(r'automated-tasks-api', session_views.AutomatedTaskViewSetForAgent, basename='automated-task-api')
router.register(r'shared-toekn', session_views.ShareTokenViewSet, basename='shared-token')
router.register(r'test-agent-execution', TestAgentExecutionViewSet, basename='test-agent-execution')
router.register(r'connector-category', ConnectorCategoryViewSet, basename='connector-category')
router.register(r'connector-enabled', ConnectorEnabledViewSet, basename='connector-enabled')
router.register(r'context-messages', SessionContextMessageViewSet, basename='context-message')
router.register(r'hitl-timeout-config', session_views.HitlTimeoutConfigViewSet, basename='hitl-timeout-config')
router.register(r'webhook-rules', WebhookRuleViewSet, basename='webhook-rule')
router.register(r'dw-monitor', dw_views.DWMonitorViewSet, basename='dw-monitor')
router.register(r'jwt/keys', session_views.SigningKeyViewSet, basename='signing-key')
router.register(r'user-feedback', UserFeedbackViewSet, basename='user-feedback')
router.register(r'async-jobs', AsyncJobViewSet, basename='async-jobs')
router.register(r'expert-teams', ExpertTeamViewSet, basename='expert-team')

urlpatterns = router.urls + [
    # OBS Stream
    # path('stream/', views.stream_player, name='stream-player'),
    # path('stream/live.flv', views.stream_flv, name='stream-flv'),
    # path('stream/status', views.stream_status, name='stream-status'),
    # Agno HTTP API Trigger
    path('bug-agent/trigger', agno_trigger_views.BugAgentAgnoTriggerView.as_view(), name='bug-agent-trigger'),
    # Generic Agno HTTP API Trigger
    path('trigger', agno_trigger_views.GenericAgnoTriggerView.as_view(), name='generic-trigger'),
    # 组管理员代发：签发委托 JWT（仅 GenericAgnoTriggerView 消费）
    path('trigger/delegation-token', agno_trigger_views.DelegationTokenView.as_view(), name='delegation-token'),
    # Generic Trigger SSE 断线重连（stream=True 断开后 resume）
    path('trigger/resume', agno_trigger_views.GenericAgnoResumeView.as_view(), name='generic-trigger-resume'),
    path('trigger/cancel', agno_trigger_views.GenericAgnoCancelView.as_view(), name='generic-trigger-cancel'),
    # Session Data API
    path('session/data', session_views.SessionDataView.as_view(), name='session-data'),
    # 批量获取项目组私钥（仅集群内部，供编排 agent 使用）
    # path('digital-worker/private-keys', dw_views.GroupPrivateKeysView.as_view(), name='group-private-keys'),
    # S3 File Browser
    path('s3-browser', s3_views.s3_file_browser_page, name='s3-browser-page'),
    path('s3-browser/tree', s3_views.S3BrowserTreeView.as_view(), name='s3-browser-tree'),
    path('s3-browser/file', s3_views.S3BrowserFileView.as_view(), name='s3-browser-file'),
    path('s3-browser/upload', s3_views.S3BrowserUploadView.as_view(), name='s3-browser-upload'),
    path('s3-browser/mkdir', s3_views.S3BrowserMkdirView.as_view(), name='s3-browser-mkdir'),
    path('s3-browser/delete', s3_views.S3BrowserDeleteView.as_view(), name='s3-browser-delete'),
    path('s3-browser/move-to-group', s3_views.S3BrowserMoveToGroupView.as_view(), name='s3-browser-move-to-group'),
    path('s3-browser/download', s3_views.S3BrowserDownloadView.as_view(), name='s3-browser-download'),
    path('s3-browser/personal-kb/collect', s3_views.S3PersonalKBCollectView.as_view(), name='s3-browser-personal-kb-collect'),
    # knowledge base management
    path('kb/upload', s3_views.S3BrowserUploadView.as_view(), name='kb-upload'),
    # Knowledge Manage Workflow Trigger (HTTP SSE / JSON)
    path('kb/search', agno_trigger_views.KnowledgeWorkflowTriggerView.as_view(), name='knowledge-workflow-trigger'),
    # Digital Worker Test Page
    path('test-dw', dw_views.test_digital_worker_page, name='test-digital-worker'),
    path('skill-digital-worker/callback', dw_views.SkillDigitalWorkerCallbackView.as_view(), name='skill-digital-worker-callback'),
    # 自动化任务列表页
    path('automated-tasks-page', session_views.automated_task_list_page, name='automated-task-list-page'),
    # group digital worker list page
    path('group/digital-worker', dw_views.GroupDigitalWorkerViewSet.as_view({'get': 'list'}), name='group-digital-worker'),
    # Orchestration Agent lightweight digital worker list
    path('orchestration/digital-worker', dw_views.OrchestrationDigitalWorkerViewSet.as_view({'get': 'list'}), name='orchestration-digital-worker'),
    # Token Usage Report (第三方 Agent 上报)
    path('external/session', ExternalSessionReportView.as_view(), name='token-usage-report'),
    # Dashboard Overview (数据统计看板 - 总览)
    path('stats/overview', DashboardOverviewView.as_view(), name='stats-overview'),
    # Project Usage (数据统计看板 - 项目组使用情况)
    path('stats/project-usage', ProjectUsageView.as_view(), name='stats-project-usage'),
    # Agent Usage (数据统计看板 - Agent 使用情况)
    path('stats/agent-usage', AgentUsageView.as_view(), name='stats-agent-usage'),
    # HITL 超时配置管理页面
    path('hitl-timeout-config-page', session_views.hitl_timeout_config_page, name='hitl-timeout-config-page'),
    # 主 agent 新一轮对话通知：resume SSE 并 relay 给前端 WebSocket
    path('session/new-run', NewRunNotifyView.as_view(), name='new-run-notify'),
    # Webhook event ingest (external systems call this)
    path('webhook/<str:group_name>/<str:source>/<str:token>', WebhookIngestView.as_view(), name='webhook-ingest'),
    # Webhook 规则配置管理页面
    path('webhook-rule-page', webhook_rule_page, name='webhook-rule-page'),
    # 自动化任务消息提醒 & 超时配置
    path('notify-config/global', GlobalNotifyConfigView.as_view(), name='notify-config-global'),
    path('notify-config/logs',
         TaskNotifyLogView.as_view(), name='notify-config-logs'),
    # Checkpoint 列表
    path('session/checkpoints', CheckpointListView.as_view(), name='checkpoint-list'),
    # Checkpoint 继续运行（SSE 流式）
    path('session/checkpoints/continue', CheckpointContinueView.as_view(), name='checkpoint-continue'),
]