from django.apps import apps
from django.conf import settings
from django.urls import include, path
from api import views
from api.views import UserSettingsView
from api.platforms.consul import ConsulWatchServiceHealthView
# 通用 HTTP 作答入口归核心，URL 与认证不变。
from agent.all_views.hitl_http_views import HitlEventCallbackView
 
from rest_framework.routers import DefaultRouter

from api.platforms.skills import SkillsListView, SkillsDetailView, SkillsBatchDetailView, SkillsDownloadView, CollectionsListView, CollectionsDetailView, CollectionSkillsView, CollectionDownloadView
router = DefaultRouter(trailing_slash=False)
router.register(r'group', views.GroupViewSet, basename='group')
router.register(r'group-user', views.GroupUserViewSet, basename='group-user')
router.register(r'user', views.UserViewSet, basename='user')
router.register(r'token', views.TokenViewSet, basename='token')
router.register(r'admin-user', views.AdminUserViewSet, basename='admin-user')
router.register(r'llm-models', views.LLMModelViewSet, basename='llm-models')
router.register(r'redmine', views.RedmineViewSet, basename='redmine')
router.register(r'release-notes', views.ReleaseNoteViewSet, basename='release-notes')
router.register(r'user-manage', views.AllUserViewSet, basename='user-manage')
router.register(r'department', views.DepartmentAdminViewSet, basename='department')
router.register(r'model-pricing', views.ModelPricingViewSet, basename='model-pricing')
router.register(r'group-settings', views.GroupSettingsViewSet, basename='group-settings')
router.register(r'web-plugins', views.WebPluginViewSet, basename='web-plugins')
router.register(r'user-preferences', views.UserPreferenceViewSet, basename='user-preferences')

urlpatterns = router.urls + [
    path('skills', SkillsListView.as_view(), name='skills-list'),
    path('skills/batch-detail', SkillsBatchDetailView.as_view(), name='skills-batch-detail'),
    # skill_id 可能带 namespace（如 global/zero-slop），必须用 <path:>；
    # download 放在 detail 之前，否则会被 <path:skill_id> 整体吞掉。
    path('skills/<path:skill_id>/download', SkillsDownloadView.as_view(), name='skills-download'),
    path('skills/<path:skill_id>', SkillsDetailView.as_view(), name='skills-detail'),
    path('collections', CollectionsListView.as_view(), name='collections-list'),
    path('collections/<str:collection_id>', CollectionsDetailView.as_view(), name='collections-detail'),
    path('collections/<str:collection_id>/skills', CollectionSkillsView.as_view(), name='collection-skills'),
    path('collections/<str:collection_id>/download', CollectionDownloadView.as_view(), name='collection-download'),
    path('test-chat-run', views.test_chat_run, name='test-chat-run'),
    path('test-chat-sse', views.test_chat_sse, name='test-chat-sse'),
    path('test-user-preferences', views.test_user_preferences, name='test-user-preferences'),
    path('file-token', views.FileTokenViewSet.as_view(), name='file-token'),
    path('file-url', views.FileUrlViewSet.as_view(), name='file-url'),
    path('jwt/token', views.JWTTokenView.as_view(), name='jwt-token'),
    path('jwt/public-key', views.JWTPublicKeyView.as_view(), name='jwt-public-key'),
    # Consul Watch HTTP Handler 回调
    path('consul/watch/service-health', ConsulWatchServiceHealthView.as_view(), name='consul-watch-service-health'),
    path('user-settings', UserSettingsView.as_view(), name='user-settings'),
    # HTTP API 接收用户处理的 HITL 事件
    path('hitl/callback', HitlEventCallbackView.as_view(), name='hitl-event-callback'),
    path('inactive-users', views.InactiveUsersView.as_view(), name='inactive-users'),
    path('access-token/validity', views.AccessTokenValidityView.as_view(), name='access-token-validity'),
    path('external/qdc/push_product_list', views.QdcPushView.as_view(), name='qdc-push'),
    # 历史案例库（模块前缀同 bm/ dk/ agent/；无尾斜杠）
    # /api/incident/cases* 、/api/incident/drafts*
    path('incident/', include(('incident_cases.urls', 'incident_cases'))),
]

if getattr(settings, 'INTERNAL', False):
    from api.platforms.internals.bm import BmDocsetsView, BmChatView, BmSpacesView
    from api.platforms.internals.airtest_agent import GroupClientsIdleViewSet
    from api.platforms.internals.aidata import AidataProxyView
    from api.platforms.internals import devicekeeper as dkviews

    urlpatterns += [
        path('bm/docsets', BmDocsetsView.as_view(), name='bm-docsets'),
        path('bm/chat', BmChatView.as_view(), name='bm-chat'),
        path('bm/spaces', BmSpacesView.as_view(), name='bm-spaces'),
        path('test-bm-chat', views.test_bm_chat, name='test-bm-chat'),
        path('test-agent/clients-idle', GroupClientsIdleViewSet.as_view(), name='test-agent-clients-idle'),
        path('aidata/<path:path>', AidataProxyView.as_view(), name='aidata-proxy'),
        path('dk/mobile_devices', dkviews.DeviceKeeperDevicesView.as_view(), name='devicekeeper-devices'),
        path('dk/pc_devices', dkviews.DeviceKeeperPCDevicesView.as_view(), name='devicekeeper-control'),
        path('dk/device-report', dkviews.DeviceReportView.as_view(), name='device-report'),
    ]

if apps.is_installed('memory'):
    from agent.all_views.memory_provisioning_views import (
        MemoryProvisionPrepareView, MemoryProvisionRenewView,
        MemoryProvisionReportView,
    )
    from agent.all_views.memory_feedback_views import (
        MemoryFeedbackDeliveryView,
        MemoryFeedbackRegisterView,
        MemoryFeedbackReportView,
        MemoryFeedbackScopeDetailsView,
    )

    urlpatterns += [
        # 路径与 `_memory` 信封里的 fetch_path 保持一致。
        path('agent/memory/provisioning/prepare',
             MemoryProvisionPrepareView.as_view(), name='memory-provision-prepare'),
        path('agent/memory/provisioning/renew',
             MemoryProvisionRenewView.as_view(), name='memory-provision-renew'),
        path('agent/memory/provisioning/report',
             MemoryProvisionReportView.as_view(), name='memory-provision-report'),
        path('agent/memory/feedback/scopes/<uuid:scope_id>/details',
             MemoryFeedbackScopeDetailsView.as_view(),
             name='memory-feedback-scope-details'),
        # 服务间反馈端点：身份走专用 header，不用用户 Token。
        path('agent/memory/feedback/register',
             MemoryFeedbackRegisterView.as_view(), name='memory-feedback-register'),
        path('agent/memory/feedback/delivery',
             MemoryFeedbackDeliveryView.as_view(), name='memory-feedback-delivery'),
        path('agent/memory/feedback/report',
             MemoryFeedbackReportView.as_view(), name='memory-feedback-report'),
    ]
