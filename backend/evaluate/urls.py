from django.urls import path, include
from rest_framework.routers import DefaultRouter

from evaluate.views import dw_evaluate_views
from evaluate.views import l3_views

router = DefaultRouter(trailing_slash=False)
router.register(r'templates', dw_evaluate_views.EvalTemplateViewSet, basename='eval-template')
router.register(r'agent/templates', dw_evaluate_views.AgentEvalTemplateViewSet, basename='eval-question')
router.register(r'configs', dw_evaluate_views.DigitalWorkerEvalConfigViewSet, basename='eval-config')
router.register(r'weekly-scores', dw_evaluate_views.WeeklyScoreViewSet, basename='eval-weekly-score')
router.register(r'reports', dw_evaluate_views.EvalReportViewSet, basename='eval-report')

l3_router = DefaultRouter(trailing_slash=False)
l3_router.register(r'report', l3_views.L3InvocationViewSet, basename='l3-invocation')
l3_router.register(r'agent-report', l3_views.L3AgentInvocationViewSet, basename='l3-agent-invocation')
l3_router.register(r'pipeline/report', l3_views.L3PipelineViewSet, basename='l3-pipeline')
l3_router.register(r'certified-pipelines', l3_views.L3CertifiedPipelineViewSet, basename='l3-certified-pipeline')
l3_router.register(r'compute', l3_views.L3ComputeView, basename='l3-compute')
l3_router.register(r'dashboard', l3_views.L3DashboardViewSet, basename='l3-dashboard')

urlpatterns = [
    path('l3/versions', l3_views.L3VersionViewSet.as_view()),
    path('l3/', include(l3_router.urls)),
    path('', include(router.urls)),
]
