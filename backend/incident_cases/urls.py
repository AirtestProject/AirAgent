from django.urls import path

from incident_cases import views

# 由 api/urls.py 加模块前缀：path('incident/', include(...))
# 对外：/api/incident/cases* 、/api/incident/drafts*（无尾斜杠，对齐 skills/dk 风格）
urlpatterns = [
    path(
        'cases/search',
        views.IncidentCaseSearchView.as_view(),
        name='incident-case-search',
    ),
    path(
        'cases',
        views.IncidentCaseCreateView.as_view(),
        name='incident-case-create',
    ),
    path(
        'cases/<uuid:case_id>/merge',
        views.IncidentCaseMergeView.as_view(),
        name='incident-case-merge',
    ),
    path(
        'cases/<uuid:case_id>',
        views.IncidentCaseDetailView.as_view(),
        name='incident-case-detail',
    ),
    path(
        'drafts',
        views.IncidentCaseDraftCollectionView.as_view(),
        name='incident-case-drafts',
    ),
    path(
        'drafts/<uuid:draft_id>/skip',
        views.IncidentCaseDraftSkipView.as_view(),
        name='incident-case-draft-skip',
    ),
    path(
        'drafts/<uuid:draft_id>',
        views.IncidentCaseDraftDetailView.as_view(),
        name='incident-case-draft-detail',
    ),
]
