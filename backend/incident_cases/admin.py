from django.contrib import admin

from incident_cases.models import IncidentCase, IncidentCaseDraft, IncidentOccurrence


@admin.register(IncidentCase)
class IncidentCaseAdmin(admin.ModelAdmin):
    list_display = ('case_id', 'title', 'case_type', 'status', 'occurrence_count', 'group_name', 'last_seen_at')
    search_fields = ('title', 'symptom', 'case_id')
    list_filter = ('case_type', 'status', 'group_name')


@admin.register(IncidentOccurrence)
class IncidentOccurrenceAdmin(admin.ModelAdmin):
    list_display = ('occurrence_id', 'case', 'session_id', 'env', 'operator', 'created_at')
    search_fields = ('session_id', 'occurrence_id')


@admin.register(IncidentCaseDraft)
class IncidentCaseDraftAdmin(admin.ModelAdmin):
    list_display = (
        'draft_id',
        'status',
        'title',
        'case_type',
        'user_mark',
        'source_session_id',
        'group_name',
        'created_at',
    )
    list_filter = ('status', 'case_type', 'user_mark', 'group_name')
    search_fields = ('draft_id', 'source_session_id', 'symptom')
