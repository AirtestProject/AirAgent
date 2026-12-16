from django.contrib import admin
from agent.models import (
    DigitalWorkerCategory, DigitalWorker,
    DigitalWorkerFavorite, SessionDigitalWorker,
    ExpertTeam, ExpertTeamMember,
)


@admin.register(DigitalWorkerCategory)
class DigitalWorkerCategoryAdmin(admin.ModelAdmin):
    list_display = ('name', 'display_name', 'sort_order', 'is_active')


@admin.register(DigitalWorker)
class DigitalWorkerAdmin(admin.ModelAdmin):
    list_display = ('name', 'display_name', 'category', 'sort_order', 'is_active',
                    'visibility', 'group', 'created_by', 'review_status')
    list_filter = ('category', 'is_active', 'visibility', 'review_status')
    search_fields = ('name', 'display_name', 'description')


@admin.register(DigitalWorkerFavorite)
class DigitalWorkerFavoriteAdmin(admin.ModelAdmin):
    list_display = ('user', 'digital_worker', 'created_at')


@admin.register(SessionDigitalWorker)
class SessionDigitalWorkerAdmin(admin.ModelAdmin):
    list_display = ('digital_worker', 'created_by', 'updated_at')


class ExpertTeamMemberInline(admin.TabularInline):
    model = ExpertTeamMember
    extra = 0


@admin.register(ExpertTeam)
class ExpertTeamAdmin(admin.ModelAdmin):
    list_display = ('team_id', 'title', 'group', 'created_by', 'is_active',
                    'created_at')
    list_filter = ('is_active',)
    search_fields = ('team_id', 'title', 'description')
    inlines = [ExpertTeamMemberInline]
