"""历史案例库模型（独立 app，不复用/改动 agent 既有表）。"""

from __future__ import annotations

import uuid

from django.conf import settings
from django.db import models


class IncidentCase(models.Model):
    CASE_TYPE_BUG = 'bug'
    CASE_TYPE_NON_BUG = 'non_bug'
    CASE_TYPE_CHOICES = (
        (CASE_TYPE_BUG, 'bug'),
        (CASE_TYPE_NON_BUG, 'non_bug'),
    )

    STATUS_OPEN = 'open'
    STATUS_CHOICES = (
        (STATUS_OPEN, 'open'),
    )

    case_id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False)
    title = models.CharField(max_length=200, blank=True, default='')
    symptom = models.TextField()
    case_type = models.CharField(max_length=16, choices=CASE_TYPE_CHOICES)
    status = models.CharField(max_length=32, choices=STATUS_CHOICES, default=STATUS_OPEN)
    responsibility = models.CharField(max_length=128, blank=True, default='')
    root_cause = models.TextField(blank=True, default='')
    resolution = models.TextField(blank=True, default='')
    signals = models.JSONField(default=dict, blank=True)
    playbook_id = models.CharField(max_length=128, blank=True, default='')
    # 只读归档：创建后不再被业务更新覆盖
    ai_draft = models.JSONField(null=True, blank=True)
    occurrence_count = models.PositiveIntegerField(default=0)
    last_seen_at = models.DateTimeField(null=True, blank=True)
    group_name = models.CharField(max_length=128, blank=True, default='', db_index=True)
    created_by = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name='incident_cases_created',
    )
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        db_table = 'incident_case'
        ordering = ['-last_seen_at', '-created_at']
        indexes = [
            models.Index(fields=['case_type', 'status']),
            models.Index(fields=['playbook_id']),
        ]

    def __str__(self):
        return f'{self.case_id} {self.title or self.symptom[:40]}'


class IncidentOccurrence(models.Model):
    ENV_TEST = 'test'
    ENV_PROD = 'prod'
    ENV_CHOICES = (
        (ENV_TEST, 'test'),
        (ENV_PROD, 'prod'),
    )

    occurrence_id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False)
    case = models.ForeignKey(
        IncidentCase,
        on_delete=models.CASCADE,
        related_name='occurrences',
    )
    session_id = models.CharField(max_length=128, blank=True, default='', db_index=True)
    filename = models.CharField(max_length=512, blank=True, default='')
    env = models.CharField(max_length=16, blank=True, default='', choices=ENV_CHOICES)
    ai_conclusion = models.TextField(blank=True, default='')
    evidence_refs = models.JSONField(default=dict, blank=True)
    note = models.TextField(blank=True, default='')
    merge_note = models.TextField(blank=True, default='')
    operator = models.CharField(max_length=128, blank=True, default='')
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = 'incident_occurrence'
        ordering = ['-created_at']

    def __str__(self):
        return f'{self.occurrence_id} case={self.case_id}'


class IncidentCaseDraft(models.Model):
    STATUS_PENDING = 'pending_review'
    STATUS_ACCEPTED = 'accepted'
    STATUS_MERGED = 'merged'
    STATUS_SKIPPED = 'skipped'
    STATUS_CHOICES = (
        (STATUS_PENDING, 'pending_review'),
        (STATUS_ACCEPTED, 'accepted'),
        (STATUS_MERGED, 'merged'),
        (STATUS_SKIPPED, 'skipped'),
    )

    # 普通用户结论 HITL「是否已解决」；咨询草稿 case_type 可用 consult
    USER_MARK_RESOLVED = 'resolved'
    USER_MARK_UNRESOLVED_FOLLOWUP = 'unresolved_followup'
    USER_MARK_UNRESOLVED_ESCALATE = 'unresolved_escalate'
    USER_MARK_CHOICES = (
        (USER_MARK_RESOLVED, 'resolved'),
        (USER_MARK_UNRESOLVED_FOLLOWUP, 'unresolved_followup'),
        (USER_MARK_UNRESOLVED_ESCALATE, 'unresolved_escalate'),
    )
    USER_MARK_VALUES = {c[0] for c in USER_MARK_CHOICES}

    CASE_TYPE_CONSULT = 'consult'

    draft_id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False)
    status = models.CharField(
        max_length=32, choices=STATUS_CHOICES, default=STATUS_PENDING, db_index=True
    )
    source_session_id = models.CharField(max_length=128, db_index=True)
    source_user = models.CharField(max_length=128, blank=True, default='')
    group_name = models.CharField(max_length=128, blank=True, default='', db_index=True)
    env = models.CharField(max_length=16, blank=True, default='')
    filename = models.CharField(max_length=512, blank=True, default='')
    title = models.CharField(max_length=200, blank=True, default='')
    symptom = models.TextField()
    case_type = models.CharField(max_length=16, blank=True, default='')
    responsibility = models.CharField(max_length=128, blank=True, default='')
    root_cause = models.TextField(blank=True, default='')
    resolution = models.TextField(blank=True, default='')
    signals = models.JSONField(default=dict, blank=True)
    playbook_id = models.CharField(max_length=128, blank=True, default='')
    ai_draft = models.JSONField(null=True, blank=True)
    ai_conclusion = models.TextField(blank=True, default='')
    evidence_refs = models.JSONField(default=dict, blank=True)
    similar_case_ids = models.JSONField(default=list, blank=True)
    user_mark = models.CharField(
        max_length=32,
        blank=True,
        default='',
        choices=USER_MARK_CHOICES,
        db_index=True,
        help_text='普通用户 HITL：resolved / unresolved_followup / unresolved_escalate',
    )
    skip_reason = models.TextField(blank=True, default='')
    related_case = models.ForeignKey(
        IncidentCase,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name='source_drafts',
    )
    notified_at = models.DateTimeField(null=True, blank=True)
    created_by = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name='incident_drafts_created',
    )
    closed_by = models.CharField(max_length=128, blank=True, default='')
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        db_table = 'incident_case_draft'
        ordering = ['-created_at']

    def __str__(self):
        return f'{self.draft_id} {self.status}'
