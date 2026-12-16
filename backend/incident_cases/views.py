"""案例库 HTTP API。独立 View，不继承/改动既有 ViewSet。"""

from __future__ import annotations

import logging

from django.db import transaction
from django.utils import timezone
from rest_framework import status
from rest_framework.response import Response
from rest_framework.views import APIView

from incident_cases.models import IncidentCase, IncidentCaseDraft, IncidentOccurrence
from incident_cases.permissions import (
    CASE_DRAFT_WRITE_PERMISSIONS,
    CASE_READ_PERMISSIONS,
    CASE_REVIEW_PERMISSIONS,
)
from incident_cases.services import (
    NOTE_MAX,
    TEXT_MAX,
    TITLE_MAX,
    api_err,
    api_ok,
    case_to_detail,
    case_to_search_item,
    close_draft,
    draft_to_detail,
    draft_to_list_item,
    normalize_user_mark,
    notify_reviewers,
    search_cases,
    truncate_field,
    validate_ai_draft,
)

logger = logging.getLogger(__name__)


def _operator(request, body: dict | None = None) -> str:
    body = body or {}
    raw = (body.get('operator') or '').strip()
    if raw:
        return raw[:128]
    user = request.user
    return (getattr(user, 'email', None) or getattr(user, 'username', '') or '')[:128]


def _parse_occurrence(raw: dict | None) -> tuple[dict | None, tuple[dict, int] | None]:
    if not isinstance(raw, dict):
        return None, api_err('occurrence_required', 'occurrence 必填')
    env = (raw.get('env') or '').strip()
    if env and env not in {IncidentOccurrence.ENV_TEST, IncidentOccurrence.ENV_PROD}:
        return None, api_err('invalid_env', 'env 须为 test 或 prod')
    data = {
        'session_id': truncate_field(raw.get('session_id'), 128),
        'filename': truncate_field(raw.get('filename'), 512),
        'env': env,
        'ai_conclusion': truncate_field(raw.get('ai_conclusion'), TEXT_MAX),
        'evidence_refs': raw.get('evidence_refs') if raw.get('evidence_refs') is not None else {},
        'note': truncate_field(raw.get('note'), NOTE_MAX),
    }
    return data, None


class IncidentCaseSearchView(APIView):
    permission_classes = CASE_READ_PERMISSIONS

    def post(self, request):
        body = request.data if isinstance(request.data, dict) else {}
        limit = body.get('limit', 3)
        try:
            limit = int(limit)
        except (TypeError, ValueError):
            limit = 3
        cases = search_cases(
            symptom=body.get('symptom') or '',
            signals=body.get('signals') if isinstance(body.get('signals'), dict) else {},
            env=(body.get('env') or '').strip() or None,
            case_type=(body.get('case_type') or '').strip() or None,
            limit=limit,
            exclude_case_ids=body.get('exclude_case_ids') or [],
            group_name=(body.get('group_name') or '').strip() or None,
        )
        return Response(api_ok({'cases': cases}))


class IncidentCaseCreateView(APIView):
    permission_classes = CASE_REVIEW_PERMISSIONS

    def post(self, request):
        body = request.data if isinstance(request.data, dict) else {}
        decision = (body.get('decision') or '').strip()
        if decision not in {'bug_need_edit', 'non_bug'}:
            payload, code = api_err('invalid_decision', 'decision 须为 bug_need_edit 或 non_bug')
            return Response(payload, status=code)

        symptom = truncate_field(body.get('symptom'), TEXT_MAX).strip()
        if not symptom:
            payload, code = api_err('symptom_required', 'symptom 必填')
            return Response(payload, status=code)

        case_type = (body.get('case_type') or '').strip()
        if case_type not in {IncidentCase.CASE_TYPE_BUG, IncidentCase.CASE_TYPE_NON_BUG}:
            # 与 decision 对齐
            case_type = (
                IncidentCase.CASE_TYPE_NON_BUG
                if decision == 'non_bug'
                else IncidentCase.CASE_TYPE_BUG
            )
        if decision == 'non_bug' and case_type != IncidentCase.CASE_TYPE_NON_BUG:
            case_type = IncidentCase.CASE_TYPE_NON_BUG
        if decision == 'bug_need_edit' and case_type != IncidentCase.CASE_TYPE_BUG:
            case_type = IncidentCase.CASE_TYPE_BUG

        resolution = truncate_field(body.get('resolution'), TEXT_MAX)
        if decision == 'non_bug' and not resolution.strip():
            payload, code = api_err('resolution_required', 'non_bug 建议填写 resolution')
            return Response(payload, status=code)

        ai_draft, err = validate_ai_draft(body.get('ai_draft'))
        if err:
            payload, code = api_err(err, 'ai_draft 无效或超过 32KB')
            return Response(payload, status=code)

        occ_data, occ_err = _parse_occurrence(body.get('occurrence'))
        if occ_err:
            return Response(occ_err[0], status=occ_err[1])

        operator = _operator(request, body)
        # 未显式传 group_name 时从待审草稿继承，避免历史案例按组筛选时落空
        group_name = truncate_field(body.get('group_name'), 128)
        draft_id = body.get('draft_id')
        source_draft = None
        if draft_id:
            try:
                source_draft = IncidentCaseDraft.objects.get(draft_id=draft_id)
            except (IncidentCaseDraft.DoesNotExist, ValueError, TypeError):
                source_draft = None
        if not group_name and source_draft is not None:
            group_name = truncate_field(source_draft.group_name, 128)
        now = timezone.now()

        with transaction.atomic():
            case = IncidentCase.objects.create(
                title=truncate_field(body.get('title'), TITLE_MAX),
                symptom=symptom,
                case_type=case_type,
                status=IncidentCase.STATUS_OPEN,
                responsibility=truncate_field(body.get('responsibility'), 128),
                root_cause=truncate_field(body.get('root_cause'), TEXT_MAX),
                resolution=resolution,
                signals=body.get('signals') if isinstance(body.get('signals'), dict) else {},
                playbook_id=truncate_field(body.get('playbook_id'), 128),
                ai_draft=ai_draft,
                occurrence_count=1,
                last_seen_at=now,
                group_name=group_name,
                created_by=request.user if request.user.is_authenticated else None,
            )
            occ = IncidentOccurrence.objects.create(
                case=case,
                operator=operator,
                **occ_data,
            )
            close_draft(
                body.get('draft_id'),
                status=IncidentCaseDraft.STATUS_ACCEPTED,
                operator=operator,
                related_case=case,
            )

        data = case_to_search_item(case)
        data['occurrence_id'] = str(occ.occurrence_id)
        data['human_edited'] = bool(body.get('human_edited', True))
        data['decision'] = decision
        return Response(api_ok(data), status=status.HTTP_201_CREATED)


class IncidentCaseDetailView(APIView):
    """GET 详情；PATCH 二次编辑正式字段；DELETE 删除（级联 occurrences）。"""

    # 允许 PATCH 的正式字段；ai_draft / occurrence_count / last_seen_at 等不在此列，避免误覆盖归档
    _PATCHABLE = (
        'title',
        'symptom',
        'case_type',
        'responsibility',
        'root_cause',
        'resolution',
        'signals',
        'playbook_id',
        'group_name',
    )

    def get_permissions(self):
        if self.request.method in {'PATCH', 'PUT', 'DELETE'}:
            return [p() for p in CASE_REVIEW_PERMISSIONS]
        return [p() for p in CASE_READ_PERMISSIONS]

    def get(self, request, case_id):
        try:
            case = IncidentCase.objects.prefetch_related('occurrences').get(case_id=case_id)
        except (IncidentCase.DoesNotExist, ValueError):
            payload, code = api_err('not_found', '案例不存在', http_status=404)
            return Response(payload, status=code)
        return Response(api_ok(case_to_detail(case, include_ai_draft=True)))

    def patch(self, request, case_id):
        body = request.data if isinstance(request.data, dict) else {}
        try:
            case = IncidentCase.objects.prefetch_related('occurrences').get(case_id=case_id)
        except (IncidentCase.DoesNotExist, ValueError):
            payload, code = api_err('not_found', '案例不存在', http_status=404)
            return Response(payload, status=code)

        if 'ai_draft' in body:
            payload, code = api_err(
                'ai_draft_readonly',
                'ai_draft 为只读归档，不允许通过 PATCH 覆盖',
            )
            return Response(payload, status=code)

        updates: dict = {}
        if 'title' in body:
            updates['title'] = truncate_field(body.get('title'), TITLE_MAX)
        if 'symptom' in body:
            symptom = truncate_field(body.get('symptom'), TEXT_MAX).strip()
            if not symptom:
                payload, code = api_err('symptom_required', 'symptom 不能为空')
                return Response(payload, status=code)
            updates['symptom'] = symptom
        if 'case_type' in body:
            case_type = (body.get('case_type') or '').strip()
            if case_type not in {
                IncidentCase.CASE_TYPE_BUG,
                IncidentCase.CASE_TYPE_NON_BUG,
            }:
                payload, code = api_err('invalid_case_type', 'case_type 须为 bug 或 non_bug')
                return Response(payload, status=code)
            updates['case_type'] = case_type
        if 'responsibility' in body:
            updates['responsibility'] = truncate_field(body.get('responsibility'), 128)
        if 'root_cause' in body:
            updates['root_cause'] = truncate_field(body.get('root_cause'), TEXT_MAX)
        if 'resolution' in body:
            updates['resolution'] = truncate_field(body.get('resolution'), TEXT_MAX)
        if 'signals' in body:
            signals = body.get('signals')
            if signals is None:
                updates['signals'] = {}
            elif not isinstance(signals, dict):
                payload, code = api_err('invalid_signals', 'signals 须为对象')
                return Response(payload, status=code)
            else:
                updates['signals'] = signals
        if 'playbook_id' in body:
            updates['playbook_id'] = truncate_field(body.get('playbook_id'), 128)
        if 'group_name' in body:
            updates['group_name'] = truncate_field(body.get('group_name'), 128)

        # non_bug 时 resolution 建议有值（与 create 对齐）；仅当本次改了 case_type/resolution 时校验
        next_type = updates.get('case_type', case.case_type)
        next_resolution = updates.get('resolution', case.resolution)
        if next_type == IncidentCase.CASE_TYPE_NON_BUG and not str(next_resolution or '').strip():
            if 'case_type' in updates or 'resolution' in updates:
                payload, code = api_err('resolution_required', 'non_bug 须填写 resolution')
                return Response(payload, status=code)

        unknown = [
            k
            for k in body.keys()
            if k not in self._PATCHABLE and k not in {'operator', 'ai_draft'}
        ]
        if unknown:
            payload, code = api_err(
                'unknown_fields',
                f'不支持 PATCH 字段：{", ".join(sorted(unknown))}',
            )
            return Response(payload, status=code)

        if not updates:
            payload, code = api_err('no_updates', '未提供可更新字段')
            return Response(payload, status=code)

        operator = _operator(request, body)
        for key, value in updates.items():
            setattr(case, key, value)
        case.save(update_fields=[*updates.keys(), 'updated_at'])
        logger.info(
            '[incident_cases] patched case_id=%s fields=%s by=%s',
            case.case_id,
            sorted(updates.keys()),
            operator,
        )
        data = case_to_detail(case, include_ai_draft=True)
        data['updated_fields'] = sorted(updates.keys())
        data['operator'] = operator
        return Response(api_ok(data))

    def delete(self, request, case_id):
        try:
            case = IncidentCase.objects.get(case_id=case_id)
        except (IncidentCase.DoesNotExist, ValueError):
            payload, code = api_err('not_found', '案例不存在', http_status=404)
            return Response(payload, status=code)

        operator = _operator(request, request.data if isinstance(request.data, dict) else {})
        occurrence_count = case.occurrence_count or case.occurrences.count()
        case_id_str = str(case.case_id)
        title = case.title or ''
        # related_case on_delete=SET_NULL；occurrences CASCADE
        case.delete()
        logger.info(
            '[incident_cases] deleted case_id=%s title=%s occurrences≈%s by=%s',
            case_id_str,
            title[:80],
            occurrence_count,
            operator,
        )
        return Response(
            api_ok(
                {
                    'case_id': case_id_str,
                    'deleted': True,
                    'occurrence_count': occurrence_count,
                    'operator': operator,
                }
            )
        )


class IncidentCaseMergeView(APIView):
    permission_classes = CASE_REVIEW_PERMISSIONS

    def post(self, request, case_id):
        body = request.data if isinstance(request.data, dict) else {}
        try:
            case = IncidentCase.objects.get(case_id=case_id)
        except (IncidentCase.DoesNotExist, ValueError):
            payload, code = api_err('not_found', '案例不存在', http_status=404)
            return Response(payload, status=code)

        ai_draft, err = validate_ai_draft(body.get('ai_draft'))
        if err:
            payload, code = api_err(err, 'ai_draft 无效或超过 32KB')
            return Response(payload, status=code)

        occ_data, occ_err = _parse_occurrence(body.get('occurrence'))
        if occ_err:
            return Response(occ_err[0], status=occ_err[1])

        operator = _operator(request, body)
        merge_note = truncate_field(body.get('merge_note'), NOTE_MAX)
        now = timezone.now()

        with transaction.atomic():
            occ = IncidentOccurrence.objects.create(
                case=case,
                operator=operator,
                merge_note=merge_note,
                **occ_data,
            )
            # 合并不覆盖案例上已有 ai_draft
            case.occurrence_count = (case.occurrence_count or 0) + 1
            case.last_seen_at = now
            case.save(update_fields=['occurrence_count', 'last_seen_at', 'updated_at'])
            close_draft(
                body.get('draft_id'),
                status=IncidentCaseDraft.STATUS_MERGED,
                operator=operator,
                related_case=case,
            )

        return Response(
            api_ok(
                {
                    'case_id': str(case.case_id),
                    'occurrence_id': str(occ.occurrence_id),
                    'occurrence_count': case.occurrence_count,
                    'last_seen_at': case.last_seen_at.isoformat() if case.last_seen_at else None,
                }
            )
        )


class IncidentCaseDraftCollectionView(APIView):
    """GET 列表（系统管理员） / POST 创建（已登录用户）。"""

    def get_permissions(self):
        if self.request.method == 'POST':
            return [p() for p in CASE_DRAFT_WRITE_PERMISSIONS]
        return [p() for p in CASE_REVIEW_PERMISSIONS]

    def get(self, request):
        status_q = (request.query_params.get('status') or IncidentCaseDraft.STATUS_PENDING).strip()
        group_name = (request.query_params.get('group_name') or '').strip()
        case_type_q = (request.query_params.get('case_type') or '').strip()
        user_mark_q = (request.query_params.get('user_mark') or '').strip()
        try:
            limit = min(max(int(request.query_params.get('limit') or 20), 1), 100)
        except ValueError:
            limit = 20
        try:
            offset = max(int(request.query_params.get('offset') or 0), 0)
        except ValueError:
            offset = 0

        qs = IncidentCaseDraft.objects.all()
        if status_q and status_q != 'all':
            qs = qs.filter(status=status_q)
        if group_name:
            qs = qs.filter(group_name=group_name)
        if case_type_q and case_type_q != 'all':
            qs = qs.filter(case_type=case_type_q)
        if user_mark_q and user_mark_q != 'all':
            mark, mark_err = normalize_user_mark(user_mark_q)
            if mark_err:
                payload, code = api_err(
                    mark_err,
                    'user_mark 须为 resolved / unresolved_followup / unresolved_escalate',
                )
                return Response(payload, status=code)
            qs = qs.filter(user_mark=mark)
        total = qs.count()
        items = [draft_to_list_item(d) for d in qs[offset : offset + limit]]
        return Response(api_ok({'total': total, 'items': items, 'limit': limit, 'offset': offset}))

    def post(self, request):
        body = request.data if isinstance(request.data, dict) else {}
        source_session_id = truncate_field(body.get('source_session_id'), 128).strip()
        if not source_session_id:
            payload, code = api_err('source_session_required', 'source_session_id 必填')
            return Response(payload, status=code)
        symptom = truncate_field(body.get('symptom'), TEXT_MAX).strip()
        if not symptom:
            payload, code = api_err('symptom_required', 'symptom 必填')
            return Response(payload, status=code)

        ai_draft, err = validate_ai_draft(body.get('ai_draft'))
        if err:
            payload, code = api_err(err, 'ai_draft 无效或超过 32KB')
            return Response(payload, status=code)

        user_mark, mark_err = normalize_user_mark(body.get('user_mark'))
        if mark_err:
            payload, code = api_err(
                mark_err,
                'user_mark 须为 resolved / unresolved_followup / unresolved_escalate',
            )
            return Response(payload, status=code)

        similar = body.get('similar_case_ids') or []
        if not isinstance(similar, list):
            similar = []

        # 有传 source_user 则用（Agent 代写）；否则默认当前登录用户
        login_name = (
            getattr(request.user, 'username', '')
            or getattr(request.user, 'email', '')
            or ''
        )
        requested_source = truncate_field(body.get('source_user'), 128).strip()
        source_user = requested_source or truncate_field(login_name, 128)

        # case_type: bug / non_bug / consult（咨询汇总）；其它短串也允许落库
        case_type = truncate_field(body.get('case_type'), 16)

        draft = IncidentCaseDraft.objects.create(
            source_session_id=source_session_id,
            source_user=source_user,
            group_name=truncate_field(body.get('group_name'), 128),
            env=truncate_field(body.get('env'), 16),
            filename=truncate_field(body.get('filename'), 512),
            title=truncate_field(body.get('title'), TITLE_MAX),
            symptom=symptom,
            case_type=case_type,
            responsibility=truncate_field(body.get('responsibility'), 128),
            root_cause=truncate_field(body.get('root_cause'), TEXT_MAX),
            resolution=truncate_field(body.get('resolution'), TEXT_MAX),
            signals=body.get('signals') if isinstance(body.get('signals'), dict) else {},
            playbook_id=truncate_field(body.get('playbook_id'), 128),
            ai_draft=ai_draft,
            ai_conclusion=truncate_field(body.get('ai_conclusion'), TEXT_MAX),
            evidence_refs=body.get('evidence_refs') if body.get('evidence_refs') is not None else {},
            similar_case_ids=[str(x) for x in similar][:20],
            user_mark=user_mark or '',
            created_by=request.user if request.user.is_authenticated else None,
        )

        notify = body.get('notify', True)
        if notify is None or notify is True:
            notify_reviewers(draft)
            draft.refresh_from_db(fields=['notified_at'])

        return Response(
            api_ok(
                {
                    'draft_id': str(draft.draft_id),
                    'status': draft.status,
                    'user_mark': draft.user_mark or '',
                    'case_type': draft.case_type,
                    'notified_at': draft.notified_at.isoformat() if draft.notified_at else None,
                }
            ),
            status=status.HTTP_201_CREATED,
        )


class IncidentCaseDraftDetailView(APIView):
    """GET 详情；PATCH 只更新 user_mark；DELETE 物理删除草稿（不影响已关联正式案）。"""

    def get_permissions(self):
        if self.request.method == 'PATCH':
            return [p() for p in CASE_DRAFT_WRITE_PERMISSIONS]
        return [p() for p in CASE_REVIEW_PERMISSIONS]

    def get(self, request, draft_id):
        try:
            draft = IncidentCaseDraft.objects.get(draft_id=draft_id)
        except (IncidentCaseDraft.DoesNotExist, ValueError):
            payload, code = api_err('not_found', '草稿不存在', http_status=404)
            return Response(payload, status=code)
        return Response(api_ok(draft_to_detail(draft)))

    def patch(self, request, draft_id):
        body = request.data if isinstance(request.data, dict) else {}
        if 'user_mark' not in body:
            payload, code = api_err('user_mark_required', 'user_mark 必填')
            return Response(payload, status=code)
        unknown = [k for k in body.keys() if k not in {'user_mark', 'operator'}]
        if unknown:
            payload, code = api_err(
                'unknown_fields',
                f'不支持 PATCH 字段：{", ".join(sorted(unknown))}',
            )
            return Response(payload, status=code)

        user_mark, mark_err = normalize_user_mark(body.get('user_mark'))
        if mark_err:
            payload, code = api_err(
                mark_err,
                'user_mark 须为 resolved / unresolved_followup / unresolved_escalate',
            )
            return Response(payload, status=code)

        try:
            draft = IncidentCaseDraft.objects.get(draft_id=draft_id)
        except (IncidentCaseDraft.DoesNotExist, ValueError):
            payload, code = api_err('not_found', '草稿不存在', http_status=404)
            return Response(payload, status=code)

        draft.user_mark = user_mark or ''
        draft.save(update_fields=['user_mark', 'updated_at'])
        operator = _operator(request, body)
        logger.info(
            '[incident_cases] patched draft_id=%s user_mark=%s by=%s',
            draft.draft_id,
            draft.user_mark or '-',
            operator,
        )
        data = draft_to_detail(draft)
        data['updated_fields'] = ['user_mark']
        data['operator'] = operator
        return Response(api_ok(data))

    def delete(self, request, draft_id):
        try:
            draft = IncidentCaseDraft.objects.get(draft_id=draft_id)
        except (IncidentCaseDraft.DoesNotExist, ValueError):
            payload, code = api_err('not_found', '草稿不存在', http_status=404)
            return Response(payload, status=code)

        body = request.data if isinstance(request.data, dict) else {}
        operator = _operator(request, body)
        draft_id_str = str(draft.draft_id)
        status_before = draft.status
        title = draft.title or ''
        related_case_id = str(draft.related_case_id) if draft.related_case_id else None
        # related_case on_delete=SET_NULL：删草稿不删正式案
        draft.delete()
        logger.info(
            '[incident_cases] deleted draft_id=%s status=%s title=%s related_case=%s by=%s',
            draft_id_str,
            status_before,
            title[:80],
            related_case_id,
            operator,
        )
        return Response(
            api_ok(
                {
                    'draft_id': draft_id_str,
                    'deleted': True,
                    'status_before': status_before,
                    'related_case_id': related_case_id,
                    'operator': operator,
                }
            )
        )


class IncidentCaseDraftSkipView(APIView):
    permission_classes = CASE_REVIEW_PERMISSIONS

    def post(self, request, draft_id):
        body = request.data if isinstance(request.data, dict) else {}
        try:
            draft = IncidentCaseDraft.objects.get(draft_id=draft_id)
        except (IncidentCaseDraft.DoesNotExist, ValueError):
            payload, code = api_err('not_found', '草稿不存在', http_status=404)
            return Response(payload, status=code)

        if draft.status != IncidentCaseDraft.STATUS_PENDING:
            return Response(api_ok({'draft_id': str(draft.draft_id), 'status': draft.status}))

        operator = _operator(request, body)
        reason = truncate_field(body.get('reason'), NOTE_MAX)
        close_draft(
            str(draft.draft_id),
            status=IncidentCaseDraft.STATUS_SKIPPED,
            operator=operator,
            skip_reason=reason,
        )
        draft.refresh_from_db()
        return Response(api_ok({'draft_id': str(draft.draft_id), 'status': draft.status}))
