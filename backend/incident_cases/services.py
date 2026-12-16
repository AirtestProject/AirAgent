"""案例库领域逻辑（检索打分、草稿关闭）。"""

from __future__ import annotations

import json
import logging
import re
from typing import Any

from django.db.models import OuterRef, Q, QuerySet, Subquery

from incident_cases.models import IncidentCase, IncidentCaseDraft, IncidentOccurrence

logger = logging.getLogger(__name__)

AI_DRAFT_MAX_BYTES = 32 * 1024
TITLE_MAX = 200
TEXT_MAX = 4000
NOTE_MAX = 2000

_LATIN_TOKEN_RE = re.compile(r'[a-z0-9][a-z0-9._/-]{1,}', re.IGNORECASE)
_CJK_RUN_RE = re.compile(r'[\u4e00-\u9fff]+')
_CJK_STOP = {
    '可以', '一个', '我们', '没有', '如果', '已经', '还是', '或者', '以及', '进行',
    '问题', '情况', '这个', '那个', '什么', '怎么', '如何', '是否', '因为', '所以',
    '但是', '然后',
}


def api_ok(data: Any = None) -> dict:
    return {'ok': True, 'data': data if data is not None else {}, 'error': None}


def api_err(code: str, message: str, *, http_status: int = 400) -> tuple[dict, int]:
    return {'ok': False, 'data': None, 'error': {'code': code, 'message': message}}, http_status


def truncate_field(value: Any, limit: int) -> str:
    text = '' if value is None else str(value)
    return text if len(text) <= limit else text[:limit]


def validate_ai_draft(ai_draft: Any) -> tuple[dict | None, str | None]:
    """返回 (normalized_dict_or_None, error_code)。"""
    if ai_draft is None or ai_draft == '':
        return None, None
    if not isinstance(ai_draft, dict):
        return None, 'ai_draft_invalid'
    try:
        raw = json.dumps(ai_draft, ensure_ascii=False, separators=(',', ':'))
    except (TypeError, ValueError):
        return None, 'ai_draft_invalid'
    if len(raw.encode('utf-8')) > AI_DRAFT_MAX_BYTES:
        return None, 'ai_draft_too_large'
    return ai_draft, None


def tokenize(text: str) -> list[str]:
    """检索分词：拉丁词保留；中文按重叠 bigram（避免整句当单 token 导致召回为空）。"""
    if not text:
        return []
    raw = str(text).lower()
    out: list[str] = []

    for m in _LATIN_TOKEN_RE.finditer(raw):
        tok = m.group(0).strip('._/-')
        if len(tok) >= 2:
            out.append(tok)

    for m in _CJK_RUN_RE.finditer(raw):
        run = m.group(0)
        if len(run) < 2:
            continue
        if len(run) == 2:
            if run not in _CJK_STOP:
                out.append(run)
            continue
        for i in range(len(run) - 1):
            bg = run[i : i + 2]
            if bg in _CJK_STOP:
                continue
            out.append(bg)

    return list(dict.fromkeys(out))


def score_case(
    case: IncidentCase,
    *,
    symptom: str,
    signals: dict | None,
    env: str | None,
) -> float:
    score = 0.0
    hay = ' '.join(
        [
            case.title or '',
            case.symptom or '',
            case.root_cause or '',
            case.resolution or '',
            case.responsibility or '',
            case.playbook_id or '',
        ]
    ).lower()
    tokens = tokenize(symptom)
    hits = 0
    for tok in tokens:
        if tok in hay:
            hits += 1
            score += 1.2 if _CJK_RUN_RE.fullmatch(tok) else 2.0
    if tokens:
        score += min(3.0, 3.0 * hits / max(len(tokens), 1))

    signals = signals or {}
    case_signals = case.signals if isinstance(case.signals, dict) else {}
    for key in ('page', 'api_path', 'ui_text', 'error_code'):
        want = str(signals.get(key) or '').strip().lower()
        got = str(case_signals.get(key) or '').strip().lower()
        if want and got and (want == got or want in got or got in want):
            score += 3.0
    flat_case = ' '.join(f'{k}={v}' for k, v in case_signals.items()).lower()
    for key in ('worker', 'worker_name', 'agent_url', 'group', 'is_online'):
        want = str(signals.get(key) or '').strip().lower()
        if want and want in flat_case:
            score += 2.0
    want_tags = signals.get('tags') or []
    got_tags = case_signals.get('tags') or []
    if isinstance(want_tags, list) and isinstance(got_tags, list):
        overlap = {str(x).lower() for x in want_tags} & {str(x).lower() for x in got_tags}
        score += 1.5 * len(overlap)

    # 最近活跃略加权（env 加权留待后续用 annotation，避免 N+1）
    if case.last_seen_at:
        score += 0.1
    return score


def search_cases(
    *,
    symptom: str = '',
    signals: dict | None = None,
    env: str | None = None,
    case_type: str | None = None,
    limit: int = 3,
    exclude_case_ids: list | None = None,
    group_name: str | None = None,
) -> list[dict]:
    limit = max(1, min(int(limit or 3), 10))
    qs: QuerySet = IncidentCase.objects.all()
    if case_type and case_type != 'all':
        qs = qs.filter(case_type=case_type)
    if group_name:
        qs = qs.filter(Q(group_name=group_name) | Q(group_name=''))
    exclude = [str(x) for x in (exclude_case_ids or []) if x]
    if exclude:
        qs = qs.exclude(case_id__in=exclude)

    # 粗召回：短 token icontains；否则取最近
    all_tokens = tokenize(symptom)
    tokens = sorted(all_tokens, key=lambda t: (-len(t), t))[:16]
    if tokens:
        q = Q()
        for tok in tokens:
            q |= (
                Q(title__icontains=tok)
                | Q(symptom__icontains=tok)
                | Q(root_cause__icontains=tok)
                | Q(resolution__icontains=tok)
            )
        qs = qs.filter(q)

    latest_operator = (
        IncidentOccurrence.objects.filter(case_id=OuterRef('pk'))
        .order_by('-created_at')
        .values('operator')[:1]
    )
    qs = qs.annotate(_latest_operator=Subquery(latest_operator))
    candidates = list(qs.order_by('-last_seen_at', '-created_at')[:80])
    ranked = []
    for case in candidates:
        s = score_case(case, symptom=symptom or '', signals=signals, env=env)
        # 仅有 last_seen 的 0.1 不算命中
        if tokens and s < 1.0:
            continue
        ranked.append((s, case))
    ranked.sort(key=lambda x: (-x[0], x[1].last_seen_at or x[1].created_at))
    out = []
    for s, case in ranked[:limit]:
        out.append(case_to_search_item(case, score=round(float(s), 4)))
    return out


def _latest_operator(case: IncidentCase) -> str:
    """案例上的操作人取最近一次发生记录；没有发生记录时为空串。"""
    if '_latest_operator' in case.__dict__:
        return case.__dict__.get('_latest_operator') or ''
    cached = getattr(case, '_prefetched_objects_cache', {}).get('occurrences')
    if cached is not None:
        if not cached:
            return ''
        latest = max(cached, key=lambda occ: occ.created_at)
        return latest.operator or ''
    operator = (
        case.occurrences.order_by('-created_at')
        .values_list('operator', flat=True)
        .first()
    )
    return operator or ''


def case_to_search_item(case: IncidentCase, *, score: float | None = None) -> dict:
    item = {
        'case_id': str(case.case_id),
        'title': case.title,
        'symptom': case.symptom,
        'case_type': case.case_type,
        'status': case.status,
        'responsibility': case.responsibility,
        'root_cause': case.root_cause,
        'resolution': case.resolution,
        'signals': case.signals or {},
        'occurrence_count': case.occurrence_count,
        'last_seen_at': case.last_seen_at.isoformat() if case.last_seen_at else None,
        'playbook_id': case.playbook_id or None,
        'group_name': case.group_name,
        'operator': _latest_operator(case),
    }
    if score is not None:
        item['score'] = score
    return item


def case_to_detail(case: IncidentCase, *, include_ai_draft: bool = True, occ_limit: int = 20) -> dict:
    data = case_to_search_item(case)
    if include_ai_draft:
        data['ai_draft'] = case.ai_draft
    data['created_at'] = case.created_at.isoformat() if case.created_at else None
    data['updated_at'] = case.updated_at.isoformat() if case.updated_at else None
    data['occurrences'] = [
        occurrence_to_dict(o) for o in case.occurrences.all()[:occ_limit]
    ]
    return data


def occurrence_to_dict(occ) -> dict:
    return {
        'occurrence_id': str(occ.occurrence_id),
        'session_id': occ.session_id,
        'filename': occ.filename,
        'env': occ.env,
        'ai_conclusion': occ.ai_conclusion,
        'evidence_refs': occ.evidence_refs,
        'note': occ.note,
        'merge_note': occ.merge_note,
        'operator': occ.operator,
        'created_at': occ.created_at.isoformat() if occ.created_at else None,
    }


def normalize_user_mark(raw: Any) -> tuple[str | None, str | None]:
    """返回 (canonical_or_empty, error_code)。空串表示未传。"""
    if raw is None:
        return '', None
    text = str(raw).strip()
    if not text:
        return '', None
    aliases = {
        'resolved': IncidentCaseDraft.USER_MARK_RESOLVED,
        '已解决': IncidentCaseDraft.USER_MARK_RESOLVED,
        'unresolved_followup': IncidentCaseDraft.USER_MARK_UNRESOLVED_FOLLOWUP,
        'followup': IncidentCaseDraft.USER_MARK_UNRESOLVED_FOLLOWUP,
        '未解决（继续追问）': IncidentCaseDraft.USER_MARK_UNRESOLVED_FOLLOWUP,
        'unresolved_escalate': IncidentCaseDraft.USER_MARK_UNRESOLVED_ESCALATE,
        'escalate': IncidentCaseDraft.USER_MARK_UNRESOLVED_ESCALATE,
        '未解决（转人工处理）': IncidentCaseDraft.USER_MARK_UNRESOLVED_ESCALATE,
    }
    lowered = text.lower().replace('-', '_').replace(' ', '_')
    mark = aliases.get(text) or aliases.get(lowered)
    if mark is None and text in IncidentCaseDraft.USER_MARK_VALUES:
        mark = text
    if mark is None and lowered in IncidentCaseDraft.USER_MARK_VALUES:
        mark = lowered
    if mark is None:
        return None, 'invalid_user_mark'
    return mark, None


def draft_to_list_item(draft: IncidentCaseDraft) -> dict:
    return {
        'draft_id': str(draft.draft_id),
        'status': draft.status,
        'source_session_id': draft.source_session_id,
        'source_user': draft.source_user,
        'group_name': draft.group_name,
        'title': draft.title,
        'symptom': draft.symptom,
        'case_type': draft.case_type,
        'user_mark': draft.user_mark or '',
        'playbook_id': draft.playbook_id,
        'created_at': draft.created_at.isoformat() if draft.created_at else None,
    }


def draft_to_detail(draft: IncidentCaseDraft) -> dict:
    data = draft_to_list_item(draft)
    data.update(
        {
            'env': draft.env,
            'filename': draft.filename,
            'responsibility': draft.responsibility,
            'root_cause': draft.root_cause,
            'resolution': draft.resolution,
            'signals': draft.signals or {},
            'ai_draft': draft.ai_draft,
            'ai_conclusion': draft.ai_conclusion,
            'evidence_refs': draft.evidence_refs,
            'similar_case_ids': draft.similar_case_ids or [],
            'notified_at': draft.notified_at.isoformat() if draft.notified_at else None,
            'related_case_id': str(draft.related_case_id) if draft.related_case_id else None,
            'skip_reason': draft.skip_reason,
        }
    )
    return data


def close_draft(
    draft_id: str | None,
    *,
    status: str,
    operator: str = '',
    related_case: IncidentCase | None = None,
    skip_reason: str = '',
) -> IncidentCaseDraft | None:
    if not draft_id:
        return None
    try:
        draft = IncidentCaseDraft.objects.get(draft_id=draft_id)
    except (IncidentCaseDraft.DoesNotExist, ValueError):
        return None
    if draft.status != IncidentCaseDraft.STATUS_PENDING:
        return draft
    draft.status = status
    draft.closed_by = operator or draft.closed_by
    if related_case is not None:
        draft.related_case = related_case
    if skip_reason:
        draft.skip_reason = skip_reason
    draft.save(
        update_fields=['status', 'closed_by', 'related_case', 'skip_reason', 'updated_at']
    )
    return draft


def notify_reviewers(draft: IncidentCaseDraft) -> None:
    """保留的兼容占位：不再向外部 IM SDK 发送通知。"""
    return None
