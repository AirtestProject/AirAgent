"""L3 看板 Excel 导出：管线拆解（pipeline_breakdown）与判定明细（L3JudgmentResult）。"""

import io
import textwrap
from collections import defaultdict
from datetime import datetime, timedelta, timezone as dt_timezone
from urllib.parse import quote

from django.http import HttpResponse
from django.utils import timezone
from openpyxl import Workbook
from openpyxl.comments import Comment
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter

from evaluate.services.l3_judgment import STAGE_LABELS

LOCAL_TZ = dt_timezone(timedelta(hours=8))

# 导出时剔除的项目组（与判定明细脚本一致）
EXCLUDED_GROUPS = {'top', '_demo'}

PIPELINE_HEADERS = [
    ('group_name', '项目组', 12),
    ('pipeline_name', '管线', 32),
    ('l3_total', 'L3 需求单数', 14),
    ('l3_total_ratio', 'L3 需求单占比', 14),
    ('pipeline_total', '管线总需求单数', 16),
    ('agent_total', 'Agent 参与需求单数', 18),
    ('agent_total_ratio', 'Agent 参与需求占比', 20),
]

RESULT_HEADERS = [
    ('redmine_id', '单号', 10),
    ('redmine_title', '标题', 46),
    ('pipeline_name', '关联管线', 22),
    ('group_name', '项目组', 10),
    ('related_user', '关联人', 22),
    ('doc_analysis', '文档分析', 12),
    ('case_generation', '用例生成', 12),
    ('test_execution', '测试执行', 12),
    ('result_judgment', '结果判定', 12),
    ('is_agent_led', 'L3判定', 12),
    ('last_updated_at', '最近更新时间', 18),
]

LEVEL_LABELS = {'led': 'Agent 主导', 'involved': '人工主导', 'none': '未达标'}


def _comment(text):
    lines = text.split('\n')
    cols = max((len(line) for line in lines), default=0)
    return Comment(
        text, 'l3-export',
        width=max(320, min(cols * 7, 980)),
        height=max(120, min(len(lines) * 30, 1800)))


def _local(value):
    if not value:
        return ''
    if timezone.is_naive(value):
        value = timezone.make_aware(value, dt_timezone.utc)
    return value.astimezone(LOCAL_TZ).replace(tzinfo=None)


def _wrap(text, width=60, indent='    '):
    chunks = textwrap.wrap(str(text), width=width) or ['']
    return '\n'.join(
        chunk if idx == 0 else indent + chunk
        for idx, chunk in enumerate(chunks))


def _related_names(related_user):
    names = []
    for u in related_user or []:
        name = (u.get('name') or '').strip() or \
            (u.get('email') or '').strip().split('@')[0]
        if name:
            names.append(name)
    return '、'.join(names)


def _duration_text(duration_ms):
    if not duration_ms:
        return '-'
    minutes, seconds = divmod(round(duration_ms / 1000), 60)
    return f'{minutes}分{seconds}秒' if minutes else f'{seconds}秒'


def _output_time_text(value):
    if not value:
        return '-'
    try:
        dt = datetime.fromisoformat(value)
    except (TypeError, ValueError):
        return str(value)
    if timezone.is_naive(dt):
        dt = timezone.make_aware(dt, dt_timezone.utc)
    return dt.astimezone(LOCAL_TZ).strftime('%m-%d %H:%M')


def _signal_text(session):
    lines = ['判断依据 · L3 判定:']
    for idx, key in enumerate(('signal_1', 'signal_2'), start=1):
        sig = session.get(key) or {}
        mark = '✓' if sig.get('hit') else '✗'
        evidence = f" {sig['evidence']}" if sig.get('evidence') else ''
        lines.append(f"{mark} {idx}、{sig.get('name') or key}{evidence}")
    return '\n'.join(lines)


def _session_text(session):
    names = '、'.join(session.get('agent_name') or []) or '-'
    lines = [
        f"✓ {session.get('session_id') or '-'}    {_output_time_text(session.get('invoke_time'))} · {_duration_text(session.get('duration_ms'))}",
        f"Session Link: {_wrap(session.get('session_link') or '-')}",
        names,
        _signal_text(session),
    ]
    return '\n'.join(lines)


def _sessions_text(title, sessions):
    if not sessions:
        return f'{title}（0）'
    blocks = [f'{title}（{len(sessions)}）']
    for session in sessions:
        blocks.extend(['', _session_text(session)])
    return '\n'.join(blocks)


def _coverage_text(stage_result):
    coverage = stage_result.get('agent_coverage') or []
    if not coverage:
        return 'Agent 覆盖（0/0）'
    satisfied_count = sum(1 for item in coverage if item.get('satisfied'))
    lines = [f'Agent 覆盖（{satisfied_count}/{len(coverage)}）']
    for item in coverage:
        mark = '✓' if item.get('satisfied') else '✗'
        link = item.get('session_link') or '-'
        lines.append(f"{mark} {item.get('agent_name') or '-'} -> {item.get('session_id') or '-'}")
        lines.append(f"  Session Link: {_wrap(link)}")
    return '\n'.join(lines)


def _stage_comment(stage_result, stage_key):
    if not stage_result:
        return '无上报记录'
    level = LEVEL_LABELS.get(stage_result.get('level'), '未上报')
    qualified_sessions = stage_result.get('qualified_sessions') or []
    unsatisfied_sessions = stage_result.get('unsatisfied_sessions') or \
        stage_result.get('unqualified_sessions') or []
    lines = [
        f'{level} · {STAGE_LABELS.get(stage_key, stage_key)}',
        '',
        _coverage_text(stage_result),
        '',
        _sessions_text('达标 Session', qualified_sessions),
        '',
        _sessions_text('未满足 Session', unsatisfied_sessions),
        '',
        f"耗时    {_duration_text(stage_result.get('duration_ms'))}（达标 session 合计）",
        f"最后产出  {_output_time_text(stage_result.get('last_output_at'))}",
    ]
    return '\n'.join(lines)


def _led_comment(reason, is_agent_led):
    lines = [f"L3判定: {'是' if is_agent_led else '否'}"]
    summary = (reason or {}).get('summary')
    if summary:
        lines.append(f'结论: {summary}')
    for key, label in (('condition_1', '条件一'), ('condition_2', '条件二'), ('condition_3', '条件三')):
        cond = (reason or {}).get(key) or {}
        if cond:
            met = '满足' if cond.get('met') else '不满足'
            lines.append(f"{label} {met}: {cond.get('detail', '')}")
    return '\n'.join(lines)


def _fill_header(ws, headers):
    ws.append([title for _, title, _ in headers])
    head_fill = PatternFill('solid', fgColor='DCE6F1')
    for idx, (_, _, width) in enumerate(headers, start=1):
        cell = ws.cell(row=1, column=idx)
        cell.font = Font(bold=True)
        cell.fill = head_fill
        cell.alignment = Alignment(horizontal='center', vertical='center')
        ws.column_dimensions[get_column_letter(idx)].width = width
    ws.freeze_panes = 'A2'


def build_pipeline_workbook(rows):
    rows = [r for r in rows if r.get('group_name') not in EXCLUDED_GROUPS]
    wb = Workbook()
    ws = wb.active
    ws.title = 'pipeline统计'
    _fill_header(ws, PIPELINE_HEADERS)
    for row_idx, item in enumerate(rows, start=2):
        for col_idx, (key, _, _) in enumerate(PIPELINE_HEADERS, start=1):
            value = item.get(key)
            cell = ws.cell(row=row_idx, column=col_idx,
                           value='-' if value is None else value)
            if key in ('l3_total_ratio', 'agent_total_ratio') and value is not None:
                cell.number_format = '0.00%'
    return wb


def _write_result_sheet(ws, records):
    _fill_header(ws, RESULT_HEADERS)

    for row_idx, rec in enumerate(records, start=2):
        stage_results = rec.stage_results or {}
        for col_idx, (key, _, _) in enumerate(RESULT_HEADERS, start=1):
            if key in STAGE_LABELS:
                sr = stage_results.get(key)
                cell = ws.cell(
                    row=row_idx, column=col_idx,
                    value=LEVEL_LABELS.get((sr or {}).get('level'), '未上报'))
                cell.comment = _comment(_stage_comment(sr, key))
                cell.alignment = Alignment(horizontal='center', vertical='center')
            elif key == 'related_user':
                ws.cell(row=row_idx, column=col_idx, value=_related_names(rec.related_user))
            elif key == 'pipeline_name':
                ws.cell(row=row_idx, column=col_idx, value=rec.pipeline_name or '未指定管线')
            elif key == 'is_agent_led':
                cell = ws.cell(row=row_idx, column=col_idx,
                               value='Agent 主导' if rec.is_agent_led else '—')
                cell.alignment = Alignment(horizontal='center', vertical='center')
                cell.comment = _comment(_led_comment(rec.reason, rec.is_agent_led))
            elif key == 'last_updated_at':
                cell = ws.cell(
                    row=row_idx, column=col_idx,
                    value=_local(rec.last_updated_at or rec.last_invocation_at))
                cell.number_format = 'yyyy-mm-dd hh:mm'
            else:
                ws.cell(row=row_idx, column=col_idx, value=getattr(rec, key))

        if rec.redmine_url:
            id_cell = ws.cell(row=row_idx, column=1)
            id_cell.hyperlink = rec.redmine_url
            id_cell.font = Font(color='0563C1', underline='single')


def build_result_workbook(records):
    """按项目组拆 sheet：sheet 名 = group_name，组内保持入参顺序。"""
    grouped = defaultdict(list)
    for rec in records:
        if rec.group_name in EXCLUDED_GROUPS:
            continue
        grouped[rec.group_name].append(rec)

    wb = Workbook()
    wb.remove(wb.active)
    for group_name in sorted(grouped):
        ws = wb.create_sheet(title=(group_name or '未分组')[:31])
        _write_result_sheet(ws, grouped[group_name])
    if not wb.sheetnames:
        wb.create_sheet(title='无数据')
    return wb


def xlsx_response(wb, filename):
    buf = io.BytesIO()
    wb.save(buf)
    resp = HttpResponse(
        buf.getvalue(),
        content_type='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet')
    ascii_name = filename.encode('ascii', 'replace').decode('ascii')
    resp['Content-Disposition'] = (
        f'attachment; filename="{ascii_name}"; '
        f"filename*=UTF-8''{quote(filename)}")
    return resp
