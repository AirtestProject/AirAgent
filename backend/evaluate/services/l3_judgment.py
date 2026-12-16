"""L3 判定引擎：环节→需求→管线三层判定，结果写入 L3JudgmentResult。"""
import logging
from collections import defaultdict

from django.conf import settings
from django.db.models import Q

from aiplatform import settings
from evaluate.models import L3InvocationRecord, L3JudgmentResult

logger = logging.getLogger(__name__)

STAGE_LABELS = {
    'doc_analysis': '文档分析',
    'case_generation': '用例生成',
    'test_execution': '测试执行',
    'result_judgment': '结果判定',
}
# 必有环节：缺失则条件二不满足
REQUIRED_STAGES = {'case_generation', 'test_execution', 'result_judgment'}
# 有效执行比例门槛（0-1）
EXECUTION_RATIO_THRESHOLD = 0.5
# duration_ms 上限：5 天（毫秒），超过视为异常数据，夹紧避免 DB 溢出
MAX_DURATION_MS = 5 * 24 * 60 * 60 * 1000
# qastudio issue_ai_rate 接口单次 issues_ids 上限，超出则分批请求
QASTUDIO_ISSUE_IDS_BATCH_SIZE = 100


def _is_idle_session(record):
    return (
        (record.duration_ms is not None and record.duration_ms < 3000)
        and record.interaction_rounds == 0
        and not record.artifact_ref
    )


def _normalize_agent_names(record):
    """提取干净的 agent 名称列表，过滤空字符串。"""
    return [a for a in (record.agent_name or []) if a]


def _record_signals(record, consumed_refs, downstream_consumed_upstream_refs):
    """计算单条记录的 signal_1 / signal_2。"""
    signal_1 = {'name': '产出被采纳', 'hit': False, 'evidence': None}
    signal_2 = {'name': '自动触发', 'hit': False, 'evidence': None}

    produced = list(record.artifact_ref or [])
    matched = [ref for ref in produced if ref in consumed_refs]
    if matched:
        signal_1 = {'name': '产出被采纳', 'hit': True,
                     'evidence': f'artifact_ref={matched} 被下游环节采纳'}
    elif produced and downstream_consumed_upstream_refs:
        signal_1 = {'name': '产出被采纳', 'hit': True,
                     'evidence': f'artifact_ref={downstream_consumed_upstream_refs} 被下游环节采纳'}

    if record.trigger_type == 'auto' and record.trigger_source_ref:
        signal_2 = {'name': '自动触发', 'hit': True,
                     'evidence': f'trigger_type=auto, source={record.trigger_source_ref}'}

    return signal_1, signal_2


def judge_stage_level(records, consumed_refs=frozenset(), downstream_consumed_upstream_refs=None):
    """对一组同 redmine_id+stage 的调用记录判定档位（按 agent 聚合）。

    每个出现过的 agent 至少有一个 led（命中 signal_1 或 signal_2）的 session，
    则环节判 led。若 agent_name 全为空（脏数据兜底），沿用旧并集逻辑。

    consumed_refs: 本需求「下游环节」消费过的上层工件指针集合。
    downstream_consumed_upstream_refs: 下游 consumed_artifact_ref（stage 级 fallback）。

    返回 {level, agent_name, agent_coverage, qualified_sessions, unsatisfied_agents,
          session_id, session_link, output_count, duration_ms,
          last_output_at, execution_ratio, signal_1, signal_2}。
    """
    empty = {
        'level': 'none',
        'agent_name': [],
        'agent_coverage': [],
        'qualified_sessions': [],
        'unqualified_sessions': [],
        'unsatisfied_agents': [],
        'session_id': '',
        'session_link': '',
        'output_count': 0,
        'duration_ms': None,
        'last_output_at': None,
        'execution_ratio': None,
        'signal_1': {'name': '产出被采纳', 'hit': False, 'evidence': None},
        'signal_2': {'name': '自动触发', 'hit': False, 'evidence': None},
    }
    if not records:
        return empty

    # 旧逻辑会过滤 idle session（duration_ms < 3000、无交互、无产物），导致自动触发信号被忽略。
    # 现在保留所有记录参与判定。
    effective = list(records)

    # ── 逐条计算信号 ──
    rec_info = []  # [(record, agent_names, signal_1, signal_2, is_led)]
    for r in effective:
        s1, s2 = _record_signals(r, consumed_refs, downstream_consumed_upstream_refs)
        names = _normalize_agent_names(r)
        rec_info.append((r, names, s1, s2, s1['hit'] or s2['hit']))

    # ── agent 全集 ──
    all_agents = set()
    for _, names, _, _, _ in rec_info:
        all_agents.update(names)

    # ── 按 agent 聚合：每个 agent 是否有至少一个 led record ──
    unsatisfied_agents = []
    agent_satisfied = {}  # agent -> (record, agent_names, signal_1, signal_2) (最新的 led session)
    by_time_desc = sorted(rec_info, key=lambda x: x[0].invoke_time, reverse=True)
    if all_agents:
        for agent in sorted(all_agents):
            for r, names, s1, s2, is_led in by_time_desc:
                if agent in names and is_led:
                    agent_satisfied[agent] = (r, names, s1, s2)
                    break
            else:
                unsatisfied_agents.append(agent)
        level = 'led' if not unsatisfied_agents else 'involved'
    else:
        # agent 全集为空 → 无法判定 agent 主导
        level = 'involved'

    # ── agent_coverage（达标取最新达标 session，未达标取最新上报 session）──
    agent_coverage = []
    agent_latest = {}
    for agent in sorted(all_agents):
        for r, names, s1, s2, _ in by_time_desc:
            if agent in names:
                agent_latest[agent] = (r, s1, s2)
                break

    for agent in sorted(all_agents):
        info = agent_satisfied.get(agent)
        if info:
            r, _, _, _ = info
            agent_coverage.append({
                'agent_name': agent,
                'satisfied': True,
                'session_id': r.session_id or '',
                'session_link': r.session_link or (
                    f'{settings.LOCAL_HOST}/?session={r.session_id}' if r.session_id else ''),
            })
        else:
            info = agent_latest.get(agent)
            r = info[0] if info else None
            agent_coverage.append({
                'agent_name': agent,
                'satisfied': False,
                'session_id': r.session_id or '' if r else '',
                'session_link': (r.session_link or (
                    f'{settings.LOCAL_HOST}/?session={r.session_id}' if r.session_id else '')) if r else '',
            })
    if not agent_coverage:
        r = by_time_desc[0][0]
        agent_coverage.append({
            'agent_name': '无上报 Agent',
            'satisfied': False,
            'session_id': r.session_id or '',
            'session_link': r.session_link or (
                f'{settings.LOCAL_HOST}/?session={r.session_id}' if r.session_id else ''),
        })

    # ── qualified_sessions / unqualified_sessions（每个 agent 只保留最新 session，同 session 合并 agent）──
    qualified_by_sid = {}
    for agent in sorted(agent_satisfied):
        r, _, s1, s2 = agent_satisfied[agent]
        sid = r.session_id or ''
        if sid not in qualified_by_sid:
            qualified_by_sid[sid] = {
                'session_id': sid,
                'session_link': r.session_link or (
                    f'{settings.LOCAL_HOST}/?session={r.session_id}' if r.session_id else ''),
                'agent_name': [],
                'invoke_time': r.invoke_time.isoformat(),
                'duration_ms': r.duration_ms,
                'signal_1': s1,
                'signal_2': s2,
                '_invoke_time': r.invoke_time,
            }
        qualified_by_sid[sid]['agent_name'].append(agent)
    qualified_sessions = sorted(
        qualified_by_sid.values(), key=lambda item: item['_invoke_time'], reverse=True)
    for qs in qualified_sessions:
        qs.pop('_invoke_time')

    unqualified_by_sid = {}
    for agent in sorted(unsatisfied_agents):
        info = agent_latest.get(agent)
        if not info:
            continue
        r, s1, s2 = info
        sid = r.session_id or ''
        if sid not in unqualified_by_sid:
            unqualified_by_sid[sid] = {
                'session_id': sid,
                'session_link': r.session_link or (
                    f'{settings.LOCAL_HOST}/?session={r.session_id}' if r.session_id else ''),
                'agent_name': [],
                'invoke_time': r.invoke_time.isoformat(),
                'duration_ms': r.duration_ms,
                'signal_1': s1,
                'signal_2': s2,
                '_invoke_time': r.invoke_time,
            }
        unqualified_by_sid[sid]['agent_name'].append(agent)
    unqualified_sessions = sorted(
        unqualified_by_sid.values(), key=lambda item: item['_invoke_time'], reverse=True)
    for uqs in unqualified_sessions:
        uqs.pop('_invoke_time')

    # ── 环节级汇总信号（并集，向后兼容）──
    signal_1 = {'name': '产出被采纳', 'hit': False, 'evidence': None}
    signal_2 = {'name': '自动触发', 'hit': False, 'evidence': None}
    for _, _, s1, s2, _ in rec_info:
        if not signal_1['hit'] and s1['hit']:
            signal_1 = s1
        if not signal_2['hit'] and s2['hit']:
            signal_2 = s2

    # ── pick: 展示用 session（最新 led，兜底最新）──
    by_time = sorted(effective, key=lambda r: r.invoke_time, reverse=True)
    pick = by_time[0]
    if level == 'led':
        for r, _, _, _, is_led in sorted(
                rec_info, key=lambda x: x[0].invoke_time, reverse=True):
            if is_led:
                pick = r
                break

    pick_names = _normalize_agent_names(pick)

    # duration_ms = 达标 session 合计；无达标 session 时为空
    qualified_durations = [qs['duration_ms'] for qs in qualified_sessions if qs.get('duration_ms')]
    total_duration = sum(qualified_durations) if qualified_durations else None

    return {
        'level': level,
        # 'agent_name': sorted(all_agents) if all_agents else pick_names,
        'agent_coverage': agent_coverage,
        'qualified_sessions': qualified_sessions,
        'unqualified_sessions': unqualified_sessions,
        'unsatisfied_agents': unsatisfied_agents,
        # 'session_id': pick.session_id or '',
        # 'session_link': pick.session_link or (
        #     f'{settings.LOCAL_HOST}/?session={pick.session_id}' if pick.session_id else ''),
        # 'output_count': pick.output_count,
        'duration_ms': total_duration,
        'last_output_at': pick.invoke_time.isoformat(),
        'execution_ratio': pick.execution_ratio,
        # 'signal_1': signal_1,
        # 'signal_2': signal_2,
    }


def _report_order_key(record):
    """上报时间排序 key：reported_at 优先，相同则比 created_at，再相同比 id。"""
    return (record.reported_at or record.created_at, record.created_at, record.id)


def _build_judgment(redmine_id, group_name, records):
    """纯内存计算单个需求判定，返回 L3JudgmentResult 实例（未持久化）。

    type=internal 为平台内部自动上报，不可能出现「还没执行完/没上报/上报失败」，
    不作为判定依据，直接排除。
    """
    records = [r for r in records if r.type != 'internal']
    if not records:
        return None

    # agent_name 前缀合并：同单内若同时存在 {group_name}-{name} 和 {name}，视为同一 agent，
    # 统一为长名（带前缀），仅改内存不写 DB
    all_names = set()
    for r in records:
        all_names.update(a for a in (r.agent_name or []) if a)
    prefix = f'{group_name}-'
    prefix_map = {}
    for name in list(all_names): 
        long_name = prefix + name
        if long_name in all_names:
            prefix_map[name] = long_name
    if prefix_map:
        for r in records:
            r.agent_name = [prefix_map.get(a, a) for a in (r.agent_name or []) if a]

    by_stage = defaultdict(list)
    for r in records:
        by_stage[r.stage].append(r)

    # 每个环节消费的上层工件集合，按 STAGES 顺序区分上下游
    stage_order = list(STAGE_LABELS)
    consumed_by_stage = defaultdict(set)
    for r in records:
        consumed_by_stage[r.stage] |= set(r.consumed_artifact_ref or [])

    # 预计算：哪些 stage 因「下游 consumed_upstream」而命中 signal_1
    # 规则：下游环节 consumed_artifact_ref 非空时，
    #       只让紧邻的上一个有产出的环节命中，而非所有上游
    consumed_upstream_evidence = {}  # stage -> [refs]
    for s_idx, s in enumerate(stage_order):
        ds_recs = by_stage.get(s, [])
        for dr in ds_recs:
            # if not (dr.consumed_upstream and (dr.consumed_artifact_ref or [])):
            if not (dr.consumed_artifact_ref or []):
                continue
            # 从 s 往前找第一个有记录的环节
            for prev_idx in range(s_idx - 1, -1, -1):
                prev_stage = stage_order[prev_idx]
                if by_stage.get(prev_stage):
                    consumed_upstream_evidence.setdefault(prev_stage, []).extend(
                        dr.consumed_artifact_ref)
                    break

    stage_results = {}
    for stage, recs in by_stage.items():
        # 严格下游：仅索引更大的环节消费本环节产出，才算「被采纳」
        idx = stage_order.index(stage) if stage in stage_order else len(stage_order)
        downstream_consumed = set()
        for s in stage_order[idx + 1:]:
            downstream_consumed |= consumed_by_stage.get(s, set())
        downstream_consumed_upstream_refs = consumed_upstream_evidence.get(stage, [])
        stage_results[stage] = judge_stage_level(recs, downstream_consumed, downstream_consumed_upstream_refs)

    # ── 条件一：测试执行有效比例 ≥ 50% ──
    te = stage_results.get('test_execution')
    te_ratio = te['execution_ratio'] if te else None
    if te and te_ratio is not None:
        ratio_pct = round(te_ratio * 100, 1)
        cond1_pass = te_ratio >= EXECUTION_RATIO_THRESHOLD
        cond1_detail = f'有效比例 {ratio_pct}% {"≥" if cond1_pass else "<"} 50%'
    elif te:
        cond1_pass = False
        cond1_detail = '无有效比例数据'
    else:
        cond1_pass = False
        cond1_detail = '该环节未涉及，无有效比例数据'

    # ── 条件二：关键环节均为 Agent 主导 ──
    missing = REQUIRED_STAGES - set(stage_results.keys())
    cond2_stages = {}
    non_led = []
    for s in STAGE_LABELS:
        sr = stage_results.get(s)
        if sr is None:
            cond2_stages[s] = 'missing'
            if s in REQUIRED_STAGES:
                non_led.append(s)
        elif sr['level'] == 'led':
            cond2_stages[s] = 'led'
        else:
            cond2_stages[s] = 'not_led'
            non_led.append(s)

    cond2_pass = not non_led
    if cond2_pass:
        cond2_detail = '已执行环节均为 Agent 主导'
    else:
        parts = []
        missing_names = [STAGE_LABELS[s] for s in non_led if s in missing]
        if missing_names:
            parts.append(f'{"/".join(missing_names)} 环节未涉及')
        for s in non_led:
            if s in missing:
                continue
            sr = stage_results[s]
            unsatisfied = sr.get('unsatisfied_agents', [])
            if unsatisfied:
                parts.append(f'{STAGE_LABELS[s]} 未达标 Agent: {"/".join(unsatisfied)}')
            else:
                parts.append(f'{STAGE_LABELS[s]} 为人工主导')
        cond2_detail = '；'.join(parts)

    # ── 条件三：需求管理系统工单已关单 ──
    closed_records = [r for r in records if r.redmine_closed_on]
    cond3_pass = bool(closed_records)
    if cond3_pass:
        latest_closed = max(
            (r.redmine_closed_on for r in closed_records if r.redmine_closed_on), default=None)
        latest_status = next((r.redmine_status for r in closed_records if r.redmine_status), '')
        cond3_detail = f'已关单，状态：{latest_status or "已关闭"}'
        if latest_closed:
            cond3_detail += f'，关闭时间：{latest_closed.strftime("%Y-%m-%d %H:%M")}'
    else:
        latest_closed = None
        latest_status = next((r.redmine_status for r in records if r.redmine_status), '')
        cond3_detail = f'未关单，状态：{latest_status or "未知"}'

    is_agent_led = cond1_pass and cond2_pass and cond3_pass

    if is_agent_led:
        summary = '三项条件均满足 → 判定为 Agent 主导 (L3)'
    else:
        fail_parts = []
        if not cond1_pass:
            fail_parts.append(cond1_detail)
        if not cond2_pass:
            fail_parts.append(cond2_detail)
        if not cond3_pass:
            fail_parts.append(cond3_detail)
        summary = '未满足：' + '；'.join(fail_parts)

    reason = {
        'condition_1': {
            'met': cond1_pass,
            'execution_ratio': te_ratio,
            'detail': cond1_detail,
        },
        'condition_2': {
            'met': cond2_pass,
            'stages': cond2_stages,
            'detail': cond2_detail,
        },
        'condition_3': {
            'met': cond3_pass,
            'status': latest_status,
            'closed_on': latest_closed.isoformat() if latest_closed else None,
            'detail': cond3_detail,
        },
        'summary': summary,
    }

    meta = max(records, key=_report_order_key)
    last_invoke = max(r.invoke_time for r in records)
    last_updated_at = max(
        (r.updated_at for r in records if r.updated_at is not None), default=None)

    # 合并所有 record 的 related_user，按 email 去重
    seen_emails = set()
    related_user = []
    for r in records:
        for u in (r.related_user or []):
            email = u.get('email', '')
            if email and email not in seen_emails:
                seen_emails.add(email)
                related_user.append(u)

    return L3JudgmentResult(
        redmine_id=redmine_id,
        redmine_url=meta.redmine_url,
        redmine_title=meta.redmine_title,
        group_name=group_name,
        pipeline_name=meta.pipeline_name or next(
            (r.pipeline_name for r in sorted(
                records, key=_report_order_key, reverse=True) if r.pipeline_name),
            '',
        ),
        related_user=related_user,
        stage_results=stage_results,
        reason=reason,
        is_agent_led=is_agent_led,
        last_invocation_at=last_invoke,
        last_updated_at=last_updated_at,
        version=meta.version or '',
        version_id=meta.version_id or '',
        root_id=meta.root_id or '',
        redmine_status=latest_status or '',
        redmine_is_closed=cond3_pass,
        redmine_closed_on=latest_closed,
        visible=True,
    )


def _fix_manual_trigger_type(records):
    """项目专项：trigger_type=manual 且关联 session 为手动触发、first_message 含「全流程测试」时，
    将 trigger_type 改为 auto 并补 trigger_source_ref。在判定前调用，确保信号计算正确。
    适用项目组由 ``L3_MANUAL_TRIGGER_FIX_GROUP`` 配置，未配置则跳过。"""
    fix_group = getattr(settings, 'L3_MANUAL_TRIGGER_FIX_GROUP', '')
    if not fix_group:
        return
    from agent.models import ChatSession

    candidates = [r for r in records if r.group_name == fix_group \
        and r.trigger_type == 'manual' and r.session_id]
    if not candidates:
        return

    session_ids = {r.session_id for r in candidates}
    manual_kw_sids = set(
        ChatSession.objects.filter(
            session_id__in=session_ids,
            trigger='manual',
            first_message__contains='全流程测试',
        ).values_list('session_id', flat=True)
    )
    if not manual_kw_sids:
        return

    changed = []
    for r in candidates:
        if r.session_id in manual_kw_sids:
            r.trigger_type = 'auto'
            r.trigger_source_ref = r.trigger_source_ref or 'agent_orchestration'
            changed.append(r)
    if changed:
        L3InvocationRecord.objects.bulk_update(changed, ['trigger_type', 'trigger_source_ref'])
        logger.info(f"[L3] _fix_manual_trigger_type: updated {len(changed)} {fix_group} records")


def _fill_agent_name_from_chatsession(records):
    """agent_name 为空列表的记录，按 session_id 关联 ChatSession.agent_names 回填。"""
    from agent.models import ChatSession

    need = {}  # session_id -> [record, ...]
    for r in records:
        names = r.agent_name
        if isinstance(names, str):
            names = [names] if names else []
        if not [a for a in (names or []) if a] and r.session_id:
            need.setdefault(r.session_id, []).append(r)
    if not need:
        return

    rows = ChatSession.objects.filter(
        session_id__in=set(need),
    ).exclude(agent_names=[]).values_list('session_id', 'agent_names')

    changed = []
    for sid, agent_names in rows:
        if not agent_names:
            continue
        for r in need.get(sid, ()):
            r.agent_name = agent_names
            changed.append(r)
    if changed:
        L3InvocationRecord.objects.bulk_update(changed, ['agent_name'])
        logger.info(f"[L3] _fill_agent_name_from_chatsession: backfilled {len(changed)} records")


def _strip_agent_name_prefix(records):
    """[已弃用，保留备回退] 基于 ChatSession.agent_names 去前缀的方案。
    替代方案：_build_judgment 内基于同单 agent_name 集合合并。"""
    # from agent.models import ChatSession
    #
    # candidates = [r for r in records if r.type == 'agent' and r.session_id
    #               and any(a for a in (r.agent_name or []) if a)]
    # if not candidates:
    #     return
    #
    # sids = {r.session_id for r in candidates}
    # session_agents = {}  # session_id -> set(agent_name)
    # for sid, names in ChatSession.objects.filter(
    #         session_id__in=sids).values_list('session_id', 'agent_names'):
    #     if names:
    #         session_agents[sid] = set(names)
    #
    # changed = []
    # for r in candidates:
    #     cs_names = session_agents.get(r.session_id)
    #     if not cs_names:
    #         continue
    #     new_names = []
    #     modified = False
    #     for a in r.agent_name:
    #         if not a:
    #             continue
    #         if a in cs_names:
    #             new_names.append(a)
    #         elif '-' in a:
    #             stripped = a.split('-', 1)[1]
    #             if stripped in cs_names:
    #                 new_names.append(stripped)
    #                 modified = True
    #             else:
    #                 new_names.append(a)
    #         else:
    #             new_names.append(a)
    #     if modified:
    #         r.agent_name = new_names
    #         changed.append(r)
    # if changed:
    #     logger.info(f"[L3] _strip_agent_name_prefix: fixed {len(changed)} records (in-memory only)")
    pass


def _fill_duration_from_chatsession(records):
    """duration_ms 为 0/空的调用记录，按 session_id 关联 ChatSession 计算耗时回填。"""
    from agent.models import ChatSession

    rec_need = defaultdict(list)  # session_id -> [L3InvocationRecord, ...]
    for r in records:
        if not r.duration_ms and r.session_id:
            rec_need[r.session_id].append(r)
    if not rec_need:
        return

    by_sid = {}
    rows = ChatSession.objects.filter(
        session_id__in=set(rec_need)).values(
        'session_id', 'created_at', 'end_at', 'updated_at')
    from django.utils import timezone as tz
    for row in rows:
        if not row['created_at']:
            continue
        end = row['end_at'] or row['updated_at'] or tz.now()
        ms = int((end - row['created_at']).total_seconds() * 1000)
        # duration_ms 是 IntegerField，PostgreSQL integer 上限 2^31-1；异常大的会话时长
        # （end_at 与 created_at 相距过远）会溢出。夹紧到上限避免 DataError 中断整个判定。
        by_sid.setdefault(row['session_id'], min(max(ms, 0), MAX_DURATION_MS))

    changed = []
    for sid, recs in rec_need.items():
        ms = by_sid.get(sid)
        if ms is None:
            continue
        for r in recs:
            r.duration_ms = ms
            changed.append(r)
    if changed:
        L3InvocationRecord.objects.bulk_update(changed, ['duration_ms'])


def _bulk_judge(keys, qs=None):
    """批量判定：1 次查询 + 内存分组 + 1 次 bulk upsert。

    keys: [(redmine_id, group_name), ...] 或 [redmine_id, ...] (兼容旧调用)
    """
    if not keys:
        return 0

    if qs is None:
        qs = L3InvocationRecord.objects.all()

    # 提取 redmine_id 集合用于 SQL 过滤
    redmine_ids = set(k[0] if isinstance(k, (list, tuple)) else k for k in keys)
    try:
        from evaluate.services.l3_pipeline import sync_redmine_issue_status
        keyed = [k for k in keys if isinstance(k, (list, tuple)) and len(k) >= 2]
        if keyed:
            by_group = defaultdict(list)
            for rid, gname in keyed:
                by_group[gname].append(rid)
            for gname, rids in by_group.items():
                sync_redmine_issue_status(gname, rids, first_time_only=True)
        else:
            sync_redmine_issue_status(redmine_ids=redmine_ids, first_time_only=True)
    except Exception as e:
        logger.exception(f"[L3] sync_redmine_issue_status 失败: {e}")

    record_filter = Q()
    for key in keys:
        if isinstance(key, (list, tuple)):
            record_filter |= Q(redmine_id=key[0], group_name=key[1])
        else:
            record_filter |= Q(redmine_id=key)
    all_records = list(qs.filter(record_filter).order_by('invoke_time'))

    try:
        _fix_manual_trigger_type(all_records)
    except Exception as e:
        logger.exception(f"[L3] fix_manual_trigger_type 失败: {e}")

    try:
        _fill_agent_name_from_chatsession(all_records)
    except Exception as e:
        logger.exception(f"[L3] fill_agent_name_from_chatsession 失败: {e}")

    # _strip_agent_name_prefix 已弃用，前缀合并移至 _build_judgment 内
    # try:
    #     _strip_agent_name_prefix(all_records)
    # except Exception as e:
    #     logger.exception(f"[L3] strip_agent_name_prefix 失败: {e}")

    try:
        _fill_duration_from_chatsession(all_records)
    except Exception as e:
        logger.exception(f"[L3] 计算耗时失败: {e}")

    by_key = defaultdict(list)
    for r in all_records:
        by_key[(r.redmine_id, r.group_name)].append(r)

    results = []
    for (rid, gname), recs in by_key.items():
        jr = _build_judgment(rid, gname, recs)
        if jr is not None:
            results.append(jr)

    if results:
        update_fields = [
            'redmine_url', 'redmine_title', 'pipeline_name', 'related_user',
            'stage_results', 'reason', 'is_agent_led', 'last_invocation_at', 'last_updated_at', 'computed_at',
            'version', 'version_id', 'root_id',
            'redmine_status', 'redmine_is_closed', 'redmine_closed_on', 'visible',
        ]
        from django.utils import timezone
        now = timezone.now()
        for obj in results:
            obj.computed_at = now

        # 分离已有 / 新增，避免 ON CONFLICT 消耗自增序列导致 id 不连续
        existing = {
            (r['redmine_id'], r['group_name']): r
            for r in L3JudgmentResult.objects.filter(
                redmine_id__in=[o.redmine_id for o in results],
            ).values('id', 'redmine_id', 'group_name', 'visible', 'visible_on_report', 'hidden_at')
        }
        to_create, to_update = [], []
        for obj in results:
            key = (obj.redmine_id, obj.group_name)
            previous = existing.get(key)
            if previous:
                obj.id = previous['id']
                if not previous['visible']:
                    hidden_at = previous['hidden_at']
                    obj.visible = bool(previous['visible_on_report'] and hidden_at and any(
                        (r.reported_at or r.created_at) > hidden_at
                        for r in by_key[key]
                        if r.reported_at or r.created_at
                    ))
                to_update.append(obj)
            else:
                to_create.append(obj)
        if to_create:
            L3JudgmentResult.objects.bulk_create(to_create)
        if to_update:
            L3JudgmentResult.objects.bulk_update(to_update, update_fields)
    return len(results)


def judge_requirement(redmine_id, group_name=''):
    """单需求判定（兼容外部调用，如手动触发）。"""
    _bulk_judge([(redmine_id, group_name)])


if not settings.DEBUG:
    EXCLUDED_GROUPS = {'_demo', 'top'}
else:
    EXCLUDED_GROUPS = set()


def compute_all(group_name=None, pipeline_name=None, redmine_ids=None):
    """全量计算入口。返回计算的需求数。"""
    qs = L3InvocationRecord.objects.filter(
        type__in=['agent', 'external'],
    ).exclude(group_name__in=EXCLUDED_GROUPS)
    if group_name:
        qs = qs.filter(group_name=group_name)
    if pipeline_name:
        qs = qs.filter(pipeline_name=pipeline_name)
    if redmine_ids:
        qs = qs.filter(redmine_id__in=redmine_ids)

    hidden_pairs = L3JudgmentResult.objects.filter(visible=False)
    if redmine_ids:
        hidden_pairs = hidden_pairs.filter(redmine_id__in=redmine_ids)
    hidden_q = Q()
    for rid, gname in hidden_pairs.values_list('redmine_id', 'group_name'):
        hidden_q |= Q(redmine_id=rid, group_name=gname)
    if hidden_q:
        qs = qs.exclude(hidden_q)

    keys = list(qs.values_list('redmine_id', 'group_name').distinct())
    return _bulk_judge(keys, qs=qs)


def compute_incremental():
    """增量计算：取最近 10 分钟有变更的需求重新判定。返回计算数。"""
    from django.utils import timezone
    from datetime import timedelta
    cutoff = timezone.now() - timedelta(minutes=10)
    keys = list(
        L3InvocationRecord.objects
        .filter(updated_at__gte=cutoff, type__in=['agent', 'external'])
        .exclude(group_name__in=EXCLUDED_GROUPS)
        .values_list('redmine_id', 'group_name')
        .distinct()
    )
    return _bulk_judge(keys)


def _qa_users(members):
    """取工单成员中的「跟进QA」，返回 [{email, name}]（name 去掉首字母前缀）。"""
    out = []
    for m in members or []:
        if m.get('field') != '跟进QA':
            continue
        email = (m.get('email') or '').strip()
        name = (m.get('name') or '').strip()
        if len(name) > 1 and name[0].isascii() and name[0].isupper():
            name = name[1:]
        if email:
            out.append({'email': email, 'name': name})
    return out


def _apply_ticket(obj, ticket):
    """用工单回填 obj 的 url/title/version/跟进QA（就地修改），有变更返回 True。"""
    if ticket is None:
        return False
    changed = False
    if not obj.redmine_url and ticket.source_url:
        obj.redmine_url = ticket.source_url
        changed = True
    if not obj.redmine_title and ticket.title:
        obj.redmine_title = ticket.title
        changed = True
    if not obj.version and ticket.version:
        obj.version = ticket.version
        changed = True
    if not obj.version_id and ticket.version_id:
        obj.version_id = ticket.version_id
        changed = True
    if not obj.root_id and ticket.root_id:
        obj.root_id = ticket.root_id
        changed = True
    qa = _qa_users(ticket.members)
    if qa:
        merged = list(obj.related_user or [])
        seen = {u.get('email', '') for u in merged}
        for u in qa:
            if u['email'] not in seen:
                seen.add(u['email'])
                merged.append(u)
        if len(merged) != len(obj.related_user or []):
            obj.related_user = merged
            changed = True
    return changed


def sync_redmine_meta():
    """离线同步：近半小时有变更、且 redmine_url/redmine_title/related_user 任一为空的
    L3 记录，从 SessionRedmineTicket 回填，并把工单成员中的「跟进QA」补进 related_user。
    返回同步条数。"""
    from datetime import timedelta

    from django.utils import timezone

    from agent.models import SessionRedmineTicket

    cutoff = timezone.now() - timedelta(minutes=120)
    empty = Q(redmine_url='') | Q(redmine_title='') | Q(related_user=[]) | Q(version_id='')
    records = list(L3InvocationRecord.objects.filter(empty, updated_at__gte=cutoff))
    judgments = list(L3JudgmentResult.objects.filter(empty, computed_at__gte=cutoff))
    if not records and not judgments:
        return 0

    # (group_name, redmine_id) 定位工单：不同项目组同单号互不干扰
    pairs = {(r.group_name, r.redmine_id) for r in records}
    pairs |= {(j.group_name, j.redmine_id) for j in judgments}
    pairs = {p for p in pairs if p[0] and p[1]}
    if not pairs:
        return 0

    tickets = (
        SessionRedmineTicket.objects
        .filter(session__group__name__in={p[0] for p in pairs},
                issue_id__in={p[1] for p in pairs})
        .select_related('session__group')
    )
    by_pair = {}  # (group_name, issue_id) -> 最新 ticket
    for t in tickets:
        key = (t.session.group.name, t.issue_id)
        cur = by_pair.get(key)
        if cur is None or t.updated_at > cur.updated_at:
            by_pair[key] = t

    touched = 0
    updated = [
        r for r in records if _apply_ticket(r, by_pair.get((r.group_name, r.redmine_id)))
    ]
    if updated:
        L3InvocationRecord.objects.bulk_update(
            updated, ['redmine_url', 'redmine_title', 'related_user',
                      'version', 'version_id', 'root_id'])
        touched += len(updated)

    updated = [
        j for j in judgments if _apply_ticket(j, by_pair.get((j.group_name, j.redmine_id)))
    ]
    if updated:
        L3JudgmentResult.objects.bulk_update(
            updated, ['redmine_url', 'redmine_title', 'related_user',
                      'version', 'version_id', 'root_id'])
        touched += len(updated)
    return touched


def report_l3_invocation(*, redmine_id, group_name, stage, redmine_url='',
                         redmine_title='', pipeline_name='', session_id='',
                         trigger_type='auto', trigger_event='', trigger_source_ref='',
                         agent_name='', reported_by=None, **extra):
    """平台内部自动上报一条 L3InvocationRecord（upsert 语义）。

    由 GenericAgnoTriggerView 等内部触发点调用，type=internal, trigger_type=auto。
    extra 支持传入任意 L3InvocationRecord 合法字段（如 related_user、artifact_ref、
    output_count、consumed_upstream、platform 等），会覆盖 defaults。
    """
    import logging
    from django.utils import timezone
    logger = logging.getLogger(__name__)

    if not redmine_id or not stage:
        logger.warning('[L3] report_l3_invocation 跳过: redmine_id=%s stage=%s', redmine_id, stage)
        return None

    defaults = {
        'redmine_url': redmine_url,
        'redmine_title': redmine_title,
        'type': 'internal',
        'pipeline_name': pipeline_name,
        'invoke_time': timezone.now(),
        'interaction_rounds': 1,
        'trigger_type': trigger_type,
        'trigger_event': trigger_event or 'agno_trigger',
        'trigger_source_ref': trigger_source_ref or redmine_url,
        'agent_name': agent_name if isinstance(agent_name, list) else ([agent_name] if agent_name else []),
        'platform': 'aiplatform',
        'reported_by': reported_by,
    }
    # extra 中的合法字段覆盖 defaults（排除唯一键字段，避免破坏 upsert 语义）
    lookup_fields = {'redmine_id', 'group_name', 'stage', 'session_id'}
    valid_fields = {f.name for f in L3InvocationRecord._meta.get_fields()
                    if getattr(f, 'concrete', False)} - lookup_fields
    for key, value in extra.items():
        if key in valid_fields:
            defaults[key] = value

    lookup = dict(redmine_id=redmine_id, group_name=group_name,
                   stage=stage, session_id=session_id)
    if L3InvocationRecord.objects.filter(**lookup).exists():
        logger.info('[L3] auto-report skipped (exists): redmine=%s stage=%s session=%s',
                     redmine_id, stage, session_id)
        return False
    L3InvocationRecord.objects.create(**lookup, **defaults)
    logger.info('[L3] auto-reported redmine=%s stage=%s created=True', redmine_id, stage)
    return True


def sync_qastudio_execution_ratio(group_name=None, redmine_ids=None):
    """从 QAStudio 同步 L3InvocationRecord 的 execution_ratio。

    当 group_name/redmine_ids 指定时，强制重拉（忽略 qastudio_requested 和时间窗口）；
    否则只处理 qastudio_requested=False、12 小时内更新的记录。
    group_name → qastudio project 通过 OtherPlatformGroupMapping(other_platform='qastudio') 映射，
    无映射则 fallback 到 group_name.lower()。
    返回更新条数。
    """
    import requests
    from django.conf import settings
    from api.models import OtherPlatformGroupMapping

    base_url = getattr(settings, 'QASTUDIO_API_URL', '')
    token = getattr(settings, 'QASTUDIO_TOKEN', '')
    if not base_url or not token:
        logger.warning('[L3] QASTUDIO_API_URL or QASTUDIO_TOKEN not configured, skip')
        return 0

    from datetime import timedelta
    from django.utils import timezone

    if group_name and redmine_ids:
        judgments = list(
            L3InvocationRecord.objects.filter(
                group_name=group_name,
                redmine_id__in=redmine_ids,
                stage__in=['test_execution', 'result_judgment'],
            ).exclude(redmine_id='').exclude(group_name='')
        )
    else:
        cutoff = timezone.now() - timedelta(minutes=60 * 12)
        judgments = list(
            L3InvocationRecord.objects.filter(
                qastudio_requested=False,
                updated_at__gte=cutoff,
                stage__in=['test_execution', 'result_judgment'],
            ).exclude(redmine_id='').exclude(group_name='')
        )
    if not judgments:
        return 0

    # 判定（_build_judgment 条件一）只读 test_execution 的 execution_ratio，
    # 因此每个待处理 redmine_id 的 test_execution 记录必须一并同步——即使它本身
    # 不满足上面的筛选条件（如已 qastudio_requested=True 或超出时间窗口）。
    pairs = {(j.group_name, j.redmine_id) for j in judgments}
    have_te = {(j.group_name, j.redmine_id) for j in judgments if j.stage == 'test_execution'}
    need_te = pairs - have_te
    if need_te:
        extra = L3InvocationRecord.objects.filter(
            stage='test_execution',
            group_name__in={g for g, _ in need_te},
            redmine_id__in={r for _, r in need_te},
        )
        judgments.extend(r for r in extra if (r.group_name, r.redmine_id) in need_te)

    group_names = {j.group_name for j in judgments}
    mapping = dict(
        OtherPlatformGroupMapping.objects.filter(
            other_platform='qastudio',
            group_name__in=group_names,
        ).values_list('group_name', 'other_platform_group_name')
    )

    by_project = defaultdict(list)
    for j in judgments:
        project = mapping.get(j.group_name, j.group_name.lower())
        by_project[project].append(j)

    def _fetch_project(project):
        """请求单个 project（ids 过多时分批请求），返回 (project, [data, ...]) 或 (project, None)。"""
        issue_ids = list({j.redmine_id for j in by_project[project]})
        headers = {'Authorization': f'Token {token}'}
        data_list = []
        try:
            for i in range(0, len(issue_ids), QASTUDIO_ISSUE_IDS_BATCH_SIZE):
                chunk = issue_ids[i:i + QASTUDIO_ISSUE_IDS_BATCH_SIZE]
                resp = requests.get(
                    f'{base_url}/api/v1/open-apis/common/issue_ai_rate/',
                    headers=headers,
                    params={'project': project, 'issues_ids': ','.join(chunk)},
                    timeout=30,
                )
                resp.raise_for_status()
                data = resp.json()
                logger.info('[L3] qastudio project=%s response: %s', project, data)
                data_list.append(data)
        except Exception:
            logger.exception('[L3] qastudio request failed for project=%s', project)
            return project, None
        return project, data_list

    from concurrent.futures import ThreadPoolExecutor, as_completed
    updated = []
    with ThreadPoolExecutor(max_workers=min(8, len(by_project))) as pool:
        futures = {pool.submit(_fetch_project, p): p for p in by_project}
        for future in as_completed(futures):
            project, data_list = future.result()
            if data_list is None:
                continue

            ratio_map = {}
            pending_sync_ids = set()
            fail_reason = {}
            for data in data_list:
                if data.get('status') == 'success':
                    for item in (data.get('data', {}).get('list') or []):
                        ratio_map[str(item['issue_id'])] = item['ai_effective_execution_rate']
                        if item.get('pending_sync'):
                            pending_sync_ids.add(str(item['issue_id']))
                else:
                    fail_reason = {'status': data.get('status'), 'msg': data.get('msg', '')}
                    logger.warning('[L3] qastudio project=%s failed: %s', project, fail_reason)

            now = timezone.now()
            for j in by_project[project]:
                # if j.qastudio_response == {'source': 'user_reported'}:
                #     continue
                if j.redmine_id in pending_sync_ids:
                    j.execution_ratio = ratio_map.get(j.redmine_id, j.execution_ratio)
                    j.qastudio_requested = False
                    j.qastudio_response = fail_reason
                    j.updated_at = now
                    updated.append(j)
                    continue
                j.execution_ratio = ratio_map.get(j.redmine_id, j.execution_ratio)
                j.qastudio_requested = True
                j.qastudio_response = fail_reason
                j.updated_at = now
                updated.append(j)

    if updated:
        L3InvocationRecord.objects.bulk_update(
            updated, ['execution_ratio', 'qastudio_requested', 'qastudio_response', 'updated_at'])
    return len(updated)
