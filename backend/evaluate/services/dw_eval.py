"""供数字员工列表内联评测得分/趋势的批量装配（无 N+1）。

列表只带进行中周分（一次 DB 查匹配）；趋势 hover 时单独调 build_trend 读本地周报告。
"""
from evaluate.models import (
    DigitalWorkerEvalConfig, EvalConfigChangeLog, EvalTemplate,
    EvalOptimizationReport,
)
from evaluate.utils.crypto import encrypt_secret
from evaluate.utils.period import (
    WEEKS_RETENTION, current_period_key, week_index_from_ts, week_start_end,
)

DEFAULT_TEMPLATE_NAME = '通用数字员工模板'


def build_eval_map(worker_ids):
    """为一批 worker 装配 {worker_id: current_week_score}（进行中周分）。

    只返回 score 非空记录；无分数 worker 不进入 map。
    一次 DB 查周报告 score，按 worker 匹配，无远程调用。
    """
    if not worker_ids:
        return {}
    current_wi = current_period_key('week')
    return {
        r.worker_id: r.score
        for r in EvalOptimizationReport.objects.filter(
            worker_id__in=worker_ids, period_type='week',
            period_key=current_wi, status='ok').exclude(score__isnull=True).only('worker_id', 'score')
    }


def build_trend(worker_id, created_at):
    """单个 worker 近 26 周评测趋势，读本地周报告 score。

    窗口 = [max(26周前, created_at 所在周), 当前进行中周]，窗口内每周都出条目：
    缺失周/未物化 score=null 不省略（AC-16）；起点不早于 created_at 所在周（AC-17）；
    最后一个元素恒为进行中周期 is_current=true（AC-18 创建当天长度为 1）。
    返回 [{week_index, week_start, week_end, score, is_current}]。
    """
    current_wi = current_period_key('week')
    start_wi = max(current_wi - (WEEKS_RETENTION - 1), week_index_from_ts(created_at))
    week_keys = list(range(start_wi, current_wi + 1))
    score_map = {
        r.period_key: r.score
        for r in EvalOptimizationReport.objects.filter(
            worker_id=worker_id, period_type='week', status='ok',
            period_key__in=week_keys).exclude(score__isnull=True).only('period_key', 'score')
    }
    result = []
    for wi in week_keys:
        start, end = week_start_end(wi)
        result.append({'week_index': wi,
                       'week_start': start.isoformat(),
                       'week_end': end.isoformat(),
                       'score': score_map.get(wi),
                       'is_current': (wi == current_wi)})
    return result


def apply_default_template(worker_id, operator=None):
    """创建时未配置评测：复制默认平台模板快照。返回 (config, applied_bool)。

    默认模板缺失/为空时创建空配置，applied=False（调用方提示手动配置）。
    """
    tpl = EvalTemplate.objects.filter(type='platform', name=DEFAULT_TEMPLATE_NAME).first()
    items = list(tpl.items) if tpl and tpl.items else []
    cfg, _ = DigitalWorkerEvalConfig.objects.update_or_create(
        worker_id=worker_id,
        defaults={'config_snapshot': items, 'updated_by': operator})
    return cfg, bool(items)


def upsert_eval_config(worker_id, payload, operator=None):
    """写入/更新员工评测配置 + 落审计日志。

    payload: {config_snapshot, langfuse_public_key?, langfuse_secret_key?}。
    config_snapshot 校验交由调用方（serializer/view）。返回 config。
    """
    existing = DigitalWorkerEvalConfig.objects.filter(worker_id=worker_id).first()
    before = list(existing.config_snapshot) if existing else []
    defaults = {
        'config_snapshot': payload.get('config_snapshot', before),
        'updated_by': operator,
        'template_id': payload.get('template'),
    }
    if 'langfuse_public_key' in payload:
        defaults['langfuse_public_key'] = payload.get('langfuse_public_key') or ''
    if payload.get('langfuse_secret_key') is not None:
        defaults['langfuse_secret_key_encrypted'] = encrypt_secret(payload['langfuse_secret_key'])
    cfg, _ = DigitalWorkerEvalConfig.objects.update_or_create(
        worker_id=worker_id, defaults=defaults)
    EvalConfigChangeLog.objects.create(
        worker_id=worker_id, operator=operator,
        before_snapshot=before, after_snapshot=defaults['config_snapshot'])
    return cfg
