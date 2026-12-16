import logging

from celery import shared_task
from django.conf import settings
from django.db import close_old_connections
from django.db.models import Q

from evaluate.models import DigitalWorkerEvalConfig, EvalOptimizationReport
from evaluate.services import scoring_client
from evaluate.utils.crypto import decrypt_secret
from evaluate.utils.period import (
    current_period_key, period_start_end,
)

logger = logging.getLogger(__name__)

CALLBACK_PATH = '/evaluate/reports/callback'

# 主编排 agent 的 worker.name，其 config_snapshot 可能为空，需强制纳入评测
ORCHESTRATION_WORKER_NAME = 'orchestration-agent'


def _build_callback_url():
    base = getattr(settings, 'SITE_BASE_URL', '') or ''
    return f'{base}{CALLBACK_PATH}'


@shared_task(bind=True, ignore_result=True)
def dispatch_periodic_eval(self, period_type='week'):
    """通用定时评测分发：批量创建 pending 记录，一次请求评测平台。

    period_type: 'week' | 'month' | 'day'
    """
    close_old_connections()
    pkey = current_period_key(period_type)
    start, end = period_start_end(period_type, pkey)
    callback_url = _build_callback_url()

    qs = (
        DigitalWorkerEvalConfig.objects
        .filter(Q(worker__name=ORCHESTRATION_WORKER_NAME) | ~Q(config_snapshot=[]))
        .select_related('worker__group')
        .filter(worker__is_active=True)
        .exclude(langfuse_public_key='', langfuse_secret_key_encrypted='')
    )
    if period_type == 'week':
        qs = qs.exclude(worker__name=ORCHESTRATION_WORKER_NAME)
    elif period_type == 'day':
        qs = qs.filter(worker__name=ORCHESTRATION_WORKER_NAME)
    configs = list(qs)
    if not configs:
        logger.info('[dispatch_eval] no configs, skip')
        return

    # existing reports for this period
    existing = {
        r.worker_id: r
        for r in EvalOptimizationReport.objects.filter(
            worker_id__in=[c.worker_id for c in configs],
            period_type=period_type, period_key=pkey)
    }

    # split into: need_create (no record), need_update (record but not ok), skip (already ok)
    to_create = []
    to_update_ids = []
    for cfg in configs:
        rec = existing.get(cfg.worker_id)
        if rec and rec.status == 'ok':
            continue
        if rec:
            to_update_ids.append(rec.id)
        else:
            to_create.append(EvalOptimizationReport(
                worker_id=cfg.worker_id, period_type=period_type,
                period_key=pkey, status='pending', report_html='', report_data={},
                period_start=start, period_end=end))

    # bulk DB ops
    if to_create:
        EvalOptimizationReport.objects.bulk_create(to_create, ignore_conflicts=True)
    if to_update_ids:
        EvalOptimizationReport.objects.filter(id__in=to_update_ids).update(
            status='pending', period_start=start, period_end=end)

    # reload to get IDs (bulk_create with ignore_conflicts may not return PKs on all backends)
    report_map = {
        r.worker_id: r.id
        for r in EvalOptimizationReport.objects.filter(
            worker_id__in=[c.worker_id for c in configs],
            period_type=period_type, period_key=pkey)
        .exclude(status='ok')
    }

    workers_payload = [
        {'worker_id': cfg.worker_id,
         'report_id': report_map[cfg.worker_id],
         'digital_worker': {
             'id': cfg.worker.id,
             'name': cfg.worker.name,
             'display_name': cfg.worker.display_name,
             'group_name': cfg.worker.group.name,
             'group_id': cfg.worker.group_id,
         },
         'config_snapshot': cfg.config_snapshot,
         'langfuse': {
             'public_key': cfg.langfuse_public_key,
             'secret_key': decrypt_secret(cfg.langfuse_secret_key_encrypted),
         }}
        for cfg in configs if cfg.worker_id in report_map
    ]

    if not workers_payload:
        logger.info('[dispatch_eval] all reports already ok, skip')
        return

    ok, err = scoring_client.request_eval_batch(
        workers_payload, start, end, callback_url, period_type, pkey)
    if err:
        logger.warning('[dispatch_eval] batch request failed: %s', err)
    logger.info('[dispatch_eval] period_type=%s pkey=%s workers=%d ok=%s',
                period_type, pkey, len(workers_payload), ok)


@shared_task(bind=True, ignore_result=True)
def l3_compute_incremental(self):
    """L3 增量判定：只计算有新上报但尚未计算或已过期的需求。"""
    close_old_connections()
    from evaluate.services.l3_judgment import (
        compute_incremental, sync_redmine_meta,
    )
    synced = sync_redmine_meta()
    count = compute_incremental()
    logger.info('[l3_compute] incremental computed=%d synced=%d', count, synced)


@shared_task(bind=True, ignore_result=True)
def l3_sync_qastudio(self):
    """从 QAStudio 同步 execution_ratio，每 20 分钟执行。"""
    close_old_connections()
    from evaluate.services.l3_judgment import sync_qastudio_execution_ratio
    ratio_synced = sync_qastudio_execution_ratio()
    logger.info('[l3_sync_qastudio] ratio_synced=%d', ratio_synced)
    
    
def _recent_periods(month_count=3):
    from datetime import date

    today = date.today()
    y, m = today.year, today.month
    periods = []
    for _ in range(month_count):
        periods.append(y * 100 + m)
        y, m = (y - 1, 12) if m == 1 else (y, m - 1)
    periods.reverse()
    return periods


def _sync_feishu_group(periods, log_prefix='l3_sync_pipelines', with_requirement_status=True,
                       pipeline_name=None):
    from evaluate.services.l3_feishu_pipeline import (
        get_feishu_group, sync_feishu_group_pipelines, sync_feishu_requirement_status,
    )
    group_name = get_feishu_group()
    if not group_name:
        logger.info('[%s] feishu integration disabled; group not configured', log_prefix)
        return False

    pipeline_ok = False
    try:
        ok, result = sync_feishu_group_pipelines(periods, pipeline_name=pipeline_name)
        pipeline_ok = ok
        if ok:
            logger.info('[%s] feishu group=%s periods=%s pipelines=%d',
                        log_prefix, group_name, periods, len(result))
        else:
            logger.warning('[%s] feishu group=%s periods=%s failed: %s',
                           log_prefix, group_name, periods, result)
    except Exception:
        logger.exception('[%s] feishu group=%s periods=%s error',
                         log_prefix, group_name, periods)
    if not with_requirement_status:
        return pipeline_ok
    try:
        synced = sync_feishu_requirement_status(group_name)
        logger.info('[%s] feishu group=%s requirement_status_synced=%d',
                    log_prefix, group_name, synced)
    except Exception:
        logger.exception('[%s] feishu group=%s requirement_status_sync error',
                         log_prefix, group_name)
    return pipeline_ok


def _sync_one_l3_group(group_name, periods, log_prefix='l3_sync_pipelines', with_redmine_status=True):
    from evaluate.services.l3_feishu_pipeline import get_feishu_group
    feishu_group = get_feishu_group()
    if feishu_group and group_name == feishu_group:
        _sync_feishu_group(periods, log_prefix, with_requirement_status=with_redmine_status)
        return

    from evaluate.services.l3_pipeline import sync_group_pipelines, sync_redmine_issue_status

    successful_periods = set()
    for period in periods:
        try:
            ok, result = sync_group_pipelines(group_name, period=period)
            if ok:
                successful_periods.add(str(period))
                logger.info('[%s] group=%s period=%s pipelines=%d',
                            log_prefix, group_name, period, len(result))
            else:
                logger.warning('[%s] group=%s period=%s failed: %s',
                               log_prefix, group_name, period, result)
        except Exception:
            logger.exception('[%s] group=%s period=%s error', log_prefix, group_name, period)
    if not with_redmine_status:
        return successful_periods
    try:
        synced = sync_redmine_issue_status(group_name=group_name)
        logger.info('[%s] group=%s redmine_status_synced=%d', log_prefix, group_name, synced)
    except Exception:
        logger.exception('[%s] group=%s redmine_status_sync error', log_prefix, group_name)
    return successful_periods


@shared_task(bind=True, ignore_result=True)
def l3_sync_group_pipelines(self, group_name, with_redmine_status=True):
    """单组同步。上报触发时只想刷管线统计，传 with_redmine_status=False 跳过需求管理系统关单状态同步。"""
    close_old_connections()
    _sync_one_l3_group(group_name, _recent_periods(), log_prefix='l3_sync_group_pipelines',
                       with_redmine_status=with_redmine_status)


def _ws_push(target_channel_group, message):
    """Best-effort push to WebSocket channel group."""
    try:
        from asgiref.sync import async_to_sync
        from channels.layers import get_channel_layer
        channel_layer = get_channel_layer()
        if channel_layer:
            async_to_sync(channel_layer.group_send)(
                target_channel_group,
                {'type': 'send_data', 'message': message},
            )
    except Exception:
        logger.debug('[_ws_push] push failed group=%s', target_channel_group, exc_info=True)


@shared_task(bind=True, ignore_result=True)
def l3_batch_sync_pipelines(self, items, target_channel_group=None):
    """批量同步 pipeline，完成后通过 WebSocket 推送结果。

    items: [{group_name, pipeline_name, periods: [YYYYMM, ...]}, ...]
    飞书项目组强制合并所有 periods 为一次调用，避免窗口拆分导致数据覆盖。
    """
    close_old_connections()
    from collections import defaultdict
    from evaluate.services.l3_feishu_pipeline import get_feishu_group
    from evaluate.services.l3_pipeline import sync_group_pipelines

    task_id = self.request.id
    feishu_group = get_feishu_group()

    # 飞书项目组单独处理：合并所有 periods + pipeline_names 为一次调用
    feishu_periods = set()
    feishu_pnames = set()
    normal_items = []
    for item in items:
        if feishu_group and item['group_name'] == feishu_group:
            feishu_periods.update(item['periods'])
            feishu_pnames.add(item['pipeline_name'])
        else:
            normal_items.append(item)

    results = []

    # 飞书组：强制合并，一次调用
    if feishu_group and feishu_pnames:
        from evaluate.services.l3_feishu_pipeline import sync_feishu_group_pipelines
        merged_periods = sorted(feishu_periods, key=str)
        try:
            ok, result = sync_feishu_group_pipelines(
                merged_periods, pipeline_name=list(feishu_pnames))
            if ok:
                results.append({'group_name': feishu_group, 'ok': True,
                                'pipelines': len(result) if isinstance(result, list) else 0})
            else:
                results.append({'group_name': feishu_group, 'ok': False,
                                'detail': str(result)})
        except Exception as e:
            logger.exception('[l3_batch_sync_pipelines] feishu error')
            results.append({'group_name': feishu_group, 'ok': False, 'detail': str(e)})

    # 普通组：按 (group_name, periods_tuple) 分组
    group_key_map = defaultdict(list)
    for item in normal_items:
        key = (item['group_name'], tuple(item['periods']))
        group_key_map[key].append(item['pipeline_name'])

    for (gn, periods_tuple), pnames in group_key_map.items():
        for p in periods_tuple:
            try:
                ok, result = sync_group_pipelines(gn, period=p, pipeline_name=pnames)
                count = len(result) if ok and isinstance(result, list) else 0
                results.append({'group_name': gn, 'period': p, 'ok': ok, 'pipelines': count})
                if not ok:
                    results[-1]['detail'] = str(result)
            except Exception as e:
                logger.exception('[l3_batch_sync_pipelines] group=%s period=%s error', gn, p)
                results.append({'group_name': gn, 'period': p, 'ok': False, 'detail': str(e)})

    if target_channel_group:
        _ws_push(target_channel_group, {
            'event': 'l3_pipelines_sync_complete', 'task_id': task_id, 'results': results,
        })


@shared_task(bind=True, ignore_result=True)
def l3_sync_pipelines(self):

    """同步所有已配置 Redmine 的项目组的管线数据（按当月及前2个月分别统计）。

    跳过条件：该组已有 feishu 记录 ——
    表示项目组已切到飞书同步方式，定时任务不再覆盖。
    """
    close_old_connections()
    from api.models import Redmine
    from evaluate.models import L3GroupPipeline

    periods = _recent_periods()
    
    print(f"[l3_sync_pipelines] periods={periods}")

    # 预取需跳过的组：已有 feishu 记录
    skip_groups = set(
        L3GroupPipeline.objects
        .filter(source__in=['feishu'])
        .values_list('group_name', flat=True).distinct()
    )

    group_names = list(
        Redmine.objects.values_list('group__name', flat=True)
    )
    synced_periods = {}
    for name in group_names:
        if not settings.DEBUG and name in ['top', '_demo', 'tools']:
            continue
        if name in skip_groups:
            logger.info('[l3_sync_pipelines] group=%s skipped (feishu)', name)
            continue
        synced_periods[name] = _sync_one_l3_group(name, periods, log_prefix='l3_sync_pipelines') or set()

    # 飞书同步：配置的飞书项目组
    from evaluate.services.l3_feishu_pipeline import get_feishu_group
    feishu_group = get_feishu_group()
    if feishu_group and _sync_feishu_group(periods, log_prefix='l3_sync_pipelines'):
        synced_periods[feishu_group] = {str(p) for p in periods}

    from evaluate.services.l3_pipeline import sync_monthly_requirement_totals
    sync_monthly_requirement_totals(periods, synced_periods=synced_periods)
