import logging
from datetime import datetime, time

import requests
from django.conf import settings
from django.db import close_old_connections
from django.utils import timezone

from evaluate.models import (
    L3GroupPipeline, L3InvocationRecord, L3JudgmentResult, L3PipelineIssueDetail,
)

logger = logging.getLogger(__name__)

FEISHU_GROUP = str(
    getattr(settings, 'FEISHU_GROUP', '')
    or getattr(settings, 'FEISHU_L3_GROUP', '')
).strip()
FEISHU_DEFAULT_BASE_URL = getattr(settings, 'FEISHU_L3_API_BASE_URL', '')
REQUIREMENT_STATUS_BATCH_SIZE = 100
_UNSET = object()


def get_feishu_group():
    """返回飞书项目组名称；未配置时返回空串（飞书集成为可选集成，默认关闭）。"""
    for name in ('FEISHU_GROUP', 'FEISHU_L3_GROUP'):
        value = getattr(settings, name, _UNSET)
        if value is not _UNSET:
            return str(value or '').strip()
    return FEISHU_GROUP


def _feishu_api_base():
    return (getattr(settings, 'FEISHU_L3_API_BASE_URL', '') or FEISHU_DEFAULT_BASE_URL).rstrip('/')


def fetch_feishu_monthly_requirements(period):
    """分页获取飞书项目组关闭月份总量及全部管线明细；完整校验后交给主线程发布。"""
    from django.utils.dateparse import parse_datetime

    period = str(period)
    month = f'{period[:4]}-{period[4:]}'
    group_name = get_feishu_group()
    if not group_name:
        raise ValueError('飞书项目组未配置')
    base = _feishu_api_base()
    if not base:
        raise ValueError('飞书接口未配置')
    items = {}
    totals = None
    page = 1
    while True:
        response = requests.get(f'{base}/l3/monthly-requirements', params={
            'project_group': group_name, 'period': month,
            'page': page, 'per_page': 200,
        }, timeout=30)
        response.raise_for_status()
        payload = response.json()
        if payload.get('code') != 0:
            raise ValueError('飞书月度接口返回失败')
        data = payload['data']
        counts = (int(data['total_count']), int(data['pipeline_total_count']))
        if not 0 <= counts[1] <= counts[0] or (totals is not None and counts != totals):
            raise ValueError('飞书月度分页总数不一致')
        totals = counts
        rows = data['requirements']
        if not isinstance(rows, list) or not isinstance(data['has_more'], bool):
            raise ValueError('飞书月度分页格式无效')
        for row in rows:
            rid = str(row['id'])
            closed_on = parse_datetime(row['closed_on'])
            if (not closed_on or timezone.is_naive(closed_on)
                    or timezone.localtime(closed_on).strftime('%Y%m') != period
                    or row['is_closed'] is not True or not row['pipeline_name']
                    or rid in items):
                raise ValueError('飞书需求月份、管线、关闭状态或分页唯一性校验失败')
            items[rid] = {
                'pipeline_name': row['pipeline_name'],
                'version_id': str(row.get('version_id') or ''),
                'version_name': row.get('version_name') or '',
                'cf_19': row.get('related_users') or [],
                'closed_on': closed_on, 'is_closed': True,
                'status': row.get('status') or '', 'title': row.get('title') or '',
            }
        logger.info('[feishu_monthly] period=%s page=%d received=%d accumulated=%d expected=%d',
                    period, page, len(rows), len(items), totals[1])
        if not data['has_more']:
            break
        if not rows or len(items) >= totals[1]:
            raise ValueError('飞书月度分页结束标志无效')
        page += 1
    if len(items) != totals[1]:
        raise ValueError('飞书月度管线明细不完整')
    return totals[0], items


def _feishu_get_versions(period_str):
    """将 YYYYMM 转为 YYYY-MM 并调用飞书版本列表接口。

    返回 (True, versions_list) 或 (False, error_msg)。
    versions_list: [{"id": "xxx", "name": "2.7.00", ...}, ...]
    """
    p = str(period_str)
    feishu_period = f"{p[:4]}-{p[4:6]}"
    group_name = get_feishu_group()
    if not group_name:
        return False, '飞书项目组未配置，已跳过'
    if not _feishu_api_base():
        return False, '飞书接口未配置，已跳过'
    url = f"{_feishu_api_base()}/l3/versions"
    try:
        resp = requests.get(url, params={
            'period': feishu_period,
            'project_group': group_name,
        }, timeout=30)
        resp.raise_for_status()
        data = resp.json()
        if data.get('code') != 0:
            return False, data.get('msg', 'unknown error')
        versions = data.get('data', {}).get('versions', [])
        return True, versions
    except Exception as e:
        logger.warning('[feishu_get_versions] period=%s error: %s', period_str, e)
        return False, str(e)


def _feishu_get_requirement_count(version_ids, pipeline):
    """调用飞书需求单计数接口。

    返回 (True, data) 或 (False, error_msg)。
    data: {"total": N, "versions": [{"id": "xxx", "total": N, "issue_ids": [...]}, ...]}
    """
    group_name = get_feishu_group()
    if not group_name:
        return False, '飞书项目组未配置，已跳过'
    if not _feishu_api_base():
        return False, '飞书接口未配置，已跳过'
    url = f"{_feishu_api_base()}/l3/requirement-count"
    try:
        resp = requests.post(url, json={
            'project_group': group_name,
            'version_ids': version_ids,
            'pipeline': pipeline,
        }, timeout=30)
        resp.raise_for_status()
        data = resp.json()
        if data.get('code') != 0:
            return False, data.get('msg', 'unknown error')
        return True, data.get('data', {})
    except Exception as e:
        logger.warning('[feishu_get_requirement_count] pipeline=%s error: %s', pipeline, e)
        return False, str(e)


def _feishu_get_requirement_status(requirement_ids):
    """按需求单号批量查询关单状态。

    返回 (True, {需求单号: {"closed": bool, "status": str, "close_date": str|None}}) 或 (False, error_msg)。
    """
    group_name = get_feishu_group()
    if not group_name:
        return False, '飞书项目组未配置，已跳过'
    if not _feishu_api_base():
        return False, '飞书接口未配置，已跳过'
    url = f'{_feishu_api_base()}/l3/requirement-status'
    requirements = {}
    for idx in range(0, len(requirement_ids), REQUIREMENT_STATUS_BATCH_SIZE):
        batch = requirement_ids[idx:idx + REQUIREMENT_STATUS_BATCH_SIZE]
        try:
            resp = requests.post(url, json={
                'project_group': group_name,
                'requirement_ids': batch,
            }, timeout=30)
            resp.raise_for_status()
            data = resp.json()
        except Exception as e:
            logger.warning('[feishu_get_requirement_status] ids=%s error: %s', batch, e)
            return False, str(e)
        if data.get('code') != 0:
            return False, data.get('msg', 'unknown error')
        for item in data.get('data', {}).get('requirements', []):
            requirements[str(item.get('id'))] = item
    return True, requirements


def _parse_close_date(raw):
    """飞书 close_date（YYYY-MM-DD）-> aware datetime；缺失/非法返回 None。"""
    try:
        d = datetime.strptime(str(raw), '%Y-%m-%d').date()
    except (TypeError, ValueError):
        return None
    return timezone.make_aware(datetime.combine(d, time.min))


def sync_feishu_group_pipelines(periods, pipeline_name=None):
    """从飞书同步飞书项目组管线数据到 L3GroupPipeline + L3PipelineIssueDetail。

    periods: [YYYYMM, ...]，一次处理完整窗口：先把所有周期的上报单号抓全，
    再统一查一次关单状态，最后按关单月份整份重写月行（不做并集，避免残留）。
    pipeline_name: 指定管线名称（str 或 list[str]）时只同步匹配的管线，不传时同步全部。
    任一周期的版本/计数拉取失败即整轮放弃，防止用半份数据重写月行。
    返回 (True, results_list) 或 (False, error_msg)。
    """
    periods = [str(p) for p in periods]
    group_name = get_feishu_group()
    if not group_name:
        return False, '飞书项目组未配置'

    # 从已上报数据中动态获取管线列表
    pipeline_qs = (
        L3JudgmentResult.objects
        .filter(group_name=group_name)
        .exclude(pipeline_name='')
    )
    if pipeline_name:
        if isinstance(pipeline_name, str):
            pipeline_qs = pipeline_qs.filter(pipeline_name=pipeline_name)
        else:
            pipeline_qs = pipeline_qs.filter(pipeline_name__in=pipeline_name)
    pipeline_names = list(
        pipeline_qs.values_list('pipeline_name', flat=True).distinct()
    )
    if not pipeline_names:
        logger.info('[feishu_sync] group=%s periods=%s no pipelines in reported data, skip',
                     group_name, periods)
        return True, []
    
    pipeline_names = list(set(pipeline_names))  # 去重

    # 逐周期抓版本 + 每管线需求单号
    reported_by_period = {}   # (pipeline, period) -> [id]
    issue_period_map = {}     # str(issue_id) -> 所属 period
    issue_version_map = {}    # str(issue_id) -> version_id
    issue_pipeline_map = {}   # 单个需求只属于一条管线，供明细新增及更新共用
    version_name_map = {}     # version_id -> version_name
    failed_pipelines = set()  # count 失败的管线，跳过但不终止整轮
    for period in periods:
        ok, versions = _feishu_get_versions(period)
        if not ok:
            logger.warning('[feishu_sync] period=%s versions failed: %s', period, versions)
            return False, versions
        version_ids = [v['id'] for v in versions]
        version_name_map.update({v['id']: v.get('name', '') for v in versions})
        for name in pipeline_names:
            if name in failed_pipelines:
                continue
            if not version_ids:
                reported_by_period[(name, period)] = []
                continue
            ok, result = _feishu_get_requirement_count(version_ids, name)
            if not ok:
                logger.warning('[feishu_sync] period=%s pipeline=%s count failed (skipped): %s',
                               period, name, result)
                failed_pipelines.add(name)
                continue
            all_ids = []
            for ver in result.get('versions', []):
                vid = ver.get('id', '')
                for iid in ver.get('issue_ids', []):
                    all_ids.append(iid)
                    issue_version_map[str(iid)] = vid
                    issue_pipeline_map[str(iid)] = name
                    issue_period_map[str(iid)] = period
            reported_by_period[(name, period)] = list(dict.fromkeys(all_ids))

    if failed_pipelines:
        pipeline_names = [n for n in pipeline_names if n not in failed_pipelines]
        if not pipeline_names:
            return False, f'all pipelines failed: {failed_pipelines}'

    close_old_connections()
    existing_rows = {
        (obj.pipeline_name, obj.period): obj
        for obj in L3GroupPipeline.objects.filter(
            group_name=group_name, pipeline_name__in=pipeline_names)
    }

    # 每个管线的上报单号全集：窗口内取接口结果，窗口外的老周期沿用库里已存的上报值
    reported_by_pipeline = {}
    for (name, _period), ids in reported_by_period.items():
        reported_by_pipeline.setdefault(name, []).extend(ids)
    for (name, period), obj in existing_rows.items():
        if period in periods:
            continue
        reported_by_pipeline.setdefault(name, []).extend(obj.reported_issue_ids or [])
    reported_by_pipeline = {
        name: list(dict.fromkeys(str(i) for i in ids))
        for name, ids in reported_by_pipeline.items()
    }

    # 一次性查关单状态（内部按 100 条分批）
    all_ids = list(dict.fromkeys(i for ids in reported_by_pipeline.values() for i in ids))
    status_map = {}
    if all_ids:
        ok, status_map = _feishu_get_requirement_status(all_ids)
        if not ok:
            # 拿不到关单状态就无法判定 issue_ids，本轮直接放弃写入，避免写出一堆 0
            logger.warning('[feishu_sync] periods=%s requirement status failed: %s', periods, status_map)
            return False, status_map

    # (管线, 关单月) -> 已关单 id；关单日期缺失的按该单所属周期落行
    closed_by_month = {}
    for name, ids in reported_by_pipeline.items():
        for iid in ids:
            info = status_map.get(iid) or {}
            if not info.get('closed'):
                continue
            closed_on = _parse_close_date(info.get('close_date'))
            month = issue_period_map.get(iid, '') if closed_on is None \
                else f'{closed_on.year}{closed_on.month:02d}'
            if not month:
                continue
            closed_by_month.setdefault((name, month), []).append(iid)

    # 整份重写月行：上报全量写版本 period 行，issue_ids 按关单月份落行
    targets = {(name, p) for name in pipeline_names for p in periods}
    targets |= set(closed_by_month)
    periods_set = set(periods)
    to_create = []
    to_update = []
    now = timezone.now()
    for name, month in sorted(targets):
        closed_ids = closed_by_month.get((name, month), [])
        reported_ids = reported_by_period.get((name, month))
        obj = existing_rows.get((name, month))
        if obj is None:
            if not closed_ids and not reported_ids:
                continue
            to_create.append(L3GroupPipeline(
                group_name=group_name,
                pipeline_name=name,
                pipeline_key=0,
                period=month,
                issue_count=len(closed_ids),
                issue_ids=closed_ids,
                reported_issue_ids=reported_ids or [],
                source='feishu',
            ))
            continue
        changed = False
        # 仅在请求窗口内或有实际关单数据时更新 issue_ids，避免窗口外行被清空
        if month in periods_set or (name, month) in closed_by_month:
            obj.issue_ids = closed_ids
            obj.issue_count = len(closed_ids)
            changed = True
        if reported_ids is not None:
            obj.reported_issue_ids = reported_ids
            changed = True
        if changed:
            obj.source = 'feishu'
            obj.synced_at = now
            to_update.append(obj)

    if to_create:
        L3GroupPipeline.objects.bulk_create(to_create)
    if to_update:
        L3GroupPipeline.objects.bulk_update(
            to_update, fields=['issue_count', 'issue_ids', 'reported_issue_ids', 'source', 'synced_at'])

    # upsert L3PipelineIssueDetail（version_id + version_name + 关单状态）
    all_issue_ids = set(issue_version_map.keys())
    if all_issue_ids:
        existing_details = {
            obj.redmine_id: obj
            for obj in L3PipelineIssueDetail.objects.filter(
                group_name=group_name, redmine_id__in=all_issue_ids,
            )
        }
        detail_create, detail_update = [], []
        for iid, vid in issue_version_map.items():
            vname = version_name_map.get(vid, '')
            info = status_map.get(iid) or {}
            status = str(info.get('status') or '')
            is_closed = bool(info.get('closed'))
            closed_on = _parse_close_date(info.get('close_date'))
            if iid in existing_details:
                obj = existing_details[iid]
                obj.pipeline_name = issue_pipeline_map[iid]
                obj.version_id = vid
                obj.version_name = vname
                obj.status = status
                obj.is_closed = is_closed
                obj.closed_on = closed_on
                obj.synced_at = now
                detail_update.append(obj)
            else:
                detail_create.append(L3PipelineIssueDetail(
                    group_name=group_name,
                    redmine_id=iid,
                    pipeline_name=issue_pipeline_map[iid],
                    version_id=vid,
                    version_name=vname,
                    status=status,
                    is_closed=is_closed,
                    closed_on=closed_on,
                ))
        if detail_create:
            L3PipelineIssueDetail.objects.bulk_create(detail_create)
        if detail_update:
            L3PipelineIssueDetail.objects.bulk_update(
                detail_update,
                fields=['pipeline_name', 'version_id', 'version_name', 'status', 'is_closed', 'closed_on', 'synced_at'])

    results = [{'pipeline_name': n, 'period': p,
                'issue_count': len(closed_by_month.get((n, p), []))}
               for p in periods for n in pipeline_names]
    logger.info('[feishu_sync] group=%s periods=%s pipelines=%d details=%d',
                group_name, periods, len(results), len(all_issue_ids))
    return True, results


def sync_feishu_requirement_status(group_name=None, redmine_ids=None):
    """同步飞书项目组 L3InvocationRecord 的关单状态（来源：飞书 requirement-status）。

    redmine_ids: 指定时只同步这些需求单（含已关闭的，便于检测重新打开）；
                 不传时同步组内全部未关闭记录。
    返回更新条数。
    """
    group_name = str(group_name or get_feishu_group()).strip()
    if not group_name:
        return 0
    qs = L3InvocationRecord.objects.filter(group_name=group_name).exclude(redmine_id='')
    if redmine_ids:
        qs = qs.filter(redmine_id__in=redmine_ids)
    else:
        qs = qs.filter(redmine_is_closed=False)
    ids = sorted(set(qs.values_list('redmine_id', flat=True)))
    if not ids:
        return 0

    ok, status_map = _feishu_get_requirement_status(ids)
    if not ok:
        logger.warning('[feishu_status] group=%s fetch failed: %s', group_name, status_map)
        return 0

    close_old_connections()
    now = timezone.now()
    records = list(L3InvocationRecord.objects.filter(
        group_name=group_name, redmine_id__in=ids))
    changed = []
    for rec in records:
        info = status_map.get(str(rec.redmine_id))
        if info is None:
            continue
        status = str(info.get('status') or '')
        is_closed = bool(info.get('closed'))
        closed_on = _parse_close_date(info.get('close_date'))
        if (rec.redmine_status == status and rec.redmine_is_closed == is_closed
                and rec.redmine_closed_on == closed_on and rec.redmine_status_synced):
            continue
        rec.redmine_status = status
        rec.redmine_is_closed = is_closed
        rec.redmine_closed_on = closed_on
        rec.redmine_status_synced = True
        rec.updated_at = now
        changed.append(rec)
    if changed:
        L3InvocationRecord.objects.bulk_update(
            changed, ['redmine_status', 'redmine_is_closed', 'redmine_closed_on',
                      'redmine_status_synced', 'updated_at'])
    logger.info('[feishu_status] group=%s records=%d synced=%d',
                group_name, len(records), len(changed))
    return len(changed)
