import calendar
import logging
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation

import requests
from django.conf import settings
from django.core.cache import cache
from django.db import close_old_connections, transaction
from django.db.models import Q
from django.utils import timezone

from api.models import Group, Redmine
from api.platforms.internal import RedmineApi
from evaluate.models import L3GroupPipeline, L3InvocationRecord, L3JudgmentResult, L3PipelineIssueDetail, L3MonthlyRequirementTotal

logger = logging.getLogger(__name__)

UNSPECIFIED_PIPELINE = "未指定管线"
REDMINE_STATUS_BATCH_SIZE = 100

# 这些项目组的单可能关单后又重开进入下一个版本，同步关单状态时不跳过已关闭的单，
# 改为继续同步 updated_at 在 REOPEN_SYNC_LOOKBACK_DAYS 天内的已关闭单。
REOPEN_SYNC_GROUPS = set(getattr(settings, 'L3_REOPEN_SYNC_GROUPS', ()))
REOPEN_SYNC_LOOKBACK_DAYS = 15


def _fetch_qdc_monthly_requirement_totals(periods, groups):
    """单月查询，避免把多月平均值当成月度总量；缺失数据交由 Redmine 兜底。"""
    if not getattr(settings, 'QDC_MONTHLY_ENABLED', True) or not groups:
        return {}
    base_url = getattr(settings, 'QDC_BASE_URL', '').rstrip('/')
    token = getattr(settings, 'QDC_API_TOKEN', '')
    if not base_url or not token:
        raise ValueError('QDC_MONTHLY_ENABLED requires QDC_BASE_URL and QDC_API_TOKEN')
    code_mapping = getattr(settings, 'QDC_CODE_MAPPING', {})
    totals = {}
    for period in periods:
        month = f'{period[:4]}-{period[4:]}'
        try:
            response = requests.post(
                f'{base_url}/REDMINESTAT/restservice/chart/monthlyavg/product/',
                headers={'Authorization': f'Bearer {token}', 'Content-Type': 'application/json', 'Qdcmain': '1'},
                json={'startdate': month, 'enddate': month}, timeout=30)
            response.raise_for_status()
            rows = response.json()
            if isinstance(rows, dict):
                rows = rows.get('data')
            if not isinstance(rows, list):
                raise ValueError('Invalid QDC monthly response')
        except (requests.RequestException, ValueError):
            logger.exception('[l3_monthly] QDC period=%s failed; falling back to Redmine', period)
            continue
        for row in rows:
            if not isinstance(row, dict):
                continue
            code = str(row.get('project_id') or '').strip().lower()
            name = code_mapping.get(code, code)
            if name not in groups:
                continue
            try:
                # 有效月数为 0 代表无统计；有效月份的测单数为 0 则仍优先采用。
                if Decimal(str(row.get('unitCount'))) != 1:
                    continue
                total = Decimal(str(row.get('all_demand')))
                if not total.is_finite() or total < 0:
                    raise ValueError('Invalid QDC monthly total')
                rounded = total.to_integral_value()
                # 容忍接口计算产生的微小误差，不把真正的小数统计当作整数总量。
                if abs(total - rounded) > Decimal('0.000001'):
                    raise ValueError('Invalid QDC monthly total')
                totals[(name, period)] = int(rounded)
            except (InvalidOperation, ValueError):
                logger.warning('[l3_monthly] QDC group=%s period=%s invalid total; falling back to Redmine',
                               name, period)
    return totals


def sync_monthly_requirement_totals(periods, group_name=None, synced_periods=None):
    """同步项目月度总量及管线需求明细，不改变原有手动管线同步入口。

    periods 为 YYYYMM 集合；synced_periods 为上传/飞书来源本轮同步成功的月份映射。
    独立调用不传 synced_periods 时复用已有本地数据，不保证其新鲜度；定时任务显式
    传映射时仍校验成功月份，空映射表示没有成功月份，不等同于省略参数。
    普通项目总量优先取 QDC，缺失或请求失败时取 Redmine；明细只拉管线非空子集。
    上传来源复用已同步的本地集合，飞书项目组仍使用飞书月度接口。
    项目组间并发请求，主线程预取数据并批量写库；返回成功发布的项目组月份数量。
    """
    from evaluate.services.l3_feishu_pipeline import get_feishu_group

    feishu_group = get_feishu_group()
    periods = sorted({str(p) for p in periods})
    for period in periods:
        _month_date_range(period)
    excluded_groups = set(getattr(settings, 'L3_MONTHLY_SYNC_EXCLUDED_GROUPS', ()))
    # 提前排除，避免为这些项目预取明细或发起 HTTP 请求；不删除历史统计。
    configs = Redmine.objects.select_related('group').exclude(group__name__in=excluded_groups)
    if excluded_groups:
        logger.info('[l3_monthly] excluded_groups=%s', sorted(excluded_groups))
    if group_name:
        configs = configs.filter(group__name=group_name)
    configs = list(configs)
    # 飞书项目组使用飞书月度接口，不要求存在 Redmine 配置或历史上报记录。
    if feishu_group and feishu_group not in excluded_groups \
            and group_name in (None, '', feishu_group):
        configs = [config for config in configs if config.group.name != feishu_group]
        from types import SimpleNamespace
        configs.append(SimpleNamespace(group=SimpleNamespace(name=feishu_group)))
    logger.info('[l3_monthly] started groups=%d periods=%s workers=%d',
                len(configs), periods, min(len(configs), 5) or 1)
    groups = {c.group.name for c in configs}
    qdc_groups = groups - ({feishu_group} if feishu_group else set())
    qdc_groups -= {'top', '_demo', 'tools'}
    qdc_totals = _fetch_qdc_monthly_requirement_totals(periods, qdc_groups)
    sources = defaultdict(set)
    local_pipeline_names = defaultdict(set)
    for name, source, pipeline_name in L3GroupPipeline.objects.filter(
            group_name__in=groups).values_list(
            'group_name', 'source', 'pipeline_name').distinct():
        sources[name].add(source)
        if source in ('user_uploaded', 'feishu') and pipeline_name:
            local_pipeline_names[name].add(pipeline_name)
    rows = list(L3GroupPipeline.objects.filter(
        group_name__in=groups, period__in=periods,
        source__in=['user_uploaded', 'feishu'],
    ).exclude(pipeline_name__in=['', UNSPECIFIED_PIPELINE]).values(
        'group_name', 'pipeline_name', 'period', 'issue_ids'))
    local_ids = defaultdict(dict)
    uploaded_ids = set()
    for row in rows:
        ids = {str(rid): row['pipeline_name'] for rid in row['issue_ids'] or []}
        local_ids[(row['group_name'], row['period'])].update(ids)
        uploaded_ids.update(ids)
    uploaded_details = {
        (d.group_name, d.redmine_id): d
        for d in L3PipelineIssueDetail.objects.filter(
            group_name__in=groups, redmine_id__in=uploaded_ids)
    }
    def _fetch_group(config):
        close_old_connections()
        try:
            return _fetch_group_data(config)
        finally:
            close_old_connections()

    def _fetch_group_data(config):
        snapshots = []
        name = config.group.name
        if feishu_group and name == feishu_group:
            from evaluate.services.l3_feishu_pipeline import fetch_feishu_monthly_requirements
            for period in periods:
                try:
                    total, items = fetch_feishu_monthly_requirements(period)
                    snapshots.append((name, period, total, items, 'feishu'))
                except Exception:
                    logger.exception('[feishu_monthly] group=%s period=%s failed; retaining snapshot',
                                     name, period)
            return snapshots
        if not settings.DEBUG and name in ('top', '_demo', 'tools'):
            return snapshots
        entries = _get_pipeline_projects(config) or [
            {'project': config.pipeline_project or config.project, 'pipeline_name': ''}]
        projects = {e['project']: e for e in entries}
        local = bool(sources[name] & {'user_uploaded', 'feishu'})
        clients = {}
        for project, entry in projects.items():
            api = RedmineApi(host=config.host, project=project)
            pipeline_key = None
            if entry.get('pipeline_name'):
                try:
                    ok, field = api.get_custom_values(entry['pipeline_name'], cache=False)
                    if ok:
                        pipeline_key = field.get('key')
                except Exception:
                    logger.exception('[l3_monthly] group=%s project=%s pipeline field lookup failed', name, project)
            if not pipeline_key:
                logger.warning('[l3_monthly] group=%s project=%s pipeline unavailable; syncing totals only', name, project)
            clients[project] = (api, pipeline_key)
        # 远程明细始终同步：本地来源的管线名在下面按上报集合过滤掉
        remote = any(key for _, key in clients.values())
        for period in periods:
            try:
                total = qdc_totals.get((name, period))
                total_source = 'qdc' if total is not None else 'redmine'
                if total is None:
                    total = 0
                    for api, _ in clients.values():
                        ok, value = api.get_monthly_requirements(_redmine_month_value(period))
                        if not ok:
                            raise ValueError('Monthly total request failed')
                        total += value
            except Exception:
                logger.exception('[l3_monthly] group=%s period=%s total failed; retaining snapshot', name, period)
                continue
            try:
                # 没有可用管线字段时：本地有数据可按上报发布，否则明细不可信，保留旧归属
                if any(not key for _, key in clients.values()) and (remote or not local):
                    raise ValueError('Pipeline field unavailable; retaining details')
                if local and synced_periods is not None and period not in synced_periods.get(name, set()):
                    raise ValueError('Source sync success required before publishing')
                if local and synced_periods is None:
                    logger.info('[l3_monthly] group=%s period=%s reusing existing local data; freshness not verified',
                                name, period)
                items = {}
                for api, pipeline_key in clients.values():
                    if not remote:
                        continue
                    ok, values = api.get_monthly_requirements(
                        _redmine_month_value(period), pipeline_key=pipeline_key)
                    if not ok:
                        raise ValueError('Pipeline detail request failed')
                    for item in values:
                        closed_on = _parse_redmine_closed_on(item.get('closed_on'))
                        if not item.get('pipeline_name') or not closed_on:
                            raise ValueError('Pipeline detail missing name or closed_on')
                        fv = item.get('fixed_version') or {}
                        items[str(item['id'])] = {
                            'pipeline_name': item['pipeline_name'],
                            'version_id': str(fv.get('id', '')),
                            'version_name': fv.get('name') or fv.get('value') or '',
                            'cf_19': item.get('cf_19', []),
                            'status': _normalize_redmine_status(item.get('status')),
                            'closed_on': closed_on, 'is_closed': True,
                            'title': item.get('title', ''),
                        }
                if local:
                    owned = defaultdict(set)
                    unsynced = []
                    for rid, pname in local_ids[(name, period)].items():
                        detail = uploaded_details.get((name, rid))
                        if not detail or not detail.is_closed or not detail.closed_on:
                            unsynced.append(rid)
                            continue
                        if timezone.localtime(detail.closed_on).strftime('%Y%m') != period:
                            unsynced.append(rid)
                            continue
                        # 上传归属优先，仅覆盖管线名称，保留远端更新的版本及关联人。
                        items.setdefault(rid, {})['pipeline_name'] = pname
                        owned[pname].add(rid)
                    if unsynced:
                        # 这些单已不在关单集合内，不写归属也不会进 named 统计，跳过不影响本月发布
                        logger.warning('[l3_monthly] group=%s period=%s unsynced uploaded ids=%d sample=%s',
                                       name, period, len(unsynced), unsynced[:10])
                    # 本地管线的统计集合以上报为准：需求管理系统同名管线的其余关单不进本组明细
                    dropped = 0
                    for rid in list(items):
                        pname = items[rid].get('pipeline_name')
                        if pname in local_pipeline_names[name] and rid not in owned[pname]:
                            items.pop(rid)
                            dropped += 1
                    if dropped:
                        logger.info('[l3_monthly] group=%s period=%s dropped=%d remote detail of local pipelines',
                                    name, period, dropped)
                snapshots.append((name, period, total, items, total_source))
                logger.info('[l3_monthly] fetched group=%s period=%s source=%s total=%d named=%d',
                            name, period, 'mixed' if local and remote else ('local' if local else 'redmine'), total, len(items))
            except Exception:
                # None 表示明细失败，区别于成功返回空集合，发布时不得清空旧归属。
                snapshots.append((name, period, total, None, total_source))
                logger.exception('[l3_monthly] group=%s period=%s details failed; total=%d will publish, retaining details',
                                 name, period, total)
        return snapshots

    # 最多保留 5 个待处理结果；主线程写完并释放一个项目后才提交下一个。
    published = 0
    config_iter = iter(configs)
    with ThreadPoolExecutor(max_workers=min(len(configs), 5) or 1) as pool:
        futures = {}
        for _ in range(min(len(configs), 5)):
            config = next(config_iter)
            futures[pool.submit(_fetch_group, config)] = config.group.name
        while futures:
            future = next(as_completed(futures))
            name = futures.pop(future)
            try:
                snapshots = future.result()
                close_old_connections()
                if snapshots:
                    published += _publish_monthly_requirement_snapshots(snapshots)
                else:
                    logger.warning('[l3_monthly] group=%s no successful snapshots', name)
            except Exception:
                logger.exception('[l3_monthly] group=%s failed; retaining snapshot', name)
            finally:
                snapshots = None
                del future
            config = next(config_iter, None)
            if config is not None:
                futures[pool.submit(_fetch_group, config)] = config.group.name
    logger.info('[l3_monthly] finished published=%d requested=%d',
                published, len(configs) * len(periods))
    return published


def _publish_monthly_requirement_snapshots(snapshots):
    """主线程按项目发布快照；返回后释放该项目旧明细及差异写入集合。"""
    # 同时查询成功月份旧记录和本次返回 ID，避免跨月需求被误当成新记录。
    detail_filter = Q(pk__in=[])
    returned = {}
    for name, period, _, items, _ in snapshots:
        if items is None:
            continue
        start, end = _month_date_range(period)
        detail_filter |= Q(
            group_name=name,
            closed_on__gte=timezone.make_aware(datetime.combine(start, datetime.min.time())),
            closed_on__lt=timezone.make_aware(datetime.combine(end + timedelta(days=1), datetime.min.time())),
        )
        if items:
            detail_filter |= Q(group_name=name, redmine_id__in=list(items))
        returned.update({(name, rid): values for rid, values in items.items()})
    details = list(L3PipelineIssueDetail.objects.filter(detail_filter))
    existing = {(d.group_name, d.redmine_id): d for d in details}
    now = timezone.now()
    updates, creates, totals = {}, [], []
    # 只清理成功范围内已退出集合的归属，不删除共享明细。
    # 清空表示退出统计集合，不保证远端真实管线为空（也可能重开或迁月）。
    successful = {(g, p) for g, p, _, items, _ in snapshots if items is not None}
    for detail in details:
        key = (detail.group_name, detail.redmine_id)
        if (key not in returned and detail.pipeline_name and detail.closed_on
                and (detail.group_name, timezone.localtime(detail.closed_on).strftime('%Y%m')) in successful):
            detail.pipeline_name = ''
            detail.synced_at = now
            updates[key] = detail
    for name, period, total, _, source in snapshots:
        totals.append(L3MonthlyRequirementTotal(
            group_name=name, period=period, total_count=total, source=source, synced_at=now))
    for (name, rid), values in returned.items():
        obj = existing.get((name, rid))
        if obj:
            if any(getattr(obj, field) != value for field, value in values.items()):
                for field, value in values.items():
                    setattr(obj, field, value)
                obj.synced_at = now
                updates[(name, rid)] = obj
        else:
            creates.append(L3PipelineIssueDetail(group_name=name, redmine_id=rid, **values))
    with transaction.atomic():
        L3MonthlyRequirementTotal.objects.bulk_create(
            totals, update_conflicts=True, unique_fields=['group_name', 'period'],
            update_fields=['total_count', 'source', 'synced_at'], batch_size=500)
        if creates:
            L3PipelineIssueDetail.objects.bulk_create(creates, batch_size=500)
        if updates:
            L3PipelineIssueDetail.objects.bulk_update(list(updates.values()), fields=[
                'pipeline_name', 'version_id', 'version_name', 'cf_19', 'status',
                'closed_on', 'is_closed', 'title', 'synced_at'], batch_size=500)
    logger.info(
        '[l3_monthly] group=%s published=%d details_loaded=%d created=%d updated=%d cleared=%d unchanged=%d',
        snapshots[0][0], len(snapshots), len(details), len(creates), len(updates),
        sum(key not in returned for key in updates),
        sum(key in existing and key not in updates for key in returned))
    return len(snapshots)


def _normalize_redmine_status(raw):
    if isinstance(raw, dict):
        return str(raw.get('name') or raw.get('value') or raw.get('id') or '')
    return str(raw or '')


def _parse_redmine_closed_on(raw):
    if not raw:
        return None
    if isinstance(raw, datetime):
        return raw if raw.tzinfo else timezone.make_aware(raw)
    value = str(raw).strip()
    for fmt in ('%Y-%m-%d %H:%M', '%Y-%m-%d %H:%M:%S', '%Y-%m-%d'):
        try:
            return timezone.make_aware(datetime.strptime(value, fmt))
        except ValueError:
            continue
    return None


def _chunks(items, size):
    for idx in range(0, len(items), size):
        yield items[idx:idx + size]


PERIOD_MIN = 202608


def _clamp_period(value):
    """period 最早从 202608 开始，早于此的截断到 202608。"""
    return max(int(value), PERIOD_MIN)


def _expand_period_months(period_filter):
    """将 period_filter 展开为月份列表。

    支持: 单月 'YYYYMM', 逗号分隔 'YYYYMM,YYYYMM', 范围 'YYYYMM-YYYYMM'。
    单月返回 None（无需展开）。所有月份 clamp 到 >= 202608。
    """
    if not period_filter:
        return None
    if ',' in period_filter:
        return [str(_clamp_period(m.strip())) for m in period_filter.split(',') if m.strip()]
    if '-' in period_filter:
        start_key, end_key = period_filter.split('-', 1)
        s, e = _clamp_period(start_key), _clamp_period(end_key)
        months = []
        while s <= e:
            months.append(str(s))
            y, m = divmod(s, 100)
            s = (y + 1) * 100 + 1 if m == 12 else s + 1
        return months
    return None


def build_pipeline_overview_data(group_name='', period='', version_id='', related_user='', pipeline_name=''):
    """构建 overview 所需的 pipeline_map 和 filtered_redmine_ids。

    统计规则：同步时已把每条 L3GroupPipeline.issue_ids 维护成当前 period 的统计集合。
    - redmine/feishu：issue_ids 来自按 close_on/period 同步后的结果。
    - user_uploaded：reported_issue_ids 只在用户上报的 period 行，同步任务只读不改；
      issue_ids 按关单月份落行（8月上报、9月关单的单进 202609 行），关单月无上报行时补纯统计行。
    - 未指定管线不写 detail、不存 issue_ids，只沿用 redmine 同步行的 issue_count。

    返回 (pipeline_map, filtered_redmine_ids)
    - pipeline_map: {(group_name, pipeline_name): issue_count}
    - filtered_redmine_ids: set(redmine_id_str) 或 None（无 version_id/related_user 时）
    """
    filtered_redmine_ids = None
    if version_id or related_user:
        detail_qs = L3PipelineIssueDetail.objects.all()
        if group_name:
            detail_qs = detail_qs.filter(group_name=group_name)
        if version_id:
            version_q = Q()
            for pair in version_id.split(','):
                pair = pair.strip()
                if ':' in pair:
                    gn, vid = pair.split(':', 1)
                    version_q |= Q(group_name=gn.strip(), version_id=vid.strip())
            if version_q:
                detail_qs = detail_qs.filter(version_q)
        if related_user:
            detail_qs = detail_qs.filter(cf_19__contains=[{'name': related_user}])
        filtered_redmine_ids = {str(rid) for rid in detail_qs.values_list('redmine_id', flat=True)}

    pipeline_qs = L3GroupPipeline.objects.all()
    if group_name:
        pipeline_qs = pipeline_qs.filter(group_name=group_name)
    if pipeline_name:
        pipeline_names = [v.strip() for v in pipeline_name.split(',') if v.strip()]
        pipeline_qs = pipeline_qs.filter(pipeline_name__in=pipeline_names)
    months = _expand_period_months(period)
    if months:
        pipeline_qs = pipeline_qs.filter(period__in=months)
    elif period:
        pipeline_qs = pipeline_qs.filter(period=period)

    pipeline_map = {}
    ids_by_key = {}
    for row in pipeline_qs.values('group_name', 'pipeline_name', 'issue_count', 'issue_ids'):
        key = (row['group_name'], row['pipeline_name'])
        if row['pipeline_name'] == UNSPECIFIED_PIPELINE:
            if filtered_redmine_ids is None:
                pipeline_map[key] = pipeline_map.get(key, 0) + (row['issue_count'] or 0)
            else:
                pipeline_map[key] = 0
            continue
        ids_by_key.setdefault(key, set()).update(row['issue_ids'] or [])

    if filtered_redmine_ids is None:
        pipeline_map.update({k: len(ids) for k, ids in ids_by_key.items()})
    else:
        pipeline_map.update({
            k: len({iid for iid in ids if str(iid) in filtered_redmine_ids})
            for k, ids in ids_by_key.items()
        })
    return pipeline_map, filtered_redmine_ids


def _month_date_range(period):
    """period -> (start_date, end_date) date 对象。

    支持单月 YYYYMM（int/str）或范围 'YYYYMM-YYYYMM'（左闭右闭）。
    """
    period_str = str(period)
    if '-' in period_str:
        start_key, end_key = period_str.split('-', 1)
        s_year, s_month = divmod(int(start_key), 100)
        e_year, e_month = divmod(int(end_key), 100)
        last_day = calendar.monthrange(e_year, e_month)[1]
        return date(s_year, s_month, 1), date(e_year, e_month, last_day)
    p = int(period_str)
    year, month = divmod(p, 100)
    last_day = calendar.monthrange(year, month)[1]
    return date(year, month, 1), date(year, month, last_day)


def _parse_date(raw):
    """解析 Redmine 日期字段，'None'/None/'' 均返回 None。"""
    if not raw or raw == "None":
        return None
    try:
        return datetime.strptime(raw, "%Y-%m-%d").date()
    except (ValueError, TypeError):
        return None


def _select_version_ids(versions, period):
    """选出 [start_date, effective_date] 与该月有重叠的版本 id 列表。

    start_date / effective_date 任一缺失（如"待定版本"）无法界定区间，跳过。
    """
    month_start, month_end = _month_date_range(period)
    selected = []
    for v in versions:
        s = _parse_date(v.get("start_date"))
        e = _parse_date(v.get("effective_date"))
        if s is None or e is None:
            continue
        if s > month_end or e < month_start:
            continue
        selected.append(str(v["id"]))
    return selected


def _redmine_month_value(period):
    value = str(period)
    if '-' in value:
        return value
    if len(value) == 6 and value.isdigit():
        return f'{value[:4]}-{value[4:]}'
    return value


def _closed_in_ranges(item, ranges):
    closed_on = _parse_redmine_closed_on(item.get('closed_on'))
    if not closed_on:
        return False
    closed_date = closed_on.date()
    return any(start <= closed_date <= end for start, end in ranges)


def sync_redmine_issue_status(group_name=None, redmine_ids=None, first_time_only=False, include_closed=False):
    """按 redmine_ids 独立同步 L3InvocationRecord 的需求管理系统状态/关单时间。"""
    qs = L3InvocationRecord.objects.exclude(redmine_id='').exclude(group_name='')
    if not include_closed:
        # 默认只同步未关闭的单；include_closed=True 时包含已关闭单（可检测重新打开）。
        # REOPEN_SYNC_GROUPS 里的项目组额外同步近 REOPEN_SYNC_LOOKBACK_DAYS 天内变动过的已关闭单。
        status_q = Q(redmine_is_closed=False)
        if REOPEN_SYNC_GROUPS:
            status_q |= Q(
                group_name__in=REOPEN_SYNC_GROUPS,
                redmine_is_closed=True,
                updated_at__gte=timezone.now() - timedelta(days=REOPEN_SYNC_LOOKBACK_DAYS),
            )
        qs = qs.filter(status_q)
    if first_time_only:
        qs = qs.filter(redmine_status_synced=False)
    if group_name:
        qs = qs.filter(group_name=group_name)
    if redmine_ids:
        qs = qs.filter(redmine_id__in=redmine_ids)

    hidden_qs = L3JudgmentResult.objects.filter(visible=False)
    if group_name:
        hidden_qs = hidden_qs.filter(group_name=group_name)
    if redmine_ids:
        hidden_qs = hidden_qs.filter(redmine_id__in=redmine_ids)
    hidden_pairs = set(hidden_qs.values_list('group_name', 'redmine_id'))

    pairs = [
        pair for pair in qs.order_by().values_list('group_name', 'redmine_id').distinct()
        if pair not in hidden_pairs
    ]
    if not pairs:
        return 0

    ids_by_group = defaultdict(list)
    for gname, rid in pairs:
        ids_by_group[gname].append(rid)

    def _fetch_group_details(gname, rids):
        close_old_connections()
        try:
            group = Group.objects.get(name=gname)
            redmine_config = group.redmine
        except (Group.DoesNotExist, Redmine.DoesNotExist):
            logger.warning('[L3] sync_redmine_issue_status skip: redmine config not found group=%s', gname)
            return gname, rids, {}

        pipeline_project_entries = _get_pipeline_projects(redmine_config)
        if not pipeline_project_entries:
            logger.warning('[L3] sync_redmine_issue_status skip: no pipeline_projects group=%s', gname)
            return gname, rids, {}

        details = {}
        remaining_ids = list(dict.fromkeys(rids))
        for entry in pipeline_project_entries:
            if not remaining_ids:
                break
            proj = entry['project']
            redmine = RedmineApi(host=redmine_config.host, project=proj)
            for batch in _chunks(remaining_ids, REDMINE_STATUS_BATCH_SIZE):
                ok, items = redmine.get_issue_details_by_ids(batch, cache=False)
                if not ok:
                    logger.warning('[L3] sync_redmine_issue_status failed group=%s project=%s ids=%s error=%s',
                                   gname, proj, batch, items)
                    continue
                for item in items:
                    details[str(item['id'])] = item
            # 去掉已找到的 id，下一个 project 只查剩余的
            remaining_ids = [rid for rid in remaining_ids if str(rid) not in details]
        return gname, rids, details

    group_results = {}
    with ThreadPoolExecutor(max_workers=min(len(ids_by_group), 5)) as pool:
        futures = {
            pool.submit(_fetch_group_details, gname, list(dict.fromkeys(rids))): gname
            for gname, rids in ids_by_group.items()
        }
        for fut in as_completed(futures):
            gname, rids, details = fut.result()
            group_results[gname] = (rids, details)

    close_old_connections()
    now = timezone.now()

    # 合并所有组的 details 到一个 {(gname, rid_str): item} 字典
    all_details = {}
    all_rids_by_group = defaultdict(set)
    for gname, (rids, details) in group_results.items():
        for rid in rids:
            all_rids_by_group[gname].add(rid)
        for rid_str, item in details.items():
            all_details[(gname, rid_str)] = item

    # 一次查出所有需要的 records
    q = Q()
    for gname, rids in all_rids_by_group.items():
        q |= Q(group_name=gname, redmine_id__in=list(rids))
    records = list(L3InvocationRecord.objects.filter(q)) if all_rids_by_group else []

    changed = []
    for rec in records:
        key = (rec.group_name, str(rec.redmine_id))
        if key not in all_details:
            # 需求管理系统拉取失败或单号不存在：保持原状，避免把已关闭单误判成未关闭
            continue
        item = all_details[key]
        closed_on = _parse_redmine_closed_on(item.get('closed_on'))
        is_closed = bool(closed_on)
        status = _normalize_redmine_status(item.get('status'))
        if rec.redmine_status == status and rec.redmine_closed_on == closed_on and rec.redmine_is_closed == is_closed and rec.redmine_status_synced:
            continue
        rec.redmine_status = status
        rec.redmine_closed_on = closed_on
        rec.redmine_is_closed = is_closed
        rec.redmine_status_synced = True
        rec.updated_at = now
        changed.append(rec)

    if changed:
        L3InvocationRecord.objects.bulk_update(
            changed, ['redmine_status', 'redmine_closed_on', 'redmine_is_closed', 'redmine_status_synced', 'updated_at'])
    return len(changed)


def _upsert_uploaded_pipeline_rows(
        group_name, period, period_ranges,
        uploaded_pipeline_issue_ids, items_map, existing, now):
    """回填 user_uploaded 管线在当前 period 的统计结果。

    reported_issue_ids 是用户上报原值，同步不回写；issue_ids 只取 closed_on 落在
    period_ranges 内的 id（8月上报、9月关单的单落到 202609 行）。
    关单月还没有上报行时补一条纯统计行（reported_issue_ids 为空）。
    """
    updates = []
    creates = []
    for name in uploaded_pipeline_issue_ids:
        closed_ids = [
            item['id'] for item in items_map.get(name, [])
            if isinstance(item, dict) and _closed_in_ranges(item, period_ranges)
        ]
        obj = existing.get(name)
        if obj:
            updates.append(obj)
        elif closed_ids:
            obj = L3GroupPipeline(
                group_name=group_name,
                pipeline_name=name,
                pipeline_key=0,
                period=period,
                source='user_uploaded',
                reported_issue_ids=[],
            )
            creates.append(obj)
        else:
            continue
        obj.issue_ids = closed_ids
        obj.source = 'user_uploaded'
        obj.issue_count = len(closed_ids)
        obj.synced_at = now
    if creates:
        L3GroupPipeline.objects.bulk_create(creates)
    if updates:
        L3GroupPipeline.objects.bulk_update(
            updates, fields=["issue_count", "issue_ids", "synced_at", "source"])


def _get_pipeline_projects(redmine_config):
    """从 Redmine 配置提取 pipeline_projects 列表。

    返回 [{"project": "xxx", "pipeline_name": "yyy"}, ...]。
    """
    projects = redmine_config.pipeline_projects or []
    if not projects:
        return []
    result = []
    for entry in projects:
        proj = entry.get('project', '')
        if not proj:
            continue
        result.append({
            'project': proj,
            'pipeline_name': entry.get('pipeline_name', ''),
        })
    return result


def sync_group_pipelines(group_name, period=None, pipeline_name=None):
    """拉取项目管线并更新 L3GroupPipeline 表。

    period: 统计周期，支持单月 YYYYMM（int/str）或范围 'YYYYMM-YYYYMM'。
            传入时按 close_on 关闭时间统计；不传则按 period='0' 统计历史全量。
    pipeline_name: 指定管线名称（str 或 list[str]）时只同步匹配的管线，不传时同步全部。
    支持多 Redmine project：通过 Redmine.pipeline_projects 配置多个 project+pipeline_name。
    """
    
    uploaded_qs = L3JudgmentResult.objects.filter(group_name=group_name, visible=True)
    # if version_ids is not None:
    #     uploaded_qs = uploaded_qs.filter(version_id__in=version_ids)
    uploaded_names = uploaded_qs.values_list("pipeline_name", flat=True).distinct()

    # 去重保序：判定结果管线 + 用户上报管线 + "未指定管线"
    user_uploaded_names = list(L3GroupPipeline.objects.filter(
        group_name=group_name, source='user_uploaded'
    ).exclude(pipeline_name='').values_list('pipeline_name', flat=True).distinct())
    all_names = list(dict.fromkeys(list(uploaded_names) + user_uploaded_names))
    if len(all_names) == 0:
        logger.info(f"[sync_group_pipelines] group={group_name} period={period} no pipelines found")
        return True, []
    if '' in all_names:
        all_names.remove('')
        all_names.append(UNSPECIFIED_PIPELINE)

    if pipeline_name:
        if isinstance(pipeline_name, str):
            pipeline_name = [pipeline_name]
        name_set = set(pipeline_name)
        all_names = [n for n in all_names if n in name_set]
        if not all_names:
            logger.info(f"[sync_group_pipelines] group={group_name} pipeline_name={pipeline_name} not found in known pipelines")
            return True, []
    
    try:
        group = Group.objects.get(name=group_name)
    except Group.DoesNotExist:
        logger.error(f"Group not found: {group_name}")
        return False, f"Group not found: {group_name}"

    try:
        redmine_config = group.redmine
    except Redmine.DoesNotExist:
        logger.error(f"Redmine config not found for group: {group_name}")
        return False, f"Redmine config not found for group: {group_name}"

    pipeline_project_entries = _get_pipeline_projects(redmine_config)
    if not pipeline_project_entries:
        logger.warning(f"[sync_group_pipelines] group={group_name} no pipeline_projects configured")
        return True, []

    # 按月/范围统计：按 close_on 关闭时间筛选
    if period and str(period) != '0':
        period = str(period)
        period_months = _expand_period_months(period) or [period]
        close_on_values = [_redmine_month_value(month) for month in period_months]
        period_ranges = [_month_date_range(month) for month in period_months]
        logger.info(
            "[sync_group_pipelines] group=%s period=%s close_on_values=%s",
            group_name, period, close_on_values)
    else:
        logger.info("[sync_group_pipelines] group=%s period=0 skipped", group_name)
        return True, []

    # 遍历每个 project 构建 RedmineApi 实例 + pipeline_key
    redmine_instances = []  # [(redmine_api, pipeline_key, project_label), ...]
    for entry in pipeline_project_entries:
        proj = entry['project']
        redmine_pipeline_field = entry['pipeline_name']
        redmine = RedmineApi(host=redmine_config.host, project=proj)

        _cache_key = f'qa_agent:l3_pipeline_key:{group_name}:{proj}:{redmine_pipeline_field}'
        p_key = cache.get(_cache_key) if redmine_pipeline_field else None

        if not p_key:
            success, field_data = redmine.get_custom_values(redmine_pipeline_field, cache=False)
            if not success:
                logger.warning(f"[sync_group_pipelines] Failed to get custom values group={group_name} project={proj}: {field_data}")
                # 此 project 失败，继续下一个
                redmine_instances.append((redmine, None, proj))
                continue
            p_key = field_data.get("key")
            if p_key and redmine_pipeline_field:
                cache.set(_cache_key, p_key, 7 * 24 * 3600)
        redmine_instances.append((redmine, p_key, proj))

    # 合并 result 表中用户上传的管线（Redmine 管线列表之外的）
    # 前面有慢速 Redmine HTTP 调用，期间 PG 可能已关闭空闲连接，先回收过期连接
    close_old_connections()
    # 收集用户上报 ids：上报 period 与关单月份可能不同（8月上报、9月关单），
    # 所以跨 period 合并去重，统计时按关单月份落到对应 period 行。
    uploaded_pipeline_issue_ids = {}
    uploaded_pipelines_qs = L3GroupPipeline.objects.filter(
        group_name=group_name, source='user_uploaded',
        pipeline_name__in=[n for n in all_names if n != UNSPECIFIED_PIPELINE],
    )
    for row in uploaded_pipelines_qs.values('pipeline_name', 'reported_issue_ids'):
        if row['reported_issue_ids']:
            uploaded_pipeline_issue_ids.setdefault(row['pipeline_name'], []).extend(
                row['reported_issue_ids'])
    for name, ids in uploaded_pipeline_issue_ids.items():
        uploaded_pipeline_issue_ids[name] = list(dict.fromkeys(ids))

    # 汇总所有 project 的 pipeline_key
    any_pipeline_key = any(p_key for _, p_key, _ in redmine_instances)

    # 无任何 pipeline_key 时：redmine 管线无法查，但 user_uploaded 管线按 id 查不依赖 key，
    # 仍继续跑，使其 detail 能正常同步；只有连 user_uploaded 也没有才提前返回。
    if not any_pipeline_key:
        if not uploaded_pipeline_issue_ids:
            logger.warning(f"No pipeline key for {group_name} (all projects)")
            return True, []
        logger.warning(
            "[sync_group_pipelines] group=%s no pipeline key (all projects), continue for %d user_uploaded pipeline(s)",
            group_name, len(uploaded_pipeline_issue_ids),
        )

    # 并发请求各管线 issue 详情列表
    items_map = {}

    def _fetch(name):
        # user_uploaded 管线：按 issue_ids 查询（跳过空名和未指定管线）
        # 逐 project 尝试，直到查到结果（同一 host 下 redmine_id 不重复，但需匹配正确 project）
        if name in uploaded_pipeline_issue_ids and name and name != UNSPECIFIED_PIPELINE:
            remaining_ids = list(uploaded_pipeline_issue_ids[name])
            all_issue_items = []
            for redmine, _, proj in redmine_instances:
                if not remaining_ids:
                    break
                ok, issue_items = redmine.get_issue_details_by_ids(remaining_ids, cache=False)
                if not ok:
                    logger.warning(
                        f"Failed to get issue details for user_uploaded pipeline '{name}' project={proj}: {issue_items}")
                    continue
                if issue_items:
                    found_ids = {str(item['id']) for item in issue_items}
                    remaining_ids = [rid for rid in remaining_ids if str(rid) not in found_ids]
                    all_issue_items.extend(issue_items)
            if uploaded_pipeline_issue_ids[name] and not all_issue_items:
                logger.warning(
                    "[sync_group_pipelines] group=%s period=%s pipeline=%s uploaded %d ids but redmine returned 0 "
                    "(ids not found in any configured redmine project/host): uploaded_ids=%s",
                    group_name, period, name, len(uploaded_pipeline_issue_ids[name]),
                    uploaded_pipeline_issue_ids[name],
                )
            return name, all_issue_items
        # 未指定管线只取 total_count，跨 project 累加
        if name == UNSPECIFIED_PIPELINE:
            total_count = 0
            for redmine, p_key, proj in redmine_instances:
                if not p_key:
                    continue
                ok, count = redmine.get_issue_count_by_pipeline(
                    p_key, None,
                    close_on_values=close_on_values, cache=False,
                )
                if not ok:
                    logger.warning(f"Failed to get issue count for pipeline '{name}' project={proj}: {count}")
                    continue
                total_count += count
            return name, total_count
        # redmine 管线：跨 project 查询，合并结果
        all_issue_items = []
        for redmine, p_key, proj in redmine_instances:
            if not p_key:
                continue
            ok, issue_items = redmine.get_issue_ids_by_pipeline(
                p_key, name,
                close_on_values=close_on_values, cache=False,
            )
            if not ok:
                logger.warning(f"Failed to get issue ids for pipeline '{name}' project={proj}: {issue_items}")
                continue
            if issue_items:
                all_issue_items.extend(issue_items)
        return name, all_issue_items

    with ThreadPoolExecutor(max_workers=min(len(all_names), 5)) as pool:
        futures = {pool.submit(_fetch, n): n for n in all_names}
        for fut in as_completed(futures):
            name, issue_items = fut.result()
            items_map[name] = issue_items

    # 批量写 DB：先查已有记录，分 create / update
    # 并发 HTTP 拉取耗时较长，期间空闲连接可能被 PG 关闭，先回收过期连接
    close_old_connections()
    existing = {
        obj.pipeline_name: obj
        for obj in L3GroupPipeline.objects.filter(
            group_name=group_name, period=period, pipeline_name__in=all_names
        )
    }

    to_create = []
    to_update = []
    # 取第一个有效 pipeline_key 用于写入 DB（兼容旧表结构）
    first_pipeline_key = next((p_key for _, p_key, _ in redmine_instances if p_key), None)
    # 无 pipeline_key 时 redmine 管线无法统计，pipeline_key 字段非空，跳过建表（只走 detail）
    for name in all_names if any_pipeline_key else []:
        # user_uploaded 管线跳过 redmine 聚合建表，后面按 close_on 修正 issue_ids
        if name in existing and existing[name].source == 'user_uploaded':
            continue
        if name in uploaded_pipeline_issue_ids:
            continue
        issue_items = items_map.get(name, [])
        if isinstance(issue_items, int):
            issue_ids = []
            count = issue_items
        else:
            issue_ids = [item['id'] for item in issue_items] if issue_items and isinstance(issue_items[0], dict) else issue_items
            count = len(issue_ids)
        if name in existing:
            obj = existing[name]
            obj.pipeline_key = first_pipeline_key or ''
            obj.issue_count = count
            obj.issue_ids = issue_ids
            obj.source = 'redmine'
            # auto_now 字段 bulk_update 不触发 pre_save，需手动赋值
            obj.synced_at = timezone.now()
            to_update.append(obj)
        else:
            to_create.append(L3GroupPipeline(
                group_name=group_name,
                pipeline_name=name,
                pipeline_key=first_pipeline_key or '',
                period=period,
                issue_count=count,
                issue_ids=issue_ids,
                source='redmine',
            ))

    now = timezone.now()
    if to_create:
        L3GroupPipeline.objects.bulk_create(to_create)
    if to_update:
        L3GroupPipeline.objects.bulk_update(to_update, fields=["pipeline_key", "issue_count", "issue_ids", "source", "synced_at"])

    _upsert_uploaded_pipeline_rows(
        group_name, period, period_ranges,
        uploaded_pipeline_issue_ids, items_map, existing, now)

    # 批量写入 L3PipelineIssueDetail（跳过未指定管线）
    # 预查 + 分流，避免 bulk_create(update_conflicts) 烧 sequence 导致主键空洞
    all_redmine_ids = set()
    detail_data = {}
    for name, issue_items in items_map.items():
        if name == UNSPECIFIED_PIPELINE or not issue_items or isinstance(issue_items, int):
            continue
        for item in issue_items:
            if not isinstance(item, dict):
                continue
            rid = str(item['id'])
            all_redmine_ids.add(rid)
            fv = item.get('fixed_version') or {}
            detail_data[rid] = {
                'pipeline_name': name,
                'version_id': str(fv.get('id', '')) if fv else '',
                'version_name': fv.get('name', '') or fv.get('value', '') if fv else '',
                'cf_19': item.get('cf_19', []),
                'status': _normalize_redmine_status(item.get('status')),
                'closed_on': _parse_redmine_closed_on(item.get('closed_on')),
                'title': item.get('title', ''),
            }

    if detail_data:
        existing_details = {
            obj.redmine_id: obj
            for obj in L3PipelineIssueDetail.objects.filter(
                group_name=group_name, redmine_id__in=all_redmine_ids,
            )
        }
        detail_create, detail_update = [], []
        for rid, vals in detail_data.items():
            if rid in existing_details:
                obj = existing_details[rid]
                obj.pipeline_name = vals['pipeline_name']
                obj.version_id = vals['version_id']
                obj.version_name = vals['version_name']
                obj.cf_19 = vals['cf_19']
                obj.status = vals['status']
                obj.closed_on = vals['closed_on']
                obj.is_closed = bool(vals['closed_on'])
                obj.synced_at = now
                obj.title = vals['title']
                detail_update.append(obj)
            else:
                detail_create.append(L3PipelineIssueDetail(
                    group_name=group_name,
                    redmine_id=rid,
                    synced_at=now,
                    **vals,
                    is_closed=bool(vals['closed_on']),
                ))
        if detail_create:
            L3PipelineIssueDetail.objects.bulk_create(detail_create)
        if detail_update:
            L3PipelineIssueDetail.objects.bulk_update(
                detail_update, fields=['pipeline_name', 'version_id', 'version_name', 'cf_19',
                                       'status', 'is_closed', 'closed_on', 'synced_at', 'title'])

    results = []
    for n in all_names:
        value = items_map.get(n, [])
        issue_count = value if isinstance(value, int) else len(value)
        results.append({"pipeline_name": n, "period": period, "issue_count": issue_count})
    return True, results
