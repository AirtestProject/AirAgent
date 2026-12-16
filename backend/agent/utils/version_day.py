"""版本日（version_day）调度逻辑：触发时间计算、绑定状态判定、预览、扫描处理、异常提醒。

纯逻辑与 DB 处理均在此，Celery 只留薄入口（agent/tasks.py）调用本模块。
执行 Agno 的动作通过 execute_fn 注入，避免 utils ↔ tasks 循环依赖。
"""
import json
import logging
from datetime import datetime, date, time, timedelta

try:
    from zoneinfo import ZoneInfo
except ImportError:  # py37 兼容
    from backports.zoneinfo import ZoneInfo

from django.conf import settings
from django.db import transaction, IntegrityError
from django.utils import timezone

logger = logging.getLogger(__name__)

# 补跑窗口：落在过去但仍在此窗口内的触发点补跑一次；超出则跳过不补跑
BACKFILL_HOURS = 2
# 接口不可用宽限期：宽限期内沿用最近一次已知版本日照常触发
GRACE_HOURS = 24
# 后台同步周期（分钟），供 Beat 注册参考
SYNC_INTERVAL_MINUTES = 30

VD_FIELD = 'effective_date'
WEEK_VERSION_ID = -1  # 兼容旧「目标版本（自动更新）」动态绑定标记
CURRENT_RELEASE_VERSION_ID = -2
CURRENT_CUSTOM_VERSION_ID = -3
_EMPTY_DATES = (None, '', 'None', 'none', 'null')  # Redmine 无值可能回字符串 'None'


# ── 触发点键与时间计算 ──

def trigger_key(trigger: dict) -> str:
    """触发点稳定键，如 'before:3:09:00'。"""
    return f"{trigger.get('offset_direction', 'before')}:{int(trigger.get('offset_days', 0))}:{trigger.get('run_time', '09:00')}"


def dedup_key(trigger: dict, planned_run_at: datetime) -> str:
    """幂等键：'{trigger_key}@{planned_run_at_iso}'。"""
    return f"{trigger_key(trigger)}@{planned_run_at.isoformat()}"


def parse_version_id(field_key: str):
    """从 field_key 提取 version id。失败返回 None。"""
    try:
        parts = (field_key or '').split(':')
        if len(parts) >= 3 and parts[0] == 'yixie' and parts[1] == 'version':
            return int(parts[2])
    except (ValueError, TypeError):
        pass
    return None


def _parse_date(value):
    """解析 'YYYY-MM-DD'，失败返回 None。"""
    if not value:
        return None
    try:
        return datetime.strptime(str(value)[:10], '%Y-%m-%d').date()
    except (ValueError, TypeError):
        return None


def _parse_time(value):
    try:
        hh, mm = str(value or '09:00').split(':')[:2]
        return time(int(hh), int(mm))
    except (ValueError, TypeError):
        return time(9, 0)


def _business_tz():
    """版本日触发时刻按业务时区解释（跟随 CELERY_TIMEZONE，回退 Django 当前时区）。"""
    name = getattr(settings, 'CELERY_TIMEZONE', None)
    if isinstance(name, str) and name:
        return ZoneInfo(name)
    return timezone.get_current_timezone()


def compute_planned_run_at(version_date, trigger: dict):
    """按「基准 + 天数 + 运行时刻」算触发时间，返回业务时区 aware datetime；无法计算返回 None。

    天数为 0（不论基准方向）统一为版本日当天。run_time 按 CELERY_TIMEZONE 解释。
    """
    d = version_date if isinstance(version_date, date) else _parse_date(version_date)
    if d is None:
        return None
    direction = trigger.get('offset_direction', 'before')
    days = int(trigger.get('offset_days', 0) or 0)
    if days:
        if direction == 'before':
            d = d - timedelta(days=days)
        elif direction == 'after':
            d = d + timedelta(days=days)
    run_t = _parse_time(trigger.get('run_time'))
    naive = datetime.combine(d, run_t)
    return timezone.make_aware(naive, _business_tz())


def describe_trigger(trigger: dict) -> str:
    """可读频率描述，如「版本日前 3 天 09:00」「版本日当天 09:00」。"""
    days = int(trigger.get('offset_days', 0) or 0)
    run_time = trigger.get('run_time', '09:00')
    if days == 0:
        return f'版本日当天 {run_time}'
    direction = '前' if trigger.get('offset_direction') == 'before' else '后'
    return f'版本日{direction} {days} 天 {run_time}'


# ── Redmine 绑定读取与状态判定 ──

def redmine_api_for_task(task):
    """按任务所属 group 取 Redmine 配置并构建 RedmineApi；未配置返回 None。"""
    from api.models import Redmine
    from api.platforms.internal import RedmineApi

    cfg = Redmine.objects.filter(group=task.group).first()
    if cfg is None:
        return None
    return RedmineApi(cfg.host, project=cfg.project)


def within_grace(cfg: dict, now=None) -> bool:
    """接口不可用时，最近一次成功同步是否仍在 24 小时宽限期内。"""
    synced = cfg.get('cached_synced_at')
    if not synced or not cfg.get('cached_date'):
        return False
    now = now or timezone.now()
    try:
        synced_dt = datetime.fromisoformat(synced)
    except (ValueError, TypeError):
        return False
    if timezone.is_naive(synced_dt):
        synced_dt = timezone.make_aware(synced_dt, timezone.get_current_timezone())
    return (now - synced_dt) <= timedelta(hours=GRACE_HOURS)


def _read_effective_date(api, version_id, cache=False):
    """从 version 列表解析绑定版本的 effective_date，返回 (source_ok, exists, value)。

    -1 / -2 / -3 为动态绑定；接口挂→(False,..)；version 不存在→(True,False,None)；无值→(True,True,None)。
    """
    if version_id == CURRENT_RELEASE_VERSION_ID:
        ok, v = api.get_current_release_version(cache=cache)
        if not ok:
            return False, False, None
        if not v:
            return True, False, None
        raw = v.get(VD_FIELD)
        return True, True, (None if raw in _EMPTY_DATES else raw)
    if version_id == CURRENT_CUSTOM_VERSION_ID:
        ok, v = api.get_current_custom_version('外放版本', cache=cache)
        if not ok:
            return False, False, None
        if not v:
            return True, False, None
        raw = v.get(VD_FIELD)
        return True, True, (None if raw in _EMPTY_DATES else raw)

    ok, versions = api.list_versions(cache=cache)
    if not ok:
        return False, False, None
    if version_id == WEEK_VERSION_ID:
        v = next((x for x in versions if x.get('is_this_week')), None)
    else:
        v = next((x for x in versions if str(x.get('id')) == str(version_id)), None)
    if v is None:
        return True, False, None
    raw = v.get(VD_FIELD)
    return True, True, (None if raw in _EMPTY_DATES else raw)


def build_field_options(versions, group_name=None, special_value=None):
    """由 version 列表构建版本日候选集 groups：特殊动态项 + 全部 open/locked + 最近 2 个 closed。

    纯函数，供下拉接口与后台刷新复用。每项带 field_key 与 effective_date 值。
    """
    def item(vid, name, vstatus, value):
        has = value not in _EMPTY_DATES
        return {'version_id': vid, 'version_name': name, 'status': vstatus,
                'finished': vstatus == 'closed',
                'field_key': f'yixie:version:{vid}:{VD_FIELD}', 'field_name': VD_FIELD,
                'value': value if has else None, 'has_value': has}

    groups = []
    group_name = (group_name or '').lower()
    cur = next((v for v in versions if v.get('is_this_week')), None)
    groups.append(item(WEEK_VERSION_ID, '目标版本（按redmine自动更新）', 'week', cur.get(VD_FIELD) if cur else None))
    if group_name and group_name == getattr(settings, 'VERSION_DAY_SPECIAL_GROUP', ''):
        groups.append(item(CURRENT_CUSTOM_VERSION_ID, '外放版本（按redmine自动更新）', 'week', special_value))
    elif special_value is not None:
        groups.append(item(CURRENT_RELEASE_VERSION_ID, '发布版本（按redmine自动更新）', 'week', special_value))
    kept = [v for v in versions if v.get('status') in ('open', 'locked')]
    closed = sorted((v for v in versions if v.get('status') == 'closed'),
                    key=lambda v: v.get(VD_FIELD) if v.get(VD_FIELD) not in _EMPTY_DATES else '',
                    reverse=True)[:2]
    for v in kept + closed:
        groups.append(item(v.get('id'), v.get('name', ''), v.get('status', ''), v.get(VD_FIELD)))
    return groups


def refresh_binding(task, cache=False, save=True) -> dict:
    """回源读取绑定字段当前值并更新 binding_status / 缓存值。

    返回 {'binding_status', 'version_date', 'source'}：
    - source_unavailable：接口不可用，宽限期内 version_date 沿用缓存、source='cache'。
    - field_missing：接口成功但 version 消失 → 系统暂停。
    - waiting_value：字段无值。
    - ok：刷新缓存值，若原为系统暂停则自动解除。
    """
    cfg = dict(task.vd_config or {})
    field_key = cfg.get('field_key')
    version_id = parse_version_id(field_key)
    api = redmine_api_for_task(task)

    if api is None or version_id is None:
        cfg['binding_status'] = 'pending'
        _persist_cfg(task, cfg, save)
        return {'binding_status': 'pending', 'version_date': None, 'source': None}

    source_ok, exists, value = _read_effective_date(api, version_id, cache=cache)

    if not source_ok:
        cfg['binding_status'] = 'source_unavailable'
        _persist_cfg(task, cfg, save)
        if within_grace(cfg):
            return {'binding_status': 'source_unavailable',
                    'version_date': cfg.get('cached_date'), 'source': 'cache'}
        return {'binding_status': 'source_unavailable', 'version_date': None, 'source': None}

    if not exists:
        # 动态绑定永不失效：暂无版本按「等待版本日」处理，不判 field_missing
        if version_id in (WEEK_VERSION_ID, CURRENT_RELEASE_VERSION_ID, CURRENT_CUSTOM_VERSION_ID):
            cfg['binding_status'] = 'waiting_value'
            _persist_cfg(task, cfg, save)
            return {'binding_status': 'waiting_value', 'version_date': None, 'source': None}
        cfg['binding_status'] = 'field_missing'
        cfg['system_paused'] = True
        _persist_cfg(task, cfg, save)
        return {'binding_status': 'field_missing', 'version_date': None, 'source': None}

    if value is None:
        cfg['binding_status'] = 'waiting_value'
        _persist_cfg(task, cfg, save)
        return {'binding_status': 'waiting_value', 'version_date': None, 'source': None}

    cfg['binding_status'] = 'ok'
    cfg['cached_date'] = value
    cfg['cached_synced_at'] = timezone.now().isoformat()
    cfg['pending_dates'] = _merge_pending(cfg, value)  # 锚定快照：并入本次版本日、剪掉已过期的
    if cfg.get('system_paused'):
        cfg['system_paused'] = False  # version 重新可读 → 自动解除系统暂停
    _persist_cfg(task, cfg, save)
    return {'binding_status': 'ok', 'version_date': value, 'source': 'live'}


def _anchor_dates(cfg):
    """锚点集：pending_dates ∪ cached_date（兼容尚未同步出 pending_dates 的新任务）。"""
    dates = list(cfg.get('pending_dates') or [])
    cd = cfg.get('cached_date')
    if cd and cd not in dates:
        dates.append(cd)
    return dates


def _merge_pending(cfg, new_value):
    """把新版本日并入锚点集，剪掉所有触发点都已越过补跑窗口的旧版本日。

    保证轮换后上一版本未到点的「版本日后 N 天」仍按其锚定日期触发，直到过期。
    """
    triggers = cfg.get('triggers') or []
    horizon = timezone.now() - timedelta(hours=BACKFILL_HOURS)
    dates = set(cfg.get('pending_dates') or [])
    if cfg.get('cached_date'):
        dates.add(cfg['cached_date'])
    dates.add(new_value)
    kept = []
    for d in dates:
        for t in triggers:
            p = compute_planned_run_at(d, t)
            if p and p >= horizon:  # 存在任一触发点尚未过期 → 保留该锚点
                kept.append(d)
                break
    return sorted(kept)


def _persist_cfg(task, cfg, save):
    task.vd_config = cfg
    if save:
        task.save(update_fields=['vd_config', 'updated_at'])


# ── 预览 ──

def preview(cfg: dict) -> dict:
    """随当前配置算下次运行时间与各触发点预览（走缓存值，不额外回源）。

    异常态只给提示文案，不阻止保存。
    """
    triggers = cfg.get('triggers') or []
    if not cfg.get('field_key'):
        return {'status': 'no_field', 'message': '请选择版本日字段', 'triggers': [], 'next_run_at': None}
    if not triggers:
        return {'status': 'no_trigger', 'message': '请配置至少一个触发点', 'triggers': [], 'next_run_at': None}

    version_date = cfg.get('cached_date')
    binding_status = cfg.get('binding_status')
    if binding_status == 'field_missing':
        return {'status': 'field_missing', 'message': '版本日字段已失效，请重新绑定', 'triggers': [], 'next_run_at': None}
    if binding_status == 'waiting_value' or not version_date:
        return {'status': 'waiting_value', 'message': '该字段暂无版本日，补值后自动计算', 'triggers': [], 'next_run_at': None}
    if binding_status == 'source_unavailable' and not within_grace(cfg):
        return {'status': 'source_unavailable', 'message': 'redmine暂不可用，暂无法计算', 'triggers': [], 'next_run_at': None}

    now = timezone.now()
    items, upcoming = [], []
    for t in triggers:
        planned = compute_planned_run_at(version_date, t)
        items.append({'desc': describe_trigger(t),
                      'planned_run_at': planned.isoformat() if planned else None})
        if planned and planned >= now:
            upcoming.append(planned)
    next_run_at = min(upcoming).isoformat() if upcoming else None
    return {'status': 'ok' if next_run_at else 'all_past',
            'message': '' if next_run_at else '算出的时间均已过去',
            'triggers': items, 'next_run_at': next_run_at, 'version_date': version_date}


# ── 扫描处理（每分钟）与异常提醒 ──

def process_task(task, now, execute_fn):
    """单个版本日任务：遍历锚点集找窗口内到期点 → 强制回源 → 按 binding_status 分支触发/跳过。

    锚点集 = pending_dates ∪ cached_date，使轮换后上一版本的「后 N 天」仍按其锚定日期触发。
    execute_fn(task, run_log)：由调用方（tasks.py）注入的 Agno 执行函数。
    """
    cfg = task.vd_config or {}
    if not cfg.get('enabled', True) or cfg.get('system_paused'):
        logger.debug('[VersionDay] task_id=%s skip: enabled=%s system_paused=%s',
                     task.id, cfg.get('enabled', True), cfg.get('system_paused'))
        return
    field_key = cfg.get('field_key')
    triggers = cfg.get('triggers') or []
    anchors = _anchor_dates(cfg)
    if not field_key or not triggers or not anchors:
        logger.debug('[VersionDay] task_id=%s skip: field_key=%s triggers=%s anchors=%s cached_date=%s pending_dates=%s',
                     task.id, field_key, len(triggers), anchors,
                     cfg.get('cached_date'), cfg.get('pending_dates'))
        return  # 未绑定 / 无缓存值（waiting/pending）交给 sync 刷新

    window_start = now - timedelta(hours=BACKFILL_HOURS)

    def _due(dates):
        pts = []
        for d in dates:
            for t in triggers:
                planned = compute_planned_run_at(d, t)
                if planned and window_start <= planned <= now:
                    key = dedup_key(t, planned)
                    if not task.run_logs.filter(vd_dedup_key=key).exists():
                        pts.append((t, planned, key, d))
        return pts

    # 先用缓存锚点判断是否有到期点，避免每分钟都回源
    candidate = _due(anchors)
    if not candidate:
        logger.debug('[VersionDay] task_id=%s no due point: anchors=%s triggers=%s window=[%s, %s]',
                     task.id, anchors, len(triggers), window_start.isoformat(), now.isoformat())
        return

    logger.info('[VersionDay] task_id=%s candidate due=%s → refresh binding', task.id, len(candidate))
    # 有到期点 → 强制回源刷新锚点集与状态
    res = refresh_binding(task, cache=False)
    task.refresh_from_db(fields=['vd_config'])
    cfg = task.vd_config or {}
    status = res['binding_status']
    logger.info('[VersionDay] task_id=%s binding_status=%s cached_date=%s',
                task.id, status, cfg.get('cached_date'))

    if status == 'ok':
        due = _due(_anchor_dates(cfg))
        logger.info('[VersionDay] task_id=%s fire live count=%s', task.id, len(due))
        for (t, planned, key, d) in due:  # 用刷新后的锚点集重算
            _fire(task, planned, key, d, 'live', t, execute_fn)
    elif status == 'source_unavailable':
        if within_grace(cfg):
            logger.info('[VersionDay] task_id=%s source_unavailable in grace → fire cache count=%s',
                        task.id, len(candidate))
            for (t, planned, key, d) in candidate:
                _fire(task, planned, key, d, 'cache', t, execute_fn)
        else:
            logger.info('[VersionDay] task_id=%s source_unavailable grace expired → skip count=%s',
                        task.id, len(candidate))
            for (t, planned, key, d) in candidate:
                _record_skip(task, key, 'grace_expired', d, 'cache')
    elif status == 'waiting_value':
        # 有缓存版本日（含 -1 本周版本轮换瞬态）：沿用缓存触发，不丢到期点；
        # 真没有任何版本日才 skip 等待补值
        if cfg.get('cached_date'):
            logger.info('[VersionDay] task_id=%s waiting_value but has cached_date → fire cache count=%s',
                        task.id, len(candidate))
            for (t, planned, key, d) in candidate:
                _fire(task, planned, key, d, 'cache', t, execute_fn)
        else:
            logger.info('[VersionDay] task_id=%s waiting_value no cached_date → skip count=%s',
                        task.id, len(candidate))
            for (t, planned, key, d) in candidate:
                _record_skip(task, key, 'waiting_value', '', '')
    elif status == 'field_missing':
        logger.info('[VersionDay] task_id=%s field_missing → skip count=%s', task.id, len(candidate))
        for (t, planned, key, d) in candidate:
            _record_skip(task, key, 'field_missing', '', '')
        maybe_alert(task, 'field_missing')


def _fire(task, planned, key, version_date, source, trigger, execute_fn):
    """幂等触发：get_or_create runlog 占位闸门，仅新建成功才执行。"""
    from agent.models import AutomatedTaskRunLog

    meta = {'version_date': version_date, 'source': source,
            'planned_run_at': planned.isoformat(), 'trigger_key': trigger_key(trigger)}
    try:
        with transaction.atomic():
            run_log, created = AutomatedTaskRunLog.objects.get_or_create(
                task=task, vd_dedup_key=key,
                defaults={'status': AutomatedTaskRunLog.STATUS_RUNNING,
                          'result': json.dumps(meta, ensure_ascii=False)},
            )
    except IntegrityError:
        logger.debug('[VersionDay] task_id=%s fire deduped(IntegrityError) key=%s', task.id, key)
        return
    if created:
        logger.info('[VersionDay] task_id=%s fire execute run_log_id=%s key=%s source=%s',
                    task.id, run_log.id, key, source)
        execute_fn(task, run_log)
    else:
        logger.debug('[VersionDay] task_id=%s fire deduped(existing) key=%s', task.id, key)


def _record_skip(task, key, reason, version_date, source):
    """跳过批次同样占键，防后续扫描重试。"""
    from agent.models import AutomatedTaskRunLog

    meta = {'version_date': version_date, 'source': source, 'skip_reason': reason}
    try:
        with transaction.atomic():
            AutomatedTaskRunLog.objects.get_or_create(
                task=task, vd_dedup_key=key,
                defaults={'status': AutomatedTaskRunLog.STATUS_SKIPPED,
                          'finished_at': timezone.now(),
                          'error_message': reason,
                          'result': json.dumps(meta, ensure_ascii=False)},
            )
    except IntegrityError:
        pass


ALERT_LABELS = {
    'waiting_value': '版本日字段暂无日期，本次触发已跳过',
    'field_missing': '版本日字段已失效，任务已被系统暂停，请重新绑定',
    'source_unavailable': 'redmine暂不可用，超过宽限期后将跳过触发',
}


def maybe_alert(task, status) -> bool:
    """绑定异常提醒：24 小时抑制、异常类型切换立即重发；未配置通知目标仅记日志。

    返回是否本次真正发出。
    """
    from django.core.cache import cache as dj_cache

    sup_key = f'vd_alert:{task.id}'
    if dj_cache.get(sup_key) == status:
        return False
    dj_cache.set(sup_key, status, timeout=GRACE_HOURS * 3600)
    logger.warning('[VersionDay] task_id=%s binding_alert=%s: %s',
                   task.id, status, ALERT_LABELS.get(status, status))
    return True
