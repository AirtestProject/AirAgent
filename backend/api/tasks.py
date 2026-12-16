"""
Celery tasks for the API app.

This module contains asynchronous tasks that can be executed by Celery workers.
Tasks are defined using the @shared_task decorator to make them available across the project.
"""
import logging
import os
import re
import time
from datetime import timedelta

from celery import shared_task
from django.core.cache import cache
from django.core.mail import send_mail
from django.conf import settings
from django.db import close_old_connections
from django.utils import timezone
import requests

from django.contrib.auth.models import User

from api.models import DepartmentAdmin, UserSettings
from api.platforms.internal import DepartmentDirectoryClient


logger = logging.getLogger(__name__)

# user_id 校验正则（与 opensandbox._validate_user_id 一致）
_USER_ID_RE = re.compile(r'^[a-z0-9._-]+$')


@shared_task(bind=True)
def debug_task(self):
    """Debug task for testing Celery functionality."""
    logger.info(f'Request: {self.request!r}')
    return f'Request: {self.request!r}'


@shared_task(bind=True, ignore_result=True)
def sync_all_model_pricing(self) -> str:
    """从 LLM 接口回源刷新所有模型价格，写回 ModelPricing。建议 Beat 每天凌晨 4 点调度。"""
    from asgiref.sync import async_to_sync
    from api.models import ModelPricing
    from api.platforms.internal import LLMAPIClient

    close_old_connections()
    client = LLMAPIClient()
    qs = ModelPricing.objects.filter(deleted=False)
    ok = 0
    fail = 0
    for obj in qs:
        try:
            pricing = async_to_sync(client.get_llm_price)(obj.model_name)
        except Exception:
            fail += 1
            logger.exception('[ModelPricing] sync model=%s failed', obj.model_name)
            continue
        obj.pricing = pricing
        obj.save(update_fields=['pricing', 'updated_at'])
        ok += 1
    logger.info('[ModelPricing] sync done ok=%s fail=%s', ok, fail)
    return f'ok={ok} fail={fail}'


@shared_task(bind=True, ignore_result=True, max_retries=0)
def create_sandbox_for_active_groups(self):
    """每日凌晨定时任务：为最近 7 天内有活跃 ChatSession 的项目组预创建 Sandbox。

    - 查询活跃 Group
    - 使用 build_group_prefix 构建 S3 前缀（日志追溯）
    - 逐一调用 SandboxClient.create_or_connect(user_id) 预热 Sandbox
    - 单个 group 失败不中断整体流程
    """
    if not getattr(settings, 'INTERNAL', False) or not getattr(settings, 'SANDBOX_SERVER', ''):
        logger.info("[SandboxCron] integration not enabled, skipping")
        return

    from agent.models import ChatSession
    from agent.utils.s3_client import build_group_prefix
    from api.models import Group
    from api.platforms.internal import SandboxClient

    close_old_connections()

    t0 = time.time()

    # 查询最近 7 天内有活跃 ChatSession 的 distinct Group
    cutoff = timezone.now() - timedelta(days=7)
    active_group_ids = (
        ChatSession.objects
        .filter(updated_at__gte=cutoff, deleted=False)
        .values_list('group_id', flat=True)
        .distinct()
    )
    groups = Group.objects.filter(id__in=active_group_ids)
    group_count = groups.count()

    logger.info(
        "[SandboxCron] 定时任务开始: task_id=%s, 活跃 group 数=%d",
        self.request.id, group_count,
    )

    if group_count == 0:
        logger.info("[SandboxCron] 无活跃 group，任务结束。")
        return

    sc = SandboxClient()
    success_count = 0
    fail_count = 0
    skip_count = 0

    for group in groups:
        s3_prefix = build_group_prefix(group.name)
        user_id = group.name.lower()

        # 校验 user_id 是否满足 SandboxClient 的要求
        if not _USER_ID_RE.match(user_id) or len(user_id) > 50:
            logger.warning(
                "[SandboxCron] group.name 校验不通过，跳过: group=%s, user_id=%s, s3_prefix=%s",
                group.name, user_id, s3_prefix,
            )
            skip_count += 1
            continue

        try:
            info = sc.create_or_connect(user_id)
            logger.info(
                "[SandboxCron] sandbox 创建/复用成功: group=%s, user_id=%s, "
                "s3_prefix=%s, sandbox_id=%s, reused=%s",
                group.name, user_id, s3_prefix,
                info.get("sandbox_id"), info.get("reused"),
            )
            success_count += 1
        except Exception as e:
            logger.error(
                "[SandboxCron] sandbox 创建失败: group=%s, user_id=%s, "
                "s3_prefix=%s, error=%s",
                group.name, user_id, s3_prefix, e,
                exc_info=True,
            )
            fail_count += 1

    elapsed = time.time() - t0
    logger.info(
        "[SandboxCron] 定时任务完成: 总耗时=%.2fs, 成功=%d, 失败=%d, 跳过=%d, 总计=%d",
        elapsed, success_count, fail_count, skip_count, group_count,
    )


@shared_task(bind=True, ignore_result=True, max_retries=2, default_retry_delay=300)
def refresh_metrics_usage(self):
    """每日凌晨定时任务：刷新前一天的 usage 指标。

    POST /metrics/usage/refresh?starting_date={date}&ending_date={date}
    失败后最多重试 2 次，间隔 5 分钟。
    """
    close_old_connections()

    date_str = (timezone.now().date() - timedelta(days=3)).strftime('%Y-%m-%d')
    base = (getattr(settings, 'AGNO_SERVICE_URL', '')
            or getattr(settings, 'AGNO_BASE_URL', '')).rstrip('/')
    if not base:
        logger.info("[MetricsUsageCron] AGNO_SERVICE_URL 未配置，跳过。")
        return
    url = f'{base}/metrics/usage/refresh?starting_date={date_str}&ending_date={date_str}'

    logger.info("[MetricsUsageCron] 开始: task_id=%s, date=%s", self.request.id, date_str)

    try:
        response = requests.post(url, timeout=60)
        response.raise_for_status()
        logger.info("[MetricsUsageCron] 完成: date=%s, status=%d", date_str, response.status_code)
    except self.MaxRetriesExceededError:
        logger.error("[MetricsUsageCron] 超过最大重试次数，放弃: date=%s", date_str)
    except Exception as e:
        logger.error("[MetricsUsageCron] 失败: date=%s, error=%s", date_str, e, exc_info=True)
        self.retry(exc=e)


@shared_task(bind=True, ignore_result=True, max_retries=2, default_retry_delay=60)
def refresh_all_qas(self):
    """每日凌晨 2:00 定时任务：从远程接口拉取全量 QA 人员数据并写入 Redis 缓存。

    缓存 TTL 25h；未配置或请求失败时保留已有缓存，不刷新可信快照。
    """
    if not getattr(settings, 'INTERNAL', False):
        logger.info('[RefreshAllQAs] internal integration not enabled, skipping')
        return

    _refresh_all_qas_data(self.request.id)

    # 部门ID同步独立于人员目录配置，失败不影响人员数据同步。
    try:
        sync_department_admin_external_department_ids()
    except Exception as exc:
        logger.error("[RefreshAllQAs] 部门ID同步失败: %s", exc, exc_info=True)


def _refresh_all_qas_data(task_id):
    """拉取人员目录并同步缓存和用户部门；未配置或回源失败时跳过。"""
    CACHE_KEY = 'groups_settings:all_qas'
    CACHE_TTL = 60 * 60 * 25  # 25h

    url = getattr(settings, 'ALL_QAS_URL', '')
    logger.info("[RefreshAllQAs] 开始: task_id=%s, url=%s", task_id, url)
    if not url:
        logger.info("[RefreshAllQAs] 未配置 ALL_QAS_URL，跳过人员同步")
        return

    try:
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        data = resp.json()
    except Exception as exc:
        logger.warning("[RefreshAllQAs] 请求失败: %s, 保留已有缓存", exc)
        return

    if not isinstance(data, dict) or not isinstance(data.get('data'), list):
        logger.warning("[RefreshAllQAs] 接口返回格式不正确, 保留已有缓存")
        return
    logger.info("[RefreshAllQAs] 接口返回成功, count=%s", data.get('count'))

    # 旧裸数据 key 契约不变：既有 signals/统计消费者直接读 data。
    cache.set(CACHE_KEY, data, timeout=CACHE_TTL)
    logger.info("[RefreshAllQAs] 已写入缓存, 数据条数=%d", len(data.get('data', [])))

    # 只有实时成功响应可以刷新可信授权快照。
    try:
        from api.platforms.internals.all_qas import write_trusted_snapshot
        write_trusted_snapshot(data)
    except Exception as exc:  # noqa: BLE001 —— 可信快照写失败不影响旧 key 主流程
        logger.error("[RefreshAllQAs] 可信快照写入失败: %s", exc)

    # 同步更新 UserSettings 中的 dep1-dep4
    im_map = {
        (item.get('im') or '').strip().lower(): item
        for item in data.get('data', [])
        if item.get('im')
    }

    # 为 User 表中存在但 UserSettings 中缺失的用户自动创建记录
    emails_in_map = list(im_map.keys())
    users_without_settings = User.objects.filter(
        email__in=emails_in_map, settings__isnull=True
    )
    new_settings = [UserSettings(user=u) for u in users_without_settings]
    if new_settings:
        UserSettings.objects.bulk_create(new_settings, ignore_conflicts=True)
        logger.info("[RefreshAllQAs] 自动创建 UserSettings: %d", len(new_settings))

    to_update = []
    for s in UserSettings.objects.select_related(
        'user').filter(user__email__in=emails_in_map):
        item = im_map[s.user.email.strip().lower()]
        dep1, dep2, dep3, dep4 = item.get('dep1', ''), item.get('dep2', ''), item.get('dep3', ''), item.get('dep4', '')
        if s.dep1 != dep1 or s.dep2 != dep2 or s.dep3 != dep3 or s.dep4 != dep4:
            s.dep1, s.dep2, s.dep3, s.dep4 = dep1, dep2, dep3, dep4
            to_update.append(s)

    if to_update:
        UserSettings.objects.bulk_update(to_update, ['dep1', 'dep2', 'dep3', 'dep4'], batch_size=500)
    logger.info("[RefreshAllQAs] UserSettings 同步完成: 更新=%d", len(to_update))


def sync_department_admin_external_department_ids(
        depts: list[dict] | None = None) -> str:
    """将二级部门的部门ID同步到 DepartmentAdmin（只增不删）。

    - 表中不存在的部门 → 新增一行（department + external_department_id + 总监姓名）
    - 已存在的部门 → 仅在部门ID变化时更新；name 为空时用总监姓名补齐
    - email / admins 属于人工维护字段，不做改动
    - 任何情况下不删除行

    Args:
        depts: 二级部门列表，形如 [{'deptId', 'deptName', 'deptLeaderName'}]。
               为 None 时实时调用部门接口；显式传入便于测试。

    Returns:
        同步结果摘要字符串。
    """
    if depts is None:
        depts = DepartmentDirectoryClient().get_qa_dept2_list()

    if not depts:
        logger.warning("[SyncDeptExternalId] 未返回部门数据，跳过同步")
        return 'skipped: no dept data'

    existing = {d.department: d for d in DepartmentAdmin.objects.all()}
    to_create = []
    to_update = []

    for dept in depts:
        dept_name = (dept.get('deptName') or '').strip()
        external_id = (dept.get('deptId') or '').strip()
        leader_name = (dept.get('deptLeaderName') or '').strip()
        if not dept_name or not external_id:
            logger.warning("[SyncDeptExternalId] 跳过字段不全的部门: %s", dept)
            continue

        obj = existing.get(dept_name)
        if obj is None:
            to_create.append(DepartmentAdmin(
                department=dept_name,
                external_department_id=external_id,
                name=leader_name))
            continue

        changed_fields = []
        if obj.external_department_id != external_id:
            obj.external_department_id = external_id
            changed_fields.append('external_department_id')
        if not obj.name and leader_name:
            obj.name = leader_name
            changed_fields.append('name')
        if changed_fields:
            to_update.append((obj, changed_fields))

    if to_create:
        DepartmentAdmin.objects.bulk_create(to_create, ignore_conflicts=True)
    for obj, changed_fields in to_update:
        obj.save(update_fields=changed_fields)

    summary = f'created={len(to_create)} updated={len(to_update)} fetched={len(depts)}'
    logger.info("[SyncDeptExternalId] 同步完成: %s", summary)
    return summary
