import logging
from functools import lru_cache

from django.core.cache import cache
from django.utils.functional import SimpleLazyObject
from api.models import Group
from collections import defaultdict

logger = logging.getLogger(__name__)


@lru_cache(maxsize=1)
def get_group_deps_mapping():
    """获取所有组的依赖关系。lru_cache 保证进程内只查一次 DB。"""
    groups = Group.objects.filter(in_statistics=True)
    dep_groups = defaultdict(list)
    group_deps = defaultdict(dict)
    for group in groups:
        if group.department:
            dep_groups[group.department].append(group.name)
        group_deps[group.name] = {
            '项目代号': group.name,
            '产品名称': group.app_name,
            '总监': group.primary_qa_name,
            '状态': '',
            '二级部门': group.department,
            '三级部门': group.dep4,
        }
    return dict(dep_groups), dict(group_deps)


dep_groups = SimpleLazyObject(lambda: get_group_deps_mapping()[0])
group_deps = SimpleLazyObject(lambda: get_group_deps_mapping()[1])


def get_all_qas():
    """获取 all_qas 数据：优先从 Redis 缓存读取，缓存未命中返回空字典，不再内置人员保底数据。

    数据由 api.tasks.refresh_all_qas 定时任务每日凌晨 2:00 写入缓存（25h TTL）。
    """
    CACHE_KEY = 'groups_settings:all_qas'

    cached = cache.get(CACHE_KEY)
    if cached:
        return cached

    # 缓存未命中，返回空字典
    return {}
