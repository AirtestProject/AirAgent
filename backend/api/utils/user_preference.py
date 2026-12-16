"""UserPreference 合并与批量写入工具。

将 view 里的合并 / upsert 逻辑抽离，view 保持薄；测试与其他调用方（如管理脚本）可直接复用这些函数。
"""

from django.db import transaction

from api.constants.preferences import get_default, is_known, list_category
from api.models import UserPreference


def merge_item(default, row, key):
    """把默认清单项与用户 DB 行合并成前端友好的 dict。

    每一项固定字段：
    - `key` / `label` / `description`：来自默认清单
    - `value` / `enabled`：DB 行有则用 DB 行，否则退回默认
    - `is_default`：DB 无记录时为 True
    - `defaults`：始终附带默认清单里的 `{value, enabled}`，方便前端"恢复默认"而无需再请求
    """
    common = {
        'key': key,
        'label': default['label'],
        'description': default['description'],
        'defaults': {
            'value': default['value'],
            'enabled': default['enabled'],
        },
    }
    if row is None:
        common['value'] = default['value']
        common['enabled'] = default['enabled']
        common['is_default'] = True
    else:
        common['value'] = row.value
        common['enabled'] = row.enabled
        common['is_default'] = False
    return common


def merge_category(user, category):
    """返回该分类下所有偏好项的合并视图列表。"""
    overrides = {
        row.key: row
        for row in UserPreference.objects.filter(user=user, category=category)
    }
    return [
        merge_item(default, overrides.get(key), key)
        for key, default in list_category(category)
    ]


def find_unknown_keys(category, item_keys):
    """返回 `item_keys` 中不在默认清单里的 key 列表（保持原顺序、去重）。"""
    seen = set()
    unknown = []
    for k in item_keys:
        if k in seen:
            continue
        seen.add(k)
        if not is_known(category, k):
            unknown.append(k)
    return unknown


def apply_batch(user, category, items):
    """在事务内对 items 逐项 `update_or_create` upsert。

    - 未提供 `value` / `enabled` 的项沿用已有 DB 值或默认清单值。
    - `label` / `description` 始终以默认清单为准写入 DB（默认清单是唯一权威来源；
      重写时若默认清单更名，最新一次写入会同步刷新该行的展示标签）。
    - 调用方须保证 `category` 与 items 内每个 `key` 均已在默认清单里（本函数不做校验）。
    """
    if not items:
        return
    existing = {
        row.key: row
        for row in UserPreference.objects.filter(
            user=user, category=category,
            key__in=[it['key'] for it in items],
        )
    }
    with transaction.atomic():
        for it in items:
            key = it['key']
            default = get_default(category, key)
            row = existing.get(key)
            fallback_value = row.value if row is not None else default['value']
            fallback_enabled = row.enabled if row is not None else default['enabled']
            UserPreference.objects.update_or_create(
                user=user, category=category, key=key,
                defaults={
                    'value': it.get('value', fallback_value),
                    'enabled': it.get('enabled', fallback_enabled),
                    'label': default['label'],
                    'description': default['description'],
                },
            )
