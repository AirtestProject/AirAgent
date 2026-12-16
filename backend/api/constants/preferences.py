"""用户偏好设置默认清单。

新增偏好项 = 在 `PREFERENCE_DEFAULTS[category][key]` 加一条记录，随代码发版即生效。
每一项固定四字段：
- label:       前端展示的功能名
- description: 前端展示的说明
- value:       默认值（任意 JSON 可序列化结构）
- enabled:     默认启用状态
"""


PREFERENCE_DEFAULTS = {
    "shortcut": {
        "new_chat": {
            "label": "新建对话",
            "description": "在会话页面新建一个对话会话",
            "value": {"keys": ["Ctrl", "Shift", "O"]},
            "enabled": True,
        },
    },
}


def is_known(category, key):
    """判断 (category, key) 是否在默认清单中。"""
    return category in PREFERENCE_DEFAULTS and key in PREFERENCE_DEFAULTS[category]


def is_known_category(category):
    return category in PREFERENCE_DEFAULTS


def get_default(category, key):
    """返回默认项 dict；未知项返回 None。"""
    if not is_known(category, key):
        return None
    return PREFERENCE_DEFAULTS[category][key]


def list_category(category):
    """返回该分类下所有 (key, default_dict) 的迭代器。未知分类返回空迭代器。"""
    if not is_known_category(category):
        return iter(())
    return iter(PREFERENCE_DEFAULTS[category].items())
