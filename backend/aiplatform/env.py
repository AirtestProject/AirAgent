# coding=utf-8
"""环境变量读取的统一入口（settings 与各 app 共用）。

约定：

- **进程环境变量优先**，仓库根目录 ``.env`` 只做本地开发兜底
  （``load_dotenv(override=False)``）；CI / K8s 注入的值不会被文件覆盖。
- **``.env`` 中留空的键会被注入成空串**，空串会覆盖 settings 里的默认值
  （例如 ``SECRET_KEY=`` 会让 Django 拒绝启动、``ORCHESTRATOR_DB_NAME=`` 会让库名为空）。
  因此需要的键请填值；用不到的键请删掉那一行，不要留 ``KEY=``。
- **测试运行时不加载 ``.env``**，否则本机配置会污染回归（如 POSTGRES_* 改变
  test 库名、DEBUG 改变 ORCHESTRATOR_DB_NAME 默认值）。
- 字符串直接用 ``os.getenv(name, default)``；需要类型转换时用本文件的
  ``get_bool/get_int/get_float/get_list``，避免散落的
  ``os.getenv(...) == 'True'``、``int(os.getenv(...))``、``'false' is truthy`` 一类问题。
"""

import os
import sys
from pathlib import Path

from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent

_TRUTHY = {'1', 'true', 'yes', 'on'}


def _dotenv_disabled() -> bool:
    """测试进程不加载 .env：显式开关 / manage.py test / test_settings / pytest。"""
    return (
        os.getenv('AI_PLATFORM_NO_DOTENV') == '1'
        or (len(sys.argv) > 1 and sys.argv[1] == 'test')
        or 'test_settings' in os.getenv('DJANGO_SETTINGS_MODULE', '')
        or os.path.basename(sys.argv[0]).startswith('pytest')
    )


if not _dotenv_disabled():
    load_dotenv(BASE_DIR / '.env')


def get_bool(name: str, default: bool = False) -> bool:
    """布尔配置：``1/true/yes/on``（大小写不敏感）为真，其余为假。

    未设置或空串时返回 ``default``。
    """
    value = os.getenv(name)
    if value is None or not value.strip():
        return default
    return value.strip().lower() in _TRUTHY


def get_int(name: str, default: int) -> int:
    """整数配置；未设置或非法取值回退 ``default``。"""
    value = os.getenv(name, '').strip()
    if not value:
        return default
    try:
        return int(value)
    except ValueError:
        return default


def get_float(name: str, default: float) -> float:
    """浮点配置；未设置或非法取值回退 ``default``。"""
    value = os.getenv(name, '').strip()
    if not value:
        return default
    try:
        return float(value)
    except ValueError:
        return default


def get_list(name: str, default: tuple[str, ...] = (), sep: str = ',') -> list[str]:
    """逗号分隔列表配置；空串/未设置返回 ``list(default)``，已剔除空白项。

    比 ``os.getenv(...).split(',')`` 少一个坑：未设置时得到 ``[]`` 而不是 ``['']``。
    """
    raw = os.getenv(name, '')
    items = [part.strip() for part in raw.split(sep) if part.strip()]
    return items or list(default)
