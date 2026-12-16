"""
api/storage/common — 统一存储调度层。

根据 settings.STORAGE_TYPE 将上传凭证获取、URL 签名等操作分发到对应后端，
View 层只需调用本模块的公共函数，无需关心底层存储类型。

当前支持的后端：
  - 's3'   → api.storage.s3
  - 'none' → 对象存储未接入：上传凭证返回 storage_type='none'，URL 原样返回

扩展新后端：在 _BACKENDS 中注册对应的处理函数即可。
"""

from __future__ import annotations

import logging
from typing import Any, List, Union

from django.conf import settings

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Backend registry
# ---------------------------------------------------------------------------

def _s3_upload_credentials(*, user_id: int, filename: str,
                            content_type: str) -> dict:
    from api.storage.s3 import generate_upload_credentials
    creds = generate_upload_credentials(
        user_id=user_id,
        filename=filename,
        content_type=content_type,
    )
    return {'storage_type': 's3', 'method': 'PUT', **creds}


def _s3_resolve_url(url: str) -> str:
    from api.storage.s3 import resolve_url
    return resolve_url(url)


def _s3_upload_file(content: bytes, **kwargs) -> tuple:
    from api.storage.s3 import upload_file
    return upload_file(content, **kwargs)


# 'none' —— 对象存储未接入：不报错，前端据 storage_type 判断关闭上传入口
def _none_upload_credentials(*, user_id: int, filename: str,
                             content_type: str) -> dict:
    return {'storage_type': 'none', 'method': '', 'url': ''}


def _none_resolve_url(url: str) -> str:
    return url


def _none_upload_file(content: bytes, **kwargs) -> tuple:
    return False, 'storage not configured'


# 后端注册表 —— 扩展新存储只需在此处添加一行
_BACKENDS: dict[str, dict[str, Any]] = {
    's3': {
        'upload_credentials': _s3_upload_credentials,
        'resolve_url': _s3_resolve_url,
        'upload_file': _s3_upload_file,
    },
    'none': {
        'upload_credentials': _none_upload_credentials,
        'resolve_url': _none_resolve_url,
        'upload_file': _none_upload_file,
    },
}


def _get_storage_type() -> str:
    return (getattr(settings, 'STORAGE_TYPE', 's3') or 'none').strip().lower()


_warned_storage_types: set[str] = set()


def is_storage_configured() -> bool:
    """对象存储是否可用（none / 未识别 / 关键配置缺失均返回 False）。"""
    storage_type = _get_storage_type()
    return storage_type == 's3' and _is_configured(storage_type)


def _is_configured(storage_type: str) -> bool:
    """所选后端的关键配置是否齐全；缺失时按 'none' 处理，避免请求 500。"""
    if storage_type == 's3':
        return all(getattr(settings, key, '') for key in
                   ('S3_ENDPOINT', 'S3_ACCESS_KEY', 'S3_SECRET_KEY', 'S3_BUCKET_NAME'))
    return True


def _get_backend(operation: str):
    """根据 STORAGE_TYPE 获取对应后端的处理函数。"""
    storage_type = _get_storage_type()
    backend = _BACKENDS.get(storage_type)
    if backend is None:
        raise ValueError(
            f"Unsupported STORAGE_TYPE: '{storage_type}'. "
            f"Available: {list(_BACKENDS.keys())}"
        )
    if not _is_configured(storage_type):
        # resolve_access_url 会按 URL 逐条调用，告警只打一次避免刷屏
        if storage_type not in _warned_storage_types:
            _warned_storage_types.add(storage_type)
            logger.warning('[storage] STORAGE_TYPE=%s 未完整配置，按 none 处理', storage_type)
        backend = _BACKENDS['none']
    handler = backend.get(operation)
    if handler is None:
        raise ValueError(
            f"Backend '{storage_type}' does not support operation '{operation}'."
        )
    return handler


# ---------------------------------------------------------------------------
# Public API — View 层调用这些函数
# ---------------------------------------------------------------------------

def get_upload_credentials(*, user_id: int, filename: str = 'file',
                           content_type: str = 'application/octet-stream') -> dict:
    """获取上传凭证（统一入口）。

    返回 dict 至少包含:
      - storage_type: str
      - method: str ('POST' | 'PUT')
      - url: str
    其余字段因后端而异（token / expire_time / key / download_url 等）。
    """
    handler = _get_backend('upload_credentials')
    return handler(user_id=user_id, filename=filename, content_type=content_type)


def resolve_access_url(url: Union[str, List[str]]) -> Union[str, List[str]]:
    """将原始 URL（或 S3 key）转换为可访问的签名 URL（统一入口）。

    支持传入单个 URL 字符串或 URL 列表，返回类型与输入一致。
    """
    handler = _get_backend('resolve_url')
    if isinstance(url, list):
        return [handler(u) if u else u for u in url]
    if not url:
        return url
    return handler(url)


def upload_file(content: bytes, **kwargs) -> tuple:
    """服务端直传文件到存储后端（统一入口）。

    返回 (ok: bool, result_or_error)：
      - ok=True  → result 为 dict，至少包含 url、mime
      - ok=False → result 为 str（错误信息）

    kwargs 会透传给后端实现（S3 会忽略不适用参数）。
    """
    handler = _get_backend('upload_file')
    return handler(content, **kwargs)
