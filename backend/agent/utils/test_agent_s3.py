"""Test agent S3（报告截图等产物）客户端与预签名 URL 重签。

与 agent/utils/s3_client.py（主 S3，S3_* 配置）相互独立，
使用 TEST_AGENT_S3_* 配置。库中存量的预签名 URL 会过期，
读取时通过 resign_presigned_url 重新签发。
"""

import logging
from urllib.parse import urlparse, unquote

import boto3
from botocore.config import Config

from django.conf import settings

logger = logging.getLogger(__name__)

PRESIGNED_URL_EXPIRY = 3600 * 12  # 1 hour

_test_agent_s3_client = None


def _get_client():
    """Return (or create) the boto3 client for the test agent S3."""
    global _test_agent_s3_client
    if _test_agent_s3_client is not None:
        return _test_agent_s3_client

    endpoint = getattr(settings, 'TEST_AGENT_S3_ENDPOINT', '')
    access_key = getattr(settings, 'TEST_AGENT_S3_ACCESS_KEY', '')
    secret_key = getattr(settings, 'TEST_AGENT_S3_SECRET_KEY', '')
    if not endpoint or not access_key or not secret_key:
        logger.warning("[TestAgentS3] TEST_AGENT_S3_* not configured, skip re-signing")
        return None

    _test_agent_s3_client = boto3.client(
        's3',
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        config=Config(
            signature_version='s3v4',
            s3={'payload_signing_enabled': False},
        ),
    )
    logger.info(f"[TestAgentS3] Client initialised – endpoint={endpoint}")
    return _test_agent_s3_client


def resign_presigned_url(url: str, expires_in: int = PRESIGNED_URL_EXPIRY) -> str:
    """重新签发 test agent S3 预签名 URL（库中存量签名会过期）。

    仅当 URL 路径首段命中 TEST_AGENT_S3_BUCKET_NAME 时重新签发，否则原样返回；
    缺少 TEST_AGENT_S3_* 配置或签发异常时同样回退原 URL。
    """
    if not isinstance(url, str) or not url.startswith('http'):
        return url
    path = urlparse(url).path.lstrip('/')
    bucket = getattr(settings, 'TEST_AGENT_S3_BUCKET_NAME', 'testagent')
    if not path.startswith(bucket + '/'):
        return url
    key = unquote(path[len(bucket) + 1:])
    if not key:
        return url
    client = _get_client()
    if client is None:
        return url
    try:
        return client.generate_presigned_url(
            'get_object', Params={'Bucket': bucket, 'Key': key},
            ExpiresIn=expires_in)
    except Exception:
        logger.exception('resign presigned url failed: %s', url)
        return url


def resign_detail_images(detail, expires_in: int = PRESIGNED_URL_EXPIRY):
    """就地重签 detail.images 中的图片 URL，返回 detail 本身。

    兼容两套签名体系：test agent S3（bucket 命中才签）与文件存储
    （域名才签）。两者互斥，链式各签各的，非本体系的 URL 原样透传。
    """
    from api.storage.common import resolve_access_url
    if isinstance(detail, dict):
        images = detail.get('images')
        if isinstance(images, list):
            detail['images'] = [
                resolve_access_url(resign_presigned_url(img, expires_in=expires_in))
                for img in images
            ]
    return detail
