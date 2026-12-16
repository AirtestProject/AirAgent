"""
S3-compatible presigned URL generation for frontend direct upload/download.

Self-contained boto3 client — no cross-reference to agent.utils.s3_client.
"""

import logging
import time
import uuid
from urllib.parse import urlparse

import boto3
from botocore.config import Config
from django.conf import settings

logger = logging.getLogger(__name__)

# Presigned URL expiry (seconds)
PRESIGNED_URL_EXPIRY = 24 * 3600  # 24 hours

# ---------------------------------------------------------------------------
# Singleton S3 client
# ---------------------------------------------------------------------------
_s3_client = None


def _get_client():
    global _s3_client
    if _s3_client is not None:
        return _s3_client

    endpoint = getattr(settings, 'S3_ENDPOINT', '')
    access_key = getattr(settings, 'S3_ACCESS_KEY', '')
    secret_key = getattr(settings, 'S3_SECRET_KEY', '')

    if not endpoint or not access_key or not secret_key:
        raise RuntimeError(
            'S3 is not configured. Set S3_ENDPOINT, S3_ACCESS_KEY, '
            'S3_SECRET_KEY environment variables.'
        )

    _s3_client = boto3.client(
        's3',
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name=getattr(settings, 'S3_REGION', 'us-east-1'),
        config=Config(
            signature_version='s3v4',
            request_checksum_calculation='when_required',
            s3={
                'payload_signing_enabled': False,
                'chunked_transfer': False,
            },
        ),
    )
    logger.info('[S3-Storage] client initialised – endpoint=%s', endpoint)
    return _s3_client


def _bucket():
    return getattr(settings, 'S3_BUCKET_NAME', '')


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def generate_upload_credentials(user_id: int, filename: str = 'file',
                                content_type: str = 'application/octet-stream') -> dict:
    """Generate S3 presigned PUT URL for frontend direct upload.

    Returns dict with: url, download_url, key, content_type, expire_time.
    Key format: {prefix}/uploads/{uid_hash}/{uuid}_{filename}
    """
    import hashlib
    prefix = getattr(settings, 'S3_BASE_PATH', '').strip('/')
    uid_hash = hashlib.md5(str(user_id).encode()).hexdigest()[:8]
    unique_name = f'{uuid.uuid4().hex[:8]}_{filename}'
    key = f'{prefix}/uploads/{uid_hash}/{unique_name}' if prefix else f'uploads/{uid_hash}/{unique_name}'

    client = _get_client()
    bucket = _bucket()

    upload_url = client.generate_presigned_url(
        'put_object',
        Params={'Bucket': bucket, 'Key': key, 'ContentType': content_type},
        ExpiresIn=PRESIGNED_URL_EXPIRY,
    )

    download_url = client.generate_presigned_url(
        'get_object',
        Params={'Bucket': bucket, 'Key': key},
        ExpiresIn=PRESIGNED_URL_EXPIRY,
    )

    return {
        'url': upload_url,
        'download_url': download_url,
        'key': key,
        'content_type': content_type,
        'expire_time': int(time.time()) + PRESIGNED_URL_EXPIRY,
    }


def generate_presigned_url(key: str, expires_in: int = PRESIGNED_URL_EXPIRY) -> str:
    """Generate a presigned GET URL for the given S3 key."""
    client = _get_client()
    return client.generate_presigned_url(
        'get_object',
        Params={'Bucket': _bucket(), 'Key': key},
        ExpiresIn=expires_in,
    )


def resolve_url(url_or_key: str) -> str:
    """Resolve a URL or S3 key to a freshly presigned GET URL.

    Full URLs pointing at our own S3 endpoint are re-signed (old signatures
    expire after PRESIGNED_URL_EXPIRY); other http(s) URLs are returned as-is.
    Bare keys are converted to presigned GET URLs.
    """
    if not url_or_key:
        return url_or_key
    if url_or_key.startswith(('http://', 'https://')):
        try:
            target = urlparse(url_or_key)
            endpoint = urlparse(getattr(settings, 'S3_ENDPOINT', '') or '')
            if endpoint.netloc and target.netloc == endpoint.netloc:
                bucket = _bucket()
                path = target.path.lstrip('/')
                if path.startswith(bucket + '/'):
                    return generate_presigned_url(path[len(bucket) + 1:])
        except Exception as exc:  # noqa: BLE001 - 解析失败按外部 URL 返回
            logger.warning('[S3-Storage] re-sign failed for %s: %s', url_or_key, exc)
        return url_or_key
    return generate_presigned_url(url_or_key)


def upload_file(content: bytes, *, filename: str = 'file',
                content_type: str = 'application/octet-stream',
                **kwargs) -> tuple:
    """服务端直传文件到 S3，返回 (ok, result_dict_or_error_str)。

    result_dict 包含: url (presigned GET), key, mime。
    kwargs 中的 S3 不适用参数（如 expireAfterDays）会被静默忽略。
    """
    prefix = getattr(settings, 'S3_BASE_PATH', '').strip('/')
    unique_name = f'{uuid.uuid4().hex[:8]}_{filename}'
    key = f'{prefix}/uploads/{unique_name}' if prefix else f'uploads/{unique_name}'

    try:
        client = _get_client()
        bucket = _bucket()
        client.put_object(
            Bucket=bucket,
            Key=key,
            Body=content,
            ContentType=content_type,
            ContentLength=len(content),
        )
        url = generate_presigned_url(key)
        return True, {'url': url, 'key': key, 'mime': content_type}
    except Exception as exc:
        logger.exception('[S3-Storage] upload_file failed: %s', exc)
        return False, str(exc)
