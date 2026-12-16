"""
S3-compatible object storage client for the file browser.

Provides directory listing, file content reading, presigned URL generation,
and auto-directory creation via a module-level singleton boto3 client.
"""

import os
import hashlib
import base64
import logging
from datetime import datetime

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError, NoCredentialsError

from django.conf import settings

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Text / Image extension sets (used for file type detection)
# ---------------------------------------------------------------------------
TEXT_EXTENSIONS = {
    '.py', '.txt', '.json', '.log', '.md', '.csv', '.xml', '.yaml', '.yml',
    '.html', '.css', '.js', '.sh', '.bat', '.ini', '.cfg', '.conf', '.toml',
    '.rst', '.sql', '.env', '.gitignore', '.dockerfile',
}

IMAGE_EXTENSIONS = {
    '.png', '.jpg', '.jpeg', '.gif', '.svg', '.bmp', '.webp',
}

# Maximum text file size for inline preview (1 MB)
MAX_TEXT_PREVIEW_BYTES = 10 * 1024 * 1024

# Presigned URL expiry (seconds)
PRESIGNED_URL_EXPIRY = 3600  # 1 hour
DOWNLOAD_PRESIGNED_URL_EXPIRY = 3600 * 24 * 7  # 7 days

# ---------------------------------------------------------------------------
# Singleton S3 client
# ---------------------------------------------------------------------------
_s3_client = None


def reset_client():
    """Reset the singleton client (e.g. after config change or for testing)."""
    global _s3_client
    _s3_client = None


def _get_client():
    """Return (or create) the module-level boto3 S3 client."""
    global _s3_client
    if _s3_client is not None:
        return _s3_client

    endpoint = getattr(settings, 'S3_ENDPOINT', '')
    access_key = getattr(settings, 'S3_ACCESS_KEY', '')
    secret_key = getattr(settings, 'S3_SECRET_KEY', '')

    if not endpoint or not access_key or not secret_key:
        raise RuntimeError(
            "S3 is not configured. Set S3_ENDPOINT, S3_ACCESS_KEY, "
            "S3_SECRET_KEY environment variables."
        )

    _s3_client = boto3.client(
        's3',
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        config=Config(
            signature_version='s3v4',
            s3={'payload_signing_enabled': False},
            # 短超时：S3 不可用时不长时间占用 websocket 后台任务的线程池
            connect_timeout=3,
            read_timeout=30,
            retries={'max_attempts': 2},
        ),
    )
    logger.info(f"[S3] Client initialised – endpoint={endpoint}")
    return _s3_client


def _bucket():
    return getattr(settings, 'S3_BUCKET_NAME', '')


# ---------------------------------------------------------------------------
# Path helpers
# ---------------------------------------------------------------------------

def validate_subpath(path: str) -> bool:
    """Return True if *path* is a safe relative sub-path.

    Rejects:
    - paths containing ``..``
    - absolute paths (starting with ``/`` or a drive letter)
    - null bytes
    """
    if not path:
        return True  # empty path is fine (means root)
    if '\x00' in path:
        return False
    if '..' in path.split('/'):
        return False
    if path.startswith('/') or path.startswith('\\'):
        return False
    return True


def build_prefix(group_name: str, username: str, sub_path: str = '') -> str:
    """Build the full S3 key prefix for a user's personal directory.

    Format: ``{S3_BASE_PATH}/{username}/{group_name}/{sub_path}``
    """
    base = getattr(settings, 'S3_BASE_PATH', '').strip('/')
    parts = [p for p in (base, username) if p]
    prefix = '/'.join(parts) + '/'
    if sub_path:
        # Normalise: strip leading slashes, ensure trailing slash for dirs
        sub_path = sub_path.strip('/')
        prefix += sub_path
        if not prefix.endswith('/'):
            prefix += '/'
    return prefix


# ---------------------------------------------------------------------------
# Core S3 operations
# ---------------------------------------------------------------------------

def list_objects(prefix: str) -> list:
    """List one level of objects/directories under *prefix*.

    Uses ``Delimiter='/'`` so only direct children are returned.
    Filters out ``.keep`` placeholder files.

    Returns a list of dicts::

        [
            {"name": "subdir/", "type": "dir"},
            {"name": "file.txt", "type": "file", "size": 1234,
             "last_modified": "2025-01-01T00:00:00+00:00"},
        ]
    """
    client = _get_client()
    bucket = _bucket()
    items = []

    paginator = client.get_paginator('list_objects_v2')
    pages = paginator.paginate(Bucket=bucket, Prefix=prefix, Delimiter='/')

    for page in pages:
        # Directories (common prefixes)
        for cp in page.get('CommonPrefixes', []):
            dir_prefix = cp['Prefix']
            # Extract the directory name (last segment before trailing /)
            name = dir_prefix[len(prefix):].rstrip('/')
            if name:
                items.append({'name': name, 'type': 'dir'})

        # Files
        for obj in page.get('Contents', []):
            key = obj['Key']
            name = key[len(prefix):]
            # Skip the prefix itself (when prefix matches an object exactly)
            if not name:
                continue
            # Filter out .keep placeholder files
            if name == '.keep':
                continue
            items.append({
                'name': name,
                'type': 'file',
                'size': obj['Size'],
                'last_modified': obj['LastModified'].isoformat(),
                'etag': obj.get('ETag', '').strip('"'),
            })

    # Sort: directories first, then files, alphabetically
    items.sort(key=lambda x: (0 if x['type'] == 'dir' else 1, x['name'].lower()))
    return items


def get_file_content(key: str) -> bytes:
    """Download and return the full content of an S3 object as bytes."""
    client = _get_client()
    bucket = _bucket()
    response = client.get_object(Bucket=bucket, Key=key)
    return response['Body'].read()


def generate_presigned_url(key: str, expires_in: int = PRESIGNED_URL_EXPIRY) -> str:
    """Generate a presigned GET URL for the given S3 key."""
    client = _get_client()
    bucket = _bucket()
    url = client.generate_presigned_url(
        'get_object',
        Params={'Bucket': bucket, 'Key': key},
        ExpiresIn=expires_in,
    )
    return url


def get_object_metadata(key: str) -> dict:
    """Return metadata for an S3 object (size, content-type, etc.).

    Raises ``ClientError`` with code ``404`` if the object does not exist.
    """
    client = _get_client()
    bucket = _bucket()
    response = client.head_object(Bucket=bucket, Key=key)
    return {
        'size': response['ContentLength'],
        'content_type': response.get('ContentType', 'application/octet-stream'),
        'last_modified': response['LastModified'].isoformat(),
        'etag': response.get('ETag', '').strip('"'),
    }


def ensure_directory_exists(prefix: str) -> bool:
    """Ensure at least one object exists under *prefix*.

    If no objects are found, a zero-byte ``.keep`` placeholder is created
    using a presigned PUT URL (bypasses boto3 payload signing issues on
    NOS-compatible S3 services).

    Returns True if a placeholder was created, False otherwise.
    """
    import requests as _requests

    client = _get_client()
    bucket = _bucket()

    # Quick check: any object under this prefix?
    response = client.list_objects_v2(
        Bucket=bucket, Prefix=prefix, MaxKeys=1,
    )
    if response.get('KeyCount', 0) > 0:
        return False  # directory already has content

    # Create .keep placeholder via presigned PUT URL to avoid payload signing
    keep_key = prefix.rstrip('/') + '/.keep'
    presigned_url = client.generate_presigned_url(
        'put_object',
        Params={'Bucket': bucket, 'Key': keep_key},
        ExpiresIn=300,
    )
    resp = _requests.put(presigned_url, data=b'', headers={'Content-Length': '0'}, timeout=30)
    if resp.status_code < 300:
        logger.info(f"[S3] Created placeholder: {keep_key}")
        return True
    else:
        logger.error(f"[S3] Failed to create placeholder {keep_key}: "
                     f"HTTP {resp.status_code} {resp.text[:200]}")
        raise RuntimeError(f"Failed to create directory placeholder: HTTP {resp.status_code}")


def build_group_prefix(group_name: str, sub_path: str = '') -> str:
    """Build the full S3 key prefix for a group's shared directory.

    Format: ``{S3_BASE_PATH}/{group_name}/{sub_path}``
    """
    base = getattr(settings, 'S3_BASE_PATH', '').strip('/')
    prefix = f"{base}/{group_name}/" if base else f"{group_name}/"
    if sub_path:
        sub_path = sub_path.strip('/')
        prefix += sub_path
        if not prefix.endswith('/'):
            prefix += '/'
    return prefix


def put_object(key: str, body: bytes, content_type: str = 'application/octet-stream') -> dict:
    """Upload bytes to the given S3 key. Returns {key, size}."""
    client = _get_client()
    bucket = _bucket()
    # Some S3-compatible backends (e.g. OBS) validate the SHA256 checksum
    # even when payload_signing_enabled=False. Supply the correct checksum
    # so the server-side verification always passes.
    sha256_hex = hashlib.sha256(body).hexdigest()
    client.put_object(
        Bucket=bucket,
        Key=key,
        Body=body,
        ContentType=content_type,
        ChecksumSHA256=base64.b64encode(bytes.fromhex(sha256_hex)).decode(),
    )
    return {'key': key, 'size': len(body)}


def object_exists(key: str) -> bool:
    """Return True if the S3 object exists, False otherwise."""
    client = _get_client()
    bucket = _bucket()
    try:
        client.head_object(Bucket=bucket, Key=key)
        return True
    except ClientError as exc:
        if exc.response['Error']['Code'] in ('404', 'NoSuchKey'):
            return False
        raise


def delete_object(key: str):
    """Delete a single S3 object."""
    client = _get_client()
    bucket = _bucket()
    client.delete_object(Bucket=bucket, Key=key)


def delete_objects_by_prefix(prefix: str) -> int:
    """Delete all objects under *prefix*. Returns count of deleted objects.

    Uses individual DeleteObject calls instead of the bulk DeleteObjects API
    to avoid the MissingContentMD5 error raised by some S3-compatible storages
    (e.g. Huawei OBS) that require a Content-MD5 header on DeleteObjects.
    """
    client = _get_client()
    bucket = _bucket()
    paginator = client.get_paginator('list_objects_v2')
    deleted_count = 0

    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get('Contents', []):
            client.delete_object(Bucket=bucket, Key=obj['Key'])
            deleted_count += 1

    return deleted_count


def list_all_keys(prefix: str) -> list:
    """List all object keys (not directories) under *prefix* recursively."""
    client = _get_client()
    bucket = _bucket()
    paginator = client.get_paginator('list_objects_v2')
    keys = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get('Contents', []):
            keys.append(obj['Key'])
    return keys


def list_all_objects_meta(prefix: str) -> list:
    """List all objects under *prefix* recursively, returning key and size.

    Returns a list of dicts: [{"key": "...", "size": 1234}, ...]
    """
    client = _get_client()
    bucket = _bucket()
    paginator = client.get_paginator('list_objects_v2')
    objects = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get('Contents', []):
            objects.append({'key': obj['Key'], 'size': obj['Size']})
    return objects


def copy_object(src_key: str, dst_key: str):
    """Server-side copy within the same bucket."""
    client = _get_client()
    bucket = _bucket()
    copy_source = {'Bucket': bucket, 'Key': src_key}
    client.copy_object(CopySource=copy_source, Bucket=bucket, Key=dst_key)


def generate_presigned_download_url(key: str, filename: str, expires_in: int = DOWNLOAD_PRESIGNED_URL_EXPIRY) -> str:
    """Generate a presigned GET URL with Content-Disposition attachment header."""
    client = _get_client()
    bucket = _bucket()
    url = client.generate_presigned_url(
        'get_object',
        Params={
            'Bucket': bucket,
            'Key': key,
            'ResponseContentDisposition': f'attachment; filename="{filename}"',
        },
        ExpiresIn=expires_in,
    )
    return url


def create_multipart_upload(key: str, marker: str) -> dict:
    """为 key 创建分片任务，写入唯一 marker，返回包含 Bucket 的任务信息。"""
    bucket = _bucket()
    response = _get_client().create_multipart_upload(
        Bucket=bucket, Key=key, Metadata={'group-upload-id': marker},
    )
    return {'bucket': bucket, 'upload_id': response['UploadId']}


def sign_upload_parts(task: dict, numbers: list, expires_in: int) -> list:
    """为任务 task 的指定分片编号签名，返回编号和 URL 列表。"""
    client = _get_client()
    return [
        {'part_number': number, 'url': client.generate_presigned_url(
            'upload_part', Params={
                'Bucket': task['bucket'], 'Key': task['key'],
                'UploadId': task['upload_id'], 'PartNumber': number,
            }, ExpiresIn=expires_in, HttpMethod='PUT',
        )}
        for number in numbers
    ]


def list_multipart_parts(task: dict) -> list:
    """分页读取任务 task 已上传分片，返回 S3 分片元数据列表。"""
    pages = _get_client().get_paginator('list_parts').paginate(
        Bucket=task['bucket'], Key=task['key'], UploadId=task['upload_id'],
    )
    return [part for page in pages for part in page.get('Parts', [])]


def complete_multipart_upload(task: dict, parts: list) -> dict:
    """提交 task 的有序 parts，由 S3 合并，返回 S3 响应。"""
    return _get_client().complete_multipart_upload(
        Bucket=task['bucket'], Key=task['key'], UploadId=task['upload_id'],
        MultipartUpload={'Parts': parts},
    )


def abort_multipart_upload(task: dict):
    """取消 task 对应的分片任务并释放未完成分片。"""
    _get_client().abort_multipart_upload(
        Bucket=task['bucket'], Key=task['key'], UploadId=task['upload_id'],
    )


def get_completed_upload(task: dict):
    """核对最终对象的唯一标识和大小，匹配时返回元数据，否则返回 None。"""
    try:
        result = _get_client().head_object(Bucket=task['bucket'], Key=task['key'])
    except ClientError as exc:
        if exc.response['Error']['Code'] in ('404', 'NoSuchKey', 'NotFound'):
            return None
        raise
    if (result.get('Metadata', {}).get('group-upload-id') == task['marker']
            and result['ContentLength'] == task['file_size']):
        return result
    return None


def get_file_type(filename: str) -> str:
    """Determine file type category from filename extension.

    Returns ``'text'``, ``'image'``, or ``'binary'``.
    """
    ext = os.path.splitext(filename)[1].lower()
    if ext in TEXT_EXTENSIONS:
        return 'text'
    if ext in IMAGE_EXTENSIONS:
        return 'image'
    return 'binary'
