"""通用 HTTP 文件下载工具（无状态纯函数，Principle II）。

按 URL 下载文件字节：``stream`` 分块读取 + ``Content-Length`` 预检 + 分块累计
超限即中断，超时/非 2xx/网络异常均返回 ``(False, reason)`` 不抛异常，防大文件
阻塞调用管道（specs/011 FR-009）。本模块不携带任何平台凭证——调用方传入公开
地址或已签名 URL（IM 场景由集成层先换取签名地址）。
"""
import logging

import requests

logger = logging.getLogger(__name__)

# 下载默认约束（specs/011 FR-009：超时 60s / 单文件 50MB，可按场景调参）
DOWNLOAD_TIMEOUT = 60
DOWNLOAD_MAX_BYTES = 50 * 1024 * 1024


def download_file(url: str, *,
                  timeout: int = DOWNLOAD_TIMEOUT,
                  max_bytes: int = DOWNLOAD_MAX_BYTES) -> tuple[bool, bytes | str]:
    """从任意（已签名或公开）URL 下载文件字节（IM 文件下载契约 §B）。

    ``stream=True`` 分块读取，``Content-Length`` 预检 + 分块累计超限即中断
    （``oversize``），防大文件阻塞调用管道（FR-009）。

    Returns:
        ``(True, content: bytes)`` | ``(False, 'oversize' | 'timeout' |
        'http_error: <status>' | 'network_error: ...' | 'missing_url')``。
    """
    if not url:
        return False, 'missing_url'
    try:
        resp = requests.get(url, stream=True, timeout=timeout)
    except requests.Timeout:
        logger.error('[FileDownload] file_download timeout (%ss)', timeout)
        return False, 'timeout'
    except requests.RequestException as e:
        logger.error('[FileDownload] file_download request error: %s', e)
        return False, f'network_error: {e}'

    with resp:
        if not 200 <= resp.status_code < 300:
            logger.error('[FileDownload] file_download failed status=%s',
                         resp.status_code)
            return False, f'http_error: {resp.status_code}'
        # 预检 Content-Length（非权威，仅省下无谓下载；实际字节以累计为准）
        try:
            content_length = int(resp.headers.get('Content-Length') or 0)
        except (TypeError, ValueError):
            content_length = 0
        if content_length > max_bytes:
            logger.warning('[FileDownload] file_download oversize '
                           'content_length=%d max=%d', content_length, max_bytes)
            return False, 'oversize'
        chunks = []
        total = 0
        for chunk in resp.iter_content(chunk_size=256 * 1024):
            if not chunk:
                continue
            total += len(chunk)
            if total > max_bytes:
                logger.warning('[FileDownload] file_download oversize '
                               'bytes=%d max=%d', total, max_bytes)
                return False, 'oversize'
            chunks.append(chunk)

    content = b''.join(chunks)
    if len(content) > max_bytes:  # 二次兜底（research Decision 5）
        return False, 'oversize'
    logger.info('[FileDownload] file_download ok bytes=%d', len(content))
    return True, content
