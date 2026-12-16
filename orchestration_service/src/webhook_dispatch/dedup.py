"""跨来源、跨执行项目隔离的 webhook 幂等存储。"""

import hashlib
import json

from agno.utils.log import log_warning
from pydantic import BaseModel

from utils.redis_client import get_async_redis_client


class DedupResult(BaseModel):
    """去重结果；降级时允许派单，但不得尝试回滚未写入的标记。"""

    is_duplicate: bool
    fingerprint: str
    degraded: bool = False


async def check_and_mark(
    source_id: str, group_name: str, event_key: str,
) -> DedupResult:
    """以来源、执行项目和事件键生成指纹，Redis 不可用时放行。"""
    identity = json.dumps([source_id, group_name, event_key], ensure_ascii=False)
    fingerprint = hashlib.sha256(identity.encode()).hexdigest()
    client = get_async_redis_client()
    if client is not None:
        try:
            acquired = await client.set(
                f"webhook:dedup:{fingerprint}", "1", nx=True, ex=300,
            )
            return DedupResult(
                is_duplicate=not bool(acquired), fingerprint=fingerprint,
            )
        except Exception:
            pass
    log_warning("Webhook 去重不可用，降级放行 source=%s", source_id)
    return DedupResult(
        is_duplicate=False, fingerprint=fingerprint, degraded=True,
    )


async def release(fingerprint: str) -> None:
    """处理失败时回滚标记；回滚失败不能覆盖原始派单结果。"""
    client = get_async_redis_client()
    if client is None:
        return
    try:
        await client.delete(f"webhook:dedup:{fingerprint}")
    except Exception:
        log_warning("Webhook 去重标记回滚失败 fingerprint=%s", fingerprint)
