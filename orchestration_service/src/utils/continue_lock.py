# coding=utf-8
"""``/continue`` background 续跑的 run_id 级互斥锁。

同一 paused run 被并发 ``/continue`` 唤醒时，仅抢到锁的 pod 启动 detached
续跑 task，抢输方返回 ``in_progress`` 让前端走 ``/resume`` 重连。多 pod 部署下
必须使用分布式锁，Redis 客户端经项目全局工厂
（:func:`utils.redis_client.get_async_redis_client`）获取，不阻塞事件循环。

锁实现：
- 抢锁：``SET key owner NX EX ttl``，原子性保证仅一个 owner 成功。
- 释放：Lua 脚本做 owner 校验后 ``DEL``，避免误释放他人持有的锁（owner 不匹配时 no-op）。
- TTL：兜底防 pod 崩溃锁不释放；detached task 正常结束主动释放。

正常续跑与历史数字员工快照恢复共用本模块，不在 HITL 注册表中另行实现。
owner 使用 ``pod:{pod_id}:{uuid}``，
进程生命周期内 pod_id 稳定，每次抢锁追加随机 uuid 区分同 pod 的不同请求。
"""

from __future__ import annotations

from os import getenv
from uuid import uuid4

from agno.utils.log import log_warning
from configuration import get_active_config
from utils.redis_client import get_async_redis_client

# Pod 唯一标识，用于 continue 锁 owner 的归属校验。优先取 K8s POD HOSTNAME，
# 兜底用随机 UUID（裸机/本地调试场景）。模块级生成一次，进程生命周期内复用。
_POD_ID: str = getenv("HOSTNAME") or uuid4().hex

# 保留历史键名，使升级前后的续跑请求仍竞争同一把锁。
_LOCK_KEY_TEMPLATE = "hitl:continue:{run_id}"

# 原子释放脚本：仅当 key 存在且 value 等于 owner 时才 DEL，返回释放条数。
# 避免误删他人持有的锁（owner 不匹配时返回 0，调用方据此判断是否释放成功）。
_RELEASE_SCRIPT = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
else
    return 0
end
"""


def _lock_key(run_id: str) -> str:
    """构造 continue 锁的 Redis key。"""
    return _LOCK_KEY_TEMPLATE.format(run_id=run_id)


def make_continue_lock_owner() -> str:
    """生成 continue 锁 owner 标识。

    格式 ``pod:{pod_id}:{uuid}``，pod_id 进程内稳定、uuid 区分同 pod 不同请求。

    Returns:
        owner 字符串。
    """
    return f"pod:{_POD_ID}:{uuid4().hex}"


async def try_acquire_continue_lock(
    run_id: str,
    owner: str,
    ttl: int | None = None,
) -> bool:
    """尝试抢取 run_id 级 continue 锁。

    基于 ``SET key owner NX EX ttl`` 原子抢锁。已有锁时返回 False，不阻塞。

    Args:
        run_id: 工作流 run_id。
        owner: 锁 owner 标识（由 make_continue_lock_owner 生成）。
        ttl: 锁 TTL 秒数，None 时从 get_active_config() 读取默认值。

    Returns:
        True 表示抢锁成功或未配置 Redis；False 表示已被占用或 Redis 操作失败。
    """
    if ttl is None:
        ttl = get_active_config().continue_lock_ttl_seconds

    client = get_async_redis_client()
    if client is None:
        # 无 Redis（单进程调试），不抢锁直接放行；多 pod 生产环境必须配置 Redis。
        log_warning("continue 锁 Redis 不可用，跳过抢锁 run_id=%s（仅单进程调试可用）", run_id)
        return True

    try:
        # SET key owner NX EX ttl：NX 仅在 key 不存在时设置，EX 设过期秒数。
        # 返回 True 表示设置成功（抢到锁），None 表示 key 已存在（抢输）。
        result = await client.set(_lock_key(run_id), owner, nx=True, ex=ttl)
        return bool(result)
    except Exception as exc:  # noqa: BLE001
        log_warning("抢 continue 锁失败 run_id=%s: %s", run_id, exc)
        return False


async def release_continue_lock(run_id: str, owner: str) -> bool:
    """释放 continue 锁，仅当 owner 匹配时才删除。

    用 Lua 脚本做 owner 校验后 DEL，避免误释放他人持有的锁（如自己的锁已 TTL
    过期、他人重新抢到，此时不应删除他人的锁）。

    Args:
        run_id: 工作流 run_id。
        owner: 抢锁时使用的 owner 标识。

    Returns:
        True 表示释放成功（owner 匹配并删除）；False 表示 owner 不匹配或锁已不存在。
    """
    client = get_async_redis_client()
    if client is None:
        return True

    try:
        # eval 返回释放条数：1 = 成功释放，0 = owner 不匹配或锁已不存在。
        result = await client.eval(_RELEASE_SCRIPT, 1, _lock_key(run_id), owner)
        return bool(result)
    except Exception as exc:  # noqa: BLE001
        log_warning("释放 continue 锁失败 run_id=%s owner=%s: %s", run_id, owner, exc)
        return False


async def get_continue_lock_owner(run_id: str) -> str | None:
    """查询 run_id 当前 continue 锁的 owner。

    Args:
        run_id: 工作流 run_id。

    Returns:
        owner 字符串；锁不存在或 Redis 不可用时返回 None。
    """
    client = get_async_redis_client()
    if client is None:
        return None

    try:
        owner = await client.get(_lock_key(run_id))
        if isinstance(owner, bytes):
            owner = owner.decode("utf-8", errors="replace")
        return owner
    except Exception as exc:  # noqa: BLE001
        log_warning("查询 continue 锁 owner 失败 run_id=%s: %s", run_id, exc)
        return None
