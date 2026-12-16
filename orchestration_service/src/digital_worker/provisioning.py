# coding=utf-8
"""数字员工技能预置与跨 Pod 互斥，不参与运行中员工的状态管理。

多 pod 部署下各副本进程独立，进程内 dict 无法跨 pod 去重，故用 Redis
``SET NX EX`` 原子锁：锁键按 ``digital_worker_id`` 命名，值为进行中任务的
``task_id``（uuid4 全局唯一，兼作释放令牌）。任意 pod 的重复请求都会命中同一
锁键，被路由 409 拒绝。锁带 TTL 兜底——持有者崩溃（进程被杀、网络分区）时自动
过期释放，不会永久卡死该数字员工；正常路径在预置结束后主动释放
（compare-and-delete，只删除仍属于本任务的锁，不误伤重新获取的锁）。

复用项目全局 Redis 客户端工厂（:func:`utils.redis_client.get_async_redis_client`）
提供的异步客户端，不重复创建连接（与 ``hitl_registry``
同一套降级策略）。Redis 不可用（未配置 ``EVENT_BUFFER_REDIS_URL`` 或客户端解析失败）
时降级为进程内 dict —— 仅对本 pod 生效（测试/本地开发用），多 pod 生产环境必须
配置 Redis。
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from agno.utils.log import log_exception, log_info, log_warning
from utils.redis_client import get_async_redis_client

if TYPE_CHECKING:
    from webapi.models import SkillsResponse
    from sandbox.cloud_agent_sandbox import CloudAgentSandbox

# 锁键前缀：digital_worker_id 拼在其后。
_KEY_PREFIX = "cloud_digital_worker:inflight:"
# 锁 TTL（秒）：崩溃兜底。预置正常数分钟内完成并主动释放锁，TTL 只在持有者崩溃
# 时兜底过期。太短会在慢预置期间放行重复请求（竞态窗口），太长会拖长崩溃后的
# 恢复窗口；600s 是两者间的平衡点（预置最长受 endpoint 轮询 30s 等步骤约束）。
_DEFAULT_TTL_SECONDS = 600

# 进程内降级注册表：digital_worker_id -> task_id。仅 Redis 不可用时使用。
_inflight: dict[str, str] = {}

# 首次降级为进程内去重时告警一次（避免每请求刷日志）；生产多 pod 未配置 Redis 时
# 依赖该告警发现跨 pod 去重失效。
_warned_inmemory: bool = False

# 释放锁的 Lua 脚本：仅当 key 当前值仍等于本任务 task_id 时才删除。
# 防止"前一个任务完成后、新任务已重新取锁"时，旧任务的延迟释放误删新任务的锁。
_RELEASE_LUA = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
"""


def _lock_key(digital_worker_id: str) -> str:
    return f"{_KEY_PREFIX}{digital_worker_id}"


async def acquire(digital_worker_id: str, task_id: str) -> tuple[bool, str]:
    """尝试为数字员工抢占 in-flight 锁。

    Args:
        digital_worker_id: 数字员工 id，兼作锁键主体。
        task_id: 本次预置任务 id（uuid4 全局唯一，兼作释放令牌）。

    Returns:
        ``(True, "")``：成功抢占，调用方可继续执行预置。
        ``(False, in_flight_task_id)``：已有进行中任务，in_flight_task_id 为
        其 task_id（供 409 响应体返回、查日志）。
    """
    redis = get_async_redis_client()
    if redis is not None:
        key = _lock_key(digital_worker_id)
        try:
            # SET key value NX EX ttl：仅当 key 不存在时写入并设过期。
            # 返回 True 表示抢占成功；None 表示 key 已存在（已有进行中任务）。
            if await redis.set(key, task_id, nx=True, ex=_DEFAULT_TTL_SECONDS):
                return True, ""
            existing = await redis.get(key)
            if isinstance(existing, bytes):
                existing = existing.decode("utf-8")
            return False, existing or ""
        except Exception as exc:  # noqa: BLE001 - Redis 异常降级为进程内去重
            log_warning(
                "skill 预置去重 Redis 操作失败，降级为进程内去重 "
                "digital_worker=%s err=%s", digital_worker_id, exc,
            )
    else:
        global _warned_inmemory
        if not _warned_inmemory:
            _warned_inmemory = True
            log_warning(
                "skill 预置 in-flight 去重 Redis 不可用，降级为进程内（仅本 pod 生效）"
                "——多 pod 生产环境必须配置 EVENT_BUFFER_REDIS_URL"
            )
    # 进程内降级：查表与登记之间无 await，事件循环内原子。
    prev = _inflight.get(digital_worker_id)
    if prev is not None:
        return False, prev
    _inflight[digital_worker_id] = task_id
    return True, ""


async def release(digital_worker_id: str, task_id: str) -> None:
    """释放 in-flight 锁，使后续请求可重新预置。

    幂等：无论是否成功抢占过、或锁已被 TTL 过期，调用都是安全的。Redis 分支用
    compare-and-delete，只删除仍属于本任务的锁；进程内分支也校验 task_id。两分支同时
    执行，兼容"抢占走 Redis、释放时 Redis 抖动"的混合场景（多做的分支为 no-op）。

    Args:
        digital_worker_id: 数字员工 id。
        task_id: 本次预置任务 id（释放令牌，需与抢占时一致）。
    """
    if _inflight.get(digital_worker_id) == task_id:
        _inflight.pop(digital_worker_id)
    redis = get_async_redis_client()
    if redis is None:
        return
    try:
        await redis.eval(_RELEASE_LUA, 1, _lock_key(digital_worker_id), task_id)
    except Exception as exc:  # noqa: BLE001 - 释放失败由 TTL 兜底过期
        log_warning(
            "skill 预置 in-flight 锁释放失败（TTL 将兜底过期）"
            "digital_worker=%s err=%s", digital_worker_id, exc,
        )


async def provision_worker(
    *,
    digital_worker_id: str,
    task_id: str,
    skills: list[SkillsResponse],
    cli: str,
    wrapper: CloudAgentSandbox | None = None,
) -> None:
    """执行已获锁的预置任务，成功、失败或取消后都释放本任务的互斥锁。

    参数包含员工、锁归属、技能和启动方式；预置失败只记录日志，无返回值。
    """
    try:
        if wrapper is None:
            from sandbox.cloud_agent_sandbox import CloudAgentSandbox

            wrapper = CloudAgentSandbox()
        result = await wrapper.provision(
            digital_worker_id=digital_worker_id, skills=skills, cli=cli,
        )
        log_info(
            f"数字员工 skill 预置完成 task_id={task_id} "
            f"digital_worker={digital_worker_id} result={result}"
        )
    except Exception:
        log_exception(
            f"数字员工 skill 预置后台执行失败 task_id={task_id} "
            f"digital_worker={digital_worker_id}"
        )
    finally:
        await release(digital_worker_id, task_id)


__all__ = ["acquire", "release", "provision_worker"]
