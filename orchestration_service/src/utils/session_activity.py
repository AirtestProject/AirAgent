# coding=utf-8
"""会话占用标记：跨 pod 回答"该会话当前是否有活跃（或暂停）的 run"。

## 用途

mailbox 的空闲会话唤醒（``src/agent_mailbox/wakeup.py``）必须能判断"目标会话**当前轮次是否
已经结束**"：只有会话空闲时才允许把一封 ``message`` 邮件作为新一轮 run 的输入自动起
一轮 run。判定必须在**多 pod 部署**下可信——"本进程没有该会话的 run"不等于"会话空闲"，
否则每个 pod 都会各自起一轮 run，造成同一会话被并发写。

本模块因此提供跨 pod 的**会话级**占用标记（不同于 ``utils/continue_lock.py`` 的 run 级
互斥锁）：一个会话同时记录多个 run_id（每个 run 一条成员），值区分 ``active`` 与
``paused``。

## 存储与失效方向（改动本模块前必须读懂）

- **Redis Hash**：key ``mailbox:session-active:{session_id}``，field = run_id，
  value = ``active`` / ``paused``；整个 key 带 TTL，写入时刷新、注销时按剩余成员重算。
- **为什么用 TTL**：进程被强制终止（OOM / SIGKILL / 节点驱逐）时不存在"最后一个清理
  动作"，永久标记会让该会话**永远**不再被唤醒（静默失效，且无人能发现）。TTL 的失效
  方向是"最坏情况下多起一轮 run"（唤醒侧另有原子占位与 DB 认领兜住重复消费），这是
  本能力唯一可接受的失效方向。
- **paused 不视为结束**：run 以 ``paused`` 归还执行权时会话仍在等待人工介入，此时起新
  一轮 run 会与之并发写同一会话、并与后续续跑互相干扰。故注销时用 ``paused=True``
  保留成员（换成更长的暂停 TTL），续跑或取消时再移除。
- **无 Redis 时的回退**：退回进程内表（同一把 ``threading.Lock``）。此时只能感知本进程
  的活跃 run，语义退化为"单进程正确"——多 worker / 多 pod 未配 Redis 属于不支持的
  部署形态（与 continue 锁的既有取向一致：无 Redis 即"单进程调试"）。
- 读侧（:func:`is_active`）取 **Redis 与进程内表的并集**：Redis 写失败（网络抖动）时
  仍不会把"本进程明明有活跃 run"的会话误判为空闲。失效方向由此单向偏保守。

## 全部门面都是 best-effort

标记只服务"要不要起一轮 run"的判定，**绝不允许**影响 run 本身的执行与投递语义：任何
Redis / 配置异常都只记日志并返回保守结果（写失败按未登记、读失败按"占用"处理由调用方
决定）。因此本模块的门面不抛异常。
"""

from __future__ import annotations

from threading import Lock
from time import monotonic
from typing import Any

from agno.utils.log import log_debug, log_warning
from utils.redis_client import get_sync_redis_client

# 会话占用 key 模板（前缀与既有 ``hitl:continue:`` / ``hitl:pending:`` 风格一致，
# 便于运维按前缀统一观测）。
_KEY_TEMPLATE = "mailbox:session-active:{session_id}"

# 成员状态取值。
STATE_ACTIVE = "active"
STATE_PAUSED = "paused"

# 原子占位：仅当该会话没有任何成员（无活跃 / 无暂停 run）时才写入本 run 的成员。
# 判定与写入在同一段 Lua 内完成，是"同一会话不会被并发触发两轮唤醒"的唯一闸门。
_RESERVE_SCRIPT = """
if redis.call('HLEN', KEYS[1]) == 0 then
    redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
    redis.call('EXPIRE', KEYS[1], ARGV[3])
    return 1
end
return 0
"""

# 注销：移除本 run 成员；仍有成员时按"是否还有暂停成员"重算 TTL；已无成员则交给 TTL
# 自然过期（不显式 DEL：DEL 与 EXPIRE 的差异对本能力无意义，少一次写更省）。
_RELEASE_SCRIPT = """
redis.call('HDEL', KEYS[1], ARGV[1])
local size = redis.call('HLEN', KEYS[1])
if size == 0 then
    return 0
end
local values = redis.call('HVALS', KEYS[1])
for i = 1, #values do
    if values[i] == ARGV[4] then
        redis.call('EXPIRE', KEYS[1], ARGV[2])
        return size
    end
end
redis.call('EXPIRE', KEYS[1], ARGV[3])
return size
"""

# run_id → session_id 反向索引（touch / release 只拿得到 run_id）。进程内表即可：
# 登记与注销都发生在同一 pod；pod 崩溃后该 run 已不存在，Redis 侧由 TTL 自愈。
_MAX_TRACKED_RUNS = 4096

_lock = Lock()
_run_sessions: dict[str, str] = {}
# 进程内回退状态：{session_id: {run_id: state}}
_local_sessions: dict[str, dict[str, str]] = {}
# 心跳节流：run_id → 上次真实刷新的 monotonic 时间。
_last_touch_at: dict[str, float] = {}


def _get_redis() -> Any:
    """获取同步 Redis 客户端，经 ``utils.redis_client`` 工厂共享连接池。

    与 ``utils/continue_lock.py`` 同一来源（:func:`utils.redis_client.get_sync_redis_client`），
    不新建连接池；未配置 ``EVENT_BUFFER_REDIS_URL``（或工厂构造失败）时返回 ``None``，
    调用方退回进程内表。

    Returns:
        redis.Redis | None
    """
    try:
        return get_sync_redis_client()
    except Exception as exc:  # noqa: BLE001
        log_warning("会话占用标记获取 Redis 客户端失败: %s", exc)
        return None


def _key(session_id: str) -> str:
    """构造会话占用 key。"""
    return _KEY_TEMPLATE.format(session_id=session_id)


def _active_ttl() -> int:
    """活跃态 TTL（秒）。

    配置读取失败（未初始化 / 脏值）时回退 1 小时：宁可短一点（多起一轮 run 由唤醒侧的
    原子占位兜住），也不要因为异常把会话永久判成占用。
    """
    try:
        from configuration import get_active_config

        value = int(get_active_config().session_active_ttl_seconds)
    except Exception as exc:  # noqa: BLE001
        log_warning("会话占用标记读取活跃 TTL 失败，回退 3600 秒: %s", exc)
        return 3600
    return value if value > 0 else 3600


def _paused_ttl() -> int:
    """暂停态 TTL（秒）；读取失败或非正值时回退 7 天。"""
    try:
        from configuration import get_active_config

        value = int(get_active_config().session_paused_ttl_seconds)
    except Exception as exc:  # noqa: BLE001
        log_warning("会话占用标记读取暂停 TTL 失败，回退 7 天: %s", exc)
        return 7 * 24 * 3600
    return value if value > 0 else 7 * 24 * 3600


def _touch_interval() -> float:
    """心跳节流间隔（秒）；读取失败或非正值时回退 60 秒。"""
    try:
        from configuration import get_active_config

        value = float(get_active_config().session_touch_interval_seconds)
    except Exception as exc:  # noqa: BLE001
        log_warning("会话占用标记读取心跳间隔失败，回退 60 秒: %s", exc)
        return 60.0
    return value if value > 0 else 60.0


def _remember_run(run_id: str, session_id: str) -> None:
    """记录 run → session 反向索引（超出容量时按插入序淘汰最旧条目）。"""
    _run_sessions[run_id] = session_id
    while len(_run_sessions) > _MAX_TRACKED_RUNS:
        oldest = next(iter(_run_sessions))
        _run_sessions.pop(oldest, None)
        _last_touch_at.pop(oldest, None)


def _forget_run(run_id: str) -> None:
    """清除 run 的反向索引与心跳记账。"""
    _run_sessions.pop(run_id, None)
    _last_touch_at.pop(run_id, None)


def _session_of(run_id: str) -> str | None:
    """查 run 所属会话（未知时返回 None，调用方按 no-op 处理）。"""
    return _run_sessions.get(run_id)


def mark_active(
    session_id: str | None,
    run_id: str | None,
    *,
    only_if_idle: bool = False,
    paused: bool = False,
) -> bool:
    """登记"该会话有一个活跃（或暂停）的 run"。

    Args:
        session_id: 会话标识（mailbox 口径的工作流会话标识）。
        run_id: 本轮 run 标识（成员 field）。
        only_if_idle: 为 True 时**仅当该会话当前没有任何活跃/暂停 run** 才登记，且判定
            与写入是原子的（并发触发中至多一个成功）。唤醒的入站触发用它做防重闸门；
            run 收尾触发不用（它天然独占会话，且必须在释放自身标记之前写入新 run 的
            标记，避免出现"两者都不占用"的空档）。
        paused: 是否登记为暂停态（决定 TTL 取值）。

    Returns:
        bool: 是否登记成功（写入失败、参数缺失、或 ``only_if_idle`` 且会话非空闲时为 False）。
    """
    if not session_id or not run_id:
        return False
    ttl = _paused_ttl() if paused else _active_ttl()
    state = STATE_PAUSED if paused else STATE_ACTIVE
    with _lock:
        _remember_run(str(run_id), str(session_id))
        local = _local_sessions.setdefault(str(session_id), {})
        if only_if_idle and local:
            return False
        local[str(run_id)] = state

    r = _get_redis()
    if r is None:
        # 无 Redis：进程内表即权威（仅单进程正确，见模块 docstring）。
        return True
    try:
        if only_if_idle:
            reserved = r.eval(
                _RESERVE_SCRIPT, 1, _key(str(session_id)), str(run_id), state, ttl
            )
            if not reserved:
                # 占位失败：回滚进程内表，避免"本地判定忙、Redis 判定空闲"的偏差。
                with _lock:
                    _local_sessions.get(str(session_id), {}).pop(str(run_id), None)
                    if not _local_sessions.get(str(session_id)):
                        _local_sessions.pop(str(session_id), None)
                    _forget_run(str(run_id))
                return False
            return True
        r.hset(_key(str(session_id)), str(run_id), state)
        r.expire(_key(str(session_id)), ttl)
        return True
    except Exception as exc:  # noqa: BLE001 - 标记写失败不阻断 run
        log_warning(
            "会话占用标记登记失败 session_id=%s run_id=%s: %s",
            session_id,
            run_id,
            exc,
        )
        # 写失败时本进程仍保留进程内成员（读侧取并集），因此不会把本进程的活跃 run
        # 误判为空闲。
        return False


def touch_active(run_id: str | None) -> None:
    """刷新该 run 所属会话标记的 TTL（按配置间隔节流）。

    调用点在事件流的每个事件上，因此必须：① 节流（避免逐 token 打 Redis）；② 绝不抛异常
    （标记刷新失败不能让业务事件流中断）。

    Args:
        run_id: 本 run 标识；未知（未登记 / 已注销）时 no-op。
    """
    if not run_id:
        return
    run_key = str(run_id)
    session_id = _session_of(run_key)
    if not session_id:
        return
    interval = _touch_interval()
    now = monotonic()
    with _lock:
        last = _last_touch_at.get(run_key)
        if last is not None and now - last < interval:
            return
        _last_touch_at[run_key] = now
    r = _get_redis()
    if r is None:
        return
    try:
        # 只刷新已存在的 key（``EXPIRE`` 对不存在的 key 是 no-op），不重建成员：
        # 标记被 TTL 回收后由"下一次登记"恢复，避免这里把关掉的会话重新点亮。
        r.expire(_key(session_id), _active_ttl())
    except Exception as exc:  # noqa: BLE001 - 心跳失败不阻断事件流
        # 注意：log_debug 的第二个位置参数是 ``center``，故这里用 f-string 而非 %-style。
        log_debug(f"会话占用标记心跳失败 run_id={run_id}: {exc}")


def release_active(run_id: str | None, *, paused: bool = False) -> None:
    """注销该 run 的会话占用标记。

    Args:
        run_id: 本 run 标识；未知时 no-op。
        paused: 该 run 是否以 ``paused`` 归还执行权。为 True 时**保留**成员并标记为暂停态
            （会话仍在等待人工介入，不算"当前轮次已结束"）；为 False 时移除成员，并按
            剩余成员是否含暂停态重算 TTL。
    """
    if not run_id:
        return
    run_key = str(run_id)
    session_id = _session_of(run_key)
    if not session_id:
        return

    with _lock:
        members = _local_sessions.get(session_id)
        if members is not None:
            if paused:
                members[run_key] = STATE_PAUSED
            else:
                members.pop(run_key, None)
                if not members:
                    _local_sessions.pop(session_id, None)
        if not paused:
            _forget_run(run_key)
        else:
            _last_touch_at.pop(run_key, None)

    r = _get_redis()
    if r is None:
        return
    try:
        if paused:
            r.hset(_key(session_id), run_key, STATE_PAUSED)
            r.expire(_key(session_id), _paused_ttl())
            return
        r.eval(
            _RELEASE_SCRIPT,
            1,
            _key(session_id),
            run_key,
            _paused_ttl(),
            _active_ttl(),
            STATE_PAUSED,
        )
    except Exception as exc:  # noqa: BLE001 - 注销失败由 TTL 兜底
        log_warning(
            "会话占用标记注销失败 session_id=%s run_id=%s: %s",
            session_id,
            run_id,
            exc,
        )


def is_active(session_id: str | None) -> bool:
    """该会话当前是否有活跃（或暂停）的 run。

    读侧取 Redis 与进程内表的**并集**（见模块 docstring 的失效方向说明）：Redis 不可用或
    写失败时，本进程明明有活跃 run 的会话不会被误判为空闲。Redis 查询失败时按"占用"返回
    （fail-closed）：唤醒被跳过只是延后消费，而误判空闲会起一轮与现有 run 并发的会话写。

    Args:
        session_id: 会话标识；为空时返回 False（无从判定，调用方据此不触发）。

    Returns:
        bool: 存在活跃/暂停 run（或无法判定）时为 True。
    """
    if not session_id:
        return False
    sid = str(session_id)
    with _lock:
        if _local_sessions.get(sid):
            return True
    r = _get_redis()
    if r is None:
        return False
    try:
        return int(r.hlen(_key(sid)) or 0) > 0
    except Exception as exc:  # noqa: BLE001
        log_warning("会话占用标记查询失败 session_id=%s: %s", session_id, exc)
        return True


def active_run_ids(session_id: str | None) -> tuple[str, ...]:
    """该会话当前被标记为占用的 run 标识（仅用于日志与排障）。

    Args:
        session_id: 会话标识。

    Returns:
        tuple[str, ...]: 去重后的 run 标识；无法读取时返回空元组（观测用途，不抛异常）。
    """
    if not session_id:
        return ()
    sid = str(session_id)
    with _lock:
        local = tuple(_local_sessions.get(sid, {}).keys())
    r = _get_redis()
    if r is None:
        return local
    try:
        remote = r.hkeys(_key(sid)) or []
    except Exception as exc:  # noqa: BLE001 - 观测失败不影响调用方
        log_warning("会话占用标记列举失败 session_id=%s: %s", session_id, exc)
        return local
    names: list[str] = []
    for item in remote:
        name = item.decode("utf-8", errors="replace") if isinstance(item, bytes) else str(item)
        if name and name not in names:
            names.append(name)
    for name in local:
        if name not in names:
            names.append(name)
    return tuple(names)
