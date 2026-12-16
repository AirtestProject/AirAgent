"""中立 SSE 事件游标（跨消费者断点续传，公共模块）。

持久化「某 agent_session 的当前 run 已消费到第几个 event_index」，供服务器重启 / 消费
线程崩溃后重连时调 ``stream_sse_resume(run_id, last_event_index=N)`` 从 N+1 补发遗漏事件
（对齐 bots ``moderator_resume_state`` 的 cursor 语义）。

为何需要：Agno ``/resume`` 对「刚完成、事件已被原消费者消费完、仍处内存 buffer 路径」
的 run，以 ``last_event_index=None``（从头）请求时会返回空流（实测：HTTP 200 + 0 事件），
致重连误判死 run 收敛 FAILED。传具体 ``last_event_index=N`` 让 Agno 从 N+1 补发（含终态），
绕开该边界——bots 侧靠此机制稳定续答。

与各 app 的边界：本模块**只管 event_index 断点**，解耦 app 专属字段（card_state /
reconnect_lock）。card_state 由各 app 自管独立键（IM 接入层与 bots 各用自己的缓存键）。
中立放在 ``agent/``：bots / IM 接入层均经本模块持久化 cursor（仅 ``key_prefix`` 不同，
互不串扰；agent 不反向 import 各 app）。reconnect_lock 仍各 app 自管（bots 单群锁，
IM 接入层跨进程消费租约）。

key = ``{key_prefix}:{agent_session_id}``，value = ``{run_id, last_event_index}``，TTL 2 天。
函数为 sync（纯 cache 读写），调用方在 async 上下文用 ``asyncio.to_thread`` 桥接（与
bots ``ModeratorResumeState.on_event`` 同口径：sync 函数 + async 包装）。

``advance`` 语义：
  - ``last_event_index is None``（事件不带 ei，如 RunContent / 元事件 replay）→ no-op
    （不推进、不刷 TTL）。ei 推进靠带 ei 的事件（StepStarted/StepCompleted 等，实测恒带）；
    RunContent 的去重交各 app 的 ``pushed_text`` 前缀匹配，与 ei 推进解耦。
  - run_id 与现存不符（新 run）→ 重置为 ``{run_id, ei}``（新 run 从 ei 起算，旧 cursor 自然作废）。
  - ei 非空且 > 现存 → 更新（单调推进，防乱序回拨）。
"""
import logging

from django.core.cache import cache

logger = logging.getLogger(__name__)

# cursor TTL：2 天（对齐 bots ``moderator_sse_cursor``）。覆盖「周末重启后周一重连」窗口。
_CURSOR_TTL = 2 * 24 * 3600


def _key(key_prefix: str, agent_session_id: str) -> str:
    return f'{key_prefix}:{agent_session_id}'


def get_sse_cursor(key_prefix: str, agent_session_id: str) -> dict:
    """读 cursor；无则空 dict。调用方按 ``cursor.get('run_id') == 目标 run_id`` 校验后取
    ``last_event_index``，不符则视为无 cursor（从 None / 从头）。"""
    if not agent_session_id:
        return {}
    try:
        return cache.get(_key(key_prefix, agent_session_id)) or {}
    except Exception:
        return {}


def set_sse_cursor(key_prefix: str, agent_session_id: str, *,
                   run_id: str, last_event_index: int = 0) -> None:
    """初始化/覆写 cursor（进入新 run / 重连启动时）。"""
    if not agent_session_id or not run_id:
        return
    try:
        cache.set(_key(key_prefix, agent_session_id),
                  {'run_id': run_id, 'last_event_index': int(last_event_index or 0)},
                  timeout=_CURSOR_TTL)
    except Exception as exc:  # pragma: no cover - best-effort
        logger.warning('[sse-cursor] set failed aid=%s run=%s err=%s',
                       agent_session_id, run_id, exc)


def advance_sse_cursor(key_prefix: str, agent_session_id: str, run_id: str,
                        last_event_index) -> None:
    """推进 cursor（每条带 ``event_index`` 的事件调用）。

    见模块 docstring：None→no-op；run_id 不符→重置；ei 单调递增才更新。
    """
    if not agent_session_id or not run_id or last_event_index is None:
        return
    try:
        ei = int(last_event_index)
    except (TypeError, ValueError):
        return
    try:
        existing = cache.get(_key(key_prefix, agent_session_id)) or {}
        if existing.get('run_id') != run_id:
            cache.set(_key(key_prefix, agent_session_id),
                      {'run_id': run_id, 'last_event_index': ei},
                      timeout=_CURSOR_TTL)
            return
        if ei > int(existing.get('last_event_index') or 0):
            existing['last_event_index'] = ei
            cache.set(_key(key_prefix, agent_session_id), existing, timeout=_CURSOR_TTL)
    except Exception as exc:  # pragma: no cover - best-effort
        logger.warning('[sse-cursor] advance failed aid=%s run=%s ei=%s err=%s',
                       agent_session_id, run_id, last_event_index, exc)


def clear_sse_cursor(key_prefix: str, agent_session_id: str) -> None:
    """清 cursor（run 终态 / 失败收敛时）。幂等。"""
    if not agent_session_id:
        return
    try:
        cache.delete(_key(key_prefix, agent_session_id))
    except Exception:  # pragma: no cover - best-effort
        pass
