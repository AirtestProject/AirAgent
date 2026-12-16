"""核心可选扩展点（E1–E8）。

**定位**：核心（`api/`、`agent/`）只认识这里的槽位和通用 HITL 语义；IM 域在各自
`AppConfig.ready()` 里把实现注册进来。依赖方向固定为 IM → 核心，核心**永不**反向
import IM，也不通过字符串动态加载它。

**不做什么**：这不是插件框架。没有入口点发现、没有新 Signal、没有能力协商、没有业务
状态枚举。全部是进程内一个 dict，注册幂等、测试可清理、每个进程各自完成注册。

**缺省行为在调用点**，不在这里：未注册时各接点按如下方式降级（详见 design.md D1/D4）：

| 槽位 | 常量 | 未注册时 |
|---|---|---|
| E2 | :data:`SLOT_WEB_SUBMISSION` | 走 legacy 网页作答（不 claim / 不 classify / 不 record） |
| E3 | :data:`SLOT_NOTIFICATION` | 跳过该渠道并记日志，不伪报成功 |
| E4 | :data:`SLOT_DISPLAY` | 返回现有空态（群信息为 null / `linked=false` / `unbound`） |
| E5 | :data:`SLOT_HITL_LIFECYCLE` | 跳过卡片同步与主持群复位 |
| E6 | :data:`SLOT_EXECUTION_CONFIG` | 公共触发链照常；带 config 时报错失败关闭 |
| E7 | :data:`SLOT_AVATAR` | 缓存头像或默认头像 |
| E8 | :data:`SLOT_HTTP_ANSWER` | 核心通用 HTTP 作答（A/B 分支） |

E1（SSE 暂停 canonical 登记）**不是**全局槽位：它是调用方随 `interaction_context`
一起传入的回调，见 :func:`agent.utils.agno.stream_sse` 的 `pause_registrar` 参数。

**线程/进程**：注册表是进程内的。worker 进程各自在 import `AppConfig` 时注册，
不存在跨进程共享状态，也不需要清理。

**同步/异步**：扩展实现是**同步**的；async consumer 里经
`database_sync_to_async` 调用，ORM 不跨线程。
"""
from __future__ import annotations

import logging
import threading
from typing import Any, Iterable

logger = logging.getLogger(__name__)

# ── 槽位常量 ────────────────────────────────────────────────────────────
SLOT_WEB_SUBMISSION = 'web_submission'        # E2
SLOT_NOTIFICATION = 'notification_delivery'   # E3
SLOT_DISPLAY = 'display_provider'             # E4
SLOT_HITL_LIFECYCLE = 'hitl_lifecycle'        # E5
SLOT_EXECUTION_CONFIG = 'execution_config'    # E6
SLOT_AVATAR = 'avatar_provider'               # E7
SLOT_HTTP_ANSWER = 'http_answer'              # E8

ALL_SLOTS = (
    SLOT_WEB_SUBMISSION,
    SLOT_NOTIFICATION,
    SLOT_DISPLAY,
    SLOT_HITL_LIFECYCLE,
    SLOT_EXECUTION_CONFIG,
    SLOT_AVATAR,
    SLOT_HTTP_ANSWER,
)


class ExtensionConflict(RuntimeError):
    """同一槽位被注册了不同的实现（通常是两个 app 抢注或重复实现）。"""


class ExtensionStartupError(RuntimeError):
    """完整形态要求扩展齐备，但存在缺失。"""


_REGISTRY: dict[str, Any] = {}
_LOCK = threading.RLock()


def register(slot: str, impl: Any) -> bool:
    """注册一个扩展实现。

    幂等：同一槽位重复注册**同一个对象**返回 ``False`` 且不产生任何副作用
    （`ready()` 可能因测试重进而被多次调用）。注册**不同对象**视为配置错误，
    抛 :class:`ExtensionConflict`，避免两个实现静默覆盖造成重复投递。
    """
    if slot not in ALL_SLOTS:
        raise ValueError(f'unknown extension slot: {slot!r}')
    if impl is None:
        raise ValueError(f'slot {slot!r} cannot be registered with None')
    with _LOCK:
        current = _REGISTRY.get(slot)
        if current is impl:
            return False
        if current is not None:
            raise ExtensionConflict(
                f'slot {slot!r} already registered by '
                f'{type(current).__module__}.{type(current).__qualname__}; '
                f'refusing {type(impl).__module__}.{type(impl).__qualname__}')
        _REGISTRY[slot] = impl
        logger.debug('[extensions] registered %s -> %s', slot, type(impl).__qualname__)
        return True


def unregister(slot: str, impl: Any | None = None) -> bool:
    """注销一个槽位。``impl`` 传入时只在当前实现确实是它时才移除。"""
    with _LOCK:
        current = _REGISTRY.get(slot)
        if current is None:
            return False
        if impl is not None and current is not impl:
            return False
        _REGISTRY.pop(slot, None)
        return True


def get(slot: str) -> Any | None:
    """取槽位实现；未注册返回 ``None``（调用方据此走缺省行为）。"""
    return _REGISTRY.get(slot)


def is_registered(slot: str) -> bool:
    return _REGISTRY.get(slot) is not None


def registered_slots() -> tuple[str, ...]:
    return tuple(sorted(_REGISTRY))


def clear() -> None:
    """清空全部注册——**仅供测试**在用例间隔离状态。"""
    with _LOCK:
        _REGISTRY.clear()


def snapshot() -> dict[str, Any]:
    """快照当前注册表——**仅供测试**在用例内临时替换后恢复，避免污染后续用例。"""
    with _LOCK:
        return dict(_REGISTRY)


def restore(state: dict[str, Any]) -> None:
    """用 :func:`snapshot` 的结果覆盖注册表——**仅供测试**。"""
    with _LOCK:
        _REGISTRY.clear()
        _REGISTRY.update(state)


def missing(required: Iterable[str]) -> list[str]:
    with _LOCK:
        return [slot for slot in required if _REGISTRY.get(slot) is None]


def require_complete(required: Iterable[str]) -> None:
    """完整形态启动检查：任一必需槽位缺失即抛错，不静默降级。"""
    absent = missing(required)
    if absent:
        raise ExtensionStartupError(
            'full IM integration requires extensions that are not '
            f'registered: {", ".join(absent)}')
