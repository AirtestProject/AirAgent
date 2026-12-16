# coding=utf-8
"""唤醒 run 触发信息的进程内一次性交接。

## 为什么不用 ``run_context.metadata``

唤醒需要把"这一轮由哪条邮件触发"从 ``agent_mailbox.wakeup`` 传给 workflow 层。最初方案
走 ``arun(metadata={...})``，但 agno 的 ``/runs`` 路由会把 ``request.state.metadata``
原样塞进 `metadata`；只要部署里存在一个按请求头映射 metadata 的中间件，普通请求 run
就能伪造同名键，产出 ``SessionRunTriggered`` 并伪造触发来源。这不是本能力想要的
"只有 mailbox 唤醒 run 才产出"。

本模块改用 **``run_id`` 键控的进程内注册表**：

- 只有 mailbox 唤醒驱动（与 workflow 在同一个进程、同一个事件循环）会登记；
- workflow 在事件流首部 ``pop`` 一次（一次性消费），HTTP 请求无法写入；
- ``_adrive`` 在退出时兜底 ``discard``，避免 run 在首事件前失败时留下悬挂条目。

代价是它只适用于"登记方与执行方同进程"的路径。mailbox 唤醒正是这种路径（detach 任务
在同一进程内驱动 run），不存在跨 pod 交接；若未来引入跨进程触发，需要把注册表换成
带鉴权的持久载体，而不是退回可注入的 metadata。
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

# run_id → 触发信息。进程内、单事件循环使用；登记与消费在同一任务链上完成。
_PENDING_TRIGGERS: dict[str, dict[str, Any]] = {}


def register_session_run_trigger(
    run_id: str | None,
    trigger: Mapping[str, Any] | None,
) -> bool:
    """登记一轮 run 的触发信息（供 workflow 在流首一次性消费）。

    Args:
        run_id: 待驱动 run 的标识；为空时不登记（无法归属）。
        trigger: ``{"trigger_source": str, "origin": Mapping}``；形状不符时不登记。

    Returns:
        bool: 是否登记成功。
    """
    if not run_id or not isinstance(trigger, Mapping):
        return False
    trigger_source = trigger.get("trigger_source")
    if not isinstance(trigger_source, str) or not trigger_source.strip():
        return False
    origin = trigger.get("origin")
    _PENDING_TRIGGERS[run_id] = {
        "trigger_source": trigger_source.strip(),
        "origin": dict(origin) if isinstance(origin, Mapping) else {},
    }
    return True


def pop_session_run_trigger(run_id: str | None) -> dict[str, Any] | None:
    """取出并删除该 run 的触发信息（一次性消费）。

    Args:
        run_id: 当前 run 的标识。

    Returns:
        dict[str, Any] | None: 触发信息；未登记或已消费时返回 None。
    """
    if not run_id:
        return None
    return _PENDING_TRIGGERS.pop(run_id, None)


def discard_session_run_trigger(run_id: str | None) -> None:
    """丢弃该 run 尚未被消费的触发信息（驱动退出时兜底清理）。

    Args:
        run_id: 当前 run 的标识。
    """
    if run_id:
        _PENDING_TRIGGERS.pop(run_id, None)


def pending_session_run_trigger_ids() -> tuple[str, ...]:
    """只读观测：当前尚未被消费的 run_id（供单测与排障）。"""
    return tuple(_PENDING_TRIGGERS)


__all__ = [
    "discard_session_run_trigger",
    "pending_session_run_trigger_ids",
    "pop_session_run_trigger",
    "register_session_run_trigger",
]
