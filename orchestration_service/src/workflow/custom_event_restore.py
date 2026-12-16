# coding=utf-8
"""``WorkflowRunOutput`` 从 DB 反序列化后的自定义事件恢复。

agno 的 ``CustomEvent.__init__`` 用 ``setattr`` 承载动态字段，而
``BaseWorkflowRunOutputEvent.to_dict()`` 基于 ``dataclasses.asdict``，只输出声明字段。
于是从 DB 读回的自定义事件在 ``to_dict()`` 时会丢掉 ``custom_event`` 与全部自定义字段，
``/resume`` 的 DB 回放、``GET run`` 与 run 列表都读不到。

本模块只恢复**已知的**工作流自定义事件（``SessionRunTriggered`` 与
``memory_provisioned``），不改变其它自定义事件在读取路径上的行为。恢复失败只记告警，
不阻断会话反序列化。放在独立模块是为了避免继续扩大 ``agno_monkey_patch.py``
（已超过 1000 行）。

写库前的恢复（``workflow.event_storage_filter``）不能替代这里的读回恢复：前者只保证
本次进程写出的数据形状正确，而历史 run、其它进程写入的 run、以及进程重启后的
反序列化都要经过这里的入口。
"""

from __future__ import annotations

from typing import Any

from agno.utils.log import logger

# agno 通用自定义事件的 ``event`` 字段值。
_CUSTOM_EVENT_NAME = "CustomEvent"


def restore_stored_custom_events(run_output: Any) -> Any:
    """把已加载 run 中的已知工作流自定义事件恢复为项目 dataclass 子类。

    当前恢复集合：

    - ``SessionRunTriggered``：唤醒 run 的触发事件；
    - ``memory_provisioned``：记忆提供观测通知（D7 载荷）。

    单条恢复复用 :func:`workflow.event_storage_filter.restore_custom_event_for_storage`
    的公共构造逻辑，与写库前恢复保持同一份字段映射。

    Args:
        run_output: ``WorkflowRunOutput``（或提供 ``events`` 的替身）。

    Returns:
        同一个 run 对象；``events`` 中命中的事件被替换为对应子类，其余事件原样保留。
    """
    events = getattr(run_output, "events", None)
    if not events:
        return run_output

    try:
        from extensions.events import can_restore
        from schema.workflow_events import SESSION_RUN_TRIGGERED_CUSTOM_EVENT
        from workflow.event_storage_filter import restore_custom_event_for_storage
    except Exception as exc:  # noqa: BLE001 - 恢复失败不阻断反序列化
        logger.warning("custom event restore skipped (import failed): %s", exc)
        return run_output

    restorable_custom_events = {
        SESSION_RUN_TRIGGERED_CUSTOM_EVENT,
    }

    restored = []
    for event in events:
        custom_event = getattr(event, "custom_event", None)
        if (
            getattr(event, "event", None) != _CUSTOM_EVENT_NAME
            or (custom_event not in restorable_custom_events and not can_restore(custom_event))
        ):
            restored.append(event)
            continue
        try:
            restored.append(restore_custom_event_for_storage(event))
        except Exception as exc:  # noqa: BLE001 - 单条失败保留原事件
            logger.warning(
                "custom event restore failed: custom_event=%s error=%s",
                custom_event,
                exc,
            )
            restored.append(event)
    run_output.events = restored
    return run_output


def restore_session_run_triggered_event(run_output: Any) -> Any:
    """兼容既有 ``WorkflowRunOutput.from_dict`` 链路的历史入口。

    函数名保留是为了不改动 ``agno_monkey_patch`` 中已安装的引用；语义已扩展为
    恢复全部已知工作流自定义事件，实际逻辑见 :func:`restore_stored_custom_events`。

    Args:
        run_output: ``WorkflowRunOutput``（或提供 ``events`` 的替身）。

    Returns:
        恢复后的同一个 run 对象。
    """
    return restore_stored_custom_events(run_output)


__all__ = [
    "restore_session_run_triggered_event",
    "restore_stored_custom_events",
]
