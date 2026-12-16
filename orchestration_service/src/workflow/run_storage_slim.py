# coding=utf-8
"""run 落库前的执行快照瘦身（事件内副本剥离 + 终态快照去重）。

只作用于 **run 行落库副本**，且全部动作都在上下文管理器退出时恢复内存对象。

一、事件内的 ``step_executor_runs`` 副本（``STRIP_EVENT_EXECUTOR_RUNS_ENV``）
    agno 的 ``WorkflowCompletedEvent`` / ``WorkflowPausedEvent`` 各自携带一份
    ``step_executor_runs``，与 ``WorkflowRunOutput`` 顶层字段是同一批对象的重复
    序列化。实测某 run 的 ``run_data`` 56.13MB 中有 25.32MB（45.1%）就是这一份
    被存了两遍。重载侧只认顶层：``WorkflowRunOutput.from_dict`` 只
    ``data.pop("step_executor_runs")``，``BaseRunOutputEvent.from_dict`` 不还原
    该字段，故事件里的副本在 DB 中无人消费，属纯落库负担。

二、终态按 ``run_id`` 去重（``DEDUPE_EXECUTOR_RUNS_ENV``）
    ``step_executor_runs`` 是 append-only 列表：同一 agent run 每次暂停/完成都会
    追加一份**累积快照**（实测 5 次 HITL 续跑后 6 份，messages 19→91 单调递增）。
    所有读取点都按 ``run_id`` 取最后一份：项目 ``find_latest_executor_run`` 与
    agno ``get_last_executor_run`` 都是 reversed 取首个匹配，agno
    ``_find_paused_executor_run`` 虽正序遍历但同一 run_id 只剩一份时不改变语义。
    故终态只保留每个 run_id 的最后一份。

不变量（改动前必读）：

- **只能裁落库副本**：函数以上下文管理器形式提供，退出 ``finally`` 恢复事件字段
  与顶层列表原引用。否则终态之后的 post-run、会话唤醒尾部会读到被裁对象。
- **顶层 ``step_executor_runs`` 必须保留**：续跑走 ``aget_run_output`` 重载后读
  顶层字段，一旦为空，主 Agent HITL 续跑立即抛 ``ValueError``。
- **只在终态去重**：暂停态的 paused 快照就是下一次续跑的输入，裁掉即无法续跑。
- **按 run_id 去重，不得塌缩为单元素列表**：一个 workflow run 可能存在多个
  ``run_id``（多 step / 多 executor），agno ``_find_paused_executor_run`` 对缺失的
  run_id 会抛 ``ValueError``。
- 不动 ``step_results`` / ``step_requirements`` / messages / tools / media。
"""

from __future__ import annotations

from settings import get_settings
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

from agno.utils.log import log_info, log_warning

# 事件内 step_executor_runs 副本的剥离开关（落库边界，置 0 可回滚）。
STRIP_EVENT_EXECUTOR_RUNS_ENV = "RUN_STORAGE_STRIP_EVENT_EXECUTOR_RUNS"
# 终态按 run_id 去重的开关（落库边界，置 0 可回滚）。
DEDUPE_EXECUTOR_RUNS_ENV = "RUN_STORAGE_DEDUPE_EXECUTOR_RUNS"

# 允许去重的终态取值（统一小写比较；``paused`` / ``running`` 等一律不动）。
_TERMINAL_STATUS_VALUES = frozenset({"completed", "cancelled", "error"})

def _status_value(status: Any) -> str:
    """把 ``RunStatus`` 枚举或字符串状态统一成小写字符串。"""
    value = getattr(status, "value", status)
    return str(value).strip().lower() if value is not None else ""


def is_terminal_status(status: Any) -> bool:
    """判断 run 状态是否为可安全去重的终态。"""
    return _status_value(status) in _TERMINAL_STATUS_VALUES


def dedupe_executor_runs(runs: list[Any] | None) -> list[Any] | None:
    """按 ``run_id`` 保留最后一份快照，保持原有相对顺序。

    ``run_id`` 缺失的条目无法判定重复，原样保留；无重复时返回原列表对象（调用方
    据此判断是否需要替换引用）。

    Args:
        runs: 待去重的 ``step_executor_runs`` 列表。

    Returns:
        去重后的列表；无需去重时返回入参本身。
    """
    if not runs or len(runs) <= 1:
        return runs
    last_index: dict[str, int] = {}
    for index, item in enumerate(runs):
        run_id = getattr(item, "run_id", None)
        if run_id:
            last_index[str(run_id)] = index
    if len(last_index) == len(runs):
        # 每个 run_id 只出现一次，无需替换引用。
        return runs
    kept: list[Any] = []
    for index, item in enumerate(runs):
        run_id = getattr(item, "run_id", None)
        if not run_id or last_index.get(str(run_id)) == index:
            kept.append(item)
    return kept


def _iter_event_executor_runs(event: Any) -> tuple[bool, Any]:
    """读取事件上的 ``step_executor_runs``。

    Returns:
        ``(是否存在该字段, 当前值)``。同时支持 dataclass 事件与反序列化后的 dict。
    """
    if isinstance(event, dict):
        if "step_executor_runs" in event:
            return True, event.get("step_executor_runs")
        return False, None
    if hasattr(event, "step_executor_runs"):
        return True, getattr(event, "step_executor_runs")
    return False, None


def _set_event_executor_runs(event: Any, value: Any) -> None:
    """写回事件上的 ``step_executor_runs``（与 :func:`_iter_event_executor_runs` 对称）。"""
    if isinstance(event, dict):
        event["step_executor_runs"] = value
    else:
        setattr(event, "step_executor_runs", value)


def _safe_len(value: Any) -> int:
    """取容器长度，非容器返回 0（只服务日志，绝不因异常形状抛错）。"""
    try:
        return len(value or ())
    except TypeError:
        return 0


def _strip_event_copies(run: Any, stripped: list[tuple[Any, Any]]) -> int:
    """就地剥离 ``run.events`` 中各事件的 ``step_executor_runs`` 副本。

    剥离成功的 ``(事件, 原值)`` 追加进 ``stripped`` 供调用方恢复。

    Returns:
        实际剥离的事件条数。
    """
    count = 0
    for event in list(getattr(run, "events", None) or ()):
        exists, value = _iter_event_executor_runs(event)
        if not exists or value is None:
            continue
        try:
            _set_event_executor_runs(event, None)
        except Exception:  # noqa: BLE001 - 只读/冻结事件跳过即可
            continue
        stripped.append((event, value))
        count += 1
    return count


@contextmanager
def slim_executor_runs_for_storage(run: Any) -> Iterator[None]:
    """在落库期间剥离事件副本并按终态去重，退出时恢复内存对象。

    两个动作各自受环境变量开关控制、互不依赖；任一动作未命中时不产生任何改动。
    出现任何异常都通过 ``finally`` 恢复，绝不把裁剪结果留在内存对象上。

    瘦身本身**不得阻断落库**：两个动作各自吞掉自身异常并记告警，落库异常仍照常
    上抛（``finally`` 已恢复内存对象）。

    Args:
        run: 待落库的 ``WorkflowRunOutput``（其它对象无该字段时为空操作）。

    Yields:
        None：调用方在 ``with`` 体内执行真正的落库调用。
    """
    stripped: list[tuple[Any, Any]] = []
    original_runs = getattr(run, "step_executor_runs", None)
    stripped_count = 0
    deduped = original_runs
    try:
        if get_settings().event_storage.strip_event_executor_runs:
            try:
                stripped_count = _strip_event_copies(run, stripped)
            except Exception as exc:  # noqa: BLE001 - 瘦身失败不阻断落库
                log_warning(f"run_storage_slim strip event copies failed: {exc}")

        if get_settings().event_storage.dedupe_executor_runs and is_terminal_status(
            getattr(run, "status", None)
        ):
            try:
                deduped = dedupe_executor_runs(original_runs)
                if deduped is not original_runs:
                    run.step_executor_runs = deduped
            except Exception as exc:  # noqa: BLE001 - 瘦身失败不阻断落库
                deduped = original_runs
                log_warning(f"run_storage_slim dedupe executor runs failed: {exc}")

        if stripped_count or deduped is not original_runs:
            log_info(
                f"run_storage_slim run_id={getattr(run, 'run_id', None)} "
                f"stripped_event_copies={stripped_count} "
                f"snapshots={_safe_len(original_runs)}->{_safe_len(deduped)}"
            )
        yield
    finally:
        for event, value in stripped:
            try:
                _set_event_executor_runs(event, value)
            except Exception:  # noqa: BLE001 - 恢复失败不应掩盖落库异常
                pass
        if getattr(run, "step_executor_runs", None) is not original_runs:
            run.step_executor_runs = original_runs


__all__ = [
    "DEDUPE_EXECUTOR_RUNS_ENV",
    "STRIP_EVENT_EXECUTOR_RUNS_ENV",
    "dedupe_executor_runs",
    "is_terminal_status",
    "slim_executor_runs_for_storage",
]
