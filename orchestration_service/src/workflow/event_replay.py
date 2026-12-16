# coding=utf-8
"""数据库回放（``/resume`` PATH 3 / WS 订阅）的事件序号与载荷收口。

背景：run 行里的事件通常带有真实的 ``event_index``（事件流发布时回填）。
但部分事件没有序号——历史 run、上游未回填、或框架/项目在重建事件副本时
漏掉了这个非 dataclass 字段。此时 agno 原实现按**列表位置**编号，会与
真实序号混排，产生 ``23 -> 16``、``132 -> 28`` 这样的回退。

本模块的规则：

1. **有真实序号的事件原样保留**（不重编号、不压缩空洞、也不做 max 修正）。
   列表顺序视为事件 append/流顺序；真实序号之间允许空洞。
2. **无真实序号的事件按顺序合成**：先**独立于客户端 cursor** 计算全量稳定
   序号，放进前后两个真实序号之间的空洞；空洞不够时允许重复值（非递减），
   但不超过后一个真实序号。这一步必须与 floor 无关，否则同一批历史无序号
   事件会在每次重连时被重新编号到 floor 之后，导致无限重复下发。
3. 全量序号计算完成后再统一按 ``index > last_event_index`` 过滤。同一份
   run 在任意 floor 下得到的序号完全一致，重连/断点续传不会反复重发。

不在这里做"按真实序号排序"：列表顺序是事件被 append 的顺序，Worker/
续跑/重试造成的真实序号空洞不等于乱序，重排会改变前端渲染顺序。

除序号收口外，本模块还负责**载荷无损**：事件从数据库读回时 agno 会把
``event="CustomEvent"`` 统一反序列化成通用 ``CustomEvent``，而它的
``to_dict()`` 基于 ``dataclasses.asdict``，只输出 dataclass 声明字段，
``custom_event`` / ``payload`` / ``hitl_id`` / ``plan_id`` 等业务字段全部丢失，
断线重连（尤其长时间 HITL 暂停导致 Redis 事件 key 过期）后的回放会变成裸事件。
读回时保留的原始 dict（``_stored_event_dict``，见 ``agno_monkey_patch`` 的事件
工厂补丁）是唯一无损载体，回放优先使用它；没有快照时才退回 ``to_dict()``。
"""

from __future__ import annotations

import json
import time
from typing import Any, Dict, List, Optional, Tuple

from agno.utils.log import log_warning

# agno 通用自定义事件的 ``event`` 字段值。
_CUSTOM_EVENT_NAME = "CustomEvent"


def _event_payload(event: Any) -> Dict[str, Any]:
    """取单条事件的完整序列化载荷。

    优先使用读回时保留的原始 dict。原因是通用 ``CustomEvent`` 通过动态
    ``setattr`` 承载业务字段，而其 ``to_dict()`` 走 ``dataclasses.asdict``，
    只会输出基类声明字段——直接调用会静默丢掉 ``custom_event`` / ``payload``
    等回放必需的字段。

    没有快照（进程内实时对象、第三方事件）时沿用 ``to_dict()``。``to_dict()``
    失败则降级为实例动态属性：历史行缺少基类声明字段时 ``asdict`` 会抛
    ``AttributeError``，单条坏数据不能中断整段回放。

    Args:
        event: ``run_output.events`` 中的单条事件对象。

    Returns:
        可直接序列化为 SSE/WS 帧的事件字典。
    """
    # 少数调用方（测试替身、手工构造的 run）可能在 events 里直接放 dict。
    if isinstance(event, dict):
        return dict(event)

    raw_payload = getattr(event, "_stored_event_dict", None)
    if getattr(event, "event", None) == _CUSTOM_EVENT_NAME and raw_payload:
        return dict(raw_payload)

    try:
        return event.to_dict()
    except Exception as exc:  # noqa: BLE001 - 单条坏数据不得中断整段回放
        log_warning(
            f"DB replay: failed to serialize event, falling back to instance "
            f"attributes: {type(event).__name__}: {exc}"
        )

    try:
        payload = {
            key: value
            for key, value in vars(event).items()
            if not key.startswith("_")
        }
    except TypeError:
        # 使用 __slots__ 的对象没有 __dict__：只能给出最小可用载荷。
        payload = {}
    payload.setdefault("event", getattr(event, "event", None) or _CUSTOM_EVENT_NAME)
    # 与 agno 的 CustomEvent 兜底工厂一致：缺 created_at 会拖垮下游渲染。
    payload.setdefault("created_at", int(time.time()))
    return payload


def _stored_event_index(event: Any, event_dict: Dict[str, Any]) -> Optional[int]:
    """取事件的真实流序号。

    对象属性优先：``from_dict`` 会把 ``event_index`` 还原到对象上，而原始 dict
    快照可能来自尚未回填序号的旧行。取值非法时按缺失处理，避免一条脏数据让
    整段回放抛异常。

    Args:
        event: 单条事件对象。
        event_dict: 该事件的载荷字典（作为对象属性缺失时的回退来源）。

    Returns:
        真实序号；无有效序号时返回 None（由调用方按空洞合成）。
    """
    raw_index = getattr(event, "event_index", None)
    if raw_index is None:
        raw_index = event_dict.get("event_index")
    if raw_index is None:
        return None
    try:
        return int(raw_index)
    except (TypeError, ValueError):
        log_warning(f"DB replay: invalid event_index {raw_index!r}, treated as missing")
        return None


def _to_prepared_events(run_output: Any) -> List[Tuple[Dict[str, Any], Optional[int]]]:
    """把 run 事件转成 ``(payload, stored_index)``。

    载荷优先取原始 dict、序号优先取对象属性，原因见 :func:`_event_payload` 与
    :func:`_stored_event_index`。
    """
    prepared: List[Tuple[Dict[str, Any], Optional[int]]] = []
    for event in getattr(run_output, "events", None) or []:
        event_dict = _event_payload(event)
        prepared.append((event_dict, _stored_event_index(event, event_dict)))
    return prepared


def _synthesize_indices(
    count: int,
    previous: int,
    next_real: Optional[int],
) -> List[int]:
    """为连续 ``count`` 条无序号事件合成稳定序号。

    调用方传入的 ``previous`` 必须是**全量序号计算**中上一条已产出的序号，
    与客户端 floor 无关。

    Args:
        count: 无序号事件条数。
        previous: 前一条已产出事件的序号；首段为 ``-1``。
        next_real: 后一个真实序号；None 表示后续没有真实事件。

    Returns:
        长度为 ``count`` 的序号列表，不越过 ``next_real``；空洞不足时允许重复。
    """
    start = previous + 1
    if next_real is None:
        return [start + offset for offset in range(count)]

    # 可用的严格空洞 [previous + 1, next_real - 1]。
    slots = next_real - previous - 1
    if slots <= 0:
        # 空洞不足（或真实序号本身回退）：贴住不越过 next_real 的锚点，
        # 保持非递减。重复值是该场景的明确限制，真实值已无法从旧行恢复。
        anchor = next_real if next_real > previous else previous
        return [anchor] * count
    if slots >= count:
        return [start + offset for offset in range(count)]
    # 空洞不足：均匀铺满（允许重复），不越过 next_real。
    return [start + min(slots - 1, (offset * slots) // count) for offset in range(count)]


def _compute_stable_indices(
    prepared: List[Tuple[Dict[str, Any], Optional[int]]],
) -> List[Tuple[Dict[str, Any], int]]:
    """计算全量稳定序号（与客户端 floor 无关）。

    真实序号原样保留；无序号事件在前一条已产出序号与后一条真实序号之间合成。
    """
    indexed: List[Tuple[Dict[str, Any], int]] = []
    previous = -1
    position = 0
    total = len(prepared)

    while position < total:
        event_dict, stored_index = prepared[position]
        if stored_index is not None:
            # 真实序号原样保留，不做 max 修正：旧行以 DB 顺序为准。
            indexed.append((event_dict, stored_index))
            previous = stored_index
            position += 1
            continue

        # 收集一段连续的无序号事件，用后一个真实序号约束合成空间。
        end = position
        while end < total and prepared[end][1] is None:
            end += 1
        count = end - position
        next_real = prepared[end][1] if end < total else None
        indices = _synthesize_indices(count, previous, next_real)
        for offset in range(count):
            indexed.append((prepared[position + offset][0], indices[offset]))
        previous = indices[-1]
        position = end

    return indexed


def stored_event_replay_dicts(
    run_output: Any,
    run_id: str,
    last_event_index: Optional[int] = None,
) -> List[Dict[str, Any]]:
    """生成数据库回放事件（稳定序号，最后统一按 cursor 过滤）。

    与 ``agno.os.utils.stored_event_replay_dicts`` 的差异：缺失序号不再使用
    列表位置，而是先独立于 floor 计算稳定序号，最后统一过滤。这样同一批
    历史事件在任意 ``last_event_index`` 下编号一致，断点重连不会反复重发。

    Args:
        run_output: 含 ``events`` 的 ``WorkflowRunOutput``（或替身）。
        run_id: 回放所属 run id，用于补齐事件缺失的 ``run_id``。
        last_event_index: 客户端已消费到的最大序号；None 表示从头回放。

    Returns:
        可直接序列化为 SSE/WS 帧的事件字典列表。
    """
    floor = -1 if last_event_index is None else int(last_event_index)
    indexed = _compute_stable_indices(_to_prepared_events(run_output))

    dicts: List[Dict[str, Any]] = []
    for event_dict, index in indexed:
        if index <= floor:
            continue
        out = dict(event_dict)
        out["event_index"] = index
        if "run_id" not in out:
            out["run_id"] = run_id
        dicts.append(out)
    return dicts


def stored_event_replay_frames(
    run_output: Any,
    run_id: str,
    last_event_index: Optional[int] = None,
) -> List[str]:
    """在 :func:`stored_event_replay_dicts` 之上生成 SSE 帧（含 replay 元帧）。"""
    from agno.utils.serialize import json_serializer

    frames: List[str] = []
    for event_dict in stored_event_replay_dicts(run_output, run_id, last_event_index):
        event_type = event_dict.get("event", "message")
        frames.append(
            f"event: {event_type}\n"
            f"data: {json.dumps(event_dict, separators=(',', ':'), default=json_serializer, ensure_ascii=False)}\n\n"
        )
    status = run_output.status.value if hasattr(run_output.status, "value") else (run_output.status or "unknown")
    meta = {
        "event": "replay",
        "run_id": run_id,
        "status": status,
        "total_events": len(frames),
        "message": "Run completed. Replaying stored events from database.",
    }
    frames.insert(0, f"event: replay\ndata: {json.dumps(meta)}\n\n")
    return frames


__all__ = ["stored_event_replay_dicts", "stored_event_replay_frames"]
