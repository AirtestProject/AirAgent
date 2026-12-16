# coding=utf-8
"""Agno 框架字段适配：把事件与 ``RunOutput`` 的字段选择集中到一处。

框架形状假设（事件扁平 token 字段、``RunMetrics.details``、``RunOutput.created_at``）
只在这里出现；上层执行侧只决定调用时机，不再复制字段提取或代表模型选择逻辑。

本模块不发起 I/O，也不改变原有跳过/兜底语义：事件类型或 ``model_id`` 不匹配时返回
``None``，由调用方跳过。
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from agno.utils.log import log_warning

from billing.models import TokenUsageMetrics, coerce_token_count

# 单次模型请求完成事件名（agno ``RunEvent`` / ``TeamRunEvent``）。
# 两者都携带单次请求的扁平 token 字段，是按 per-request 算费的入口。
_MODEL_REQUEST_COMPLETED_EVENT_NAMES = frozenset(
    {
        "ModelRequestCompleted",
        "TeamModelRequestCompleted",
    }
)

# 终态完成事件名：一次远程 run 的**汇总** metrics 挂在这些事件上，是"上游没有
# per-request 事件"时唯一的用量来源（见 ``extract_run_metrics_tokens``）。
# ``WorkflowCompleted`` 的 ``WorkflowMetrics`` 只有 steps/duration、没有 token 字段，
# 提取结果为空，由调用方继续走零用量审计兜底。
_RUN_COMPLETED_EVENT_NAMES = frozenset(
    {
        "RunCompleted",
        "TeamRunCompleted",
        "WorkflowCompleted",
    }
)

# 非数值 token 字段的告警去重：上游长期脱敏（如 ``'[redacted]'``）时每个请求都告警
# 会把日志刷满，按字段名去重后每个字段只留一条即可定位问题；真实用量缺失由结算侧
# 的零用量审计行兜底。
_NON_NUMERIC_WARNED_FIELDS: set[str] = set()


def _token_field(event: Any, field: str) -> int:
    """读取事件上的单个扁平 token 字段，非数值收敛为 0 并告警一次。

    Args:
        event: 已确认类型的模型请求完成事件。
        field: 字段名（``input_tokens`` 等）。

    Returns:
        int: 可累计的整数；字段缺失 / 非数值时返回 0。
    """
    raw = getattr(event, field, 0)
    value = coerce_token_count(raw)
    # 只有"本可以是数值、实际却给了其它东西"才值得告警；缺失（None）与数值 0
    # 是正常形态。判据不与 raw 直接比较大小/相等，避免 numpy 标量等对象返回
    # 数组导致真值歧义。
    if value != 0 or raw is None or isinstance(raw, (int, float)):
        return value
    text = str(raw).strip()
    if text and text != "0" and field not in _NON_NUMERIC_WARNED_FIELDS:
        _NON_NUMERIC_WARNED_FIELDS.add(field)
        log_warning(f"token 字段不是数值，按 0 记账: field={field} value={raw!r}")
    return value


def extract_model_request_tokens(event: Any) -> dict | None:
    """从单次模型请求完成事件提取扁平 token 字段（不算费）。

    本函数只负责"提取"，**不做全零丢弃**——是否丢弃全零记录属于 scope 相关策略，
    交由采集入口决定。

    Args:
        event: 模型请求完成事件对象。

    Returns:
        dict：含 ``provider``/``model_id``/六维 token 字段（可能全零；上游下发非数值
        时该字段按 0 处理）；事件非目标类型或 ``model_id`` 缺失时返回 None
        （调用方应跳过）。
    """
    event_name = getattr(event, "event", None)
    if event_name not in _MODEL_REQUEST_COMPLETED_EVENT_NAMES:
        return None

    model_id = getattr(event, "model", None)
    if not model_id:
        # 没有 model_id 无法归属模型，交由调用方跳过。
        return None

    return {
        "provider": str(getattr(event, "model_provider", "") or ""),
        "model_id": model_id,
        "input_tokens": _token_field(event, "input_tokens"),
        "output_tokens": _token_field(event, "output_tokens"),
        "total_tokens": _token_field(event, "total_tokens"),
        "cache_read_tokens": _token_field(event, "cache_read_tokens"),
        "cache_write_tokens": _token_field(event, "cache_write_tokens"),
        "reasoning_tokens": _token_field(event, "reasoning_tokens"),
    }


def extract_run_metrics_tokens(event: Any) -> list[dict] | None:
    """从终态完成事件的 ``metrics`` 提取按 (provider, model) 聚合的用量明细。

    只服务"上游没有下发 per-request 事件"的兜底路径（正常路径的采集入口是
    :func:`extract_model_request_tokens`）。本函数只做字段提取与同模型合并，不判断
    是否该用兜底——那属于来源相关策略，由 ``billing.usage.remote`` 决定。

    合并口径与 ``billing.usage.remote.RemoteMetricsAccumulator`` 一致：同一事件内
    同 ``(provider, id)`` 的多个 detail 相加（部分框架按调用类型拆多条 detail），
    保持首次出现顺序，便于日志/行序稳定。

    Args:
        event: 终态完成事件（``RunCompleted`` / ``TeamRunCompleted`` / ``WorkflowCompleted``）。

    Returns:
        list[dict] | None: 每项含 ``provider`` / ``model_id`` / 六维 token；事件类型不符、
        ``metrics`` 缺失、或六维全零时返回 None（调用方应继续走零用量审计兜底）。
        无按模型明细、或明细全零（如 ``WorkflowMetrics``、未填充的 detail 项）时退回
        事件顶层汇总，模型字段留空串。
    """
    if getattr(event, "event", None) not in _RUN_COMPLETED_EVENT_NAMES:
        return None
    metrics = getattr(event, "metrics", None)
    if metrics is None:
        return None

    grouped: dict[tuple[str, str], TokenUsageMetrics] = {}
    order: list[tuple[str, str]] = []
    details = getattr(metrics, "details", None)
    if isinstance(details, dict):
        for items in details.values():
            # 防御异常形状（上游用非 list 容器装明细）：跳过该分项，让顶层汇总兜底，
            # 而不是让遍历抛 TypeError 把整轮用量降级成审计行。
            if not isinstance(items, (list, tuple)):
                continue
            for item in items:
                key = (
                    str(getattr(item, "provider", "") or ""),
                    str(getattr(item, "id", "") or ""),
                )
                usage = TokenUsageMetrics.from_agno_metrics(item)
                if key in grouped:
                    grouped[key] = grouped[key].add(usage)
                else:
                    grouped[key] = usage
                    order.append(key)

    rows: list[dict] = []
    for key in order:
        usage = grouped[key]
        # 全零明细不建记录（避免产生无意义的 0 行）。
        if usage.is_empty():
            continue
        rows.append({"provider": key[0], "model_id": key[1], **usage.to_dict()})
    if rows:
        # 明细总额少于事件顶层汇总，说明上游只填了部分模型分项：按明细落库会少记差额。
        # 这里不臆造补差行（差额无模型可归属），但必须留痕，便于按告警追上游。
        detail_total = sum(int(row["total_tokens"]) for row in rows)
        top_total = coerce_token_count(getattr(metrics, "total_tokens", 0))
        if top_total > detail_total:
            log_warning(
                "终态 metrics 的按模型明细少于顶层汇总，按明细补记可能少记: "
                f"details_total={detail_total} top_total={top_total}"
            )
        return rows

    # 无按模型明细、或明细全零：退回事件顶层汇总，模型信息留空（结算侧落 None）。
    # 明细全零但顶层有值时也必须走这条，否则真实用量会被审计行吞掉。
    totals = TokenUsageMetrics.from_agno_metrics(metrics)
    if totals.is_empty():
        return None
    return [{"provider": "", "model_id": "", **totals.to_dict()}]


def is_all_zero_tokens(fields: dict) -> bool:
    """判断一组 token 字段是否全部为 0（供采集入口按 scope 决定是否丢弃）。"""
    return (
        fields.get("input_tokens", 0) == 0
        and fields.get("output_tokens", 0) == 0
        and fields.get("total_tokens", 0) == 0
        and fields.get("cache_read_tokens", 0) == 0
        and fields.get("cache_write_tokens", 0) == 0
        and fields.get("reasoning_tokens", 0) == 0
    )


def event_request_time(event: Any) -> int:
    """取事件的请求发生时间（Unix 秒），缺失或类型异常时兜底收集时刻。

    流式采集保留原行为：优先取事件 ``created_at``；缺失时用收集时刻，保证 per-request
    记录恒有时间戳、时段化计费有据可依。

    Args:
        event: 模型请求完成事件对象。

    Returns:
        int: 请求时间（UTC Unix 秒）。
    """
    raw_time = getattr(event, "created_at", None)
    if isinstance(raw_time, (int, float)):
        return int(raw_time)
    return int(datetime.now(timezone.utc).timestamp())


def metrics_of(run_output: Any) -> TokenUsageMetrics:
    """把 ``RunOutput.metrics`` 转为六维用量容器（缺失字段填 0）。"""
    return TokenUsageMetrics.from_agno_metrics(getattr(run_output, "metrics", None))


def primary_model_id(run_output: Any) -> str | None:
    """选择一次直接运行的代表模型：details 中 token 数最大者，缺失回退 ``model``。

    多个模型并列最大时取遍历到的最后一个，保持原行为。

    Args:
        run_output: agno ``RunOutput``。

    Returns:
        str | None: 代表模型标识；无法判定时返回 None。
    """
    raw_metrics = getattr(run_output, "metrics", None)
    details_map = getattr(raw_metrics, "details", None) or {}
    model_id: str | None = None
    primary_total = -1
    for _model_type, items in details_map.items():
        for item in items or []:
            item_total = coerce_token_count(getattr(item, "total_tokens", 0))
            if item_total >= primary_total:
                primary_total = item_total
                model_id = getattr(item, "id", None)
    if model_id is None:
        # 最后兜底：从 run_output 上读 model 名称（agno 会在多数情况下设置）。
        model_id = getattr(run_output, "model", None)
    return model_id


def run_output_request_time(run_output: Any) -> int | None:
    """取 ``RunOutput.created_at`` 作为请求时间；非数值或缺失时返回 None。

    直接记账保留原行为：缺失/异常时间传 ``None``（不回填当前时间），由选档回退末档。

    Args:
        run_output: agno ``RunOutput``。

    Returns:
        int | None: Unix 秒；不可用时 None。
    """
    raw_time = getattr(run_output, "created_at", None)
    if isinstance(raw_time, (int, float)):
        return int(raw_time)
    return None


__all__ = [
    "extract_model_request_tokens",
    "extract_run_metrics_tokens",
    "is_all_zero_tokens",
    "event_request_time",
    "metrics_of",
    "primary_model_id",
    "run_output_request_time",
]
