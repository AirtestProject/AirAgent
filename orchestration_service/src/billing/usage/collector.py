# coding=utf-8
"""per-request 采集：把模型请求完成事件转换为待结算记录并写入本 run 的账本。

采集阶段**不算费**（算费集中到结算）；同一 scope 内不去重，跨来源精确重复会被丢弃
（同一请求被远程与本地两条通道各记一遍时会翻倍计费）。

框架字段提取与全零判断在 ``billing.usage.agno_adapter``；本模块只决定来源相关的
采集策略（全零保留规则、跨来源去重、来源标记过滤）。记录不再携带"所属 run"戳——
run 归属由 ``billing.usage.staging`` 的账本分组承担，避免"空戳按本轮处理"的
隐式归属。
"""

from __future__ import annotations

from typing import Any
from uuid import uuid4

from agno.utils.log import log_debug, log_warning

from billing.models import REMOTE_WORKER_SCOPE, TokenUsageScope
from billing.usage import agno_adapter
from schema.remote_events import is_remote_forwarded


def collect_request_tokens(
    event: Any,
    records: list[dict[str, Any]],
    *,
    scope: TokenUsageScope,
    agent_id: str | None = None,
) -> dict[str, Any] | None:
    """收到模型请求完成事件时，把本次请求的 token 数据追加到本 run 的记录列表。

    统一的 per-request 收集入口，供 loop 主 Agent 路径与远程数字员工路径复用。
    收集时**不算费**（算费集中到结算步骤）。同一 scope 内**不去重**——一个
    ``ModelRequestCompleted`` 事件即代表一次模型请求，直接追加；但**跨 scope 的精确
    重复会被丢弃**（见下），因为那意味着同一次请求被两条通道各记一遍。

    per-request 记录结构（dict）：
        ``{request_id, scope, agent_id, run_id, request_time, provider, model_id,
        input_tokens, output_tokens, total_tokens, cache_read_tokens,
        cache_write_tokens, reasoning_tokens}``

    ``request_id`` 是采集时生成的稳定标识，供跨会话态快照合并时精确去重（暂停后换进程
    续跑会把同一批记录从不同副本并回来）。

    ``request_time`` 为请求发生时间（Unix 秒，UTC）：优先取事件自带的 ``created_at``
    （agno ``BaseAgentRunEvent`` 字段），缺失时兜底收集时刻。供按请求时间选档的 policy
    按请求时刻（必要时联合请求星期或日期类型）选档。

    跨来源去重（兜底）：远程数字员工的请求由 ``digital_worker.stream_observers`` 以
    ``scope="remote_worker"`` 采集，而同一个远程事件还会被转发进本地事件流（供 SSE 与
    落库），本地采集器若再记一条 ``scope="loop_agent"``，结算会把它当成两次请求 →
    用量与费用翻倍且归因错误。正常情况下本地采集器已按 ``schema.remote_events`` 的
    来源标记跳过（第一道防线），此处是第二道：**同一身份**（同 ``run_id`` + 同模型 +
    同 token 明细）的 ``remote_worker`` 与其它 scope 记录只保留 ``remote_worker`` 那一条，
    并记告警——告警出现说明有新的重复来源，需要排查。

    Args:
        event: 事件流中的事件对象，仅 ``ModelRequestCompleted`` /
            ``TeamModelRequestCompleted`` 会被收集，其余类型静默跳过。
        records: 该 run 的记录列表（账本条目里的 ``records``）。
        scope: 来源标识（``billing.models`` 的 scope 常量）。
            ``remote_worker`` 即使本次请求 token 全零也保留（用于审计巡检），
            其余 scope 全零请求跳过。
        agent_id: 来源 Agent / 数字员工业务 ID，写入每条记录，供结算填写
            ``token_usage_log.agent_id``。

    Returns:
        dict | None: 实际写入的记录；事件类型不符、来源重复被丢弃或字段缺失时返回 None。
    """
    if not isinstance(records, list):
        return None
    # 来源标记判定内置：远程数字员工转发进本地流的请求已由 runtime 以
    # scope=remote_worker 采集过，本地采集器必须跳过，否则同一次请求双倍计费。
    # 标记的写入时机仍由调用方（runtime）负责，本模块只读。
    if scope != REMOTE_WORKER_SCOPE and is_remote_forwarded(event):
        # %-占位符会被 agno log_debug 的 center/symbol 位置参数吞掉，改用 f-string。
        log_debug(
            "跳过远程转发的模型请求采集（已由 remote_worker 采集）"
            f"scope={scope} run_id={getattr(event, 'run_id', None)}"
        )
        return None
    fields = agno_adapter.extract_model_request_tokens(event)
    if fields is None:
        return None
    # 全零丢弃策略：remote_worker 即使 token 全零也保留，使结算能以 allow_zero 写一条
    # 审计行（用于巡检异常表现 / 上游 token 统计缺失的数字员工）；其余 scope 全零跳过。
    if scope != REMOTE_WORKER_SCOPE and agno_adapter.is_all_zero_tokens(fields):
        return None
    record = {
        "request_id": uuid4().hex,
        "scope": scope,
        "agent_id": agent_id or "",
        "run_id": str(getattr(event, "run_id", "") or ""),
        "request_time": agno_adapter.event_request_time(event),
        **fields,
    }
    dedupe = _dedupe_cross_scope_request(records, record)
    if dedupe is False:
        # 已有 remote_worker 记录，新的本地记录被丢弃。
        return None
    if dedupe is None:
        records.append(record)
    # 返回 True：新记录已就地覆盖旧的本地记录，不再追加。
    return record


def _dedupe_cross_scope_request(records: list[dict], record: dict) -> bool | None:
    """跨来源精确去重：同一请求被 ``remote_worker`` 与本地采集器各记一次时只留一条。

    判定身份用 ``(run_id, provider, model_id) + 全部 token 字段``：**刻意不含
    ``request_time``**——两条记录来自同一个事件，但取不到 ``created_at`` 时各自回退到
    "收集时刻"，可能差 1 秒，带上时间会让去重漏掉真正的重复。不含 scope 之外的宽松字段，
    也不做"同 scope 去重"：同一 run 的多次请求（含 token 明细完全相同的复读请求）必须
    各自保留。

    Args:
        records: 本 run 已有的 per-request 记录列表（就地读取/替换）。
        record: 待追加的新记录。

    Returns:
        bool | None: ``None`` 表示不重复、调用方追加；``True`` 表示新记录已覆盖旧的
            本地记录（不追加）；``False`` 表示新记录是重复项、调用方应丢弃。
    """
    is_remote = record["scope"] == REMOTE_WORKER_SCOPE
    identity = _request_identity(record)
    for index, existing in enumerate(records):
        if existing.get("scope") == record["scope"]:
            continue
        if _request_identity(existing) != identity:
            continue
        if is_remote:
            # 先到的是本地记录：用 remote_worker 覆盖它（保留原位置，维持时间序）。
            records[index] = record
            log_warning(
                "同一模型请求被两个来源记账，已用 remote_worker 记录覆盖本地记录: "
                f"run_id={record.get('run_id')} model_id={record.get('model_id')} "
                f"被覆盖 scope={existing.get('scope')}"
            )
            return True
        log_warning(
            "同一模型请求被两个来源记账，已丢弃本地重复记录（保留 remote_worker）: "
            f"run_id={record.get('run_id')} model_id={record.get('model_id')} "
            f"scope={record.get('scope')}"
        )
        return False
    return None


def _request_identity(record: dict) -> tuple:
    """跨来源去重用的请求身份（同 run + 同模型 + 同 token 明细）。"""
    return (
        record.get("run_id", ""),
        record.get("provider", ""),
        record.get("model_id", ""),
        record.get("input_tokens", 0),
        record.get("output_tokens", 0),
        record.get("total_tokens", 0),
        record.get("cache_read_tokens", 0),
        record.get("cache_write_tokens", 0),
        record.get("reasoning_tokens", 0),
    )


__all__ = ["collect_request_tokens"]
