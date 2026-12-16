# coding=utf-8
"""当前 run 的结算用例：per-request 算费、一次批量落库、汇总返回。

``calculate_token_cost`` 步骤与取消/异常兜底共用本用例。流程：

  1. 读取本 run 的账本记录（run 归属由账本分组保证，不再从共享会话态里按戳过滤）；
  2. 预取未命中模型的价格（失败不阻塞，走 default 兜底）；
  3. 逐条按**该请求自身**的时间算费（阶梯不跨档）；
  4. 一次线程跳转 + 一个事务批量落库（每请求一行，幂等键 ``run_id#seq``，
     ``created_at`` 落模型请求发生时间）；
  5. 按模型分组汇总为 ``TokenCostSummary``；
  6. 返回 ``SettlementResult``（汇总 + 应写/实写行数），账本与快照由调用方释放。

与旧实现的区别：结算不再读 ``session_state["_token_requests"]``、也不再需要
"已结算 run 标记 / 按 run 戳拆分 / 残留副本清理"这套补偿逻辑——上一轮的记录在
账本里属于另一个 run 分组，结构上不会进入本轮。
"""

from __future__ import annotations

from typing import Any

from agno.utils.log import log_warning

from billing.db import writer
from billing.identity import split_user_id
from billing.models import (
    REMOTE_WORKER_SCOPE,
    SettlementResult,
    TokenCostDetail,
    TokenCostSummary,
    TokenUsageMetrics,
    normalize_token_usage_record,
)
from billing.pricing.strategy import calculate_run_cost, get_pricing_strategy


def _build_per_request_run_id(run_id: str, seen: dict[str, int]) -> str:
    """按 (run_id) 组内到达序号生成每请求幂等键 ``run_id#seq``（不带 provider/模型）。

    ``token_usage_log`` 为"每模型请求一行"，同一个事件 run_id 会出现多次，追加 ``#seq``
    保证行唯一。seq 为该 run_id 记录按到达序的 0 起点计数器；模型信息由独立列
    ``model_id`` 记录，故键中不含 provider/model。

    Args:
        run_id: 事件携带的真实 run_id；为空时返回空串（写入器拒写）。
        seen: 当前批次 ``{run_id: 已用序号}``，用于为同一 run_id 递增序号。

    Returns:
        str: ``run_id#seq``，保证同一批次内唯一。
    """
    if not run_id:
        return ""
    seq = seen.get(run_id, 0)
    seen[run_id] = seq + 1
    return f"{run_id}#{seq}"


def _resolve_project_email(real_user_id: str | None) -> tuple[str | None, str | None]:
    """按 ``{project}_{email}`` 拆出记账维度；发起人缺失时返回 (None, None)。

    返回 None 表示"调用方未提供"，交由存储写入按原规则查 sessions 兜底；返回空串则是
    明确的"无邮箱"取值，两者语义不同，不能合并。
    """
    if real_user_id is None:
        return None, None
    return split_user_id(real_user_id)


def _build_rows(
    requests: list[dict[str, Any]],
    *,
    run_id: str,
    session_id: str | None,
    project: str | None,
    email: str | None,
    error_map: dict[str, bool],
) -> list[writer.TokenUsageRow]:
    """把本 run 的 per-request 记录转换为待写入行（算费已在前一步完成）。"""
    seen_run_seq: dict[str, int] = {}
    rows: list[writer.TokenUsageRow] = []
    for record in requests:
        event_run_id = record.get("run_id") or ""
        if not event_run_id:
            # 无 run_id 无法构造幂等键；存储写入同样以缺 run_id 拒写。
            continue
        scope = record.get("scope") or ""
        agent_id = record.get("agent_id") or ""
        rows.append(
            writer.TokenUsageRow(
                scope=scope,
                agent_id=agent_id,
                session_id=session_id or "",
                run_id=_build_per_request_run_id(event_run_id, seen_run_seq),
                workflow_run_id=run_id,
                metrics=TokenUsageMetrics(
                    input_tokens=int(record.get("input_tokens", 0) or 0),
                    output_tokens=int(record.get("output_tokens", 0) or 0),
                    total_tokens=int(record.get("total_tokens", 0) or 0),
                    cache_read_tokens=int(record.get("cache_read_tokens", 0) or 0),
                    cache_write_tokens=int(record.get("cache_write_tokens", 0) or 0),
                    reasoning_tokens=int(record.get("reasoning_tokens", 0) or 0),
                ),
                model_id=record.get("model_id") or None,
                project=project or "",
                email=email or "",
                # 远程数字员工即使 token 全零也写审计记录（allow_zero 语义）。
                allow_zero=(scope == REMOTE_WORKER_SCOPE),
                # is_error 仅对 remote_worker 有意义；按 agent_id 查错误标记。
                is_error=(
                    bool(error_map.get(agent_id, False))
                    if scope == REMOTE_WORKER_SCOPE
                    else False
                ),
                # per-request 费用已算好，直接落库，避免用单请求 metrics 重算导致
                # 阶梯计费口径不一致。
                cost=float(record.get("cost", 0.0) or 0.0),
                request_time=record.get("request_time"),
            )
        )
    return rows


def _summarize_by_model(requests: list[dict[str, Any]]) -> TokenCostSummary:
    """按模型汇总本轮费用（返回前端展示的 ``TokenCostSummary``）。

    汇总口径包含本轮计算出的全部结果，不区分是否成功入库（记账失败不影响业务）。
    """
    groups: dict[str, dict[str, float]] = {}
    for record in requests:
        model_id = record.get("model_id") or "(unknown)"
        bucket = groups.setdefault(
            model_id,
            {
                "input_tokens": 0,
                "output_tokens": 0,
                "total_tokens": 0,
                "cache_read_tokens": 0,
                "cache_write_tokens": 0,
                "reasoning_tokens": 0,
                "cost": 0.0,
            },
        )
        for field_name in (
            "input_tokens",
            "output_tokens",
            "total_tokens",
            "cache_read_tokens",
            "cache_write_tokens",
            "reasoning_tokens",
        ):
            bucket[field_name] += int(record.get(field_name, 0) or 0)
        bucket["cost"] += float(record.get("cost", 0.0) or 0.0)

    total = TokenCostDetail(model_id="total")
    details: list[TokenCostDetail] = []
    for model_id, bucket in groups.items():
        detail = TokenCostDetail(model_id=model_id)
        for field_name in (
            "input_tokens",
            "output_tokens",
            "total_tokens",
            "cache_read_tokens",
            "cache_write_tokens",
            "reasoning_tokens",
        ):
            setattr(detail, field_name, int(bucket[field_name]))
            setattr(total, field_name, getattr(total, field_name) + int(bucket[field_name]))
        detail.cost = bucket["cost"]
        total.cost += bucket["cost"]
        details.append(detail)
    return TokenCostSummary(total=total, details=details)


async def _preload_pricing(requests: list[dict[str, Any]]) -> None:
    """预取本轮涉及的模型价格，使随后同步算费命中缓存、不产生 I/O。

    预取失败不阻塞算费——未命中模型走 default 兜底（cost=0）。
    """
    model_ids = sorted({r.get("model_id") for r in requests if r.get("model_id")})
    if not model_ids:
        return
    try:
        await get_pricing_strategy().preload(model_ids)
    except Exception:  # noqa: BLE001 - 预取失败不阻塞结算
        pass


def _calculate_request_costs(requests: list[dict[str, Any]]) -> None:
    """逐条按请求自身时间算费，结果就地写回记录的 ``cost`` 字段。"""
    for record in requests:
        record["cost"] = calculate_run_cost(
            model_id=record.get("model_id"),
            input_tokens=record.get("input_tokens", 0),
            output_tokens=record.get("output_tokens", 0),
            total_tokens=record.get("total_tokens", 0),
            cache_read_tokens=record.get("cache_read_tokens", 0),
            cache_write_tokens=record.get("cache_write_tokens", 0),
            reasoning_tokens=record.get("reasoning_tokens", 0),
            request_time=record.get("request_time"),
        )


async def finalize_run_usage(
    *,
    run_id: str,
    session_id: str | None,
    real_user_id: str | None,
    records: list[dict[str, Any]],
    errors: dict[str, bool],
) -> SettlementResult:
    """结算一次 workflow run 的计费用量。

    由 ``billing.usage.staging.RunUsage.finalize`` 调用；调用方负责在此之后释放
    账本与快照。

    Args:
        run_id: 顶层 workflow run id，落库时写入 ``workflow_run_id``。
        session_id: workflow session_id；缺失时明细行的会话维度为空。
        real_user_id: 会话发起人 ``{project}_{email}``；缺失时由存储层按会话兜底。
        records: 本 run 的 per-request 记录（算费后就地写回 ``cost``）。
        errors: 本 run 的 remote_worker 终态错误标记。

    Returns:
        SettlementResult: 本轮按模型汇总与写入行数；无记录时 ``summary`` 为 None。
    """
    if not records:
        return SettlementResult()

    # 缺失字段处理集中到 models：结算只处理归一化后的本轮记录。
    own_records = [normalize_token_usage_record(record) for record in records]
    await _preload_pricing(own_records)
    _calculate_request_costs(own_records)

    project, email = _resolve_project_email(real_user_id)
    rows = _build_rows(
        own_records,
        run_id=run_id,
        session_id=session_id,
        project=project,
        email=email,
        error_map=errors,
    )
    persisted = 0
    if rows:
        # 写入失败在写入侧吞掉并记日志，不影响主流程；返回值只用于区分"算出来但没落库"。
        persisted = await writer.arecord_usage_rows(rows)
        if persisted < len(rows):
            log_warning(
                "token 明细未全部落库 run_id=%s requested=%d persisted=%d",
                run_id,
                len(rows),
                persisted,
            )

    return SettlementResult(
        summary=_summarize_by_model(own_records),
        requested_rows=len(rows),
        persisted_rows=persisted,
    )


__all__ = ["finalize_run_usage"]
